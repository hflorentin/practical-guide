import os
from airflow.sdk import Asset, dag, task
from pendulum import datetime, duration

# =====================================================================
# 1. CONSTANTES Y CONFIGURACIONES GLOBALES
# =====================================================================

_WEATHER_URL = (
    "https://api.open-meteo.com/v1/forecast?"
    "latitude={lat}&longitude={long}&current="
    "temperature_2m,relative_humidity_2m,"
    "apparent_temperature"
)

# Instrucciones (Prompt) base para la IA. Tiene "huecos" {} que llenaremos después.
SYSTEM_PROMPT = (
    "You are {favorite_sci_fi_character} "
    "giving advice to your best friend {name}. "
    "{name} once said '{motivation}' and today "
    "they are especially in need of some encouragement. "
    "Please write a personalized quote for them "
    "based on the historic quotes provided, include "
    "an insider reference to {series} that only someone "
    "who has seen it would understand. "
    "Do NOT include the series name in the quote. "
    "Do NOT verbatim repeat any of the provided quotes. "
    "The quote should be between 200 and 500 characters long."
)

# Variables de entorno para definir dónde se guardan los archivos
OBJECT_STORAGE_SYSTEM = os.getenv("OBJECT_STORAGE_SYSTEM", default="file")
OBJECT_STORAGE_CONN_ID = os.getenv("OBJECT_STORAGE_CONN_ID", default=None)
OBJECT_STORAGE_PATH_NEWSLETTER = os.getenv("OBJECT_STORAGE_PATH_NEWSLETTER", default="include/newsletter")
OBJECT_STORAGE_PATH_USER_INFO = os.getenv("OBJECT_STORAGE_PATH_USER_INFO", default="include/user_data")
# Nuevo: Archivo para guardar la caché de ubicaciones y no saturar la API de mapas
OBJECT_STORAGE_LOCATIONS_FILE = os.getenv("OBJECT_STORAGE_LOCATIONS_FILE", default="include/locations.json")


# =====================================================================
# 2. FUNCIONES AUXILIARES
# =====================================================================

def _get_lat_long(location):
    """
    Convierte una ciudad (ej. "Lipari") en coordenadas (Latitud, Longitud).
    OPTIMIZACIÓN: Usa un archivo JSON local como caché para no consultar
    internet si la ciudad ya fue buscada antes.
    """
    import time
    import json
    from airflow.sdk import ObjectStoragePath
    from geopy.geocoders import Nominatim

    # 1. Intentamos leer el archivo caché
    locations_file = ObjectStoragePath(
        f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_LOCATIONS_FILE}",
        conn_id=OBJECT_STORAGE_CONN_ID,
    )
    
    # Si el archivo no existe, lo creamos vacío
    if not locations_file.exists():
        locations_file.write_text("{}")

    locations_data = json.loads(locations_file.read_text())

    # 2. Si la ciudad ya está en caché, devolvemos las coordenadas inmediatamente
    if location in locations_data.keys():
        return tuple(locations_data[location])

    # 3. Si no está, esperamos 10 segundos (para no saturar la API pública de Nominatim)
    time.sleep(10)
    geolocator = Nominatim(user_agent="MyApp/1.0 (hflorentingill@gmail.com)")
    location_object = geolocator.geocode(location)

    # Obtenemos coordenadas
    coordinates = (float(location_object.latitude), float(location_object.longitude))

    # 4. Guardamos la nueva ciudad en nuestro diccionario y reescribimos el archivo caché
    locations_data[location] = coordinates
    locations_file.write_text(json.dumps(locations_data))

    return coordinates


# =====================================================================
# 3. DEFINICIÓN DEL DAG
# =====================================================================

@dag(
    start_date=datetime(2025, 3, 1),
    # Data-aware scheduling: El DAG arranca cuando este Asset cambia
    schedule=[Asset("formatted_newsletter")],
    # Políticas de reintento globales: Si una tarea falla, intenta 2 veces más esperando 3 minutos
    default_args={
        "retries": 2,
        "retry_delay": duration(minutes=3),
    },
    tags=["newsletter_pipeline"],
)
def personalize_newsletter():
    
    # --- TAREA 1: Leer datos de usuarios ---
    @task
    def get_user_info() -> list[dict]:
        import json
        from airflow.sdk import ObjectStoragePath

        object_storage_path = ObjectStoragePath(
            f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_USER_INFO}",
            conn_id=OBJECT_STORAGE_CONN_ID,
        )

        user_info = []
        for file in object_storage_path.iterdir():
            if file.is_file() and file.suffix == ".json":
                bytes_data = file.read_block(offset=0, length=None)
                user_info.append(json.loads(bytes_data))

        return user_info

    _get_user_info = get_user_info()

    # --- TAREA 2: Obtener clima (Mapeo Dinámico) ---
    # retries=4 porque las APIs públicas fallan seguido
    @task(max_active_tis_per_dag=1, retries=4)
    def get_weather_info(user: dict) -> dict:
        import requests

        # Ahora usa caché internamente
        lat, long = _get_lat_long(user["location"])
        r = requests.get(_WEATHER_URL.format(lat=lat, long=long))
        user["weather"] = r.json()

        return user

    _get_weather_info = get_weather_info.expand(user=_get_user_info)

    # --- TAREA 3: LLAMADA A LA IA (OpenRouter) ---
    # max_active_tis_per_dag=1: solo 1 instancia de esta task puede correr a la vez en todo el DAG.
    # Evita golpear los límites de rate de OpenRouter (20 RPM en free tier).
    @task(max_active_tis_per_dag=1)
    def create_personalized_quote(system_prompt, user, **context):
        import re
        import time
        from airflow.sdk import ObjectStoragePath
        from airflow.providers.openai.hooks.openai import OpenAIHook

        # Delay de 10s para no saturar la API de OpenRouter (free tier: 20 requests/minuto)
        time.sleep(10)

        # Conexión a OpenRouter a través del OpenAIHook
        my_openai_hook = OpenAIHook(conn_id="my_openai_conn")
        client = my_openai_hook.get_conn()

        id = user["id"]
        name = user["name"]
        motivation = user["motivation"]
        favorite_sci_fi_character = user["favorite_sci_fi_character"]
        
        # Limpieza de datos (ej. "Janeway (Star Trek)" -> "Star Trek")
        series = favorite_sci_fi_character.split(" (")[1].replace(")", "")
        
        # Lectura de la newsletter de hoy
        date = context["dag_run"].run_after.strftime("%Y-%m-%d")
        object_storage_path = ObjectStoragePath(
            f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_NEWSLETTER}",
            conn_id=OBJECT_STORAGE_CONN_ID,
        )
        date_newsletter_path = object_storage_path / f"{date}_newsletter.txt"
        newsletter_content = date_newsletter_path.read_text()

        # Extraemos solo las frases numeradas usando Expresiones Regulares
        quotes = re.findall(r'\d+\.\s+"([^"]+)"', newsletter_content)

        # Preparamos los textos para la IA
        system_prompt_formatted = system_prompt.format(
            favorite_sci_fi_character=favorite_sci_fi_character,
            motivation=motivation,
            name=name,
            series=series,
        )
        user_prompt = "The quotes to modify are:\n" + "\n".join(quotes)

        # Llamada a la API usando el modelo gratuito de OpenRouter
        completion = client.chat.completions.create(
            model="google/gemma-4-31b-it:free",
            messages=[
                {"role": "system", "content": system_prompt_formatted},
                {"role": "user", "content": user_prompt},
            ],
        )

        generated_response = completion.choices[0].message.content

        return {
            "user_id": id,
            "personalized_quote": generated_response,
        }

    _create_personalized_quote = create_personalized_quote.partial(
        system_prompt=SYSTEM_PROMPT
    ).expand(user=_get_user_info)


    # --- TAREA 4: Unificar listas de datos (Clima + IA) ---
    @task
    def combine_information(user_info: list[dict], personalized_quotes: list[dict]) -> list[dict]:
        # Creamos diccionario de búsqueda rápida
        user_info_dict = {user["id"]: user for user in user_info}
        
        # Agregamos la frase al usuario correspondiente
        for quote in personalized_quotes:
            user_id = quote["user_id"]
            user_info_dict[user_id]["personalized_quote"] = quote["personalized_quote"]

        return list(user_info_dict.values())

    _combine_information = combine_information(
        user_info=_get_weather_info,
        personalized_quotes=_create_personalized_quote,
    )


    # --- TAREA 5: Escribir archivo final (Mapeo Dinámico Completo) ---
    # Nota: Antes iterábamos con un 'for' aquí adentro. Ahora esta función recibe a un 
    # SOLO usuario (`user: dict`) y se ejecuta N veces en paralelo.
    @task(outlets=[Asset("personalized_newsletters")])
    def create_personalized_newsletter(user: dict, **context: dict) -> None:
        import textwrap
        from airflow.sdk import ObjectStoragePath

        date = context["dag_run"].run_after.strftime("%Y-%m-%d")

        # Variables del usuario
        id = user["id"]
        name = user["name"]
        location = user["location"]
        favorite_sci_fi_character = user["favorite_sci_fi_character"]
        
        # Extraemos solo el nombre del personaje ("Janeway")
        character_name = favorite_sci_fi_character.split(" (")[0]
        
        # Variables de clima e IA
        actual_temp = user["weather"]["current"]["temperature_2m"]
        apparent_temp = user["weather"]["current"]["apparent_temperature"]
        rel_humidity = user["weather"]["current"]["relative_humidity_2m"]
        quote = user["personalized_quote"]
        
        # OPTIMIZACIÓN ESTÉTICA: textwrap recorta el párrafo de la IA para que
        # ninguna línea supere los 50 caracteres de largo, viéndose como una carta real.
        wrapped_quote = textwrap.fill(quote, width=50)

        new_greeting = (
            f"Hi {name}! \n\nIf you venture outside right now in {location}, "
            f"you'll find the temperature to be {actual_temp}°C, but it will "
            f"feel more like {apparent_temp}°C. The relative humidity is "
            f"{rel_humidity}%."
        )

        object_storage_path = ObjectStoragePath(
            f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_NEWSLETTER}",
            conn_id=OBJECT_STORAGE_CONN_ID,
        )

        daily_newsletter_path = object_storage_path / f"{date}_newsletter.txt"
        generic_content = daily_newsletter_path.read_text()

        # 1. Reemplazamos el saludo
        updated_content = generic_content.replace(
            "Hello Cosmic Traveler,", new_greeting
        )

        # 2. Formateamos la frase motivacional final
        personalized_quote_text = (
            f"\n-----------\n"
            f"This is what {character_name} might say to you today:\n\n"
            f"{wrapped_quote}\n\n"
            f"-----------"
        )

        # 3. Inyectamos la frase justo antes de la firma final de la newsletter
        updated_content = updated_content.replace(
            "Have a fantastic journey!",
            f"{personalized_quote_text}\n\nHave a fantastic journey!",
        )

        # Guardamos el archivo personalizado de ESTE usuario
        personalized_newsletter_path = object_storage_path / f"{date}_newsletter_userid_{id}.txt"
        personalized_newsletter_path.write_text(updated_content)

    # ¡LA MAGIA DEL PARALELISMO! Expandimos la escritura de archivos para que se corra
    # una tarea independiente por cada usuario en la lista combinada.
    create_personalized_newsletter.expand(user=_combine_information)


# Instanciamos el DAG
personalize_newsletter()