import os 
from airflow.sdk import asset

# ==============================================================================
# CONFIGURACIÓN GLOBAL (Para el tercer paso: Almacenamiento del Boletín)
# ==============================================================================
# Define si guardamos local (file) o en la nube. Por defecto: local en tu PC.
OBJECT_STORAGE_SYSTEM = os.getenv(
    "OBJECT_STORAGE_SYSTEM", default="file"
)
# ID de conexión para nube. En local se queda como None.
OBJECT_STORAGE_CONN_ID = os.getenv(
    "OBJECT_STORAGE_CONN_ID", default=None
)
# Carpeta donde se leerá la plantilla y se guardará el boletín final.
OBJECT_STORAGE_PATH_NEWSLETTER = os.getenv(
    "OBJECT_STORAGE_PATH_NEWSLETTER",
    default="include/newsletter",
) 


# ==============================================================================
# PASO 1: Extracción de Frases (Se ejecuta diariamente)
# ==============================================================================
@asset(schedule="@daily") 
def raw_zen_quotes() -> list[dict]: 
    """
    Descarga un conjunto aleatorio de frases desde la API de ZenQuotes.
    """
    import requests 
    
    r = requests.get("https://zenquotes.io/api/quotes/random") 
    quotes = r.json()
    
    # Imprime en los Logs para que puedas ver las frases descargadas cómodamente
    print("=== FRASES DESCARGADAS DESDE LA API ===")
    print(quotes)
    
    return quotes 


# ==============================================================================
# PASO 2: Transformación y Clasificación (Se ejecuta al terminar el Paso 1)
# ==============================================================================
@asset(schedule=[raw_zen_quotes]) 
def selected_quotes(context: dict) -> dict: 
    """
    Clasifica las frases descargadas en: Corta, Mediana (promedio) y Larga.
    """
    import numpy as np 
    
    # CORREGIDO: Se quitó el corchete de task_ids para evitar que devuelva None
    raw_zen_quotes = context["ti"].xcom_pull( 
        dag_id="raw_zen_quotes", 
        task_ids="raw_zen_quotes", 
        key="return_value", 
        include_prior_dates=True, 
    )[0]
    
    # Obtiene la longitud (caracteres) de cada frase
    quotes_character_counts = [
        int(quote["c"]) for quote in raw_zen_quotes
    ]
    
    # Calcula la mediana matemática de las longitudes
    median = np.median(quotes_character_counts)
    
    # Encuentra la frase más cercana a la mediana
    median_quote = min(
        raw_zen_quotes,
        key=lambda quote: abs(int(quote["c"]) - median),
    )
    
    # Elimina la frase mediana de la lista para no duplicarla
    raw_zen_quotes.pop(raw_zen_quotes.index(median_quote))
    
    # Filtra y selecciona una frase corta (menor a la mediana)
    short_quote = [
        quote for quote in raw_zen_quotes if int(quote["c"]) < median
    ][0]
    
    # Filtra y selecciona una frase larga (mayor a la mediana)
    long_quote = [
        quote for quote in raw_zen_quotes if int(quote["c"]) > median
    ][0]
    
    return {
        "median_q": median_quote,
        "short_q": short_quote,
        "long_q": long_quote,
    }


# ==============================================================================
# PASO 3: Creación del Boletín Final (Se ejecuta al terminar el Paso 2)
# ==============================================================================
@asset(schedule=[selected_quotes])
def formatted_newsletter(context: dict) -> None: 
    """
    Lee tu plantilla, la rellena con las frases clasificadas y guarda el archivo.
    """
    from airflow.sdk import ObjectStoragePath 
    
    # Configura la ruta de almacenamiento (local o nube) usando la API de Airflow 3
    object_storage_path = ObjectStoragePath(
        f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_NEWSLETTER}",
        conn_id=OBJECT_STORAGE_CONN_ID,
    ) 
    
    # Obtiene la fecha lógica del boletín (ej: "2026-06-19") para la idempotencia
    date = context["dag_run"].run_after.strftime("%Y-%m-%d") 
    
    # CORREGIDO: Se quitó el corchete de task_ids para recibir el diccionario correcto
    selected_quotes = context["ti"].xcom_pull(
        dag_id="selected_quotes",
        task_ids="selected_quotes", 
        key="return_value",
        include_prior_dates=True,
    )[0]
    
    # Lee el archivo de plantilla (newsletter_template.txt) que creaste
    newsletter_template_path = object_storage_path / "newsletter_template.txt"
    newsletter_template = newsletter_template_path.read_text() 
    
    # Rellena las variables de la plantilla con los textos de las frases y autores
    newsletter = newsletter_template.format(
        quote_text_1=selected_quotes["short_q"]["q"],
        quote_author_1=selected_quotes["short_q"]["a"],
        quote_text_2=selected_quotes["median_q"]["q"],
        quote_author_2=selected_quotes["median_q"]["a"],
        quote_text_3=selected_quotes["long_q"]["q"],
        quote_author_3=selected_quotes["long_q"]["a"],
        date=date,
    ) 
    
    # Guarda el archivo final con la fecha del día en su nombre
    date_newsletter_path = object_storage_path / f"{date}_newsletter.txt"
    date_newsletter_path.write_text(newsletter)
    
    print(f"=== BOLETÍN GUARDADO EXITOSAMENTE COMO: {date}_newsletter.txt ===")