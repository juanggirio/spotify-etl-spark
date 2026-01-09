import sys
import os

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
os.environ['HADOOP_HOME'] = "C:\\hadoop"


print(f"--- ESTOY CORRIENDO CON PYTHON: {sys.version} ---")
import spotipy

import spotipy
from spotipy.oauth2 import SpotifyOAuth
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col
from dotenv import load_dotenv

# Cargar variables del archivo .env
load_dotenv()

def run_spotify_etl_spark():
    # --- CONFIGURACIÓN DE SPARK ---
    # Obtener la ruta actual para encontrar el driver JDBC automáticamente
    cwd = os.getcwd()
    jar_path = r"C:\Users\jjgg1\OneDrive\Escritorio\spotify-etl-pipeline-master\dags\postgresql-42.2.27.jar"
    
    # Verificar que el archivo existe antes de arrancar Spark
    if not os.path.exists(jar_path):
        print(f"!!! ERROR: No encuentro el archivo .jar en: {jar_path}")
        print("Descárgalo y pégalo ahí.")
        return
    
    print(f"--- Iniciando Spark con driver en: {jar_path} ---")

    spark = SparkSession.builder \
        .appName("SpotifyETL_PySpark") \
        .config("spark.jars", jar_path) \
        .config("spark.driver.extraClassPath", jar_path) \
        .getOrCreate()

    # --- CONFIGURACIÓN DE CREDENCIALES ---
    # Base de Datos
    DB_USER = os.getenv('POSTGRES_USER')
    DB_PASS = os.getenv('POSTGRES_PASSWORD')
    DB_NAME = os.getenv('POSTGRES_DB')
    DB_HOST = os.getenv('POSTGRES_HOST')
    DB_PORT = os.getenv('POSTGRES_PORT')
    
    # Spotify API (OAuth)
    CLIENT_ID = os.getenv('SPOTIFY_CLIENT_ID')
    CLIENT_SECRET = os.getenv('SPOTIFY_CLIENT_SECRET')
    REDIRECT_URI = os.getenv('SPOTIFY_REDIRECT_URI')
    SCOPE = "user-library-read"  # Permiso para leer canciones guardadas

    # URL de conexión JDBC para Postgres
    jdbc_url = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"
    connection_properties = {
        "user": DB_USER,
        "password": DB_PASS,
        "driver": "org.postgresql.Driver"
    }

    # --- EXTRACCIÓN ---
    print("--- Autenticando con Spotify... ---")
    
    # Inicializar cliente con Auth Manager
    sp = spotipy.Spotify(auth_manager=SpotifyOAuth(
        client_id=CLIENT_ID,
        client_secret=CLIENT_SECRET,
        redirect_uri=REDIRECT_URI,
        scope=SCOPE
    ))

    print("--- Comenzando descarga de canciones... ---")
    
    data_buffer = []
    limit = 50
    offset = 0
    keep_fetching = True
    
    while keep_fetching:
        try:
            # Obtener lote de canciones guardadas
            results = sp.current_user_saved_tracks(limit=limit, offset=offset)
            
            if not results or not results['items']:
                break
                
            for item in results['items']:
                track = item['track']
                # Validar que existan datos básicos
                if track and track['album']:
                    # Manejo seguro del nombre del artista
                    artist_name = track['album']['artists'][0]['name'] if track['album']['artists'] else "Unknown"
                    
                    row = (
                        track['album']['id'],
                        track['album']['name'],
                        artist_name,
                        track['name']
                    )
                    data_buffer.append(row)
            
            # Verificar si hay más páginas
            if results['next']:
                offset += limit
                print(f"   -> Procesados {offset} tracks...")
            else:
                keep_fetching = False
                
        except spotipy.SpotifyException as e:
            print(f"!!! Error de API Spotify: {e}")
            break

    # Si no hay datos, salir
    if not data_buffer:
        print("No se encontraron datos o la biblioteca está vacía. Finalizando.")
        spark.stop()
        return

    # --- TRANSFORMACIÓN ---
    print(f"--- Creando DataFrame con {len(data_buffer)} registros... ---")

    # Definir Schema explícito
    schema = StructType([
        StructField("album_id", StringType(), False),
        StructField("album_name", StringType(), True),
        StructField("artist_name", StringType(), True),
        StructField("track_name", StringType(), True)
    ])

    # Crear DataFrame
    df = spark.createDataFrame(data_buffer, schema=schema)

    print("--- Limpiando datos... ---")
    
    # Eliminar duplicados basándonos en el ID del álbum
    df_unique = df.dropDuplicates(["album_id"])
    
    # Filtrar registros nulos en el ID
    df_clean = df_unique.filter(col("album_id").isNotNull())

    # Seleccionar columnas finales para la tabla SQL
    final_df = df_clean.select("album_id", "album_name", "artist_name")

    # --- CARGA ---
    print("--- Escribiendo en PostgreSQL... ---")
    
    try:
        final_df.write \
            .mode("append") \
            .jdbc(url=jdbc_url, table="public.my_albums", properties=connection_properties)
        print("¡ÉXITO! Carga completada correctamente.")
    except Exception as e:
        print(f"!!! Error escribiendo en Base de Datos: {e}")

    spark.stop()

if __name__ == "__main__":
    run_spotify_etl_spark()