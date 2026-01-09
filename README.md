# Spotify Data Pipeline con PySpark 🎧

Este proyecto es un pipeline ETL (Extract, Transform, Load) diseñado para extraer datos de la API de Spotify, procesarlos utilizando **Apache Spark** y cargarlos en una base de datos **PostgreSQL**.

Inicialmente construido con Pandas, el proyecto ha sido migrado a **PySpark** para manejar el procesamiento de datos de manera distribuida y escalable.

## 🚀 Tecnologías

* **Lenguaje:** Python 3.11
* **Procesamiento:** PySpark 3.5.0
* **Extracción:** Spotipy (con OAuth 2.0 automático)
* **Base de Datos:** PostgreSQL
* **Orquestación:** (Preparado para Airflow/Dagster)

## 📋 Pre-requisitos

Para ejecutar este proyecto en local (especialmente en Windows), necesitas:

1.  **Java JDK 11**: Necesario para Spark.
2.  **Hadoop Winutils**: (Solo Windows) Necesario para simular el sistema de archivos de Hadoop.
    * Descargar `winutils.exe` para Hadoop 3.3.5.
    * Colocar en `C:\hadoop\bin`.
    * Configurar variable de entorno `HADOOP_HOME`.
3.  **PostgreSQL Driver**: Archivo `.jar` (v42.2.27) colocado en la carpeta del proyecto.

## ⚙️ Configuración

1.  **Clonar el repositorio e instalar dependencias:**
    ```bash
    pip install -r requirements.txt
    ```

2.  **Configurar variables de entorno:**
    Crea un archivo `.env` en la raíz con lo siguiente:
    ```env
    # Spotify App
    SPOTIFY_CLIENT_ID=tu_client_id
    SPOTIFY_CLIENT_SECRET=tu_client_secret
    SPOTIFY_REDIRECT_URI=[http://127.0.0.1:8080](http://127.0.0.1:8080)

    # PostgreSQL
    POSTGRES_USER=postgres
    POSTGRES_PASSWORD=tu_password
    POSTGRES_DB=postgres
    POSTGRES_HOST=localhost
    POSTGRES_PORT=5432
    ```

## ▶️ Ejecución

Para correr el pipeline ETL:

```bash
python spotify_etl.py