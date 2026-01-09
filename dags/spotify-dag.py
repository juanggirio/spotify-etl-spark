from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
from spotify_etl import run_spotify_etl  # Importa la función desde spotify_etl.py

# Definir argumentos por defecto
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Definir el DAG
dag = DAG(
    'spotify_etl_dag',
    default_args=default_args,
    description='DAG de ejemplo para el proceso ETL de Spotify',
    schedule_interval='@daily',
)

# Definir las tareas
run_etl = PythonOperator(
    task_id='run_spotify_etl',
    python_callable=run_spotify_etl,
    dag=dag,
)

run_etl
