# Usar una imagen base de Python
FROM python:3.11-slim

# Establecer el directorio de trabajo en el contenedor
WORKDIR /app

# Copiar el archivo de requerimientos y el script de la aplicación
COPY requirements.txt requirements.txt

# Instalar las dependencias de Python incluyendo Apache Airflow
RUN pip install -r requirements.txt

# Copiar el directorio de DAGs y su contenido
COPY dags /opt/airflow/dags

# Especificar el comando para ejecutar la aplicación
CMD ["airflow", "webserver"]
