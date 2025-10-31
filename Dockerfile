# Dockerfile - Custom Airflow image with MSSQL deps (pip as airflow user)
FROM apache/airflow:2.10.4

# Install system deps needed for pymssql build
USER root
RUN apt-get update &&     apt-get install -y --no-install-recommends gcc freetds-dev &&     rm -rf /var/lib/apt/lists/*

# Install Python packages as the 'airflow' user (recommended by Airflow docs)
USER airflow
RUN pip install --no-cache-dir apache-airflow-providers-microsoft-mssql pymssql
