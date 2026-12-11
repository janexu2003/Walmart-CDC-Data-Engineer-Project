FROM apache/airflow:3.4.0

LABEL org.opencontainers.image.source=https://github.com/janexu2003/Walmart-CDC-Data-Engineer-Project

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends gcc \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt /
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

# Bake the pipeline code into the image so the image is a complete, versioned
# artifact (CI tags it with the git commit SHA). Locally, docker-compose.yaml
# still mounts these folders on top, so edits show up without rebuilding.
COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root plugins/ /opt/airflow/plugins/
COPY --chown=airflow:root walmart_project/ /opt/airflow/walmart_project/
