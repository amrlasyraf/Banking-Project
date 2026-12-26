# Airflow image plus a separate virtual environment for the pipeline.
# dbt, DuckDB and PyIceberg live in /opt/pipeline-venv so their dependencies can
# never conflict with Airflow's own. Airflow tasks call that environment's Python.
FROM apache/airflow:3.3.2-python3.12

USER root
COPY docker/airflow/requirements-pipeline.txt /tmp/requirements-pipeline.txt
RUN python -m venv /opt/pipeline-venv \
    && /opt/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements-pipeline.txt \
    && mkdir -p /opt/airflow/state \
    && chown -R 50000:0 /opt/airflow/state

USER airflow
# DuckDB extensions are stored in the image, so tasks do not download them at run time.
RUN /opt/pipeline-venv/bin/python -c "import duckdb; con = duckdb.connect(); [con.execute(f'INSTALL {name}') for name in ('httpfs', 'parquet', 'postgres', 'iceberg')]"

# The pipeline code is part of the image, so the image alone can run anywhere (Kubernetes
# included). Docker Compose mounts the same folders over these, so local edits apply at once.
COPY --chown=50000:0 dags /opt/airflow/dags
COPY --chown=50000:0 src /opt/airflow/src
COPY --chown=50000:0 dbt /opt/airflow/dbt
COPY --chown=50000:0 docs /opt/airflow/docs
