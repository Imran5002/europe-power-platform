FROM apache/airflow:3.2.1-python3.12

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/venvs /opt/power/data && chown -R airflow:0 /opt/venvs /opt/power
USER airflow

# Airflow, Spark and dbt pin conflicting libraries, so each gets its own environment.
COPY requirements.txt requirements-dbt.txt /tmp/
RUN python -m venv /opt/venvs/power && /opt/venvs/power/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && python -m venv /opt/venvs/dbt && /opt/venvs/dbt/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
