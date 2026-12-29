# Airflow with what the DAGs need: Trino and OpenLineage providers, the Postgres driver for the baseline load, and
# the libraries of the mobility_lakehouse package (mounted at /opt/mobility, see compose.yaml). Pinned with Airflow's
# own constraints file, so the providers match this Airflow release.
FROM apache/airflow:3.4.1-python3.12

ARG AIRFLOW=3.4.1
ARG PYTHON=3.12
RUN pip install --no-cache-dir \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW}/constraints-${PYTHON}.txt" \
      "apache-airflow==${AIRFLOW}" apache-airflow-providers-trino apache-airflow-providers-openlineage \
      "psycopg[binary]" pandas pyarrow pyyaml trino
