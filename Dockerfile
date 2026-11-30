FROM astrocrpublic.azurecr.io/runtime:3.1-9

ENV PYTHONPATH=/usr/local/airflow/dags \
    DAY1_ICEBERG_DIR=/usr/local/airflow/.iceberg

COPY --chown=astro:0 fixtures/ /usr/local/airflow/fixtures/
COPY --chown=astro:0 sql/ /usr/local/airflow/sql/

RUN mkdir -p "$DAY1_ICEBERG_DIR" && touch "$DAY1_ICEBERG_DIR/.keep"
