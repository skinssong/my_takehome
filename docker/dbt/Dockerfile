ARG VERSION=dev
FROM weather-base:${VERSION}

ENV DBT_PROFILES_DIR=/app \
    WEATHER_DUCKDB_PATH=/data/warehouse/weather.duckdb

USER root
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
USER app

COPY dbt_project.yml profiles.yml ./
COPY models ./models
COPY seeds ./seeds
COPY macros ./macros
COPY tests ./tests

ENTRYPOINT ["dbt"]
CMD ["build"]
