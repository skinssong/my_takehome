ARG VERSION=dev
FROM weather-base:${VERSION}

ENV PYTHONPATH=/app \
    WEATHER_CONFIG=/app/config/pipeline.yml \
    WEATHER_DUCKDB_PATH=/data/warehouse/weather.duckdb

COPY pyproject.toml uv.lock ./
COPY weather_platform ./weather_platform
RUN --mount=type=cache,target=/home/app/.cache/uv,uid=10001,gid=10001 uv sync --frozen --no-dev

ENV PATH="/app/.venv/bin:${PATH}"

CMD ["python", "-m", "weather_platform", "--help"]
