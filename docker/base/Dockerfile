FROM python:3.12-slim-bookworm

ARG VERSION=dev
LABEL org.opencontainers.image.title="weather-base" \
      org.opencontainers.image.version="${VERSION}"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN pip install --no-cache-dir uv==0.13.13

RUN groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --create-home --shell /bin/bash app \
    && mkdir -p /app /data/landing /data/warehouse /data/outputs \
    && chown -R app:app /app /data

WORKDIR /app
USER app
