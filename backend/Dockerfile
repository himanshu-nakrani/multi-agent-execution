FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY backend/pyproject.toml ./pyproject.toml
COPY backend/app ./app

RUN pip install . \
    && useradd --create-home --uid 10001 app \
    && mkdir -p /data/artifacts \
    && chown -R app:app /app /data

USER app
ENV ARTIFACT_ROOT=/data/artifacts
EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
