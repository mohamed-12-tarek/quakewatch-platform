FROM python:3.11.18-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY ingestion/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY ingestion/ /app/ingestion/

RUN useradd --system --uid 10001 --create-home quakewatch \
    && chown -R quakewatch:quakewatch /app
USER 10001

CMD ["python", "-m", "ingestion.main"]
