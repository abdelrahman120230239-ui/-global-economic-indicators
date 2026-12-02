FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOME=/home/pipeline \
    PREFECT_HOME=/home/pipeline/.prefect \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY requirements-ingest.txt requirements.txt ./
RUN python -m pip install --no-cache-dir --no-compile -r requirements.txt \
    && useradd --create-home --uid 10001 pipeline \
    && mkdir -p /home/pipeline/.prefect \
    && chown -R pipeline:pipeline /app /home/pipeline
COPY --chown=pipeline:pipeline global_indicators/ global_indicators/
COPY --chown=pipeline:pipeline dbt/ dbt/

USER pipeline
CMD ["python", "-m", "global_indicators.flow"]
