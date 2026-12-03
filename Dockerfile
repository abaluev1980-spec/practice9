FROM python:3.12.12-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 \
    PREFECT_HOME=/data/prefect PREFECT_SERVER_ANALYTICS_ENABLED=false \
    PREFECT_API_ENABLE_HTTP2=false PYTHONPATH=/app
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt && pip check \
    && groupadd -g 10001 pipeline && useradd -u 10001 -g pipeline -m pipeline \
    && mkdir -p /data/reports /data/runs /data/raw /data/prefect \
    && chown -R pipeline:pipeline /data
COPY --chown=pipeline:pipeline . .
USER 10001:10001
CMD ["python", "-m", "flows.daily"]
