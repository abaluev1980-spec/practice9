#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
command -v docker >/dev/null || { echo 'Нужны Docker Engine и Docker Compose v2 или новее.' >&2; exit 1; }
docker compose version >/dev/null
docker info >/dev/null
if [[ ! -f .env ]]; then
  umask 077
  random_hex() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }
  {
    echo 'COMPOSE_PROJECT_NAME=music_pipeline'
    printf 'POSTGRES_PASSWORD=%s\n' "$(random_hex)"
    printf 'GOTIFY_PASSWORD=%s\n' "$(random_hex)"
    echo 'PIPELINE_ENV=demo'
    echo 'PIPELINE_OWNER=abaluev1980-spec'
    echo 'PREFECT_PORT=4200'
    echo 'REPORT_PORT=8080'
    echo 'GOTIFY_PORT=8081'
  } > .env
fi
# Один общий образ собирается один раз, затем используется всеми Python-сервисами.
docker compose build worker
docker compose up -d --no-build
docker compose exec -T worker python -m pipeline.run trigger --wait
