#!/usr/bin/env bash
# Submits the Flink SQL job that computes hourly submission counts.
#
# Database credentials are injected from .env at submission time, so the SQL
# file itself never contains secrets.
set -euo pipefail

cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  echo "Missing .env. Copy .env.example to .env first." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source .env
set +a

sed \
  -e "s|__DB_USER__|${POSTGRES_USER}|g" \
  -e "s|__DB_PASSWORD__|${POSTGRES_PASSWORD}|g" \
  -e "s|__DB_NAME__|${POSTGRES_DB}|g" \
  flink/sql/hourly_counts.sql |
  docker compose exec -T sql-gateway sh -c \
    'cat > /tmp/hourly_counts.sql && /opt/flink/bin/sql-client.sh gateway -e localhost:8083 -f /tmp/hourly_counts.sql'
