#!/usr/bin/env bash
# Waits until Redpanda, Postgres, Redis and OpenSearch accept connections.
set -euo pipefail
for i in $(seq 1 90); do
  if docker compose exec -T redpanda rpk cluster health 2>/dev/null | grep -q 'Healthy:.*true' \
    && docker compose exec -T postgres pg_isready -U slipstream >/dev/null 2>&1 \
    && docker compose exec -T redis redis-cli ping 2>/dev/null | grep -q PONG \
    && curl -fs http://localhost:9200/_cluster/health >/dev/null; then
    echo "stack ready"; exit 0
  fi
  sleep 2
done
echo "stack did not become ready" >&2; exit 1
