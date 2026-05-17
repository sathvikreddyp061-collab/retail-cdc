#!/usr/bin/env bash
set -euo pipefail

# Register (or replace) the Debezium Postgres connector with Kafka Connect.
# Idempotent — if a connector with the same name exists, we PUT the new config.

CONNECT_URL="${CONNECT_REST:-http://localhost:8083}"
CONFIG_FILE="$(dirname "$0")/postgres-connector.json"
NAME="$(jq -r .name "${CONFIG_FILE}")"

echo "Connect REST  : ${CONNECT_URL}"
echo "Connector name: ${NAME}"

# Wait for Connect to be reachable
for _ in $(seq 1 60); do
  if curl -fsS "${CONNECT_URL}/" >/dev/null 2>&1; then break; fi
  sleep 2
done
echo "Connect up."

if curl -fsS "${CONNECT_URL}/connectors/${NAME}" >/dev/null 2>&1; then
  echo "→ updating existing connector"
  jq .config "${CONFIG_FILE}" | curl -fsS -X PUT \
    -H "Content-Type: application/json" \
    --data @- \
    "${CONNECT_URL}/connectors/${NAME}/config" | jq .
else
  echo "→ creating new connector"
  curl -fsS -X POST \
    -H "Content-Type: application/json" \
    --data @"${CONFIG_FILE}" \
    "${CONNECT_URL}/connectors" | jq .
fi

echo
echo "Status:"
curl -fsS "${CONNECT_URL}/connectors/${NAME}/status" | jq .
