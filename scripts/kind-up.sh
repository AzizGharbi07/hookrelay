#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="${CLUSTER_NAME:-hookrelay}"
DB_PASS="${HOOKRELAY_DB_PASSWORD:?Set HOOKRELAY_DB_PASSWORD before running}"
API_KEY="${HOOKRELAY_BOOTSTRAP_API_KEY:?Set HOOKRELAY_BOOTSTRAP_API_KEY before running}"

kind get clusters | grep -qx "$CLUSTER_NAME" || kind create cluster --name "$CLUSTER_NAME" --config deploy/kind/cluster-config.yaml

docker build -t hookrelay-api:ci -f Dockerfile.api .
docker build -t hookrelay-worker:ci -f Dockerfile.worker .
docker build -t hookrelay-sink:ci -f Dockerfile.sink .

kind load docker-image hookrelay-api:ci hookrelay-worker:ci hookrelay-sink:ci --name "$CLUSTER_NAME"

helm upgrade --install hookrelay deploy/helm/hookrelay \
  -f deploy/helm/hookrelay/values-kind.yaml \
  --set-string secrets.postgresPassword="$DB_PASS" \
  --set-string secrets.postgresDSN="postgres://hookrelay:${DB_PASS}@hookrelay-postgres:5432/hookrelay?sslmode=disable" \
  --set-string secrets.bootstrapAPIKey="$API_KEY" \
  --wait --timeout 180s

helm test hookrelay --logs
