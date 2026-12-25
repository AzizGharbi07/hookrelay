param(
    [string]$ClusterName = "hookrelay"
)
$ErrorActionPreference = "Stop"

if (-not $env:HOOKRELAY_DB_PASSWORD) { throw "Set HOOKRELAY_DB_PASSWORD before running." }
if (-not $env:HOOKRELAY_BOOTSTRAP_API_KEY) { throw "Set HOOKRELAY_BOOTSTRAP_API_KEY before running." }

$clusters = kind get clusters
if ($clusters -notcontains $ClusterName) {
    kind create cluster --name $ClusterName --config deploy/kind/cluster-config.yaml
}

docker build -t hookrelay-api:ci -f Dockerfile.api .
docker build -t hookrelay-worker:ci -f Dockerfile.worker .
docker build -t hookrelay-sink:ci -f Dockerfile.sink .

kind load docker-image hookrelay-api:ci hookrelay-worker:ci hookrelay-sink:ci --name $ClusterName

$dsn = "postgres://hookrelay:$($env:HOOKRELAY_DB_PASSWORD)@hookrelay-postgres:5432/hookrelay?sslmode=disable" # secgate:ignore SEC-007
helm upgrade --install hookrelay deploy/helm/hookrelay `
    -f deploy/helm/hookrelay/values-kind.yaml `
    --set-string "secrets.postgresPassword=$($env:HOOKRELAY_DB_PASSWORD)" `
    --set-string "secrets.postgresDSN=$dsn" `
    --set-string "secrets.bootstrapAPIKey=$($env:HOOKRELAY_BOOTSTRAP_API_KEY)" `
    --wait --timeout 180s

helm test hookrelay --logs
