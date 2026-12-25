# `hookrelay` — High-Throughput Webhook Delivery & Retry Engine on Kubernetes (`v1.0.0`)

[![CI](https://github.com/AzizGharbi07/hookrelay/actions/workflows/ci.yml/badge.svg)](https://github.com/AzizGharbi07/hookrelay/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/API-gRPC%20%2B%20HTTP%2FREST-244c5a)
![NATS](https://img.shields.io/badge/NATS-JetStream-27AAE1?logo=nats.io&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Helm%20%2B%20kind-326CE5?logo=kubernetes&logoColor=white)
![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC?logo=terraform&logoColor=white)
![k6](https://img.shields.io/badge/Benchmarks-k6-7D64FF?logo=k6&logoColor=white)
![Docker](https://img.shields.io/badge/Distroless-Non--Root%2065532-2496ED?logo=docker&logoColor=white)

A fault-tolerant, cloud-native **webhook ingestion and delivery engine** (mini Svix / Stripe webhook dispatcher) written in **Go 1.24** with **dual gRPC + HTTP/REST APIs**, **NATS JetStream** work queues, **PostgreSQL 16** (with least-privilege `hookrelay_ro` role), **Redis 7 Lua** token-bucket rate limiting and distributed circuit breakers, **HMAC-SHA256 signing with dual-secret rotation**, **DNS-pinned SSRF protection**, **OpenTelemetry + Prometheus + Grafana + Jaeger**, **Kubernetes Helm charts** (`HPA`, `PDB`, `NetworkPolicy`), **Terraform IaC modules**, and automated **`k6` load & chaos benchmarks** in CI.

---

## Problem Statement

Modern SaaS and FinTech platforms cannot deliver outbound webhooks directly from request handlers:

1. **Duplicate side effects on retries:** Network timeouts and client retries cause double deliveries without idempotency keys and broker-level deduplication.
2. **Noisy-neighbor & cascading failures:** One slow or dead customer endpoint exhausts worker pools unless protected by per-tenant token-bucket rate limiting and distributed circuit breakers.
3. **Security & SSRF risks:** Webhook targets are user-supplied URLs — naive HTTP clients allow SSRF into cloud metadata endpoints (`169.254.169.254`), loopback, or private RFC1918 networks, and unauthenticated or unsigned payloads enable spoofing and replay attacks.
4. **Operational blind spots:** Teams need dead-letter queues (DLQ) with safe bulk replay, end-to-end trace propagation across async queues, and reproducible Kubernetes/IaC deployment verified in CI.

`hookrelay` solves all four with a zero-CGO distroless Go architecture (`USER 65532:65532`) verified end-to-end on every Pull Request across **Docker Compose**, **live `kind` Kubernetes**, **Terraform**, **`k6`**, and **`secgate`**.

---

## System Architecture

```mermaid
flowchart LR
    PUB["Publisher Clients\n(HTTP/REST · gRPC)"] -->|"Bearer API Key\n+ Idempotency-Key"| API["ingest-api\n(:8080 HTTP · :9090 gRPC · :9091 metrics)"]
    API -->|"Atomic Lua Token Bucket"| REDIS[("Redis 7\n(Rate Limit + Circuit Breaker)")]
    API -->|"Idempotent INSERT\nON CONFLICT DO NOTHING"| PG[("PostgreSQL 16\n(Migrations + hookrelay_ro)")]
    API -->|"Publish + W3C traceparent\n+ Nats-Msg-Id"| NATS["NATS JetStream\n(HOOKRELAY_DELIVERIES · HOOKRELAY_DLQ)"]
    NATS -->|"Durable Pull Consumer"| WRK["delivery-worker Pool\n(:9091 metrics)"]
    WRK <-->|"Circuit State &\nTenant Token Bucket"| REDIS
    WRK <-->|"Attempt History &\nDLQ State"| PG
    WRK -->|"HMAC-SHA256 Signed POST\nDNS-Pinned SSRF Guard"| SINK["Customer Endpoints\n(or sink-sim Chaos Target)"]
    API & WRK -. "Scrape /metrics" .-> PROM["Prometheus + Alerts"]
    PROM -. "Dashboards" .-> GRAF["Grafana"]
    API & WRK -. "OTLP gRPC Traces" .-> JAE["Jaeger"]
```

## Delivery, Retry, Circuit Breaker & DLQ Pipeline

```mermaid
flowchart TD
    MSG["Dequeue Delivery Job\n(Extract OTel traceparent)"] --> CB{"Circuit Breaker\nOPEN?"}
    CB -- "Yes (defer, keep budget)" --> NAK_CB["NakWithDelay(cooldown/2)"]
    CB -- "No (Closed / Half-Open Probe)" --> RL{"Tenant Redis\nToken Bucket?"}
    RL -- "Throttled (keep budget)" --> NAK_RL["NakWithDelay(RetryAfter)"]
    RL -- "Allowed" --> SIGN["Sign HMAC-SHA256\nt=<unix>,v1=<hex>"]
    SIGN --> POST["DNS-Pinned Safe HTTP POST\n(No Redirects · 1 KiB Snippet)"]
    POST --> CLS{"Outcome?"}
    CLS -- "2xx Success" --> OK["Record Success -> Close Circuit\nMark delivered -> Ack"]
    CLS -- "4xx (non-408/429) or SSRF Block" --> DLQ["Move to dlq_entries\nPublish HOOKRELAY_DLQ -> Ack"]
    CLS -- "5xx / 408 / 429 / Network Err" --> MAX{"Attempts >=\nMaxAttempts?"}
    MAX -- "No" --> RETRY["Record Failure\nBackoff + Equal Jitter / Retry-After\nNakWithDelay(delay)"]
    MAX -- "Yes" --> DLQ
```

---

## Verified CI Benchmarks & Gates (`v1.0.0`)

Every metric below was captured directly from GitHub Actions CI run [`51814897264`](https://github.com/AzizGharbi07/hookrelay/actions/runs/51814897264) (`ubuntu-latest`, 4 vCPUs, AMD EPYC 7763) against the full Docker Compose stack and live `kind` cluster.

### `k6` Load & Chaos Benchmarks

| Scenario | VUs / Duration | Requests | Throughput | Latency (`avg` / `med` / `p90` / `p95`) | Error Rate | Checks | End-to-End Verification |
| --- | --- | ---: | ---: | --- | ---: | ---: | --- |
| **Sustained Ingest & Delivery** (`ingest_and_deliver.js`) | `16` VUs / `15s` | `15,969` | **`886.4 req/s`** | `14.78ms` / `14.09ms` / `21.15ms` / **`23.89ms`** | **`0.00%`** | **`100.00%`** (`15,964/15,964`) | `received=15,966`, **`verified=15,966`**, **`sig_failures=0`** |
| **Chaos Flaky + Failing Sinks** (`chaos_retry_dlq.js`) | `8` VUs / `8s` | `1,228` | `94.1 req/s` | `1.80ms` / `1.65ms` / `2.18ms` / **`2.66ms`** | **`0.00%`** | **`100.00%`** (`1,226/1,226`) | `dlq_unreplayed=11`; circuit breaker isolated failing sink without degrading ingest (`0` 5xx) |

### Go Micro-Benchmarks (`go test -bench=. -benchmem -benchtime=500ms`)

| Benchmark | Iterations | Latency | Memory | Allocations |
| --- | ---: | ---: | ---: | ---: |
| `BenchmarkMemoryLimiter-4` | `6,553,110` | **`96.30 ns/op`** | **`0 B/op`** | **`0 allocs/op`** |
| `BenchmarkSign-4` | `576,602` | **`1,054 ns/op`** | `864 B/op` | `14 allocs/op` |
| `BenchmarkVerify-4` | `390,993` | **`1,372 ns/op`** | `945 B/op` | `18 allocs/op` |

### 4-Job CI Pipeline & Security Proof

| CI Job | Duration | Verified Checks |
| --- | ---: | --- |
| `lint-and-test` | `44s` | `buf lint`, `go vet`, `go test -race`, Go micro-benchmarks, `golangci-lint v2.1.6` |
| `integration-and-k6` | `2m28s` | Full Compose stack, `hookrelay_ro` DB privilege test (`SELECT ok, DELETE denied`), gRPC + HTTP, idempotency, HMAC dual-secret rotation, DLQ replay (`count=1`), `CIRCUIT_STATE_OPEN`, and both `k6` scripts |
| `k8s-helm-terraform-validate` | `2m47s` | `helm lint`, `kubeconform -strict` (prod + kind), `terraform fmt -check` + `terraform validate` (2 envs), distroless image builds, live `kind` deploy, and `helm test hookrelay --logs` (`Smoke delivery verified (received=1)`) |
| `security-gate` | `35s` | [`AzizGharbi07/secgate@v1`](https://github.com/AzizGharbi07/secgate) (`secrets,container,openapi`): **`102` files in `56ms`, `total=0` (`CRITICAL=0 HIGH=0 MEDIUM=0 LOW=0 INFO=0`)** |

---

## Security & Architecture Tradeoffs

| Decision | Choice | Why / Tradeoff |
| --- | --- | --- |
| **Queue Broker** | **NATS JetStream** (`WorkQueuePolicy`) | Single ~20 MB binary with native `AckExplicit`, `NakWithDelay`, and `Nats-Msg-Id` dedup — far simpler to operate and faster in CI than Kafka KRaft for webhook delivery jobs. `MaxDeliver: -1` lets PostgreSQL own retry budgets so rate-limit/circuit defers never drop jobs. |
| **Rate Limit & Circuit State** | **Redis 7 Atomic Lua Scripts** | Uses Redis server `TIME` inside Lua scripts to eliminate clock skew across horizontally scaled Kubernetes pods. Fails open with warning logs if Redis transiently disconnects so control-plane health degrades gracefully. |
| **API Contract** | **Shared Service + Dual HTTP/REST & gRPC** | `proto/hookrelay/v1/webhook.proto` (linted/generated via pure-Go `buf`) serves high-throughput internal publishers while HTTP/REST + `api/openapi.yaml` serves external clients. |
| **SSRF Defense** | **DNS-Pinned `net.Dialer.Control`** | Blocks loopback, RFC1918, CGNAT, cloud metadata (`169.254.169.254`), unspecified, multicast, and IPv6 ULA/link-local both at registration and connect time (preventing DNS rebinding), with redirects disabled. Explicitly overridden only in local Compose/`kind` via `HOOKRELAY_ALLOW_PRIVATE_TARGETS=true`. |
| **Webhook Signing** | **HMAC-SHA256 + Dual-Secret Rotation** | Headers `X-HookRelay-Id`, `X-HookRelay-Timestamp`, `X-HookRelay-Signature` (`t=<unix>,v1=<hex>`) with constant-time comparison, 5-minute replay tolerance, and zero-downtime key rotation (`key_hint` only in list/get responses). |
| **Database Discipline** | **PostgreSQL 16 + Embedded Migrations** | Idempotent SQL migrations, composite/partial indexes for hot DLQ/retry queries, `FOR UPDATE SKIP LOCKED` bulk DLQ replay, and least-privilege `hookrelay_ro` role verified in CI. |
| **Containers & K8s** | **Distroless Non-Root + Hardened Helm** | Multi-stage `gcr.io/distroless/static-debian12:nonroot` (`USER 65532:65532`), `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`, `HPA` (`autoscaling/v2`), `PDB` (`policy/v1`), and `NetworkPolicy`. |

---

## Quickstart

### 1. Docker Compose (Core + Observability + `k6`)

```bash
cp .env.example .env
# Edit .env with local credentials and export HOOKRELAY_POSTGRES_DSN:
export HOOKRELAY_POSTGRES_DSN="postgres://${HOOKRELAY_DB_USER}:${HOOKRELAY_DB_PASSWORD}@postgres:5432/${HOOKRELAY_DB_NAME}?sslmode=disable"

# Core stack (PostgreSQL, Redis, NATS JetStream, ingest-api, delivery-worker, sink-sim)
docker compose up -d --build

# Optional: Prometheus (:9095), Grafana (:3000), Jaeger (:16686)
docker compose --profile observability up -d

# Optional: run k6 sustained & chaos benchmarks
docker compose --profile loadtest run --rm k6 run /scripts/ingest_and_deliver.js
docker compose --profile loadtest run --rm k6 run /scripts/chaos_retry_dlq.js
```

### 2. Local Kubernetes (`kind` + Helm)

```bash
# Set ephemeral local credentials (never commit real values)
export HOOKRELAY_DB_PASSWORD=$(openssl rand -hex 12)
API_HEX=$(openssl rand -hex 16)
export HOOKRELAY_BOOTSTRAP_API_KEY=hrk_${API_HEX}

./scripts/kind-up.sh       # Windows: .\scripts\kind-up.ps1
```

Creates a local `kind` cluster, builds & loads the 3 distroless images, installs `deploy/helm/hookrelay` with `values-kind.yaml` (`HPA`, `PDB`, `NetworkPolicy`, bundled Postgres/Redis/NATS), and runs `helm test hookrelay --logs`.

### 3. Terraform IaC

```bash
# Local kind environment
terraform -chdir=deploy/terraform/environments/local-kind init
terraform -chdir=deploy/terraform/environments/local-kind plan

# Production-oriented example (external Postgres/Redis/NATS, hardened defaults)
terraform -chdir=deploy/terraform/environments/production-example init -backend=false
terraform -chdir=deploy/terraform/environments/production-example validate
```

### 4. Example API Usage (HTTP & gRPC)

```bash
# 1. Register a webhook endpoint (returns signing_key_once exactly once)
curl -sS -X POST http://localhost:8080/api/v1/endpoints \
  -H "Authorization: Bearer $HOOKRELAY_BOOTSTRAP_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"url":"http://sink-sim:8081/webhook/ok","max_retries":5,"timeout_ms":3000}'

# 2. Publish an event idempotently (202 Accepted on first send, 200 OK on replay)
curl -sS -X POST http://localhost:8080/api/v1/events \
  -H "Authorization: Bearer $HOOKRELAY_BOOTSTRAP_API_KEY" \
  -H "Idempotency-Key: inv-2026-0001" \
  -H "Content-Type: application/json" \
  -d '{"endpoint_id":"<ENDPOINT_ID>","event_type":"invoice.paid","payload":{"amount_cents":4200,"currency":"EUR"}}'

# 3. Inspect circuit breaker state & DLQ
curl -sS -H "Authorization: Bearer $HOOKRELAY_BOOTSTRAP_API_KEY" \
  http://localhost:8080/api/v1/endpoints/<ENDPOINT_ID>/circuit

curl -sS -H "Authorization: Bearer $HOOKRELAY_BOOTSTRAP_API_KEY" \
  "http://localhost:8080/api/v1/dlq?only_unreplayed=true&limit=20"

# gRPC (reflection enabled on :9090)
grpcurl -plaintext -H "authorization: Bearer $HOOKRELAY_BOOTSTRAP_API_KEY" \
  localhost:9090 hookrelay.v1.WebhookService/ListEndpoints
```

---

## Repository Layout

```text
├── api/openapi.yaml                  # OpenAPI 3.0.3 spec (0 secgate findings)
├── cmd/
│   ├── ingest-api/                   # HTTP (:8080) + gRPC (:9090) + metrics (:9091)
│   ├── delivery-worker/              # JetStream pull worker pool + probes/metrics
│   └── sink-sim/                     # Chaos webhook receiver & HMAC verifier
├── deploy/
│   ├── helm/hookrelay/               # Production & kind Helm chart (HPA, PDB, NetPol, smoke test)
│   ├── kind/                         # Local kind cluster configuration
│   ├── observability/                # Prometheus, alert rules, Grafana dashboard
│   └── terraform/                    # namespace-security & hookrelay-release modules + envs
├── gen/proto/hookrelay/v1/           # Generated protobuf & gRPC Go stubs
├── internal/
│   ├── api/                          # Shared service, HTTP/REST & gRPC servers
│   ├── circuitbreaker/               # Redis Lua & in-memory 3-state circuit breaker
│   ├── config/                       # Typed env configuration with safe defaults
│   ├── observability/                # Structured slog, OTel tracer, Prometheus registry
│   ├── queue/                        # NATS JetStream WorkQueue/DLQ + OTel propagation
│   ├── ratelimit/                    # Redis Lua & in-memory token bucket
│   ├── retry/                        # Status classifier, backoff + jitter, Retry-After
│   ├── security/                     # DNS-pinned SSRF guard & constant-time API key auth
│   ├── signing/                      # HMAC-SHA256 signing, rotation & replay tolerance
│   ├── storage/                      # Embedded SQL migrations, hookrelay_ro & stores
│   └── worker/                       # Bounded delivery worker pipeline
├── loadtest/k6/                      # Sustained ingest & chaos retry/DLQ k6 benchmarks
├── proto/hookrelay/v1/webhook.proto  # buf-linted gRPC contract
├── scripts/                          # kind-up.sh & kind-up.ps1 bootstrap scripts
└── tests/integration/                # Live Docker Compose E2E integration suite
```

## License

[MIT](LICENSE)
