# Reliable Offline Sync Backend

Executable Go backend slice for offline-first mobile data capture: cursor-based pull sync, replay-safe two-phase push sync, presigned media uploads, an asynchronous image worker with bounded retries and a dead-letter queue, and Prometheus metrics with alert rules and dashboard queries.

This repository contains code only. Architecture documents, ADRs, evidence, and operator runbooks live in the [reliable-offline-sync-reference-architecture](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture) repository.

## What This Slice Implements

- `cmd/api`: HTTP API with `GET /healthz`, pull sync (`GET /sync`, `GET /sync/snapshot`), two-phase push sync (`POST /sync/batches/register`, `POST /sync/batches/commit`), and upload control-plane endpoints (`POST /uploads/authorize`, `POST /uploads/confirm`, `GET /uploads/status`)
- `cmd/worker`: RabbitMQ `media.process` consumer that validates and thumbnails JPEG/PNG objects, retries transient failures with delayed retry queues, and routes poison or exhausted messages to `media.process.dlq`
- `cmd/provision`: tenant provisioning and embedded goose migrations for per-tenant PostgreSQL schemas
- `internal/`: config, logging, metrics, auth, HTTP API, pull sync, push sync, uploads, media worker, PostgreSQL, Redis, RabbitMQ, S3, tenant resolution, provisioning, and integration test helpers
- `observability/`: Prometheus alert rules and starting dashboard PromQL
- `compose.yaml`, `Makefile`, `.env.example`: local demo stack and developer commands
- `.github/workflows/ci.yml`: lint, build, vet, unit, and integration tests

Backend guarantees in this slice: PostgreSQL is canonical truth, Redis is ephemeral coordination, duplicate push retries do not create duplicate records, presigned uploads stay authorized and validated by the backend, conflict batches fail explicitly, and failed media jobs do not retry forever without visibility.

## Architecture and Documentation

Start at the architecture repository root:

- [Reliable Offline Sync Reference Architecture](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture)
- [Executable slice specification](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/20-executable-slice-spec.md)
- [API examples](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/12-api-examples.md)
- [Operations and observability](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/08-operations-and-observability.md)
- [Runbooks and incident playbooks](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/15-runbooks-and-incident-playbooks.md)
- [ADRs (0001–0015)](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/tree/master/docs/adr)

## Local Quickstart

### Prerequisites

- Go 1.27.x (the module declares `go 1.27.4`)
- Docker Engine with Compose v2, or colima on macOS (`colima start`)
- `curl` for the health check
- Optional: `golangci-lint` v2.15.0 for `make lint`
- Integration tests pull container images and need a reachable Docker daemon

### Start the Local Stack

```sh
cp .env.example .env
colima start          # macOS only; skip if a Docker daemon is already running
make compose-up       # waits for postgres, redis, rabbitmq, versitygw health checks
```

`.env.example` contains local development credentials only; replace `AUTH_HMAC_SECRET` with a unique value outside local use. Do not commit `.env`.

Services exposed on localhost:

| Service | Address | Credentials |
| --- | --- | --- |
| PostgreSQL | `localhost:5432` | `offline_sync` / `offline_sync`, database `offline_sync` |
| Redis | `localhost:6379` | none |
| RabbitMQ AMQP / management | `localhost:5672` / `localhost:15672` | `offline_sync` / `offline_sync` |
| VersityGW S3 API | `http://localhost:7070` | `offline_sync` / `offline_sync_secret` |

Provision a tenant schema, then run the API and optionally the worker:

```sh
make migrate TENANT=demo
make run-api
make run-worker        # optional, in another terminal; consumes media.process jobs
curl -s http://localhost:8080/healthz    # {"status":"ok"}
```

`GET /healthz` returns `200 {"status":"ok"}` when PostgreSQL responds to `SELECT 1`, and `503 {"code":"DEPENDENCY_UNAVAILABLE"}` otherwise. Redis, RabbitMQ, and object storage are not required for liveness.

### Development Token

Every endpoint except `GET /healthz` requires `Authorization: Bearer <token>`. The slice issues no tokens: it validates a minimal HS256 JWT-like dev token with claims `sub`, `tenant`, and `exp` (Unix seconds), signed with `AUTH_HMAC_SECRET`. Tokens are normally minted by test and fixture helpers (`auth.Sign`). For local `curl` calls, load `.env` and mint one against the provisioned tenant:

```sh
set -a; . ./.env; set +a
TOKEN=$(python3 - <<'PY'
import base64, hashlib, hmac, json, os, time
def b64(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()
secret = os.environ["AUTH_HMAC_SECRET"].encode()
header = b64(b'{"alg":"HS256","typ":"JWT"}')
payload = b64(json.dumps({"sub": "dev_user", "tenant": "demo", "exp": int(time.time()) + 3600}).encode())
signature = b64(hmac.new(secret, f"{header}.{payload}".encode(), hashlib.sha256).digest())
print(f"{header}.{payload}.{signature}")
PY
)
curl -s -H "Authorization: Bearer $TOKEN" "http://localhost:8080/sync?since=2026-04-15T10:00:00Z&limit=100"
```

`GET /sync` requires `since`; omitting it returns `400 INVALID_REQUEST`. A `200` response contains `records`, `tombstones`, `cursor`, and `has_more`.

The tenant comes only from the validated token; client headers such as `X-Tenant-Id` are ignored. Unknown or inactive tenants and schema version mismatches return `403 FORBIDDEN`.

## HTTP API Overview

Full request/response contracts and examples are in the [executable slice specification](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/20-executable-slice-spec.md) and [API examples](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/12-api-examples.md).

- `GET /healthz`: liveness check against PostgreSQL; no token required.
- `GET /sync?since=<cursor>&limit=<1-500>`: cursor-based pull of live records in `(since - 60s overlap, cursor]` plus tombstones in the same window. `cursor` is a UTC RFC 3339 microsecond PostgreSQL timestamp. When `has_more` is true, pass only `page_token=<token>` for the next page; page tokens are stateless, bound to tenant, caller, cursor, window, limit, and keyset positions, and expire after 15 minutes. Invalid tokens return `400 INVALID_PAGE_TOKEN`; cursors older than 90-day tombstone retention return `410 RESYNC_REQUIRED`.
- `GET /sync/snapshot?limit=<1-500>`: starts a full resync with a fixed cursor and live records only (`snapshot: true`, no tombstones); follow `next_page_token` until `has_more` is false.
- `POST /sync/batches/register`: phase one of push sync. Requires `Authorization: Bearer <token>` and `Idempotency-Key` matching body `request_id`. Takes `{"request_id","device_id","uids":[...]}` and returns one result per UID: `accepted`, `already_synced`, or `rejected` (`UID_DELETED`). Writes Redis request/UID markers with a 24-hour expiry; identical replays return the stored response, payload reuse returns `422 IDEMPOTENCY_KEY_REUSED`, and a concurrent identical request returns `409 REQUEST_IN_PROGRESS`.
- `POST /sync/batches/commit`: phase two of push sync. Takes `{"request_id","records":[{"uid","version","status"?,"payload"}]}` for UIDs accepted in the same `request_id` registration. Performs optimistic version checks (`version: 0` for new records); any conflict rolls back the whole batch and returns `409 VERSION_CONFLICT` with a `conflicts` array. Missing, expired, or rejected registration returns `422 UID_NOT_REGISTERED`. Commits records and a `sync_requests` row in one tenant transaction, with best-effort Redis markers; replays return `status: "replayed"` without bumping versions.
- `POST /uploads/authorize`: takes `{"record_uid","files":[{"name","content_type","size_bytes","checksum"}]}`. Enforces 5 files per authorization, 5 MiB per file, `image/jpeg` and `image/png`, optional `sha256:` checksum, and a 2 MiB request body. The target record must exist in the caller's tenant. Returns `201` with a short-lived SigV4 presigned `PUT` URL per file; object keys are server-generated and the record/tenant binding is immutable.
- `POST /uploads/confirm`: takes `{"record_uid","file_key","checksum"?}`. Verifies authorization lifetime (10 minutes), object existence, size, content type, and SHA-256, marks the asset `validated`, publishes to RabbitMQ `media.process`, and returns `202`. Repeating the same confirmation is idempotent and never enqueues a second job; validation failures mark the asset `failed` and return `422 UPLOAD_VALIDATION_FAILED`.
- `GET /uploads/status?record_uid=...&file_key=...`: returns `processing_status` (`authorized|validated|processing|ready|failed`), optional `processing_failure_reason`, and `derived_keys` (`{"thumbnail": "..."}` once ready).

Push bodies are limited to 2 MiB (`413 PAYLOAD_TOO_LARGE`), 500 UIDs per registration, and 500 records per commit. During a Redis outage, registration and commit fall back to PostgreSQL checks and replay handling without caching; Redis marker failures after a PostgreSQL commit never roll back the commit.

### Image Worker and DLQ

`cmd/worker` consumes RabbitMQ `media.process` with manual acknowledgements and prefetch 1. It reads the original from storage, decodes JPEG/PNG with the standard library, generates a deterministic thumbnail (longest side 256 px, same format) at the derived key, writes it, updates `media_assets` to `ready` with `derived_keys.thumbnail`, and audits completion. Reprocessing a redelivered job is idempotent.

Transient failures (storage, PostgreSQL, network) retry through the durable `media.process.retry` queue with per-message TTL delays of 1s, 5s, 30s, and 2m (±20% jitter) and a default budget of 5 attempts. Poison images fail immediately without consuming retries. On poison failure or retry exhaustion the asset is marked `failed`, an envelope with `tenant_id`, `record_uid`, `file_key`, `attempt`, and `reason` is published to `media.process.dlq`, an audit event is emitted, and the original delivery is acknowledged. Automatic DLQ replay is out of scope.

## Tests

```sh
make build             # go build ./...
make test              # unit tests: go test -race ./..., no Docker required
make test-integration  # integration tests: go test -race -tags=integration ./...
make lint              # golangci-lint v2.15.0
```

`go vet ./...` is also run in CI. Integration tests use `testcontainers-go` to start PostgreSQL, Redis, RabbitMQ, and VersityGW, and fail (not skip) when no Docker daemon is reachable. On macOS with colima, point Docker at its socket if testcontainers cannot find the daemon:

```sh
export DOCKER_HOST=unix://$HOME/.colima/default/docker.sock
export TESTCONTAINERS_RYUK_DISABLED=true   # optional if Ryuk cannot connect to the daemon
```

CI (`.github/workflows/ci.yml`) runs lint, build, vet, unit tests, and integration tests on `ubuntu-latest`, where Docker is available. No deployment or publishing workflow exists.

## Observability

Structured JSON logs and audit events stay on stdout. Both processes expose Prometheus text 0.0.4 metrics on separate loopback listeners:

| Process | Default metrics endpoint | Override |
| --- | --- | --- |
| API | `http://127.0.0.1:9090/metrics` | `METRICS_ADDR` |
| Worker | `http://127.0.0.1:9091/metrics` | `METRICS_ADDR` |

The listeners are separate from the API router, so every API endpoint except `GET /healthz` still requires a Bearer token. Leave `METRICS_ADDR` unset locally so API and worker use distinct default ports; set it per process to override. Bind behind private network policy or an authenticated proxy in production.

```sh
curl -s http://127.0.0.1:9090/metrics | grep -E '^(sync_|http_|upload_|health_)'
curl -s http://127.0.0.1:9091/metrics | grep -E '^media_'
```

Implemented signals: `http_requests_total`, `health_checks_total`, `sync_request_duration_seconds`, `sync_commit_requests_total`, `sync_conflict_records_total`, `sync_pg_commit_attempts_total`, `sync_pg_commit_failures_total`, `sync_resync_required_total`, `sync_reconciliation_drift_ratio`, `sync_reconciliation_drift_markers`, `sync_reconciliation_runs_total`, `upload_validation_passed_total`, `upload_validation_failed_total`, `media_jobs_total`, `media_job_duration_seconds`, `media_retries_total`, `media_dlq_placements_total`, `media_queue_depth`, and `media_queue_age_seconds`.

Alert rules live in [observability/alerts.yml](observability/alerts.yml) and starting dashboard PromQL lives in [observability/dashboard-queries.md](observability/dashboard-queries.md). Signal definitions, accepted thresholds, and operator escalation steps are documented in the architecture repository: [operations and observability](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/08-operations-and-observability.md), [SLOs and capacity](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/11-slos-and-capacity.md), [observability dashboards](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/18-observability-dashboards.md), and [runbooks and incident playbooks](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/15-runbooks-and-incident-playbooks.md).

## Common Make Targets

- `make build`: compile all packages
- `make test`: unit tests (`go test -race ./...`, no Docker required)
- `make test-integration`: integration tests with testcontainers-go (Docker daemon required)
- `make lint`: run golangci-lint
- `make fmt`: format `cmd` and `internal`
- `make migrate`: provision/migrate one tenant (`TENANT=demo` default)
- `make migrate-all`: migrate every registered tenant
- `make compose-up` / `make compose-down`: start or stop the local stack
- `make compose-config`: validate `compose.yaml`
- `make run-api` / `make run-worker`: run the API or worker against `.env`

## Limitations and Out of Scope

This is a reference slice, not a complete production product. It is not benchmarked or load-tuned, does not claim exactly-once delivery or conflict-free collaboration across arbitrary data types, and does not implement real mobile apps, a browser UI, or a production identity provider.

Intentionally out of scope for the slice:

- real mobile apps (Flutter/iOS/Android) and browser/back-office UI
- production identity provider, token issuance/refresh, RBAC, device revocation, PII encryption
- conflict merge UI and attachment transfer (immutable record/tenant binding)
- malware scanning, media formats beyond JPEG/PNG, alternate derived sizes, CDN delivery
- scheduled tombstone purge, orphan-upload cleanup, periodic reconciliation scheduler, load generation
- rate limiting beyond batch/file/body limits
- production observability stack (Grafana/Alertmanager), multi-region deployment, autoscaling, backup automation
- load-tuned SLO thresholds and benchmarks

See [trade-offs and alternatives](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/16-trade-offs-and-alternatives.md), [evolution roadmap](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/14-evolution-roadmap.md), and the out-of-scope section of the [executable slice specification](https://github.com/lucaspiffer16/reliable-offline-sync-reference-architecture/blob/master/docs/architecture/20-executable-slice-spec.md).

## License

MIT. See [LICENSE](LICENSE).
