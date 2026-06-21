# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A Go service that extracts **workspaces**, **users**, and **projects** from the Asana API
and writes each entity to its own JSON file. Module path: `github.com/paliiuc/asana-extractor`
(Go 1.26).

## Commands

```bash
go build ./...                              # build all packages
go test ./...                               # run the full test suite
go test ./internal/asana/ -run TestName -v  # run a single test (package + name)
go vet ./...                                # static checks
go run ./cmd/extractor                      # run the extractor once (needs ASANA_TOKEN)
go run ./cmd/orchestrator                   # phase 3: list entities, publish AMQP events
go run ./cmd/worker                         # phase 3: consume events, fetch full fields, write S3

# Compose targets (phase 3)
make compose-up                             # docker compose up --build (all services)
make compose-down                           # docker compose down
make docker-build-orchestrator              # build asana-orchestrator image
make docker-build-worker                    # build asana-worker image

# Scale workers horizontally
docker compose up --scale worker=4          # run 4 worker replicas
```

Note: `internal/asana` tests include a 429-retry case that sleeps ~1s (Asana's `Retry-After`
is whole seconds and retryablehttp's default backoff honors it) — that's expected, not a hang.

## Configuration

Config comes from environment variables, loaded from a `.env` file via `godotenv` (a no-op if
absent — real env vars still apply). See `.env.example` for the full list. `ASANA_TOKEN` is
required; everything else has a default in `internal/config/config.go`. `EXTRACT_INTERVAL`
controls the run cadence: empty/`0` runs once and exits; a duration (e.g. `30s`, `10m`) runs
once immediately and then every interval until `SIGINT`/`SIGTERM`.

## Architecture

Layered packages, wired by `cmd/extractor/main.go`:

- `internal/config` — loads `.env` + env vars into a `Config` struct; fails fast if `ASANA_TOKEN`
  is missing.
- `internal/asana` — HTTP client wrapping `hashicorp/go-retryablehttp`. Adds `Bearer` auth and a
  **generic paginator** (`fetchAll`) that follows `next_page.offset` until null, accumulating each
  `data` element as `json.RawMessage`. Rate limiting (HTTP 429 + `Retry-After`) is handled entirely
  by retryablehttp's default retry policy and backoff — do **not** hand-roll backoff. Typed methods:
  `Workspaces`, `Users(workspaceGID)`, `Projects(workspaceGID)`.
- `internal/storage` — `Writer` that pulls `gid` out of a raw JSON object and writes pretty-printed
  JSON to `<baseDir>/<subdir>/<gid>.json`. Empty-gid entities are skipped with a warning.
- `internal/extract` — orchestrator. `Run(ctx)` creates a per-run folder
  `<OUTPUT_DIR>/<UTC 20060102T150405Z>/`, then writes `workspaces/<gid>.json` and, per workspace,
  `users/<gid>.json` and `projects/<gid>.json`.

Two design choices to preserve when extending:

- The client and writer are **generic over `json.RawMessage`**, so they're field-agnostic — what
  fields come back is driven entirely by the configured `opt_fields` (`ASANA_USER_FIELDS`,
  `ASANA_PROJECT_FIELDS`). Adding a new resource type is mostly a new typed method + a write call.
- **Error policy is log-and-continue**: a failed page or entity is logged and skipped; a run exits
  `0` with partial data. Only config errors exit non-zero (before extraction starts).

## Phase 3: horizontal scaling

Phase 3 splits the single-process extractor into two cooperating binaries that communicate over
AMQP, share a Redis rate-limit gate, and write output to S3-compatible object storage.

### Binaries

- `cmd/orchestrator` — lists workspaces, users, and projects using **minimal opt_fields** (only
  `gid`), then publishes one AMQP event per entity. Honors `EXTRACT_INTERVAL` exactly like
  `cmd/extractor`: empty/`0` runs once and exits; a duration (e.g. `30s`) runs immediately then
  every interval until `SIGINT`/`SIGTERM`. The AMQP connection and channel are opened once at
  startup and reused across all loop iterations. Controlled by `ASANA_TOKEN` + `RABBITMQ_URL`.
- `cmd/worker` — consumes AMQP events, calls `GetUser` / `GetProject` with full opt_fields to
  fetch the complete entity, then writes it to S3 at
  `<S3_PREFIX>/<run_id>/<subdir>/<gid>.json`. Controlled by `RABBITMQ_URL`, `REDIS_URL`,
  `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKET`, etc.

The standalone `cmd/extractor` (phases 1–2) is unchanged and still works independently.

### New packages

- `internal/ratelimit` — Redis-backed shared 429 pause gate. When any worker or orchestrator
  receives an HTTP 429, it sets a Redis key with the `Retry-After` TTL; all instances' next
  `Wait()` call blocks until the key expires.
- `internal/queue` — AMQP topology setup and publish/consume helpers. Direct exchange `asana`,
  queues `asana.users` and `asana.projects`. Dead-letter exchange `asana.dlx` with matching
  DLQs (`asana.users.dlq`, `asana.projects.dlq`). Messages exceeding `WORKER_RETRY_MAX` retries
  (tracked via `x-retry-count` header) are routed to the DLQ; 404 responses go there immediately.
- `internal/objstore` — thin wrapper around `minio-go` for writing objects to S3/MinIO.
- `internal/orchestrator` — core orchestration logic used by `cmd/orchestrator`.
- `internal/worker` — core consumption/processing logic used by `cmd/worker`.

### AMQP topology

```
Exchange: asana (direct, durable)
  → asana.users       queue (durable, x-dead-letter-exchange=asana.dlx)
  → asana.projects    queue (durable, x-dead-letter-exchange=asana.dlx)

Exchange: asana.dlx (direct, durable)
  → asana.users.dlq   queue (durable)
  → asana.projects.dlq queue (durable)
```

Each message carries a `run_id` (shared across the orchestrator run) and the entity `gid`.
Workers ack on success, nack-with-requeue on transient errors (up to `WORKER_RETRY_MAX`), then
nack-no-requeue (→ DLQ) on permanent errors or max retries exceeded.

### Redis shared rate-limit gate

`internal/ratelimit.Limiter` wraps an `http.RoundTripper`. On a 429 response it sets a Redis key
`asana:rate_limit_until` with the expiry from `Retry-After`. Every subsequent request calls
`Wait(ctx)` which blocks until the key is gone. All worker replicas share the same Redis
instance so a single 429 pauses the entire fleet, preventing thundering-herd re-hits.

### S3 object layout

```
<S3_PREFIX>/<run_id>/users/<gid>.json
<S3_PREFIX>/<run_id>/projects/<gid>.json
```

`run_id` is a UTC timestamp (`20060102T150405Z`) set by the orchestrator and stamped on every
published event so all workers in a single run write under the same prefix.

### Running the stack

```bash
# Start all services (infra + app) and build images:
docker compose up --build

# Scale workers horizontally:
docker compose up --build --scale worker=4

# Tear down:
docker compose down
```

The compose file declares `rabbitmq`, `redis`, and `minio` services so the stack is
self-contained. Connection URLs are overridden per-service in `docker-compose.yml`
(`RABBITMQ_URL`, `REDIS_URL`, `S3_ENDPOINT`) so containers reach each other over the
internal `asana` bridge network, not `localhost`. `ASANA_TOKEN`, `S3_ACCESS_KEY`, and
`S3_SECRET_KEY` must be set in `.env` (see `.env.example`). For local compose, `.env.example`
ships with `S3_ACCESS_KEY=minioadmin` / `S3_SECRET_KEY=minioadmin` matching the bundled MinIO
service's `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD` — copy `.env.example` to `.env` and replace
with real credentials before deploying. The compose `environment:` block only overrides
in-network hostnames (`RABBITMQ_URL`, `S3_ENDPOINT`, `REDIS_URL`); S3 credentials come
exclusively from `env_file: .env`.

## Design docs

The spec and implementation plan live in `docs/superpowers/specs/` and `docs/superpowers/plans/`.
Both phase 1 (one-shot extraction) and phase 2 (periodic re-runs via `EXTRACT_INTERVAL` + signal
handling, in `cmd/extractor/runLoop`) are implemented. Phase 3 specs and plans are in the same
directory.
