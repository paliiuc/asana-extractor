# asana-extractor

A Go service that extracts **workspaces**, **users**, and **projects** from the Asana API
and writes each entity to its own JSON file. It runs in two modes:

- **Simple mode** — a single process that extracts everything to the local filesystem.
- **Orchestrator mode** — horizontally scalable: an orchestrator fans out one event per
  entity over RabbitMQ, and any number of workers fetch the full entity and write it to
  S3-compatible object storage, sharing a Redis rate-limit gate.

Module path: `github.com/paliiuc/asana-extractor` (Go 1.26).

## Configuration

Config comes from environment variables, loaded from a `.env` file via `godotenv` (a no-op if
absent — real env vars still apply). Copy `.env.example` to `.env` and fill it in:

```bash
cp .env.example .env
# edit .env: set ASANA_TOKEN (required) and, for orchestrator mode, S3 credentials
```

`ASANA_TOKEN` is required; everything else has a default (see `.env.example` and
`internal/config/config.go`). Key knobs:

| Variable | Default | Meaning |
|---|---|---|
| `ASANA_TOKEN` | — (required) | Asana personal access token |
| `ASANA_USER_FIELDS` | `name,email,photo,workspaces` | `opt_fields` for full user fetch |
| `ASANA_PROJECT_FIELDS` | `name,archived,color,notes,owner,created_at,modified_at,team,workspace` | `opt_fields` for full project fetch |
| `EXTRACT_INTERVAL` | `` (run once) | Run cadence — applies to **both** the extractor and the orchestrator |
| `OUTPUT_DIR` | `output` | Simple-mode output directory |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | Orchestrator + worker |
| `REDIS_URL` | `redis://localhost:6379/0` | Worker rate-limit gate |
| `S3_ENDPOINT` | `localhost:9000` | Worker object store |
| `S3_ACCESS_KEY` / `S3_SECRET_KEY` | — (required for worker) | Object-store credentials |
| `S3_BUCKET` | `asana-extractor` | Destination bucket |
| `S3_PREFIX` | `` | Key prefix for written objects |
| `WORKER_PREFETCH` | `16` | AMQP prefetch per worker |
| `WORKER_RETRY_MAX` | `5` | Max requeue attempts before dead-lettering |

`EXTRACT_INTERVAL` controls the run cadence: empty/`0` runs once and exits; a duration
(e.g. `30s`, `10m`) runs once immediately and then every interval until `SIGINT`/`SIGTERM`.

## Simple mode

A single process extracts all workspaces, then per workspace its users and projects, writing
each entity to `<OUTPUT_DIR>/<UTC run timestamp>/<subdir>/<gid>.json`:

```
output/20260621T141127Z/
├── workspaces/<gid>.json
├── users/<gid>.json
└── projects/<gid>.json
```

Run it:

```bash
go run ./cmd/extractor          # one run (or periodic if EXTRACT_INTERVAL is set)
# or
make build && ./bin/extractor
```

Docker:

```bash
make docker-build
docker run --rm --env-file .env -v "$PWD/output:/output" asana-extractor:latest
```

## Orchestrator mode (horizontal scaling)

Splits extraction into two cooperating binaries that communicate over AMQP, share a Redis
rate-limit gate, and write output to S3-compatible object storage:

- **`cmd/orchestrator`** — lists workspaces, users, and projects using **minimal** fields
  (only `gid`), then publishes one AMQP event per entity. Honors `EXTRACT_INTERVAL` exactly
  like the extractor: empty/`0` runs once and exits; a duration runs immediately then every
  interval until a signal. The AMQP connection is opened once and reused across runs.
- **`cmd/worker`** — consumes events, calls `GetUser` / `GetProject` with full `opt_fields`
  to fetch the complete entity, then writes it to S3 at
  `<S3_PREFIX>/<run_id>/<subdir>/<gid>.json`. Scale workers horizontally to increase throughput.

```
                 ┌──────────────┐  AMQP (exchange "asana")   ┌───────────┐
  Asana API ◄────┤ orchestrator ├──► asana.users    (rk user)──►│ worker(s) ├──► S3 / MinIO
  (list, minimal)│              ├──► asana.projects (rk project)─►│           │  <prefix>/<run_id>/
                 └──────────────┘                                └─────┬─────┘  {users,projects}/<gid>.json
                                                                       │ GetUser/GetProject (full fields)
                                                                       ▼
                                                            Redis pause gate (shared 429 backoff)
```

- All entities of one orchestrator run share a single `run_id` (UTC `20060102T150405Z`), so
  they land under the same S3 prefix.
- A `404` (entity deleted between listing and fetch) is dead-lettered immediately. Transient
  errors are requeued up to `WORKER_RETRY_MAX` times, then dead-lettered
  (`asana.users.dlq` / `asana.projects.dlq`).
- On an Asana `429`, the worker sets a shared Redis key with the `Retry-After` TTL; every
  worker's next request blocks until it clears, so a single 429 pauses the whole fleet and
  prevents a thundering-herd re-hit.

### Running the stack

The bundled `docker-compose.yml` declares `rabbitmq`, `redis`, and `minio` plus the two app
services, so the stack is self-contained:

```bash
docker compose up --build                  # start everything
docker compose up --build --scale worker=4 # run 4 worker replicas
docker compose down                        # tear down
```

`ASANA_TOKEN`, `S3_ACCESS_KEY`, and `S3_SECRET_KEY` come from `.env`. For local compose,
`.env.example` ships defaults (`minioadmin`/`minioadmin`) matching the bundled MinIO service —
copy it to `.env` and replace with real credentials before deploying. The compose
`environment:` block only overrides in-network hostnames (`RABBITMQ_URL`, `S3_ENDPOINT`,
`REDIS_URL`) so containers reach each other on the internal network rather than `localhost`.

Run the binaries directly (against your own RabbitMQ/Redis/MinIO) instead of compose:

```bash
go run ./cmd/orchestrator   # publish events (once, or periodically via EXTRACT_INTERVAL)
go run ./cmd/worker         # consume events and write to S3 (until SIGINT/SIGTERM)
```

## Development

```bash
go build ./...        # build all packages
go test ./...         # full test suite
go vet ./...          # static checks
make check            # fmt + vet + test
```

See `CLAUDE.md` for the package-level architecture.
