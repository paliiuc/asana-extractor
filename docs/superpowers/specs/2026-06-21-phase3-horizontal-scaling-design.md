# Phase 3: Horizontal Scaling (Orchestrator + Worker) — Design

**Date:** 2026-06-21
**Status:** Approved

## Purpose

Scale extraction horizontally by splitting it into two roles communicating over RabbitMQ:

- an **orchestrator** that lists all users and projects (minimal fields) and publishes one
  message per entity, and
- one or more **workers** that consume those messages, fetch the full entity via the
  single-entity Asana endpoints, and write the result to an S3 bucket (MinIO).

When Asana rate-limits a worker (HTTP 429), all workers back off together via a shared Redis
pause key. This lets us run many workers without collectively exceeding Asana's limits.

This builds on the existing phases (the standalone `cmd/extractor` stays unchanged) and reuses
the existing `internal/asana` client, configuration, and JSON rendering.

## Scope

**In scope:**
- `cmd/orchestrator` and `cmd/worker` binaries (two separate images).
- New single-entity Asana methods `GetUser` / `GetProject`.
- AMQP topology (direct exchange, two durable queues, dead-letter exchange + DLQs).
- Redis-backed distributed rate-limit gate, wired into the Asana client via a RoundTripper.
- MinIO/S3 object sink using `minio-go`.
- `docker-compose.yml` (adds Redis; reuses already-running RabbitMQ + MinIO) and Dockerfiles
  for the two new binaries.

**Out of scope (YAGNI for this phase):**
- In-process AMQP/Redis/S3 reconnection logic (rely on supervisor/compose restart).
- Incremental/delta extraction, deletion reconciliation.
- Auto-scaling, metrics/observability beyond logging.
- Changing phase 1/2 behavior.

## Asana endpoints used

- Orchestrator (existing, list): `GET /workspaces`, `GET /users?workspace=`, `GET /projects?workspace=`
  with **minimal fields** (no `opt_fields` → `gid`, `resource_type`, `name`).
- Worker (new, single entity): `GET /users/{user_gid}` and `GET /projects/{project_gid}`, each
  returning `{ "data": { ...object } }` (a single object, not an array), with `opt_fields` set
  from `ASANA_USER_FIELDS` / `ASANA_PROJECT_FIELDS`. Bearer auth. A `404` means the entity was
  deleted between listing and fetch.

## Architecture

```
                 ┌────────────────┐   AMQP (direct exchange "asana")   ┌──────────────┐
  Asana API ◄────┤  orchestrator  ├──► asana.users   (rk: user)    ───►│   worker(s)  ├───► MinIO/S3
  (list, minimal)│                ├──► asana.projects (rk: project) ───►│              │   <prefix>/<run_id>/
                 └────────────────┘                                     └──────┬───────┘   {users,projects}/<gid>.json
                                                                               │ GetUser/GetProject (full opt_fields)
                                                                               ▼
                                                                  Redis pause gate (shared 429 backoff)
```

The orchestrator generates one `run_id` (UTC `20060102T150405Z`) per run and stamps every
message with it, so all entities of a run land under the same S3 prefix.

## Components

### `internal/asana` (extend)

- Add single-entity fetch:
  ```go
  func (c *Client) GetUser(ctx context.Context, gid string) (json.RawMessage, error)
  func (c *Client) GetProject(ctx context.Context, gid string) (json.RawMessage, error)
  ```
  Both call a new `fetchOne(ctx, path, query)` that decodes `{ "data": json.RawMessage }`
  and returns the `data` object. `GetUser` uses path `/users/<gid>` + `opt_fields=UserFields`;
  `GetProject` uses `/projects/<gid>` + `opt_fields=ProjectFields`.
- **Omit empty `opt_fields`:** change `Users`/`Projects`/`fetchOne` to set the `opt_fields` query
  param only when the configured field string is non-empty. This lets the orchestrator request
  **minimal fields** by constructing its client with empty `UserFields`/`ProjectFields` (the API
  then returns default `gid`/`resource_type`/`name`) instead of sending `opt_fields=`.
- Add an optional limiter seam:
  ```go
  type Limiter interface {
      Wait(ctx context.Context) error   // block until requests are allowed
      Observe(resp *http.Response)      // record rate-limit signals (e.g. 429 + Retry-After)
  }
  ```
  `asana.Config` gains an optional `Limiter Limiter` field. When non-nil, `New` wraps the
  retryablehttp client's underlying transport in a `gateRoundTripper{next, limiter}` whose
  `RoundTrip` calls `limiter.Wait(req.Context())` before delegating and `limiter.Observe(resp)`
  after. Because retryablehttp invokes the transport on every attempt, the gate sees every
  request and every 429. When `Limiter` is nil, the transport is unchanged (phase 1/2 standalone
  extractor is unaffected).

### `internal/ratelimit`

Redis-backed gate implementing `asana.Limiter`, using `github.com/redis/go-redis/v9`.

```go
type Gate struct { /* redis client, key, clock */ }
func New(rdb *redis.Client) *Gate
func (g *Gate) Wait(ctx context.Context) error   // GET key; if set, sleep until its PTTL elapses (re-check), honoring ctx
func (g *Gate) Observe(resp *http.Response)        // if resp.StatusCode==429, SET key with TTL = parsed Retry-After (fallback default)
```

- Key: `asana:ratelimit:paused-until`.
- `Observe` parses the `Retry-After` header (seconds); if absent/unparseable, uses a default
  (e.g. 1s). Uses `SET key <ts> PX <ttl>` (no NX — last 429 wins / extends).
- `Wait` loops: read PTTL; if > 0, sleep `min(pttl, cap)` respecting `ctx.Done()`, then re-check;
  returns when the key is gone or `ctx` is cancelled.

### `internal/queue`

AMQP plumbing over `github.com/rabbitmq/amqp091-go`.

- `type Event struct { Type string; GID string; RunID string }` with JSON tags
  (`type`,`gid`,`run_id`). `Type` ∈ {`user`,`project`}.
- `Setup(ch)` declares the topology idempotently: direct exchange `asana`; dead-letter exchange
  `asana.dlx` (direct); durable queues `asana.users`, `asana.projects` (args
  `x-dead-letter-exchange=asana.dlx`), bound to `asana` by routing keys `user`/`project`; DLQs
  `asana.users.dlq`, `asana.projects.dlq` bound to `asana.dlx` by the same keys.
- `Publisher.Publish(ctx, e Event)`: marshal, publish to `asana` with routing key `e.Type`,
  `DeliveryMode=Persistent`.
- `Consumer.Consume(ctx, handler func(ctx, Event) error)`: manual ack, `Qos(prefetch)`. For each
  delivery: decode; call handler; on success `Ack`. On error, read `x-retry-count` header:
  if `< retryMax`, republish to the same queue with `x-retry-count+1` after a small fixed delay,
  then `Ack` the original; if `>= retryMax` (or the handler signals non-retryable), publish to the
  matching DLQ and `Ack`. A handler may return a sentinel (`queue.ErrNonRetryable`, wrapping the
  cause) to force immediate DLQ (used for 404).

### `internal/objstore`

MinIO/S3 sink over `github.com/minio/minio-go/v7`.

```go
type Sink struct { /* client, bucket, prefix */ }
func New(cfg Config) (*Sink, error)          // builds minio.Client; verifies/creates bucket
func (s *Sink) Put(ctx, key string, data []byte) error
func Key(prefix, runID, subdir, gid string) string   // path.Join(prefix, runID, subdir, gid+".json")
```

`Put` uploads with content-type `application/json`. `Key` is the single source of truth for
layout, mirroring the filesystem layout from phase 1.

### `internal/storage` (refactor)

Extract the shared rendering step so both the filesystem `Writer` and the S3 sink path use it:

```go
func Render(raw json.RawMessage) (gid string, data []byte, err error)
```

`Render` extracts `gid` and returns pretty-printed (2-space) JSON. `Writer.Write` is reimplemented
in terms of `Render` (empty-gid → skip with warning, unchanged behavior). No change to the FS
`Writer` public signature.

### `internal/orchestrator`

```go
type Source interface {
    Workspaces(ctx) ([]json.RawMessage, error)
    Users(ctx, workspaceGID string) ([]json.RawMessage, error)
    Projects(ctx, workspaceGID string) ([]json.RawMessage, error)
}
type Publisher interface { Publish(ctx context.Context, e queue.Event) error }
type Orchestrator struct { /* src, pub, now */ }
func New(src Source, pub Publisher) *Orchestrator
func (o *Orchestrator) Run(ctx) error
```

`Run` generates `run_id`, discovers workspaces, then for each workspace lists users and projects
(minimal fields) and publishes a `queue.Event{Type, GID, RunID}` per entity. Per-entity publish
errors are logged and skipped (log-and-continue). The orchestrator reuses `*asana.Client` as
`Source`, constructed with **empty** `UserFields`/`ProjectFields` so the list calls return minimal
default fields (per the "omit empty `opt_fields`" change above). The orchestrator's client uses
**no limiter** (single instance, low call volume — only the list endpoints); the Redis gate is a
worker concern, where request volume is high and many instances run concurrently.

### `internal/worker`

```go
type Fetcher interface {
    GetUser(ctx, gid string) (json.RawMessage, error)
    GetProject(ctx, gid string) (json.RawMessage, error)
}
type ObjectSink interface { Put(ctx, key string, data []byte) error }
type Worker struct { /* fetcher, sink, prefix */ }
func New(f Fetcher, sink ObjectSink, prefix string) *Worker
func (w *Worker) Handle(ctx context.Context, e queue.Event) error
```

`Handle`: dispatch on `e.Type` → `GetUser`/`GetProject`; on Asana 404 return
`queue.ErrNonRetryable`; `storage.Render` (skip empty-gid with warning, return nil = ack);
`sink.Put(ctx, objstore.Key(prefix, e.RunID, subdir, gid), data)`. `subdir` is `users`/`projects`.

### `cmd/orchestrator`, `cmd/worker`

Thin mains: `config.Load`, role-specific validation, dial AMQP (+ Redis + MinIO for worker),
`queue.Setup`, wire components, run under `signal.NotifyContext(SIGINT,SIGTERM)`. Orchestrator
runs once and exits; worker consumes until the signal cancels the context, then drains and exits.

### `internal/config` (extend)

Add fields and parsing for the vars below; provide `(*Config) ValidateOrchestrator() error` and
`ValidateWorker() error` for role-specific required-field checks. `Load` keeps requiring
`ASANA_TOKEN`.

| Var | Default | Used by |
|---|---|---|
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | both |
| `S3_ENDPOINT` | `localhost:9000` | worker |
| `S3_ACCESS_KEY` | — (required: worker) | worker |
| `S3_SECRET_KEY` | — (required: worker) | worker |
| `S3_BUCKET` | `asana-extractor` | worker |
| `S3_USE_SSL` | `false` | worker |
| `S3_PREFIX` | `` (empty) | worker |
| `REDIS_URL` | `redis://localhost:6379/0` | worker |
| `WORKER_PREFETCH` | `16` | worker |
| `WORKER_RETRY_MAX` | `5` | worker |

`ASANA_USER_FIELDS` / `ASANA_PROJECT_FIELDS` (existing) drive the worker's full-fetch `opt_fields`.

## Data flow

1. Orchestrator: `run_id = now().UTC()`; `Workspaces()`; per workspace `Users()`,`Projects()`
   (minimal) → `Publish(Event{type,gid,run_id})` to `asana` exchange (rk=type).
2. RabbitMQ routes to `asana.users` / `asana.projects`.
3. Worker consumes (prefetch N). Per message: `Wait` on Redis gate → `GetUser`/`GetProject`
   (full fields) → `Render` → `Put` to `s3://<bucket>/<prefix>/<run_id>/<subdir>/<gid>.json`
   → `Ack`. On 429 anywhere, the gate sets `paused-until`; all workers' next `Wait` blocks.
4. On handler error: retry-count header < max → republish (count+1) + ack; else / non-retryable
   → DLQ + ack.

## Error handling

- **Startup**: missing required config or unreachable AMQP/Redis/S3 (for the role) → log fatal,
  exit non-zero.
- **Mid-run AMQP/connection loss**: log and exit non-zero; the supervisor/compose restarts the
  process. No in-process reconnect this phase.
- **Per-entity (orchestrator publish)**: logged and skipped; run continues.
- **Per-message (worker)**: retry/DLQ policy above; 404 → immediate DLQ.

## Testing

- `ratelimit.Gate` (miniredis): `Observe(429, Retry-After: 2)` sets the key with ~2s TTL; `Wait`
  blocks until it clears; no key → returns immediately; `Wait` honors ctx cancellation.
- `asana` gate seam (`httptest`): server returns `429 + Retry-After` then `200`; assert the
  limiter's `Observe` saw the 429 and `Wait` was invoked before each attempt; `GetUser`/`GetProject`
  decode `{data:{}}` and set `opt_fields`.
- `orchestrator` (fake Publisher + fake Source): one event per user/project, correct
  `type`/`gid`, all sharing one `run_id`.
- `worker.Handle` (fake Fetcher + fake ObjectSink + fake limiter): correct dispatch, S3 key
  format via `objstore.Key`, empty-gid skip, 404 → `ErrNonRetryable`.
- `objstore.Key`: unit-tested layout (`path.Join` of prefix/run_id/subdir/`<gid>.json`).
- `queue.Event`: JSON encode/decode round-trip.
- Live AMQP + MinIO + Redis wiring verified via `docker-compose` (manual/integration), not in the
  unit suite.

## Dependencies (new)

- `github.com/rabbitmq/amqp091-go`
- `github.com/minio/minio-go/v7`
- `github.com/redis/go-redis/v9`
- `github.com/alicebob/miniredis/v2` (test-only)

## Deliverables

- New packages and binaries listed above.
- `docker-compose.yml`: `redis`, plus the existing `rabbitmq` and `minio` services, plus
  `orchestrator` and `worker` (worker scalable via `--scale worker=N`), all sharing a network.
- `Dockerfile.orchestrator`, `Dockerfile.worker` (multi-stage, static, non-root, like the
  existing Dockerfile).
- `.env.example` additions for all new vars; updated `CLAUDE.md`.
