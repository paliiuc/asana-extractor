# Asana Extractor — Design

**Date:** 2026-06-21
**Status:** Approved

## Purpose

A Go service that extracts **users** and **projects** (and the **workspaces** that
contain them) from the Asana API and saves each entity as its own JSON file on disk.
The client respects Asana rate limits (HTTP 429 + `Retry-After`) and retries transient
failures using `github.com/hashicorp/go-retryablehttp`. Configuration is supplied via a
`.env` file. Phase 2 adds periodic re-runs on a configurable interval.

## Scope

**Phase 1 (this spec):**
- Discover all workspaces the token can access.
- For each workspace, extract users and projects.
- Write each entity to its own JSON file under a per-run timestamped folder.
- Retry + rate-limit handling, `.env` configuration, pagination.
- One-shot run (run once, then exit).

**Phase 2 (designed here, built later):**
- Periodic execution on a configurable interval (`EXTRACT_INTERVAL`), each run producing
  its own timestamped output folder, until interrupted.

Out of scope: tasks/comments/attachments, incremental/delta extraction, OAuth flow
(personal access token only), uploading output anywhere.

## Asana API reference

- Base URL: `https://app.asana.com/api/1.0`
- Auth: `Authorization: Bearer <personal access token>`
- Endpoints:
  - `GET /workspaces` — list workspaces accessible to the token.
  - `GET /users?workspace=<gid>` — users in a workspace.
  - `GET /projects?workspace=<gid>` — projects in a workspace.
- `opt_fields` (comma-separated) selects which fields each object returns; without it,
  Asana returns only `gid`, `resource_type`, `name`.
- **Pagination:** request `limit` (1–100, default 20) and `offset`; response includes a
  `next_page` object `{ offset, path, uri }`. When `next_page` is `null`, there are no
  more pages. (https://developers.asana.com/docs/pagination)
- **Rate limits:** HTTP `429` responses include a `Retry-After` header indicating how long
  to wait before retrying.

## Architecture

Layered packages (approach A):

```
cmd/extractor/main.go   → load config, wire deps, run once (phase 2: ticker loop)
internal/config         → godotenv + env parsing into a Config struct
internal/asana          → HTTP client: retryablehttp + Bearer auth + generic paginator
                          methods: Workspaces(), Users(wsGID), Projects(wsGID)
internal/extract        → orchestrator: discover workspaces → iterate users/projects → write
internal/storage        → JSON file writer (run-timestamp folder, per-gid files)
```

The paginator and file writer are **generic over raw JSON objects**: each element of a
response's `data` array is held as `json.RawMessage`, and the `gid` is pulled out to name
the file. This keeps the client field-agnostic (works with any configured `opt_fields`)
and makes adding a third resource later straightforward, without a registry abstraction.

## Components

### `internal/config`

Loads `.env` via `github.com/joho/godotenv` (a no-op if the file is absent, so real
environment variables still apply), and parses into a `Config` struct.

| Env var | Default | Notes |
|---|---|---|
| `ASANA_TOKEN` | — | **required**; Bearer PAT. Fail fast if empty. |
| `ASANA_BASE_URL` | `https://app.asana.com/api/1.0` | overridable for tests |
| `ASANA_USER_FIELDS` | `name,email,photo,workspaces` | `opt_fields` for `/users` |
| `ASANA_PROJECT_FIELDS` | `name,archived,color,notes,owner,created_at,modified_at,team,workspace` | `opt_fields` for `/projects` |
| `ASANA_PAGE_LIMIT` | `100` | clamp to 1–100 |
| `ASANA_RETRY_MAX` | `5` | retryablehttp `RetryMax` |
| `ASANA_RETRY_WAIT_MIN` | `1s` | backoff lower bound (Go duration) |
| `ASANA_RETRY_WAIT_MAX` | `30s` | backoff upper bound (Go duration) |
| `OUTPUT_DIR` | `output` | base output directory |
| `EXTRACT_INTERVAL` | empty | **phase 2**; empty = run once and exit |

Config loading returns an error (not a panic) when `ASANA_TOKEN` is missing or a duration
fails to parse.

### `internal/asana`

- Wraps `retryablehttp.NewClient()`, setting `RetryMax`, `RetryWaitMin`, `RetryWaitMax`
  from config.
- Keeps retryablehttp's **default retry policy** (retries `429`, `5xx`, and connection
  errors) and **default backoff** (honors the `Retry-After` header on `429`/`503`). The
  rate-limit requirement is therefore satisfied by configuration, not custom backoff code.
- Adds a logging hook (`Logger` / request-retry visibility) so retries and rate-limit
  waits are observable.
- Every request carries `Authorization: Bearer <token>`.
- **Generic paginator:** `fetchAll(ctx, path string, query url.Values) ([]json.RawMessage, error)`.
  Sets `limit` and any caller-supplied query (including `opt_fields`); decodes responses as
  `{ "data": []json.RawMessage, "next_page": { "offset": string } | null }`; follows
  `next_page.offset` until null, accumulating raw `data` elements. Honors `ctx` cancellation.
- Typed methods built on `fetchAll`:
  - `Workspaces(ctx) ([]json.RawMessage, error)`
  - `Users(ctx, workspaceGID string) ([]json.RawMessage, error)` — sets `workspace` + `opt_fields`
  - `Projects(ctx, workspaceGID string) ([]json.RawMessage, error)` — sets `workspace` + `opt_fields`

### `internal/extract`

`Run(ctx) error`:
1. Create one run folder: `OUTPUT_DIR/<timestamp>/`, where timestamp is UTC formatted
   `20060102T150405Z`.
2. `Workspaces(ctx)` → write each to `workspaces/<gid>.json`.
3. For each workspace:
   - `Users(ctx, ws)` → write each to `users/<gid>.json`.
   - `Projects(ctx, ws)` → write each to `projects/<gid>.json`.

Layout is **flat per entity type** under the run folder. A user appearing in multiple
workspaces de-dupes naturally (same `gid` file overwritten — idempotent). Projects belong
to a single workspace, so no collisions.

### `internal/storage`

`Writer{ baseDir string }` with
`Write(subdir, gid string, raw json.RawMessage) error`:
- `MkdirAll(baseDir/subdir)`.
- Write pretty-printed JSON (`json.Indent`) to `<gid>.json`.

A helper extracts the `gid` from a raw object (decode into `struct{ Gid string `json:"gid"` }`).
Elements with an empty `gid` are skipped with a logged warning.

## Data flow

```
main → config.Load(.env + env)
     → asana.New(config)                  (retryablehttp client, Bearer auth)
     → extract.New(asana, storage)
     → extract.Run(ctx):
          Workspaces() ─┬─► storage.Write("workspaces", gid, raw)
                        │
          per workspace ├─ Users(ws)    ─► storage.Write("users", gid, raw)
                        └─ Projects(ws) ─► storage.Write("projects", gid, raw)
```

## Error handling

**Log and continue.** A failed page fetch or a single un-writable entity is logged and
skipped; the run extracts everything else and exits `0`. Retries and rate-limit waits are
absorbed in the `asana` client layer, so any error surfacing to the orchestrator is
genuinely unrecoverable for that item. Configuration errors (missing token, bad duration)
are the exception: they fail before any extraction begins and exit non-zero.

## Phase 2 — periodic runs

`main` inspects `EXTRACT_INTERVAL`:
- empty → call `Run(ctx)` once and exit.
- set (e.g. `10s`, `20s`) → `time.NewTicker(interval)` loop calling `Run(ctx)` each tick,
  each producing its own timestamped folder, until `SIGINT`/`SIGTERM` cancels the context.

Because the orchestrator is a reusable `Run(ctx)`, phase 2 is only the loop wrapper — no
refactor of phase-1 code.

## Testing

- **Paginator:** `httptest` server returns two pages with a `next_page` then null; assert
  all elements are collected and iteration stops.
- **Rate limit:** server returns `429` + `Retry-After: 1` once, then `200`; assert the
  request ultimately succeeds and was retried.
- **Storage:** write a raw object; assert the file path equals `<gid>.json` and content
  round-trips; assert empty-gid elements are skipped.
- **Config:** defaults are applied when env vars are unset; a missing `ASANA_TOKEN`
  returns an error; bad durations return an error.

## Dependencies

- `github.com/hashicorp/go-retryablehttp` — retry + rate-limit-aware HTTP client.
- `github.com/joho/godotenv` — `.env` loading.
- Standard library otherwise (`net/http`, `encoding/json`, `net/url`, `time`, `os`,
  `context`, `log`).
