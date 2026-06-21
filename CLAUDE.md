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

## Design docs

The spec and implementation plan live in `docs/superpowers/specs/` and `docs/superpowers/plans/`.
Both phase 1 (one-shot extraction) and phase 2 (periodic re-runs via `EXTRACT_INTERVAL` + signal
handling, in `cmd/extractor/runLoop`) are implemented.
