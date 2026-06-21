# asana-extractor

A small Go CLI that exports Asana workspaces, users, and projects to JSON files.
It supports one-shot extraction or periodic runs, reads configuration from
environment variables or `.env`, and writes each run into a timestamped output
directory.

## Project Layout

- `cmd/extractor/` - CLI entry point and run loop.
- `internal/asana/` - Asana API client with pagination and retry support.
- `internal/config/` - environment and `.env` configuration loading.
- `internal/extract/` - extraction orchestration.
- `internal/storage/` - JSON file output writer.
- `docs/superpowers/` - design notes and implementation plans.

## Requirements

- Go 1.26.4 or newer
- An Asana personal access token with access to the target workspaces
- Docker, optional, for containerized runs

## Configuration

`ASANA_TOKEN` is required. Other settings are optional.

```env
ASANA_TOKEN=your-token
OUTPUT_DIR=output
ASANA_PAGE_LIMIT=100
ASANA_RETRY_MAX=5
ASANA_RETRY_WAIT_MIN=1s
ASANA_RETRY_WAIT_MAX=30s
EXTRACT_INTERVAL=0
```

Useful optional variables:

- `ASANA_BASE_URL` defaults to `https://app.asana.com/api/1.0`.
- `ASANA_USER_FIELDS` controls user fields requested from Asana.
- `ASANA_PROJECT_FIELDS` controls project fields requested from Asana.
- `EXTRACT_INTERVAL` sets periodic extraction, for example `15m`; `0` runs once.

Do not commit `.env`, tokens, or extracted private data.

## Development Commands

```sh
make build        # build bin/extractor
make run          # run locally with .env/env configuration
make test         # run go test ./...
make vet          # run go vet ./...
make fmt          # format Go files
make check        # run fmt, vet, and tests
make clean        # remove bin/
```

Run the extractor directly:

```sh
ASANA_TOKEN=your-token go run ./cmd/extractor
```

## Output

Each extraction creates a UTC timestamped directory under `OUTPUT_DIR`:

```text
output/20260621T132322Z/
  workspaces/<gid>.json
  users/<gid>.json
  projects/<gid>.json
```

Files are pretty-printed JSON responses keyed by each entity `gid`.

## Docker

Build and run the container:

```sh
make docker-build
make docker-run
```

`make docker-run` reads `.env` and mounts local `./output` to `/output` inside
the container.

## Kubernetes

A Kustomize base is available in `k8s/`. Before applying it, replace
`k8s/secret.example.yaml` with a real secret value or generate a secret through
your deployment pipeline.

```sh
kubectl apply -k k8s/
```

The base creates the `asana-extractor` namespace, config map, secret, persistent
volume claim, and deployment. It runs the extractor periodically with
`EXTRACT_INTERVAL=15m` and writes output to `/output`.

## Testing

Tests use Go's built-in `testing` package and live beside the code they cover as
`*_test.go`. Prefer local HTTP test servers or fakes; tests should not require a
real Asana token.
