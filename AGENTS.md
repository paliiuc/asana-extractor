# Repository Guidelines

## Project Structure & Module Organization

This repository is a Go CLI for extracting Asana data.

- `cmd/extractor/` contains the executable entry point and CLI loop tests.
- `internal/asana/` holds the Asana API client and pagination/retry behavior.
- `internal/config/` loads `.env` and environment variables.
- `internal/extract/` coordinates extraction workflows.
- `internal/storage/` writes extracted data under `output/`.
- `docs/superpowers/` contains design specs and implementation plans.
- `vendor/` contains vendored dependencies; avoid editing it by hand.

Tests live next to the package they cover as `*_test.go` files.

## Build, Test, and Development Commands

- `make build` builds `bin/extractor` from `./cmd/extractor`.
- `make run` runs the extractor locally with `go run ./cmd/extractor`; it reads `.env` and environment variables.
- `make test` runs the full test suite with `go test ./...`.
- `make vet` runs `go vet ./...`.
- `make fmt` formats Go files with `go fmt ./...`.
- `make check` runs formatting, vetting, and tests.
- `make docker-build` builds the `asana-extractor:latest` Docker image.
- `make docker-run` runs the image using `.env` and mounts `./output` to `/output`.

## Coding Style & Naming Conventions

Use standard Go formatting and idioms. Run `make fmt` before committing. Package names should remain short and lowercase, matching their directory purpose, such as `config`, `extract`, and `storage`. Prefer table-driven tests for multiple cases. Keep exported names and comments only where code is used across packages or the behavior is not obvious.

## Testing Guidelines

Use Go’s built-in `testing` package. Add tests beside the implementation file, named `*_test.go`, with test functions like `TestLoadRequiresToken` or `TestRunLoopStopsOnCancel`. Run `make test` for normal verification and `make check` before opening a pull request. Avoid tests that require real Asana credentials; use local HTTP test servers or fakes.

## Configuration & Security

Do not commit `.env` files, tokens, or extracted private data. `ASANA_TOKEN` is required for real runs. Useful optional variables include `ASANA_BASE_URL`, `ASANA_PAGE_LIMIT`, `ASANA_RETRY_MAX`, `OUTPUT_DIR`, and `EXTRACT_INTERVAL`. Keep generated extraction output in `output/` out of commits unless a fixture is intentionally needed.

## Commit & Pull Request Guidelines

Recent history uses short imperative subjects and Conventional Commit-style prefixes, for example `feat: add periodic extraction loop`. Keep commits focused. Pull requests should include a concise summary, test results such as `make check`, any configuration changes, and linked issues or design docs when relevant.
