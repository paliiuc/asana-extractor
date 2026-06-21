# Asana Extractor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Go service that extracts Asana workspaces, users, and projects and writes each entity as its own JSON file under a per-run timestamped folder, with retry + rate-limit handling and `.env` configuration.

**Architecture:** Layered packages — `config` (env loading), `asana` (retryablehttp client + generic paginator), `storage` (per-gid JSON writer), `extract` (orchestrator), wired by `cmd/extractor`. The paginator and writer are generic over `json.RawMessage`, so the client is field-agnostic and works with any configured `opt_fields`.

**Tech Stack:** Go 1.26, `github.com/hashicorp/go-retryablehttp`, `github.com/joho/godotenv`, standard library otherwise.

## Global Constraints

- Module path: `github.com/paliiuc/asana-extractor`.
- Go version floor: `go 1.26`.
- Asana base URL default: `https://app.asana.com/api/1.0`; auth header `Authorization: Bearer <token>`.
- Pagination: `limit` 1–100; follow response `next_page.offset` until `next_page` is null.
- Rate limits handled by retryablehttp's default retry policy (`429`/`5xx`) + default backoff (honors `Retry-After`). Do not hand-roll backoff.
- Error policy: **log and continue** — a failed page/entity is logged and skipped; the run exits `0`. Only config errors fail non-zero before extraction starts.
- Phase 2 (periodic `EXTRACT_INTERVAL` loop) is OUT OF SCOPE for this plan: `EXTRACT_INTERVAL` is parsed by `config` but unused by `main`, which runs once.
- Spec: `docs/superpowers/specs/2026-06-21-asana-extractor-design.md`.

---

### Task 1: Project scaffolding

**Files:**
- Create: `go.mod` (via `go mod init`)
- Create: `.gitignore`
- Create: `.env.example`
- Create: `cmd/extractor/main.go` (placeholder)

**Interfaces:**
- Consumes: nothing.
- Produces: a compiling module with dependencies `go-retryablehttp` and `godotenv` in `go.mod`; a `cmd/extractor` package with `func main()`.

- [ ] **Step 1: Initialize the module and add dependencies**

```bash
cd /Users/hardtyz/GolandProjects/asana-extractor
go mod init github.com/paliiuc/asana-extractor
go get github.com/hashicorp/go-retryablehttp@latest
go get github.com/joho/godotenv@latest
```

- [ ] **Step 2: Create `.gitignore`**

```
.env
/output/
.idea/
```

- [ ] **Step 3: Create `.env.example`**

```
ASANA_TOKEN=
# Optional overrides (defaults shown):
# ASANA_BASE_URL=https://app.asana.com/api/1.0
# ASANA_USER_FIELDS=name,email,photo,workspaces
# ASANA_PROJECT_FIELDS=name,archived,color,notes,owner,created_at,modified_at,team,workspace
# ASANA_PAGE_LIMIT=100
# ASANA_RETRY_MAX=5
# ASANA_RETRY_WAIT_MIN=1s
# ASANA_RETRY_WAIT_MAX=30s
# OUTPUT_DIR=output
# EXTRACT_INTERVAL=        # phase 2; empty = run once
```

- [ ] **Step 4: Create placeholder `cmd/extractor/main.go`**

```go
package main

func main() {}
```

- [ ] **Step 5: Verify it builds**

Run: `go build ./...`
Expected: no output, exit 0.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum .gitignore .env.example cmd/extractor/main.go
git commit -m "chore: scaffold go module and dependencies"
```

---

### Task 2: Config package

**Files:**
- Create: `internal/config/config.go`
- Test: `internal/config/config_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  ```go
  type Config struct {
      Token           string
      BaseURL         string
      UserFields      string
      ProjectFields   string
      PageLimit       int
      RetryMax        int
      RetryWaitMin    time.Duration
      RetryWaitMax    time.Duration
      OutputDir       string
      ExtractInterval time.Duration // 0 = run once
  }
  func Load() (*Config, error)
  ```

- [ ] **Step 1: Write the failing tests**

Create `internal/config/config_test.go`:

```go
package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Token != "tok" {
		t.Errorf("Token = %q, want tok", cfg.Token)
	}
	if cfg.BaseURL != "https://app.asana.com/api/1.0" {
		t.Errorf("BaseURL = %q", cfg.BaseURL)
	}
	if cfg.PageLimit != 100 {
		t.Errorf("PageLimit = %d, want 100", cfg.PageLimit)
	}
	if cfg.RetryMax != 5 {
		t.Errorf("RetryMax = %d, want 5", cfg.RetryMax)
	}
	if cfg.RetryWaitMin != time.Second {
		t.Errorf("RetryWaitMin = %v, want 1s", cfg.RetryWaitMin)
	}
	if cfg.RetryWaitMax != 30*time.Second {
		t.Errorf("RetryWaitMax = %v, want 30s", cfg.RetryWaitMax)
	}
	if cfg.OutputDir != "output" {
		t.Errorf("OutputDir = %q, want output", cfg.OutputDir)
	}
	if cfg.ExtractInterval != 0 {
		t.Errorf("ExtractInterval = %v, want 0", cfg.ExtractInterval)
	}
}

func TestLoadMissingTokenErrors(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for missing ASANA_TOKEN")
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	t.Setenv("ASANA_PAGE_LIMIT", "25")
	t.Setenv("ASANA_RETRY_WAIT_MIN", "2s")
	t.Setenv("EXTRACT_INTERVAL", "10s")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.PageLimit != 25 {
		t.Errorf("PageLimit = %d, want 25", cfg.PageLimit)
	}
	if cfg.RetryWaitMin != 2*time.Second {
		t.Errorf("RetryWaitMin = %v, want 2s", cfg.RetryWaitMin)
	}
	if cfg.ExtractInterval != 10*time.Second {
		t.Errorf("ExtractInterval = %v, want 10s", cfg.ExtractInterval)
	}
}

func TestLoadBadDurationErrors(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	t.Setenv("ASANA_RETRY_WAIT_MIN", "notaduration")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for bad duration")
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/config/`
Expected: FAIL (build error — `Load` undefined).

- [ ] **Step 3: Write the implementation**

Create `internal/config/config.go`:

```go
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	Token           string
	BaseURL         string
	UserFields      string
	ProjectFields   string
	PageLimit       int
	RetryMax        int
	RetryWaitMin    time.Duration
	RetryWaitMax    time.Duration
	OutputDir       string
	ExtractInterval time.Duration // 0 = run once
}

func Load() (*Config, error) {
	_ = godotenv.Load() // no-op if .env is absent; real env vars still apply

	token := os.Getenv("ASANA_TOKEN")
	if token == "" {
		return nil, fmt.Errorf("ASANA_TOKEN is required")
	}

	pageLimit, err := getEnvInt("ASANA_PAGE_LIMIT", 100)
	if err != nil {
		return nil, err
	}
	if pageLimit < 1 {
		pageLimit = 1
	} else if pageLimit > 100 {
		pageLimit = 100
	}

	retryMax, err := getEnvInt("ASANA_RETRY_MAX", 5)
	if err != nil {
		return nil, err
	}
	retryWaitMin, err := getEnvDuration("ASANA_RETRY_WAIT_MIN", time.Second)
	if err != nil {
		return nil, err
	}
	retryWaitMax, err := getEnvDuration("ASANA_RETRY_WAIT_MAX", 30*time.Second)
	if err != nil {
		return nil, err
	}
	interval, err := getEnvDuration("EXTRACT_INTERVAL", 0)
	if err != nil {
		return nil, err
	}

	return &Config{
		Token:           token,
		BaseURL:         getEnv("ASANA_BASE_URL", "https://app.asana.com/api/1.0"),
		UserFields:      getEnv("ASANA_USER_FIELDS", "name,email,photo,workspaces"),
		ProjectFields:   getEnv("ASANA_PROJECT_FIELDS", "name,archived,color,notes,owner,created_at,modified_at,team,workspace"),
		PageLimit:       pageLimit,
		RetryMax:        retryMax,
		RetryWaitMin:    retryWaitMin,
		RetryWaitMax:    retryWaitMax,
		OutputDir:       getEnv("OUTPUT_DIR", "output"),
		ExtractInterval: interval,
	}, nil
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getEnvInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func getEnvDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/config/`
Expected: PASS (ok).

- [ ] **Step 5: Commit**

```bash
git add internal/config/
git commit -m "feat: add config package with .env loading"
```

---

### Task 3: Storage package

**Files:**
- Create: `internal/storage/storage.go`
- Test: `internal/storage/storage_test.go`

**Interfaces:**
- Consumes: nothing.
- Produces:
  ```go
  type Writer struct { /* unexported baseDir */ }
  func New(baseDir string) *Writer
  func (w *Writer) Write(subdir string, raw json.RawMessage) error
  ```
  `Write` extracts `gid` from `raw`, writes pretty-printed JSON to `<baseDir>/<subdir>/<gid>.json`. Empty-gid elements are skipped with a logged warning (returns nil).

- [ ] **Step 1: Write the failing tests**

Create `internal/storage/storage_test.go`:

```go
package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestWriteCreatesFileByGid(t *testing.T) {
	dir := t.TempDir()
	w := New(dir)
	raw := json.RawMessage(`{"gid":"123","name":"Greg"}`)

	if err := w.Write("users", raw); err != nil {
		t.Fatalf("Write: %v", err)
	}

	path := filepath.Join(dir, "users", "123.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got["gid"] != "123" || got["name"] != "Greg" {
		t.Errorf("content round-trip mismatch: %v", got)
	}
}

func TestWriteSkipsEmptyGid(t *testing.T) {
	dir := t.TempDir()
	w := New(dir)
	raw := json.RawMessage(`{"name":"no gid"}`)

	if err := w.Write("users", raw); err != nil {
		t.Fatalf("Write should not error on empty gid: %v", err)
	}
	entries, _ := os.ReadDir(filepath.Join(dir, "users"))
	if len(entries) != 0 {
		t.Errorf("expected no files written, got %d", len(entries))
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/storage/`
Expected: FAIL (build error — `New` undefined).

- [ ] **Step 3: Write the implementation**

Create `internal/storage/storage.go`:

```go
package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
)

type Writer struct {
	baseDir string
}

func New(baseDir string) *Writer {
	return &Writer{baseDir: baseDir}
}

func (w *Writer) Write(subdir string, raw json.RawMessage) error {
	var meta struct {
		Gid string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return fmt.Errorf("decode gid: %w", err)
	}
	if meta.Gid == "" {
		log.Printf("warning: skipping %s entity with empty gid", subdir)
		return nil
	}

	dir := filepath.Join(w.baseDir, subdir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}

	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", "  "); err != nil {
		return fmt.Errorf("indent gid %s: %w", meta.Gid, err)
	}

	path := filepath.Join(dir, meta.Gid+".json")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/storage/`
Expected: PASS (ok).

- [ ] **Step 5: Commit**

```bash
git add internal/storage/
git commit -m "feat: add storage writer for per-gid json files"
```

---

### Task 4: Asana client + paginator

**Files:**
- Create: `internal/asana/asana.go`
- Test: `internal/asana/asana_test.go`

**Interfaces:**
- Consumes: nothing (constructed from primitive fields, not the `config.Config` type, to avoid an import cycle / coupling).
- Produces:
  ```go
  type Config struct {
      BaseURL       string
      Token         string
      PageLimit     int
      UserFields    string
      ProjectFields string
      RetryMax      int
      RetryWaitMin  time.Duration
      RetryWaitMax  time.Duration
  }
  type Client struct { /* unexported */ }
  func New(cfg Config) *Client
  func (c *Client) Workspaces(ctx context.Context) ([]json.RawMessage, error)
  func (c *Client) Users(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
  func (c *Client) Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
  ```

- [ ] **Step 1: Write the failing tests**

Create `internal/asana/asana_test.go`:

```go
package asana

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func newTestClient(baseURL string) *Client {
	return New(Config{
		BaseURL:      baseURL,
		Token:        "tok",
		PageLimit:    100,
		UserFields:   "name,email",
		RetryMax:     3,
		RetryWaitMin: time.Millisecond,
		RetryWaitMax: 10 * time.Millisecond,
	})
}

func TestFetchAllFollowsPagination(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer tok" {
			t.Errorf("Authorization = %q", got)
		}
		calls++
		if r.URL.Query().Get("offset") == "" {
			fmt.Fprint(w, `{"data":[{"gid":"1"},{"gid":"2"}],"next_page":{"offset":"abc"}}`)
		} else {
			fmt.Fprint(w, `{"data":[{"gid":"3"}],"next_page":null}`)
		}
	}))
	defer srv.Close()

	c := newTestClient(srv.URL)
	got, err := c.Workspaces(context.Background())
	if err != nil {
		t.Fatalf("Workspaces: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d elements, want 3", len(got))
	}
	if calls != 2 {
		t.Errorf("server calls = %d, want 2", calls)
	}
}

func TestFetchAllRetriesOn429(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		fmt.Fprint(w, `{"data":[{"gid":"1"}],"next_page":null}`)
	}))
	defer srv.Close()

	c := newTestClient(srv.URL)
	got, err := c.Workspaces(context.Background())
	if err != nil {
		t.Fatalf("Workspaces: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d elements, want 1", len(got))
	}
	if calls < 2 {
		t.Errorf("expected a retry after 429, calls = %d", calls)
	}
}

func TestUsersSendsWorkspaceAndOptFields(t *testing.T) {
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		fmt.Fprint(w, `{"data":[],"next_page":null}`)
	}))
	defer srv.Close()

	c := newTestClient(srv.URL)
	if _, err := c.Users(context.Background(), "ws1"); err != nil {
		t.Fatalf("Users: %v", err)
	}
	if !contains(gotQuery, "workspace=ws1") || !contains(gotQuery, "opt_fields=name%2Cemail") {
		t.Errorf("query = %q, missing workspace/opt_fields", gotQuery)
	}
}

func TestFetchAllErrorsOnNon200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"errors":[{"message":"bad"}]}`)
	}))
	defer srv.Close()

	c := newTestClient(srv.URL)
	if _, err := c.Workspaces(context.Background()); err == nil {
		t.Fatal("expected error on 400 response")
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/asana/`
Expected: FAIL (build error — `New` undefined).

- [ ] **Step 3: Write the implementation**

Create `internal/asana/asana.go`:

```go
package asana

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/hashicorp/go-retryablehttp"
)

type Config struct {
	BaseURL       string
	Token         string
	PageLimit     int
	UserFields    string
	ProjectFields string
	RetryMax      int
	RetryWaitMin  time.Duration
	RetryWaitMax  time.Duration
}

type Client struct {
	http          *retryablehttp.Client
	baseURL       string
	token         string
	pageLimit     int
	userFields    string
	projectFields string
}

func New(cfg Config) *Client {
	rc := retryablehttp.NewClient()
	rc.RetryMax = cfg.RetryMax
	rc.RetryWaitMin = cfg.RetryWaitMin
	rc.RetryWaitMax = cfg.RetryWaitMax
	// Keep the default retry policy (retries 429 + 5xx) and default backoff
	// (honors the Retry-After header). Default Logger writes retry notices to stderr.
	return &Client{
		http:          rc,
		baseURL:       cfg.BaseURL,
		token:         cfg.Token,
		pageLimit:     cfg.PageLimit,
		userFields:    cfg.UserFields,
		projectFields: cfg.ProjectFields,
	}
}

type pageResponse struct {
	Data     []json.RawMessage `json:"data"`
	NextPage *struct {
		Offset string `json:"offset"`
	} `json:"next_page"`
}

func (c *Client) fetchAll(ctx context.Context, path string, query url.Values) ([]json.RawMessage, error) {
	if query == nil {
		query = url.Values{}
	}
	query.Set("limit", strconv.Itoa(c.pageLimit))

	var all []json.RawMessage
	for {
		full := c.baseURL + path + "?" + query.Encode()
		req, err := retryablehttp.NewRequestWithContext(ctx, http.MethodGet, full, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+c.token)

		resp, err := c.http.Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("asana GET %s: status %d: %s", path, resp.StatusCode, string(body))
		}

		var p pageResponse
		if err := json.Unmarshal(body, &p); err != nil {
			return nil, fmt.Errorf("decode %s response: %w", path, err)
		}
		all = append(all, p.Data...)
		if p.NextPage == nil || p.NextPage.Offset == "" {
			break
		}
		query.Set("offset", p.NextPage.Offset)
	}
	return all, nil
}

func (c *Client) Workspaces(ctx context.Context) ([]json.RawMessage, error) {
	return c.fetchAll(ctx, "/workspaces", nil)
}

func (c *Client) Users(ctx context.Context, workspaceGID string) ([]json.RawMessage, error) {
	q := url.Values{}
	q.Set("workspace", workspaceGID)
	q.Set("opt_fields", c.userFields)
	return c.fetchAll(ctx, "/users", q)
}

func (c *Client) Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error) {
	q := url.Values{}
	q.Set("workspace", workspaceGID)
	q.Set("opt_fields", c.projectFields)
	return c.fetchAll(ctx, "/projects", q)
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/asana/`
Expected: PASS (ok). Note: the 429 test sleeps ~1s due to `Retry-After: 1`.

- [ ] **Step 5: Commit**

```bash
git add internal/asana/
git commit -m "feat: add asana client with paginator and rate-limit retries"
```

---

### Task 5: Extract orchestrator

**Files:**
- Create: `internal/extract/extract.go`
- Test: `internal/extract/extract_test.go`

**Interfaces:**
- Consumes:
  - `storage.New(baseDir string) *storage.Writer` and `(*storage.Writer).Write(subdir string, raw json.RawMessage) error` from Task 3.
  - A `Source` interface satisfied by `*asana.Client` (Task 4): `Workspaces(ctx)`, `Users(ctx, gid)`, `Projects(ctx, gid)`.
- Produces:
  ```go
  type Source interface {
      Workspaces(ctx context.Context) ([]json.RawMessage, error)
      Users(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
      Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
  }
  type Extractor struct { /* unexported */ }
  func New(src Source, baseOutputDir string) *Extractor
  func (e *Extractor) Run(ctx context.Context) error
  ```
  `Run` creates `<baseOutputDir>/<UTC 20060102T150405Z>/` and writes `workspaces/<gid>.json`, then per workspace `users/<gid>.json` and `projects/<gid>.json`. Errors are logged and skipped; returns nil.

- [ ] **Step 1: Write the failing tests**

Create `internal/extract/extract_test.go`:

```go
package extract

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type fakeSource struct {
	workspaces []json.RawMessage
	users      map[string][]json.RawMessage
	projects   map[string][]json.RawMessage
	usersErr   error
}

func (f *fakeSource) Workspaces(ctx context.Context) ([]json.RawMessage, error) {
	return f.workspaces, nil
}
func (f *fakeSource) Users(ctx context.Context, gid string) ([]json.RawMessage, error) {
	if f.usersErr != nil {
		return nil, f.usersErr
	}
	return f.users[gid], nil
}
func (f *fakeSource) Projects(ctx context.Context, gid string) ([]json.RawMessage, error) {
	return f.projects[gid], nil
}

func runDirOf(t *testing.T, base string) string {
	entries, err := os.ReadDir(base)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected one run dir in %s, err=%v entries=%d", base, err, len(entries))
	}
	return filepath.Join(base, entries[0].Name())
}

func TestRunWritesAllEntities(t *testing.T) {
	base := t.TempDir()
	src := &fakeSource{
		workspaces: []json.RawMessage{json.RawMessage(`{"gid":"w1"}`)},
		users:      map[string][]json.RawMessage{"w1": {json.RawMessage(`{"gid":"u1"}`)}},
		projects:   map[string][]json.RawMessage{"w1": {json.RawMessage(`{"gid":"p1"}`)}},
	}
	if err := New(src, base).Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	run := runDirOf(t, base)
	for _, rel := range []string{"workspaces/w1.json", "users/u1.json", "projects/p1.json"} {
		if _, err := os.Stat(filepath.Join(run, rel)); err != nil {
			t.Errorf("missing %s: %v", rel, err)
		}
	}
}

func TestRunContinuesOnUsersError(t *testing.T) {
	base := t.TempDir()
	src := &fakeSource{
		workspaces: []json.RawMessage{json.RawMessage(`{"gid":"w1"}`)},
		usersErr:   errors.New("boom"),
		projects:   map[string][]json.RawMessage{"w1": {json.RawMessage(`{"gid":"p1"}`)}},
	}
	if err := New(src, base).Run(context.Background()); err != nil {
		t.Fatalf("Run should not return error: %v", err)
	}
	run := runDirOf(t, base)
	if _, err := os.Stat(filepath.Join(run, "projects/p1.json")); err != nil {
		t.Errorf("projects should still be written after users error: %v", err)
	}
	if _, err := os.Stat(filepath.Join(run, "users/u1.json")); !os.IsNotExist(err) {
		t.Errorf("expected no users written, got err=%v", err)
	}
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/extract/`
Expected: FAIL (build error — `New` undefined).

- [ ] **Step 3: Write the implementation**

Create `internal/extract/extract.go`:

```go
package extract

import (
	"context"
	"encoding/json"
	"log"
	"path/filepath"
	"time"

	"github.com/paliiuc/asana-extractor/internal/storage"
)

type Source interface {
	Workspaces(ctx context.Context) ([]json.RawMessage, error)
	Users(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
	Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
}

type Extractor struct {
	src           Source
	baseOutputDir string
	now           func() time.Time
}

func New(src Source, baseOutputDir string) *Extractor {
	return &Extractor{src: src, baseOutputDir: baseOutputDir, now: time.Now}
}

func (e *Extractor) Run(ctx context.Context) error {
	runDir := filepath.Join(e.baseOutputDir, e.now().UTC().Format("20060102T150405Z"))
	w := storage.New(runDir)

	workspaces, err := e.src.Workspaces(ctx)
	if err != nil {
		log.Printf("error: list workspaces: %v", err)
		return nil
	}
	for _, ws := range workspaces {
		if err := w.Write("workspaces", ws); err != nil {
			log.Printf("error: write workspace: %v", err)
		}
	}

	for _, ws := range workspaces {
		gid := gidOf(ws)
		if gid == "" {
			log.Printf("warning: workspace with empty gid, skipping its users/projects")
			continue
		}

		users, err := e.src.Users(ctx, gid)
		if err != nil {
			log.Printf("error: list users for workspace %s: %v", gid, err)
		} else {
			for _, u := range users {
				if err := w.Write("users", u); err != nil {
					log.Printf("error: write user: %v", err)
				}
			}
		}

		projects, err := e.src.Projects(ctx, gid)
		if err != nil {
			log.Printf("error: list projects for workspace %s: %v", gid, err)
		} else {
			for _, p := range projects {
				if err := w.Write("projects", p); err != nil {
					log.Printf("error: write project: %v", err)
				}
			}
		}
	}
	return nil
}

func gidOf(raw json.RawMessage) string {
	var meta struct {
		Gid string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return ""
	}
	return meta.Gid
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./internal/extract/`
Expected: PASS (ok).

- [ ] **Step 5: Commit**

```bash
git add internal/extract/
git commit -m "feat: add extract orchestrator"
```

---

### Task 6: Wire up main (phase 1 run-once)

**Files:**
- Modify: `cmd/extractor/main.go`

**Interfaces:**
- Consumes: `config.Load` (Task 2), `asana.New`/`asana.Config` (Task 4), `extract.New` (Task 5).
- Produces: a runnable binary that loads config, runs one extraction, and exits.

- [ ] **Step 1: Replace the placeholder main**

Replace `cmd/extractor/main.go` with:

```go
package main

import (
	"context"
	"log"

	"github.com/paliiuc/asana-extractor/internal/asana"
	"github.com/paliiuc/asana-extractor/internal/config"
	"github.com/paliiuc/asana-extractor/internal/extract"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	client := asana.New(asana.Config{
		BaseURL:       cfg.BaseURL,
		Token:         cfg.Token,
		PageLimit:     cfg.PageLimit,
		UserFields:    cfg.UserFields,
		ProjectFields: cfg.ProjectFields,
		RetryMax:      cfg.RetryMax,
		RetryWaitMin:  cfg.RetryWaitMin,
		RetryWaitMax:  cfg.RetryWaitMax,
	})

	ex := extract.New(client, cfg.OutputDir)
	if err := ex.Run(context.Background()); err != nil {
		log.Fatalf("extract: %v", err)
	}
	log.Println("extraction complete")
}
```

- [ ] **Step 2: Verify the whole module builds and all tests pass**

Run: `go build ./... && go vet ./... && go test ./...`
Expected: build succeeds, vet clean, all packages PASS.

- [ ] **Step 3: Verify config failure path manually**

Run: `ASANA_TOKEN= go run ./cmd/extractor` (with no `.env` present)
Expected: exits non-zero with `config: ASANA_TOKEN is required`.

- [ ] **Step 4: Commit**

```bash
git add cmd/extractor/main.go
git commit -m "feat: wire up extractor cli (run once)"
```

---

## Notes for the implementer

- **Phase 2** (periodic `EXTRACT_INTERVAL` loop with signal handling) is intentionally not in this plan. `config` already parses `ExtractInterval`; a follow-up plan will add the ticker loop in `main`.
- The 429 retry test (`Task 4`) takes ~1s because Asana's `Retry-After` is in whole seconds and retryablehttp's default backoff honors it. This is expected.
- A real end-to-end run requires a valid `ASANA_TOKEN` in `.env`; with one present, `go run ./cmd/extractor` writes files under `output/<timestamp>/`.
