package asana

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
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

// newClientWithProjectFields builds a test client with both UserFields and ProjectFields set.
func newClientWithProjectFields(baseURL string) *Client {
	return New(Config{
		BaseURL:       baseURL,
		Token:         "tok",
		PageLimit:     100,
		UserFields:    "name,email",
		ProjectFields: "name,color",
		RetryMax:      3,
		RetryWaitMin:  time.Millisecond,
		RetryWaitMax:  10 * time.Millisecond,
	})
}

// newClientNoFields builds a test client with empty UserFields and ProjectFields.
func newClientNoFields(baseURL string) *Client {
	return New(Config{
		BaseURL:      baseURL,
		Token:        "tok",
		PageLimit:    100,
		RetryMax:     3,
		RetryWaitMin: time.Millisecond,
		RetryWaitMax: 10 * time.Millisecond,
	})
}

func TestGetUserDecodesSingleObject(t *testing.T) {
	var gotPath string
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		fmt.Fprint(w, `{"data":{"gid":"123","name":"Ann"}}`)
	}))
	defer srv.Close()

	c := newTestClient(srv.URL)
	raw, err := c.GetUser(context.Background(), "123")
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if gotPath != "/users/123" {
		t.Errorf("path = %q, want /users/123", gotPath)
	}
	if !contains(gotQuery, "opt_fields=name%2Cemail") {
		t.Errorf("query = %q, missing opt_fields", gotQuery)
	}

	var obj struct {
		GID string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if obj.GID != "123" {
		t.Errorf("gid = %q, want 123", obj.GID)
	}
}

func TestGetProjectDecodesSingleObject(t *testing.T) {
	var gotPath string
	var gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		fmt.Fprint(w, `{"data":{"gid":"456","name":"Alpha"}}`)
	}))
	defer srv.Close()

	c := newClientWithProjectFields(srv.URL)
	raw, err := c.GetProject(context.Background(), "456")
	if err != nil {
		t.Fatalf("GetProject: %v", err)
	}
	if gotPath != "/projects/456" {
		t.Errorf("path = %q, want /projects/456", gotPath)
	}
	if !contains(gotQuery, "opt_fields=name%2Ccolor") {
		t.Errorf("query = %q, missing opt_fields for project", gotQuery)
	}

	var obj struct {
		GID string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if obj.GID != "456" {
		t.Errorf("gid = %q, want 456", obj.GID)
	}
}

func TestListOmitsEmptyOptFields(t *testing.T) {
	var hasOptFields bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hasOptFields = r.URL.Query().Has("opt_fields")
		fmt.Fprint(w, `{"data":[],"next_page":null}`)
	}))
	defer srv.Close()

	c := newClientNoFields(srv.URL)
	if _, err := c.Users(context.Background(), "W"); err != nil {
		t.Fatalf("Users: %v", err)
	}
	if hasOptFields {
		t.Error("Users request sent opt_fields but UserFields is empty")
	}
}

func TestGetUserOmitsEmptyOptFields(t *testing.T) {
	var hasOptFields bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hasOptFields = r.URL.Query().Has("opt_fields")
		fmt.Fprint(w, `{"data":{"gid":"7"}}`)
	}))
	defer srv.Close()

	c := newClientNoFields(srv.URL)
	if _, err := c.GetUser(context.Background(), "7"); err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if hasOptFields {
		t.Error("GetUser request sent opt_fields but UserFields is empty")
	}
}

func TestGetUserNotFoundReturnsAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"errors":[{"message":"not found"}]}`)
	}))
	defer srv.Close()

	c := newTestClient(srv.URL)
	_, err := c.GetUser(context.Background(), "nope")
	if err == nil {
		t.Fatal("expected error on 404 response")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error is not *APIError: %T %v", err, err)
	}
	if apiErr.StatusCode != 404 {
		t.Errorf("StatusCode = %d, want 404", apiErr.StatusCode)
	}
}

// fakeLimiter is a concurrency-safe Limiter that records calls for assertions.
type fakeLimiter struct {
	mu       sync.Mutex
	waits    int
	observed []int
}

func (f *fakeLimiter) Wait(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.waits++
	return nil
}

func (f *fakeLimiter) Observe(resp *http.Response) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.observed = append(f.observed, resp.StatusCode)
}

func TestLimiterSeamObservedOnEveryAttempt(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		fmt.Fprint(w, `{"data":{"gid":"42","name":"Bob"}}`)
	}))
	defer srv.Close()

	lim := &fakeLimiter{}
	c := New(Config{
		BaseURL:      srv.URL,
		Token:        "tok",
		PageLimit:    100,
		UserFields:   "name",
		RetryMax:     2,
		RetryWaitMin: time.Millisecond,
		RetryWaitMax: 10 * time.Millisecond,
		Limiter:      lim,
	})

	_, err := c.GetUser(context.Background(), "42")
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}

	lim.mu.Lock()
	waits := lim.waits
	observed := append([]int(nil), lim.observed...)
	lim.mu.Unlock()

	if waits < 2 {
		t.Errorf("Wait called %d times, want >= 2", waits)
	}
	if len(observed) < 2 {
		t.Fatalf("Observe called %d times, want >= 2; codes = %v", len(observed), observed)
	}
	if observed[0] != http.StatusTooManyRequests {
		t.Errorf("observed[0] = %d, want 429", observed[0])
	}
	if observed[len(observed)-1] != http.StatusOK {
		t.Errorf("observed[last] = %d, want 200", observed[len(observed)-1])
	}
}

func TestNilLimiterUnchanged(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":{"gid":"99","name":"Alice"}}`)
	}))
	defer srv.Close()

	c := New(Config{
		BaseURL:      srv.URL,
		Token:        "tok",
		PageLimit:    100,
		UserFields:   "name",
		RetryMax:     1,
		RetryWaitMin: time.Millisecond,
		RetryWaitMax: 10 * time.Millisecond,
		Limiter:      nil,
	})

	raw, err := c.GetUser(context.Background(), "99")
	if err != nil {
		t.Fatalf("GetUser with nil Limiter: %v", err)
	}
	var obj struct {
		GID string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if obj.GID != "99" {
		t.Errorf("gid = %q, want 99", obj.GID)
	}
}
