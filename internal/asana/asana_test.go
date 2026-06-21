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
