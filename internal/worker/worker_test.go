package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/paliiuc/asana-extractor/internal/asana"
	"github.com/paliiuc/asana-extractor/internal/objstore"
	"github.com/paliiuc/asana-extractor/internal/queue"
)

// fakeFetcher returns canned raw JSON or an error for GetUser/GetProject.
type fakeFetcher struct {
	userRaw    json.RawMessage
	userErr    error
	projectRaw json.RawMessage
	projectErr error
	// track whether each was called
	userCalled    bool
	projectCalled bool
}

func (f *fakeFetcher) GetUser(_ context.Context, _ string) (json.RawMessage, error) {
	f.userCalled = true
	return f.userRaw, f.userErr
}

func (f *fakeFetcher) GetProject(_ context.Context, _ string) (json.RawMessage, error) {
	f.projectCalled = true
	return f.projectRaw, f.projectErr
}

// fakeSink records (key, data) pairs and optionally returns an error.
type fakeSink struct {
	calls []struct {
		key  string
		data []byte
	}
	err error
}

func (s *fakeSink) Put(_ context.Context, key string, data []byte) error {
	s.calls = append(s.calls, struct {
		key  string
		data []byte
	}{key, data})
	return s.err
}

const prefix = "testprefix"

func TestHandleUserPutsToCorrectKey(t *testing.T) {
	raw := json.RawMessage(`{"gid":"1","name":"Alice"}`)
	fetcher := &fakeFetcher{userRaw: raw}
	sink := &fakeSink{}
	w := New(fetcher, sink, prefix)

	e := queue.Event{Type: "user", GID: "1", RunID: "R"}
	if err := w.Handle(context.Background(), e); err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}

	wantKey := objstore.Key(prefix, "R", "users", "1")
	if len(sink.calls) != 1 {
		t.Fatalf("sink.Put called %d times, want 1", len(sink.calls))
	}
	if sink.calls[0].key != wantKey {
		t.Errorf("sink key = %q, want %q", sink.calls[0].key, wantKey)
	}

	// Verify data is pretty-printed JSON (storage.Render output)
	var got, want interface{}
	if err := json.Unmarshal(sink.calls[0].data, &got); err != nil {
		t.Fatalf("sink data not valid JSON: %v", err)
	}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatalf("raw not valid JSON: %v", err)
	}
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("sink data mismatch: got %s, want %s", gotJSON, wantJSON)
	}
	// Also verify it is indented (pretty-printed)
	if string(sink.calls[0].data) == string(raw) {
		// The stored data should be indented, not identical to the compact raw input
		// (only a concern if raw itself happens to be pretty-printed, which it isn't here)
		t.Error("sink data should be pretty-printed, but appears identical to compact input")
	}
}

func TestHandleProjectPutsToCorrectKey(t *testing.T) {
	raw := json.RawMessage(`{"gid":"42","name":"My Project"}`)
	fetcher := &fakeFetcher{projectRaw: raw}
	sink := &fakeSink{}
	w := New(fetcher, sink, prefix)

	e := queue.Event{Type: "project", GID: "42", RunID: "R2"}
	if err := w.Handle(context.Background(), e); err != nil {
		t.Fatalf("Handle returned error: %v", err)
	}

	wantKey := objstore.Key(prefix, "R2", "projects", "42")
	if len(sink.calls) != 1 {
		t.Fatalf("sink.Put called %d times, want 1", len(sink.calls))
	}
	if sink.calls[0].key != wantKey {
		t.Errorf("sink key = %q, want %q", sink.calls[0].key, wantKey)
	}

	var got, want interface{}
	if err := json.Unmarshal(sink.calls[0].data, &got); err != nil {
		t.Fatalf("sink data not valid JSON: %v", err)
	}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatalf("raw not valid JSON: %v", err)
	}
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("sink data mismatch: got %s, want %s", gotJSON, wantJSON)
	}
}

func TestHandle404ReturnsErrNonRetryable(t *testing.T) {
	apiErr := &asana.APIError{StatusCode: 404, Body: "not found"}
	fetcher := &fakeFetcher{userErr: apiErr}
	sink := &fakeSink{}
	w := New(fetcher, sink, prefix)

	e := queue.Event{Type: "user", GID: "99", RunID: "R"}
	err := w.Handle(context.Background(), e)
	if err == nil {
		t.Fatal("Handle should return an error on 404, got nil")
	}
	if !errors.Is(err, queue.ErrNonRetryable) {
		t.Errorf("error should wrap ErrNonRetryable; got %v", err)
	}
	if len(sink.calls) != 0 {
		t.Errorf("sink.Put should not be called on 404; got %d calls", len(sink.calls))
	}
}

func TestHandleEmptyGidSkips(t *testing.T) {
	raw := json.RawMessage(`{"name":"x"}`)
	fetcher := &fakeFetcher{userRaw: raw}
	sink := &fakeSink{}
	w := New(fetcher, sink, prefix)

	e := queue.Event{Type: "user", GID: "anything", RunID: "R"}
	if err := w.Handle(context.Background(), e); err != nil {
		t.Fatalf("Handle returned error on empty-gid entity: %v", err)
	}
	if len(sink.calls) != 0 {
		t.Errorf("sink.Put should not be called for empty-gid entity; got %d calls", len(sink.calls))
	}
}

func TestHandleUnknownTypeErrors(t *testing.T) {
	fetcher := &fakeFetcher{}
	sink := &fakeSink{}
	w := New(fetcher, sink, prefix)

	e := queue.Event{Type: "bogus", GID: "1", RunID: "R"}
	err := w.Handle(context.Background(), e)
	if err == nil {
		t.Fatal("Handle should return an error for unknown type, got nil")
	}
	if !errors.Is(err, queue.ErrNonRetryable) {
		t.Errorf("error should wrap ErrNonRetryable; got %v", err)
	}
	if fetcher.userCalled || fetcher.projectCalled {
		t.Error("fetcher should not be called for unknown type")
	}
	if len(sink.calls) != 0 {
		t.Error("sink should not be called for unknown type")
	}
}

func TestHandleFetchErrorIsRetryable(t *testing.T) {
	// A non-APIError network error should be retryable (not ErrNonRetryable).
	netErr := errors.New("connection refused")
	fetcher := &fakeFetcher{userErr: netErr}
	sink := &fakeSink{}
	w := New(fetcher, sink, prefix)

	e := queue.Event{Type: "user", GID: "1", RunID: "R"}
	err := w.Handle(context.Background(), e)
	if err == nil {
		t.Fatal("Handle should return an error on fetch failure, got nil")
	}
	if errors.Is(err, queue.ErrNonRetryable) {
		t.Errorf("network error should be retryable, but got ErrNonRetryable: %v", err)
	}

	// Also test a 500 APIError (server error = retryable)
	apiErr500 := &asana.APIError{StatusCode: 500, Body: "internal server error"}
	fetcher2 := &fakeFetcher{userErr: apiErr500}
	sink2 := &fakeSink{}
	w2 := New(fetcher2, sink2, prefix)

	err2 := w2.Handle(context.Background(), e)
	if err2 == nil {
		t.Fatal("Handle should return an error on 500, got nil")
	}
	if errors.Is(err2, queue.ErrNonRetryable) {
		t.Errorf("500 API error should be retryable, but got ErrNonRetryable: %v", err2)
	}
}
