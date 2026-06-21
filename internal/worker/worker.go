// Package worker provides a Worker that, given a queue.Event, fetches the full
// entity from Asana, renders it, and writes it to the object store.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"

	"github.com/paliiuc/asana-extractor/internal/asana"
	"github.com/paliiuc/asana-extractor/internal/objstore"
	"github.com/paliiuc/asana-extractor/internal/queue"
	"github.com/paliiuc/asana-extractor/internal/storage"
)

// Fetcher abstracts the Asana API methods needed by Worker.
// The real *asana.Client satisfies this interface.
type Fetcher interface {
	GetUser(ctx context.Context, gid string) (json.RawMessage, error)
	GetProject(ctx context.Context, gid string) (json.RawMessage, error)
}

// ObjectSink abstracts the object store write needed by Worker.
// The real *objstore.Sink satisfies this interface.
type ObjectSink interface {
	Put(ctx context.Context, key string, data []byte) error
}

// Worker fetches Asana entities and writes them to an object store.
type Worker struct {
	fetcher Fetcher
	sink    ObjectSink
	prefix  string
}

// New constructs a Worker with the given fetcher, sink, and key prefix.
func New(f Fetcher, sink ObjectSink, prefix string) *Worker {
	return &Worker{fetcher: f, sink: sink, prefix: prefix}
}

// Handle processes a single queue.Event: fetches the entity, renders it, and
// puts it in the object store under the phase-1 layout.
//
// A 404 from the API (entity deleted between listing and fetch) returns a
// non-retryable error so the message goes straight to the DLQ.
// An unknown event type also returns a non-retryable error.
// All other fetch errors are returned as-is (retryable).
func (w *Worker) Handle(ctx context.Context, e queue.Event) error {
	var raw json.RawMessage
	var subdir string
	var err error

	switch e.Type {
	case "user":
		subdir = "users"
		raw, err = w.fetcher.GetUser(ctx, e.GID)
	case "project":
		subdir = "projects"
		raw, err = w.fetcher.GetProject(ctx, e.GID)
	default:
		return fmt.Errorf("%w: unknown type %q", queue.ErrNonRetryable, e.Type)
	}

	if err != nil {
		var apiErr *asana.APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			return fmt.Errorf("%w: %v", queue.ErrNonRetryable, err)
		}
		return err // retryable
	}

	gid, data, err := storage.Render(raw)
	if err != nil {
		return err
	}
	if gid == "" {
		log.Printf("warning: skipping %s entity with empty gid (event gid %s)", subdir, e.GID)
		return nil
	}

	return w.sink.Put(ctx, objstore.Key(w.prefix, e.RunID, subdir, gid), data)
}
