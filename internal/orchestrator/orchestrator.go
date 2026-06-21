// Package orchestrator lists all Asana workspaces then per-workspace lists
// users and projects, publishing one queue.Event per entity. All events in a
// single Run share the same run_id derived from the wall-clock time at the
// start of the run.
package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/paliiuc/asana-extractor/internal/queue"
)

// Source abstracts the Asana API calls needed by the orchestrator.
// *asana.Client satisfies this interface in production.
type Source interface {
	Workspaces(ctx context.Context) ([]json.RawMessage, error)
	Users(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
	Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
}

// Publisher abstracts the message queue publishing.
// *queue.Publisher satisfies this interface in production.
type Publisher interface {
	Publish(ctx context.Context, e queue.Event) error
}

// Orchestrator coordinates extraction and publishing.
type Orchestrator struct {
	src Source
	pub Publisher
	now func() time.Time
}

// New constructs an Orchestrator using time.Now as the clock source.
func New(src Source, pub Publisher) *Orchestrator {
	return &Orchestrator{src: src, pub: pub, now: time.Now}
}

// Run lists all workspaces and, per workspace, lists users and projects,
// publishing one queue.Event per entity. All events share a single run_id
// derived from the wall-clock time at the start of the run.
//
// Only a failure in the initial Workspaces call aborts the run (non-nil return).
// Per-workspace list errors and per-entity publish errors are logged and skipped.
func (o *Orchestrator) Run(ctx context.Context) error {
	runID := o.now().UTC().Format("20060102T150405Z")

	wss, err := o.src.Workspaces(ctx)
	if err != nil {
		return fmt.Errorf("list workspaces: %w", err)
	}

	for _, ws := range wss {
		wsGID := gidOf(ws)
		if wsGID == "" {
			log.Printf("orchestrator: skipping workspace with empty gid")
			continue
		}

		// List users for this workspace.
		users, err := o.src.Users(ctx, wsGID)
		if err != nil {
			log.Printf("orchestrator: list users for workspace %q: %v", wsGID, err)
		} else {
			o.publishAll(ctx, "user", runID, users)
		}

		// List projects for this workspace.
		projects, err := o.src.Projects(ctx, wsGID)
		if err != nil {
			log.Printf("orchestrator: list projects for workspace %q: %v", wsGID, err)
		} else {
			o.publishAll(ctx, "project", runID, projects)
		}
	}

	return nil
}

// publishAll iterates entities, extracts each entity's gid, and publishes a
// queue.Event. Per-entity publish errors are logged and skipped.
func (o *Orchestrator) publishAll(ctx context.Context, entityType, runID string, entities []json.RawMessage) {
	for _, raw := range entities {
		gid := gidOf(raw)
		if gid == "" {
			log.Printf("orchestrator: skipping %s entity with empty gid", entityType)
			continue
		}
		evt := queue.Event{Type: entityType, GID: gid, RunID: runID}
		if err := o.pub.Publish(ctx, evt); err != nil {
			log.Printf("orchestrator: publish %s %q: %v", entityType, gid, err)
		}
	}
}

// gidOf extracts the "gid" field from a raw JSON entity.
// Returns an empty string if the field is absent or the JSON is malformed.
func gidOf(raw json.RawMessage) string {
	var v struct {
		Gid string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return ""
	}
	return v.Gid
}
