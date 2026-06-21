package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/paliiuc/asana-extractor/internal/queue"
)

// fakeSource is an in-test fake implementing Source.
type fakeSource struct {
	workspaces []json.RawMessage
	workspacesErr error

	// users and projects keyed by workspace gid
	users    map[string][]json.RawMessage
	usersErr map[string]error

	projects    map[string][]json.RawMessage
	projectsErr map[string]error

	// track which gids were passed
	calledUsersGIDs    []string
	calledProjectsGIDs []string
}

func (f *fakeSource) Workspaces(_ context.Context) ([]json.RawMessage, error) {
	return f.workspaces, f.workspacesErr
}

func (f *fakeSource) Users(_ context.Context, wsGID string) ([]json.RawMessage, error) {
	f.calledUsersGIDs = append(f.calledUsersGIDs, wsGID)
	if err, ok := f.usersErr[wsGID]; ok {
		return nil, err
	}
	return f.users[wsGID], nil
}

func (f *fakeSource) Projects(_ context.Context, wsGID string) ([]json.RawMessage, error) {
	f.calledProjectsGIDs = append(f.calledProjectsGIDs, wsGID)
	if err, ok := f.projectsErr[wsGID]; ok {
		return nil, err
	}
	return f.projects[wsGID], nil
}

// fakePublisher records published events, optionally erroring on a specific call index (1-based).
type fakePublisher struct {
	events    []queue.Event
	errorOnNth int // 1-based; 0 means never error
	callCount  int
}

func (f *fakePublisher) Publish(_ context.Context, e queue.Event) error {
	f.callCount++
	if f.errorOnNth > 0 && f.callCount == f.errorOnNth {
		return errors.New("publish error")
	}
	f.events = append(f.events, e)
	return nil
}

// helpers to build raw JSON entities with a gid field.
func rawEntity(gid string) json.RawMessage {
	b, _ := json.Marshal(map[string]string{"gid": gid})
	return b
}

func rawEntityNoGID() json.RawMessage {
	b, _ := json.Marshal(map[string]string{"name": "no-gid"})
	return b
}

// fixedTime is a stable time used in tests to assert run_id format.
var fixedTime = time.Date(2024, 3, 15, 12, 30, 45, 0, time.UTC)

func TestRunPublishesOneEventPerEntity(t *testing.T) {
	src := &fakeSource{
		workspaces: []json.RawMessage{rawEntity("ws1")},
		users: map[string][]json.RawMessage{
			"ws1": {rawEntity("u1"), rawEntity("u2")},
		},
		projects: map[string][]json.RawMessage{
			"ws1": {rawEntity("p1"), rawEntity("p2"), rawEntity("p3")},
		},
	}
	pub := &fakePublisher{}

	o := New(src, pub)
	o.now = func() time.Time { return fixedTime }

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if got, want := len(pub.events), 5; got != want {
		t.Fatalf("published %d events, want %d", got, want)
	}

	expectedRunID := fixedTime.UTC().Format("20060102T150405Z")
	for _, e := range pub.events {
		if e.RunID != expectedRunID {
			t.Errorf("event RunID = %q, want %q", e.RunID, expectedRunID)
		}
	}

	// Collect by type.
	userGIDs := map[string]bool{}
	projectGIDs := map[string]bool{}
	for _, e := range pub.events {
		switch e.Type {
		case "user":
			userGIDs[e.GID] = true
		case "project":
			projectGIDs[e.GID] = true
		default:
			t.Errorf("unexpected event type %q", e.Type)
		}
	}

	for _, g := range []string{"u1", "u2"} {
		if !userGIDs[g] {
			t.Errorf("missing user event for gid %q", g)
		}
	}
	for _, g := range []string{"p1", "p2", "p3"} {
		if !projectGIDs[g] {
			t.Errorf("missing project event for gid %q", g)
		}
	}
}

func TestRunMultipleWorkspaces(t *testing.T) {
	src := &fakeSource{
		workspaces: []json.RawMessage{rawEntity("ws1"), rawEntity("ws2")},
		users: map[string][]json.RawMessage{
			"ws1": {rawEntity("u1")},
			"ws2": {rawEntity("u2"), rawEntity("u3")},
		},
		projects: map[string][]json.RawMessage{
			"ws1": {rawEntity("p1"), rawEntity("p2")},
			"ws2": {rawEntity("p3")},
		},
	}
	pub := &fakePublisher{}

	o := New(src, pub)
	o.now = func() time.Time { return fixedTime }

	if err := o.Run(context.Background()); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	// 3 users + 3 projects = 6 total
	if got, want := len(pub.events), 6; got != want {
		t.Fatalf("published %d events, want %d", got, want)
	}

	// Verify ws gids were passed to Users and Projects.
	if len(src.calledUsersGIDs) != 2 {
		t.Errorf("Users called %d times, want 2", len(src.calledUsersGIDs))
	}
	if len(src.calledProjectsGIDs) != 2 {
		t.Errorf("Projects called %d times, want 2", len(src.calledProjectsGIDs))
	}
	usersGIDSet := map[string]bool{}
	for _, g := range src.calledUsersGIDs {
		usersGIDSet[g] = true
	}
	if !usersGIDSet["ws1"] || !usersGIDSet["ws2"] {
		t.Errorf("Users not called with both workspace gids, got %v", src.calledUsersGIDs)
	}
	projectsGIDSet := map[string]bool{}
	for _, g := range src.calledProjectsGIDs {
		projectsGIDSet[g] = true
	}
	if !projectsGIDSet["ws1"] || !projectsGIDSet["ws2"] {
		t.Errorf("Projects not called with both workspace gids, got %v", src.calledProjectsGIDs)
	}
}

func TestRunContinuesOnPublishError(t *testing.T) {
	// 1 workspace, 2 users, 2 projects → 4 publish calls; error on 2nd call (u2).
	// Publish order: u1 (call 1, succeeds), u2 (call 2, fails), p1 (call 3, succeeds), p2 (call 4, succeeds).
	// Expected surviving events: u1, p1, p2.
	src := &fakeSource{
		workspaces: []json.RawMessage{rawEntity("ws1")},
		users: map[string][]json.RawMessage{
			"ws1": {rawEntity("u1"), rawEntity("u2")},
		},
		projects: map[string][]json.RawMessage{
			"ws1": {rawEntity("p1"), rawEntity("p2")},
		},
	}
	pub := &fakePublisher{errorOnNth: 2}

	o := New(src, pub)
	o.now = func() time.Time { return fixedTime }

	err := o.Run(context.Background())
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	// 4 calls attempted, 1 errored → 3 events recorded.
	if got, want := len(pub.events), 3; got != want {
		t.Errorf("published %d events, want %d (error on 2nd should be skipped)", got, want)
	}

	// Assert the exact identities and types of the surviving events.
	// Expected: [u1 (user), p1 (project), p2 (project)]
	expectedEvents := []struct {
		gid  string
		typ  string
	}{
		{"u1", "user"},
		{"p1", "project"},
		{"p2", "project"},
	}
	if len(pub.events) != len(expectedEvents) {
		t.Fatalf("event count mismatch: got %d, want %d", len(pub.events), len(expectedEvents))
	}
	for i, expected := range expectedEvents {
		if pub.events[i].GID != expected.gid {
			t.Errorf("event[%d].GID = %q, want %q", i, pub.events[i].GID, expected.gid)
		}
		if pub.events[i].Type != expected.typ {
			t.Errorf("event[%d].Type = %q, want %q", i, pub.events[i].Type, expected.typ)
		}
	}
}

func TestRunReturnsErrorIfWorkspacesFail(t *testing.T) {
	src := &fakeSource{
		workspacesErr: fmt.Errorf("api down"),
	}
	pub := &fakePublisher{}

	o := New(src, pub)
	o.now = func() time.Time { return fixedTime }

	err := o.Run(context.Background())
	if err == nil {
		t.Fatal("Run should have returned an error when Workspaces fails")
	}
	if len(pub.events) != 0 {
		t.Errorf("expected 0 published events, got %d", len(pub.events))
	}
}

func TestRunContinuesOnListError(t *testing.T) {
	listErr := fmt.Errorf("users list failed")
	src := &fakeSource{
		workspaces: []json.RawMessage{rawEntity("ws1")},
		usersErr: map[string]error{
			"ws1": listErr,
		},
		projects: map[string][]json.RawMessage{
			"ws1": {rawEntity("p1"), rawEntity("p2")},
		},
	}
	pub := &fakePublisher{}

	o := New(src, pub)
	o.now = func() time.Time { return fixedTime }

	err := o.Run(context.Background())
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	// Users errored → 0 user events; projects still published → 2 events.
	if got, want := len(pub.events), 2; got != want {
		t.Errorf("published %d events, want %d", got, want)
	}
	for _, e := range pub.events {
		if e.Type != "project" {
			t.Errorf("expected only project events, got type %q", e.Type)
		}
	}
}
