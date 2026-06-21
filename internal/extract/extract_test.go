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
