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
