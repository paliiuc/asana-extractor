package storage

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"bytes"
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

func TestRenderExtractsGidAndPrettyPrints(t *testing.T) {
	raw := json.RawMessage(`{"gid":"7","name":"x"}`)
	gid, data, err := Render(raw)

	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	if gid != "7" {
		t.Errorf("expected gid '7', got %q", gid)
	}
	if data == nil {
		t.Fatalf("expected non-nil data, got nil")
	}

	// Verify data is 2-space indented and round-trips correctly
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal rendered data: %v", err)
	}
	if got["gid"] != "7" || got["name"] != "x" {
		t.Errorf("round-trip mismatch: %v", got)
	}

	// Verify it's indented with 2 spaces
	if !bytes.Contains(data, []byte("  \"gid\"")) {
		t.Errorf("expected 2-space indentation, got: %s", data)
	}
}

func TestRenderEmptyGidReturnsEmpty(t *testing.T) {
	raw := json.RawMessage(`{"name":"no gid"}`)
	gid, data, err := Render(raw)

	if err != nil {
		t.Errorf("expected no error for empty gid, got: %v", err)
	}
	if gid != "" {
		t.Errorf("expected empty gid, got %q", gid)
	}
	if data != nil {
		t.Errorf("expected nil data, got %v", data)
	}
}

func TestRenderInvalidJSONErrors(t *testing.T) {
	raw := json.RawMessage(`{invalid json}`)
	gid, data, err := Render(raw)

	if err == nil {
		t.Fatalf("expected error for invalid JSON, got nil")
	}
	if gid != "" {
		t.Errorf("expected empty gid on error, got %q", gid)
	}
	if data != nil {
		t.Errorf("expected nil data on error, got %v", data)
	}
}
