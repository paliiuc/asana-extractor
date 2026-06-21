package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
)

// Render extracts the gid from a JSON entity and returns it along with
// the pretty-printed JSON data (2-space indentation). Returns empty gid with
// nil error if the entity has no gid field, allowing the caller to decide
// whether to skip it.
func Render(raw json.RawMessage) (string, []byte, error) {
	var meta struct {
		Gid string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return "", nil, fmt.Errorf("decode gid: %w", err)
	}
	if meta.Gid == "" {
		return "", nil, nil
	}
	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", "  "); err != nil {
		return "", nil, fmt.Errorf("indent gid %s: %w", meta.Gid, err)
	}
	return meta.Gid, buf.Bytes(), nil
}

type Writer struct {
	baseDir string
}

func New(baseDir string) *Writer {
	return &Writer{baseDir: baseDir}
}

func (w *Writer) Write(subdir string, raw json.RawMessage) error {
	gid, data, err := Render(raw)
	if err != nil {
		return err
	}
	if gid == "" {
		log.Printf("warning: skipping %s entity with empty gid", subdir)
		return nil
	}

	dir := filepath.Join(w.baseDir, subdir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}

	path := filepath.Join(dir, gid+".json")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}
