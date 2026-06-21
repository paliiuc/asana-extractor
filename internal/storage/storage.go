package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
)

type Writer struct {
	baseDir string
}

func New(baseDir string) *Writer {
	return &Writer{baseDir: baseDir}
}

func (w *Writer) Write(subdir string, raw json.RawMessage) error {
	var meta struct {
		Gid string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return fmt.Errorf("decode gid: %w", err)
	}
	if meta.Gid == "" {
		log.Printf("warning: skipping %s entity with empty gid", subdir)
		return nil
	}

	dir := filepath.Join(w.baseDir, subdir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", dir, err)
	}

	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", "  "); err != nil {
		return fmt.Errorf("indent gid %s: %w", meta.Gid, err)
	}

	path := filepath.Join(dir, meta.Gid+".json")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}
