package extract

import (
	"context"
	"encoding/json"
	"log"
	"path/filepath"
	"time"

	"github.com/paliiuc/asana-extractor/internal/storage"
)

type Source interface {
	Workspaces(ctx context.Context) ([]json.RawMessage, error)
	Users(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
	Projects(ctx context.Context, workspaceGID string) ([]json.RawMessage, error)
}

type Extractor struct {
	src           Source
	baseOutputDir string
	now           func() time.Time
}

func New(src Source, baseOutputDir string) *Extractor {
	return &Extractor{src: src, baseOutputDir: baseOutputDir, now: time.Now}
}

func (e *Extractor) Run(ctx context.Context) error {
	runDir := filepath.Join(e.baseOutputDir, e.now().UTC().Format("20060102T150405Z"))
	w := storage.New(runDir)

	workspaces, err := e.src.Workspaces(ctx)
	if err != nil {
		log.Printf("error: list workspaces: %v", err)
		return nil
	}
	for _, ws := range workspaces {
		if err := w.Write("workspaces", ws); err != nil {
			log.Printf("error: write workspace: %v", err)
		}
	}

	for _, ws := range workspaces {
		gid := gidOf(ws)
		if gid == "" {
			log.Printf("warning: workspace with empty gid, skipping its users/projects")
			continue
		}

		users, err := e.src.Users(ctx, gid)
		if err != nil {
			log.Printf("error: list users for workspace %s: %v", gid, err)
		} else {
			for _, u := range users {
				if err := w.Write("users", u); err != nil {
					log.Printf("error: write user: %v", err)
				}
			}
		}

		projects, err := e.src.Projects(ctx, gid)
		if err != nil {
			log.Printf("error: list projects for workspace %s: %v", gid, err)
		} else {
			for _, p := range projects {
				if err := w.Write("projects", p); err != nil {
					log.Printf("error: write project: %v", err)
				}
			}
		}
	}
	return nil
}

func gidOf(raw json.RawMessage) string {
	var meta struct {
		Gid string `json:"gid"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return ""
	}
	return meta.Gid
}
