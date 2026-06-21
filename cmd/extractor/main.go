package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/paliiuc/asana-extractor/internal/asana"
	"github.com/paliiuc/asana-extractor/internal/config"
	"github.com/paliiuc/asana-extractor/internal/extract"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	client := asana.New(asana.Config{
		BaseURL:       cfg.BaseURL,
		Token:         cfg.Token,
		PageLimit:     cfg.PageLimit,
		UserFields:    cfg.UserFields,
		ProjectFields: cfg.ProjectFields,
		RetryMax:      cfg.RetryMax,
		RetryWaitMin:  cfg.RetryWaitMin,
		RetryWaitMax:  cfg.RetryWaitMax,
	})

	ex := extract.New(client, cfg.OutputDir)

	// Cancel the context on SIGINT/SIGTERM so an in-flight run can unwind.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.ExtractInterval > 0 {
		log.Printf("starting extractor (interval=%s); press Ctrl-C to stop", cfg.ExtractInterval)
	}
	if err := runLoop(ctx, cfg.ExtractInterval, ex.Run); err != nil {
		log.Fatalf("extract: %v", err)
	}
	log.Println("extractor stopped")
}

// runLoop runs `run` once immediately, then once every interval until ctx is
// cancelled. A non-positive interval means run exactly once and return.
func runLoop(ctx context.Context, interval time.Duration, run func(context.Context) error) error {
	if err := run(ctx); err != nil {
		return err
	}
	if interval <= 0 {
		return nil
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := run(ctx); err != nil {
				return err
			}
		}
	}
}
