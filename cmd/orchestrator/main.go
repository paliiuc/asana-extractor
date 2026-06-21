package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/paliiuc/asana-extractor/internal/asana"
	"github.com/paliiuc/asana-extractor/internal/config"
	"github.com/paliiuc/asana-extractor/internal/orchestrator"
	"github.com/paliiuc/asana-extractor/internal/queue"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if err := cfg.ValidateOrchestrator(); err != nil {
		log.Fatalf("config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := amqp.Dial(cfg.RabbitMQURL)
	if err != nil {
		log.Fatalf("amqp dial: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("amqp channel: %v", err)
	}
	defer ch.Close()

	if err := queue.Setup(ch); err != nil {
		log.Fatalf("queue setup: %v", err)
	}

	// Build client with empty UserFields/ProjectFields so list calls return
	// minimal fields (gid only). Do not mutate cfg's stored fields.
	client := asana.New(asana.Config{
		BaseURL:       cfg.BaseURL,
		Token:         cfg.Token,
		PageLimit:     cfg.PageLimit,
		UserFields:    "",
		ProjectFields: "",
		RetryMax:      cfg.RetryMax,
		RetryWaitMin:  cfg.RetryWaitMin,
		RetryWaitMax:  cfg.RetryWaitMax,
		Limiter:       nil,
	})

	pub := queue.NewPublisher(ch)
	orc := orchestrator.New(client, pub)

	if cfg.ExtractInterval > 0 {
		log.Printf("starting orchestrator (interval=%s); press Ctrl-C to stop", cfg.ExtractInterval)
	}
	if err := runLoop(ctx, cfg.ExtractInterval, orc.Run); err != nil {
		log.Fatalf("orchestrator: %v", err)
	}
	log.Println("orchestrator stopped")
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
