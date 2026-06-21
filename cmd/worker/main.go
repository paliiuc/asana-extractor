package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"

	"github.com/paliiuc/asana-extractor/internal/asana"
	"github.com/paliiuc/asana-extractor/internal/config"
	"github.com/paliiuc/asana-extractor/internal/objstore"
	"github.com/paliiuc/asana-extractor/internal/queue"
	"github.com/paliiuc/asana-extractor/internal/ratelimit"
	"github.com/paliiuc/asana-extractor/internal/worker"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if err := cfg.ValidateWorker(); err != nil {
		log.Fatalf("config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Redis — used for distributed rate-limit gate.
	redisOpt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		log.Fatalf("redis parse url: %v", err)
	}
	rdb := redis.NewClient(redisOpt)
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping: %v", err)
	}
	gate := ratelimit.New(rdb)

	// Asana client — full fields + rate-limit gate.
	client := asana.New(asana.Config{
		BaseURL:       cfg.BaseURL,
		Token:         cfg.Token,
		PageLimit:     cfg.PageLimit,
		UserFields:    cfg.UserFields,
		ProjectFields: cfg.ProjectFields,
		RetryMax:      cfg.RetryMax,
		RetryWaitMin:  cfg.RetryWaitMin,
		RetryWaitMax:  cfg.RetryWaitMax,
		Limiter:       gate,
	})

	// Object store — verifies/creates the bucket.
	sink, err := objstore.New(ctx, objstore.Config{
		Endpoint:  cfg.S3Endpoint,
		AccessKey: cfg.S3AccessKey,
		SecretKey: cfg.S3SecretKey,
		Bucket:    cfg.S3Bucket,
		UseSSL:    cfg.S3UseSSL,
	})
	if err != nil {
		log.Fatalf("objstore: %v", err)
	}

	// AMQP.
	conn, err := amqp.Dial(cfg.RabbitMQURL)
	if err != nil {
		log.Fatalf("amqp dial: %v", err)
	}
	defer conn.Close()

	// Open a dedicated channel for topology setup (idempotent declaration).
	chSetup, err := conn.Channel()
	if err != nil {
		log.Fatalf("amqp channel (setup): %v", err)
	}
	if err := queue.Setup(chSetup); err != nil {
		log.Fatalf("queue setup: %v", err)
	}
	chSetup.Close()

	// Each consumer MUST have its own channel — amqp091-go channels are NOT
	// safe for concurrent use. Sharing one channel across goroutines can
	// interleave frames, and per-consumer Qos(global=false) clobbers a shared
	// channel's prefetch. Give each consumer its own exclusive channel.
	chUsers, err := conn.Channel()
	if err != nil {
		log.Fatalf("amqp channel (users): %v", err)
	}
	defer chUsers.Close()

	chProjects, err := conn.Channel()
	if err != nil {
		log.Fatalf("amqp channel (projects): %v", err)
	}
	defer chProjects.Close()

	w := worker.New(client, sink, cfg.S3Prefix)

	// Run two consumers concurrently — one per queue — both dispatching to
	// w.Handle. A derived context lets the first failure cancel the other.
	// No external dependencies: stdlib context + sync.WaitGroup + error chan.
	consumeCtx, cancelConsume := context.WithCancel(ctx)
	defer cancelConsume()

	errCh := make(chan error, 2)
	var wg sync.WaitGroup

	type consumerSpec struct {
		ch        *amqp.Channel
		queueName string
	}
	consumers := []consumerSpec{
		{chUsers, queue.QueueUsers},
		{chProjects, queue.QueueProjects},
	}
	for _, spec := range consumers {
		spec := spec // capture loop variable
		wg.Add(1)
		go func() {
			defer wg.Done()
			cons := queue.NewConsumer(spec.ch, spec.queueName, cfg.WorkerPrefetch, cfg.WorkerRetryMax)
			if err := cons.Consume(consumeCtx, w.Handle); err != nil {
				errCh <- err
				cancelConsume() // tear down the other consumer
			}
		}()
	}

	wg.Wait()
	close(errCh)

	// Collect the first error (if any). ctx.Err() means clean signal shutdown.
	for e := range errCh {
		if e != nil {
			log.Fatalf("worker: consumer error: %v", e)
		}
	}
	log.Println("worker: shutdown complete")
}
