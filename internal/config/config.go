package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	Token           string
	BaseURL         string
	UserFields      string
	ProjectFields   string
	PageLimit       int
	RetryMax        int
	RetryWaitMin    time.Duration
	RetryWaitMax    time.Duration
	OutputDir       string
	ExtractInterval time.Duration // 0 = run once

	// Phase 3: orchestrator/worker config
	RabbitMQURL    string
	S3Endpoint     string
	S3AccessKey    string
	S3SecretKey    string
	S3Bucket       string
	S3UseSSL       bool
	S3Prefix       string
	RedisURL       string
	WorkerPrefetch int
	WorkerRetryMax int
}

func Load() (*Config, error) {
	_ = godotenv.Load() // no-op if .env is absent; real env vars still apply

	token := os.Getenv("ASANA_TOKEN")
	if token == "" {
		return nil, fmt.Errorf("ASANA_TOKEN is required")
	}

	pageLimit, err := getEnvInt("ASANA_PAGE_LIMIT", 100)
	if err != nil {
		return nil, err
	}
	if pageLimit < 1 {
		pageLimit = 1
	} else if pageLimit > 100 {
		pageLimit = 100
	}

	retryMax, err := getEnvInt("ASANA_RETRY_MAX", 5)
	if err != nil {
		return nil, err
	}
	retryWaitMin, err := getEnvDuration("ASANA_RETRY_WAIT_MIN", time.Second)
	if err != nil {
		return nil, err
	}
	retryWaitMax, err := getEnvDuration("ASANA_RETRY_WAIT_MAX", 30*time.Second)
	if err != nil {
		return nil, err
	}
	interval, err := getEnvDuration("EXTRACT_INTERVAL", 0)
	if err != nil {
		return nil, err
	}

	s3UseSSL, err := getEnvBool("S3_USE_SSL", false)
	if err != nil {
		return nil, err
	}
	workerPrefetch, err := getEnvInt("WORKER_PREFETCH", 16)
	if err != nil {
		return nil, err
	}
	workerRetryMax, err := getEnvInt("WORKER_RETRY_MAX", 5)
	if err != nil {
		return nil, err
	}

	return &Config{
		Token:           token,
		BaseURL:         getEnv("ASANA_BASE_URL", "https://app.asana.com/api/1.0"),
		UserFields:      getEnv("ASANA_USER_FIELDS", "name,email,photo,workspaces"),
		ProjectFields:   getEnv("ASANA_PROJECT_FIELDS", "name,archived,color,notes,owner,created_at,modified_at,team,workspace"),
		PageLimit:       pageLimit,
		RetryMax:        retryMax,
		RetryWaitMin:    retryWaitMin,
		RetryWaitMax:    retryWaitMax,
		OutputDir:       getEnv("OUTPUT_DIR", "output"),
		ExtractInterval: interval,

		RabbitMQURL:    getEnv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
		S3Endpoint:     getEnv("S3_ENDPOINT", "localhost:9000"),
		S3AccessKey:    getEnv("S3_ACCESS_KEY", ""),
		S3SecretKey:    getEnv("S3_SECRET_KEY", ""),
		S3Bucket:       getEnv("S3_BUCKET", "asana-extractor"),
		S3UseSSL:       s3UseSSL,
		S3Prefix:       getEnv("S3_PREFIX", ""),
		RedisURL:       getEnv("REDIS_URL", "redis://localhost:6379/0"),
		WorkerPrefetch: workerPrefetch,
		WorkerRetryMax: workerRetryMax,
	}, nil
}

// ValidateOrchestrator checks that config fields required by the orchestrator binary are set.
func (c *Config) ValidateOrchestrator() error {
	if c.RabbitMQURL == "" {
		return fmt.Errorf("RABBITMQ_URL is required")
	}
	return nil
}

// ValidateWorker checks that config fields required by the worker binary are set.
func (c *Config) ValidateWorker() error {
	if c.RabbitMQURL == "" {
		return fmt.Errorf("RABBITMQ_URL is required")
	}
	if c.S3AccessKey == "" {
		return fmt.Errorf("S3_ACCESS_KEY is required")
	}
	if c.S3SecretKey == "" {
		return fmt.Errorf("S3_SECRET_KEY is required")
	}
	if c.RedisURL == "" {
		return fmt.Errorf("REDIS_URL is required")
	}
	return nil
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getEnvInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func getEnvBool(key string, def bool) (bool, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return b, nil
}

func getEnvDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}
