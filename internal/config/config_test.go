package config

import (
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Token != "tok" {
		t.Errorf("Token = %q, want tok", cfg.Token)
	}
	if cfg.BaseURL != "https://app.asana.com/api/1.0" {
		t.Errorf("BaseURL = %q", cfg.BaseURL)
	}
	if cfg.PageLimit != 100 {
		t.Errorf("PageLimit = %d, want 100", cfg.PageLimit)
	}
	if cfg.RetryMax != 5 {
		t.Errorf("RetryMax = %d, want 5", cfg.RetryMax)
	}
	if cfg.RetryWaitMin != time.Second {
		t.Errorf("RetryWaitMin = %v, want 1s", cfg.RetryWaitMin)
	}
	if cfg.RetryWaitMax != 30*time.Second {
		t.Errorf("RetryWaitMax = %v, want 30s", cfg.RetryWaitMax)
	}
	if cfg.OutputDir != "output" {
		t.Errorf("OutputDir = %q, want output", cfg.OutputDir)
	}
	if cfg.ExtractInterval != 0 {
		t.Errorf("ExtractInterval = %v, want 0", cfg.ExtractInterval)
	}
}

func TestLoadMissingTokenErrors(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for missing ASANA_TOKEN")
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	t.Setenv("ASANA_PAGE_LIMIT", "25")
	t.Setenv("ASANA_RETRY_WAIT_MIN", "2s")
	t.Setenv("EXTRACT_INTERVAL", "10s")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.PageLimit != 25 {
		t.Errorf("PageLimit = %d, want 25", cfg.PageLimit)
	}
	if cfg.RetryWaitMin != 2*time.Second {
		t.Errorf("RetryWaitMin = %v, want 2s", cfg.RetryWaitMin)
	}
	if cfg.ExtractInterval != 10*time.Second {
		t.Errorf("ExtractInterval = %v, want 10s", cfg.ExtractInterval)
	}
}

func TestLoadBadDurationErrors(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	t.Setenv("ASANA_RETRY_WAIT_MIN", "notaduration")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for bad duration")
	}
}

func TestLoadBadPageLimitErrors(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	t.Setenv("ASANA_PAGE_LIMIT", "notanint")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for non-integer ASANA_PAGE_LIMIT")
	}
}

func TestLoadPageLimitClamp(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"0", 1},
		{"200", 100},
		{"50", 50},
	}
	for _, c := range cases {
		t.Run(c.in, func(t *testing.T) {
			t.Setenv("ASANA_TOKEN", "tok")
			t.Setenv("ASANA_PAGE_LIMIT", c.in)
			cfg, err := Load()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if cfg.PageLimit != c.want {
				t.Errorf("PageLimit = %d, want %d", cfg.PageLimit, c.want)
			}
		})
	}
}

// Phase 3: orchestrator/worker config tests

func TestLoadPhase3Defaults(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.RabbitMQURL != "amqp://guest:guest@localhost:5672/" {
		t.Errorf("RabbitMQURL = %q, want amqp://guest:guest@localhost:5672/", cfg.RabbitMQURL)
	}
	if cfg.S3Endpoint != "localhost:9000" {
		t.Errorf("S3Endpoint = %q, want localhost:9000", cfg.S3Endpoint)
	}
	if cfg.S3Bucket != "asana-extractor" {
		t.Errorf("S3Bucket = %q, want asana-extractor", cfg.S3Bucket)
	}
	if cfg.RedisURL != "redis://localhost:6379/0" {
		t.Errorf("RedisURL = %q, want redis://localhost:6379/0", cfg.RedisURL)
	}
	if cfg.S3UseSSL != false {
		t.Errorf("S3UseSSL = %v, want false", cfg.S3UseSSL)
	}
	if cfg.WorkerPrefetch != 16 {
		t.Errorf("WorkerPrefetch = %d, want 16", cfg.WorkerPrefetch)
	}
	if cfg.WorkerRetryMax != 5 {
		t.Errorf("WorkerRetryMax = %d, want 5", cfg.WorkerRetryMax)
	}
}

func TestValidateWorkerRequiresS3Creds(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")

	// Missing both keys — should error
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected Load error: %v", err)
	}
	if err := cfg.ValidateWorker(); err == nil {
		t.Fatal("expected ValidateWorker to error when S3AccessKey/S3SecretKey are empty")
	}

	// Only AccessKey set — should still error (SecretKey missing)
	t.Setenv("S3_ACCESS_KEY", "access")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("unexpected Load error: %v", err)
	}
	if err := cfg.ValidateWorker(); err == nil {
		t.Fatal("expected ValidateWorker to error when S3SecretKey is empty")
	}

	// Both set — should succeed
	t.Setenv("S3_SECRET_KEY", "secret")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("unexpected Load error: %v", err)
	}
	if err := cfg.ValidateWorker(); err != nil {
		t.Errorf("unexpected ValidateWorker error with creds set: %v", err)
	}
}

func TestValidateOrchestratorOK(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")

	// Default RabbitMQURL is set — should succeed
	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected Load error: %v", err)
	}
	if err := cfg.ValidateOrchestrator(); err != nil {
		t.Errorf("unexpected ValidateOrchestrator error with default URL: %v", err)
	}

	// Explicitly empty RabbitMQURL — should error
	cfg.RabbitMQURL = ""
	if err := cfg.ValidateOrchestrator(); err == nil {
		t.Fatal("expected ValidateOrchestrator to error when RabbitMQURL is empty")
	}
}

func TestLoadParsesBoolAndIntOverrides(t *testing.T) {
	t.Setenv("ASANA_TOKEN", "tok")
	t.Setenv("S3_USE_SSL", "true")
	t.Setenv("WORKER_PREFETCH", "8")
	t.Setenv("WORKER_RETRY_MAX", "2")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.S3UseSSL != true {
		t.Errorf("S3UseSSL = %v, want true", cfg.S3UseSSL)
	}
	if cfg.WorkerPrefetch != 8 {
		t.Errorf("WorkerPrefetch = %d, want 8", cfg.WorkerPrefetch)
	}
	if cfg.WorkerRetryMax != 2 {
		t.Errorf("WorkerRetryMax = %d, want 2", cfg.WorkerRetryMax)
	}

	// Non-int WORKER_PREFETCH should cause Load to error
	t.Setenv("WORKER_PREFETCH", "notanint")
	if _, err := Load(); err == nil {
		t.Fatal("expected error for non-integer WORKER_PREFETCH")
	}
}
