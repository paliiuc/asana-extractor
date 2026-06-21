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
