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
	}, nil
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
