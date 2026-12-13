// Package config reads process configuration from the environment.
package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	PostgresDSN   string
	ClickHouseDSN string // empty disables projection/analytics
	HTTPAddr      string
	LogLevel      string

	ApplyWorkersRealtime int
	ApplyWorkersBulk     int
	VisibilityTimeout    time.Duration
	MaxAttempts          int
	ShedOldestAge        time.Duration // shed CSV/JSON when oldest realtime message is older

	ClassifierProvider string // claude | baseline | sim | none
	ClassifierMode     string // drr | fifo
	ClassifierWorkers  int
	ClaudeModel        string
	ClaudeEffort       string
}

func FromEnv() Config {
	return Config{
		PostgresDSN:          env("TRIBUTARY_PG_DSN", "postgres://tributary@127.0.0.1:55432/tributary?sslmode=disable"),
		ClickHouseDSN:        env("TRIBUTARY_CH_DSN", "clickhouse://127.0.0.1:59000/default"),
		HTTPAddr:             env("TRIBUTARY_HTTP_ADDR", "127.0.0.1:8080"),
		LogLevel:             env("TRIBUTARY_LOG_LEVEL", "info"),
		ApplyWorkersRealtime: envInt("TRIBUTARY_APPLY_WORKERS_REALTIME", 8),
		ApplyWorkersBulk:     envInt("TRIBUTARY_APPLY_WORKERS_BULK", 4),
		VisibilityTimeout:    envDur("TRIBUTARY_VISIBILITY_TIMEOUT", 30*time.Second),
		MaxAttempts:          envInt("TRIBUTARY_MAX_ATTEMPTS", 5),
		ShedOldestAge:        envDur("TRIBUTARY_SHED_OLDEST_AGE", 2*time.Minute),
		ClassifierProvider:   env("TRIBUTARY_CLASSIFIER", "baseline"),
		ClassifierMode:       env("TRIBUTARY_CLASSIFIER_MODE", "drr"),
		ClassifierWorkers:    envInt("TRIBUTARY_CLASSIFIER_WORKERS", 8),
		ClaudeModel:          env("TRIBUTARY_CLAUDE_MODEL", "claude-opus-5-5"),
		ClaudeEffort:         env("TRIBUTARY_CLAUDE_EFFORT", "low"),
	}
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func envDur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}
