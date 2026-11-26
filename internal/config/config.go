// Package config loads application configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
)

// Config holds all runtime configuration for the API.
type Config struct {
	HTTPAddr     string
	DatabaseURL  string
	DBMaxConns   int32
	KafkaBrokers string // comma-separated; empty disables event publishing
	KafkaTopic   string
}

// Load reads configuration from the environment. Only DATABASE_URL is
// required; everything else has a sensible development default.
func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:     envOr("HTTP_ADDR", ":8080"),
		DatabaseURL:  os.Getenv("DATABASE_URL"),
		DBMaxConns:   10,
		KafkaBrokers: os.Getenv("KAFKA_BROKERS"),
		KafkaTopic:   envOr("KAFKA_TOPIC", "submissions"),
	}
	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL must be set")
	}

	if raw := os.Getenv("DB_MAX_CONNS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("DB_MAX_CONNS must be a positive integer, got %q", raw)
		}
		cfg.DBMaxConns = int32(n)
	}
	return cfg, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
