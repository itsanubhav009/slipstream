// Package config reads settings from the environment, with defaults that match docker-compose.yml.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

func String(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func List(key, def string) []string { return strings.Split(String(key, def), ",") }

func Int(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return v
	}
	return def
}

func Duration(key string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(key)); err == nil {
		return v
	}
	return def
}

type Common struct {
	Brokers       []string
	Topic         string
	AlertsTopic   string
	LateTopic     string
	RejectedTopic string
	DatabaseURL   string
	RedisAddr     string
	OpenSearchURL string
	HistoryIndex  string
}

func Load() Common {
	return Common{
		Brokers:       List("KAFKA_BROKERS", "localhost:19092"),
		Topic:         String("TELEMETRY_TOPIC", "telemetry"),
		AlertsTopic:   String("ALERTS_TOPIC", "alerts"),
		LateTopic:     String("LATE_TOPIC", "telemetry.late"),
		RejectedTopic: String("REJECTED_TOPIC", "telemetry.rejected"),
		DatabaseURL:   String("DATABASE_URL", "postgres://slipstream:slipstream@localhost:5432/slipstream"),
		RedisAddr:     String("REDIS_ADDR", "localhost:6379"),
		OpenSearchURL: String("OPENSEARCH_URL", "http://localhost:9200"),
		HistoryIndex:  String("HISTORY_INDEX", "telemetry"),
	}
}
