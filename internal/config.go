package internal

import (
	"os"
	"strings"
)

type Config struct {
	DatabaseURL   string
	Broker        string
	Topics        []string
	ConsumerGroup string
	Hostname      string
}

func Load() Config {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown-host"
	}

	topicsEnv := getEnv("KAFKA_TOPICS", "Pokemon")
	parts := strings.Split(topicsEnv, ",")

	var topics []string
	for _, part := range parts {
		topic := strings.TrimSpace(part)
		if topic != "" {
			topics = append(topics, topic)
		}
	}

	return Config{
		DatabaseURL:   getEnv("DATABASE_URL", "postgres://fluss:fluss_secret@postgres:5432/pokemon_db?sslmode=disable"),
		Broker:        getEnv("BROKER", "kafka:9092"),
		Topics:        topics,
		ConsumerGroup: getEnv("CONSUMER_GROUP", "pokemon-fans"),
		Hostname:      hostname,
	}
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
