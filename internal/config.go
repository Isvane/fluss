package internal

import "os"

type Config struct {
	DatabaseURL   string
	Broker        string
	Topic         string
	ConsumerGroup string
	Hostname      string
}

func Load() Config {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown-host"
	}

	return Config{
		DatabaseURL:   getEnv("DATABASE_URL", "postgres://fluss:fluss_secret@postgres:5432/pokemon_db?sslmode=disable"),
		Broker:        getEnv("BROKER", "kafka:9092"),
		Topic:         getEnv("KAFKA_TOPIC", "Pokemon"),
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
