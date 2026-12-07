package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type MessageRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       *string
	Value     string
	Headers   map[string]string
	Timestamp time.Time
}

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context, connStr string) (*Store, error) {
	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		return nil, fmt.Errorf("unable to create connection pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("unable to ping database: %w", err)
	}

	schema := `
	CREATE TABLE IF NOT EXISTS kafka_messages (
		id BIGSERIAL PRIMARY KEY,
		topic TEXT NOT NULL,
		partition INT NOT NULL,
		kafka_offset BIGINT NOT NULL,
		msg_key TEXT,
		msg_value TEXT NOT NULL,
		headers JSONB,
		msg_timestamp TIMESTAMPTZ NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		UNIQUE (topic, partition, kafka_offset)
	);`

	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to initialize schema: %w", err)
	}

	slog.Info("Connected to PostgreSQL and ensured schema exists")
	return &Store{pool: pool}, nil
}

func (s *Store) SaveMessage(ctx context.Context, msg MessageRecord) error {
	const insertQuery = `
		INSERT INTO kafka_messages (topic, partition, kafka_offset, msg_key, msg_value, headers, msg_timestamp)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (topic, partition, kafka_offset) DO NOTHING;`

	headersJSON, err := json.Marshal(msg.Headers)
	if err != nil {
		return fmt.Errorf("failed to marshal headers: %w", err)
	}

	_, err = s.pool.Exec(
		ctx,
		insertQuery,
		msg.Topic,
		msg.Partition,
		msg.Offset,
		msg.Key,
		msg.Value,
		headersJSON,
		msg.Timestamp,
	)
	return err
}

func (s *Store) Close() {
	s.pool.Close()
}
