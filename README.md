# fluss

This project builds on the concepts from my old project [starmie](https://github.com/Isvane/starmie), shifting from an in-memory BEAM process actor model in Gleam to distributed message streaming with Go and Apache Kafka.

## Quick Start

```bash
# Copy .env
cp .env.example .env

# Launch Kafka, Postgres & Fluss Containers
docker compose up -d

# Attach to Interactive CLI
docker attach fluss
```

## Architecture

* **Go & IBM Sarama:** Built in Go using `IBM/sarama` for Kafka cluster administration, asynchronous message production, and consumer group coordination.
* **Programmatic Topic Provisioning:** Connects via `sarama.NewClusterAdmin` on startup to ensure all configured topics (`KAFKA_TOPICS`) exist with 3 partitions and a replication factor of 1, safely ignoring `ErrTopicAlreadyExists`.
* **Idempotent Async Producer:** Configured with `Idempotent = true`, `RequiredAcks = sarama.WaitForAll`, and `MaxOpenRequests = 1` to guarantee ordered, exactly-once delivery per partition. Dedicated background goroutines drain `Successes()` and `Errors()` channels concurrently.
* **Embedded Key Extraction & Headers:** Embeds `pokemon_names.txt` and `digimon_names.txt` into the binary via `//go:embed` to build an in-memory lookup map (`knownKeys`). Outgoing messages are tokenized to extract matching entity names as the Kafka partition key, and tagged with a `producer-host` record header.
* **Consumer Group & At-Least-Once Offset Commits:** Joins the configured `CONSUMER_GROUP` starting from `OffsetOldest`. `ConsumeClaim` persists each record before calling `session.MarkMessage`, ensuring failed database writes are not committed.
* **PostgreSQL Persistence (`pgxpool`):** Stores consumed messages in `kafka_messages` (auto-initialized on startup) with headers serialized as `JSONB` and idempotent upserts (`ON CONFLICT (topic, partition, kafka_offset) DO NOTHING`) to prevent duplicates during consumer rebalances.
* **Graceful Shutdown:** Listens for `SIGINT`/`SIGTERM` (or CLI `quit`/`exit`), cancels the consumer context, calls `producer.AsyncClose()`, and blocks on a `sync.WaitGroup` until all in-flight goroutines finish before closing the database pool.

---

## CLI Commands

| Command | Description |
| --- | --- |
| `<message>` | Publish a message to the active topic (defaults to the first topic in `KAFKA_TOPICS`) |
| `/topic <name>` | Switch the active publishing topic to another configured topic |
| `/list` | List all configured topics |
| `quit` / `exit` | Trigger graceful shutdown across producer, consumer group, and Postgres pool |

---

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `BROKER` | `kafka:9092` | Kafka broker address |
| `KAFKA_TOPICS` | `Pokemon` | Comma-separated list of topics to provision and consume |
| `CONSUMER_GROUP` | `pokemon-fans` | Kafka consumer group ID |
| `DATABASE_URL` | `postgres://fluss:fluss_secret@postgres:5432/pokemon_db?sslmode=disable` | PostgreSQL connection string |
