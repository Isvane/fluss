package persistence

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/IBM/sarama"
	"github.com/Isvane/fluss/internal"
)

type MessageSaver interface {
	SaveMessage(ctx context.Context, msg internal.MessageRecord) error
}

type Consumer struct {
	store MessageSaver
}

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case message, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			headers := make(map[string]string, len(message.Headers))
			for _, header := range message.Headers {
				headers[string(header.Key)] = string(header.Value)
			}

			var msgKey *string
			if message.Key != nil {
				k := string(message.Key)
				msgKey = &k
			}

			record := internal.MessageRecord{
				Topic:     message.Topic,
				Partition: message.Partition,
				Offset:    message.Offset,
				Key:       msgKey,
				Value:     string(message.Value),
				Headers:   headers,
				Timestamp: message.Timestamp,
			}

			if err := c.store.SaveMessage(session.Context(), record); err != nil {
				slog.Error("Failed to persist message to Postgres",
					slog.Any("error", err),
					slog.Int64("offset", message.Offset),
				)
				continue
			}

			slog.Info("Message persisted to DB",
				slog.String("topic", message.Topic),
				slog.Int("partition", int(message.Partition)),
				slog.Int64("offset", message.Offset),
				slog.String("key", string(message.Key)),
				slog.String("value", string(message.Value)),
			)

			session.MarkMessage(message, "")
		case <-session.Context().Done():
			return nil
		}
	}
}

func StartConsumer(ctx context.Context, broker, group string, topics []string, store MessageSaver, wg *sync.WaitGroup) (sarama.ConsumerGroup, error) {
	config := sarama.NewConfig()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	client, err := sarama.NewConsumerGroup([]string{broker}, group, config)
	if err != nil {
		return nil, fmt.Errorf("error creating consumer group client: %w", err)
	}

	consumer := &Consumer{store: store}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			if err := client.Consume(ctx, topics, consumer); err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Error("Error from consumer", slog.Any("error", err))
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	return client, nil
}
