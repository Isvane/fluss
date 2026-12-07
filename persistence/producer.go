package persistence

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

var knownKeys = []string{"pikachu", "charizard", "bulbasaur", "squirtle"}

func NewProducer(broker string, wg *sync.WaitGroup) (sarama.AsyncProducer, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true
	config.Producer.Idempotent = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Net.MaxOpenRequests = 1

	producer, err := sarama.NewAsyncProducer([]string{broker}, config)
	if err != nil {
		return nil, fmt.Errorf("error creating producer: %w", err)
	}

	wg.Add(2)
	go func() {
		defer wg.Done()
		for msg := range producer.Successes() {
			slog.Info("Message sent successfully",
				slog.String("topic", msg.Topic),
				slog.Int("partition", int(msg.Partition)),
				slog.Int64("offset", msg.Offset),
			)
		}
	}()

	go func() {
		defer wg.Done()
		for err := range producer.Errors() {
			slog.Error("Failed to send message", slog.Any("error", err))
		}
	}()

	return producer, nil
}

func BuildMessage(topic, hostname, input string) *sarama.ProducerMessage {
	return &sarama.ProducerMessage{
		Topic:     topic,
		Timestamp: time.Now(),
		Key:       extractKey(input),
		Value:     sarama.StringEncoder(input),
		Headers: []sarama.RecordHeader{
			{
				Key:   []byte("producer-host"),
				Value: []byte(hostname),
			},
		},
	}
}

func extractKey(input string) sarama.Encoder {
	lower := strings.ToLower(input)
	for _, key := range knownKeys {
		if strings.Contains(lower, key) {
			return sarama.StringEncoder(key)
		}
	}
	return nil
}
