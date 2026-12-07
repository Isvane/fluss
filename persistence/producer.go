package persistence

import (
	_ "embed"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/IBM/sarama"
)

//go:embed pokemon_names.txt
var rawPokemonNames string

//go:embed digimon_names.txt
var rawDigimonNames string

var keyList = rawPokemonNames + rawDigimonNames

var knownKeys = func() map[string]struct{} {
	lines := strings.Fields(keyList)
	m := make(map[string]struct{}, len(lines))
	for _, name := range lines {
		m[name] = struct{}{}
	}
	return m
}()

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
	tokens := strings.FieldsFunc(strings.ToLower(input), func(r rune) bool {
		return !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-')
	})

	for _, token := range tokens {
		if _, ok := knownKeys[token]; ok {
			return sarama.StringEncoder(token)
		}
	}
	return nil
}
