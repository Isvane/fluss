package main

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/IBM/sarama"
	"github.com/Isvane/fluss/internal"
	"github.com/Isvane/fluss/persistence"
)

func main() {
	cfg := internal.Load()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, err := internal.NewStore(ctx, cfg.DatabaseURL)
	if err != nil {
		slog.Error("Database initialization failed", slog.Any("error", err))
		os.Exit(1)
	}
	defer store.Close()

	slog.Info("Configured to connect to Kafka", slog.String("broker", cfg.Broker))

	for _, topic := range cfg.Topics {
		if err := persistence.EnsureTopic(cfg.Broker, topic, 3, 1); err != nil {
			slog.Error("Error creating topic", slog.Any("error", err))
		}
	}

	wg := &sync.WaitGroup{}

	producer, err := persistence.NewProducer(cfg.Broker, wg)
	if err != nil {
		slog.Error("Producer error", slog.Any("error", err))
		os.Exit(1)
	}

	consumerGroup, err := persistence.StartConsumer(ctx, cfg.Broker, cfg.ConsumerGroup, cfg.Topics, store, wg)
	if err != nil {
		slog.Error("Consumer error", slog.Any("error", err))
		os.Exit(1)
	}
	defer consumerGroup.Close()

	slog.Info("Sarama consumer up and running...")

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	go readCLIInput(producer, cfg.Topics, cfg.Hostname, sigchan)

	<-sigchan
	slog.Info("Shutting down...")

	cancel()
	producer.AsyncClose()
	wg.Wait()
}

func readCLIInput(producer sarama.AsyncProducer, topics []string, hostname string, sigchan chan<- os.Signal) {
	if len(topics) == 0 {
		slog.Error("Zero topics provided")
		sigchan <- syscall.SIGINT
		return
	}

	var currTopic = topics[0]

	scanner := bufio.NewScanner(os.Stdin)
	fmt.Printf("Current topic: %s\n", currTopic)
	fmt.Println("Enter message (or type 'quit' to exit): ")
	os.Stdout.Sync()

	for scanner.Scan() {
		input := scanner.Text()

		if input == "" {
			fmt.Print("Enter message: ")
			os.Stdout.Sync()
			continue
		}

		if input == "quit" || input == "exit" {
			sigchan <- syscall.SIGINT
			return
		}

		if input == "/list" {
			fmt.Println("Topics list: ")
			for id, topic := range topics {
				fmt.Printf("%x. %s\n", id+1, topic)
			}
			continue
		}

		if strings.HasPrefix(input, "/topic ") {
			var trimmedInput = strings.TrimPrefix(input, "/topic ")
			var cleaned = strings.TrimSpace(trimmedInput)

			if slices.Contains(topics, cleaned) {
				currTopic = cleaned
				fmt.Printf("Switched to topic: %s", cleaned)
				continue
			} else {
				slog.Error("Invalid topics")
				fmt.Printf("%s\n", strings.Join(topics, ", "))
				continue
			}
		}

		msg := persistence.BuildMessage(currTopic, hostname, input)
		producer.Input() <- msg
		slog.Info("Pushed to channel", slog.String("topic", currTopic))

		fmt.Println("Enter message: ")
		os.Stdout.Sync()
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "Failed to read input:", err)
	}
}
