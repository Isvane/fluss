package main

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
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

	if err := persistence.EnsureTopic(cfg.Broker, cfg.Topic, 3, 1); err != nil {
		slog.Error("Error creating topic", slog.Any("error", err))
	}

	wg := &sync.WaitGroup{}

	producer, err := persistence.NewProducer(cfg.Broker, wg)
	if err != nil {
		slog.Error("Producer error", slog.Any("error", err))
		os.Exit(1)
	}

	consumerGroup, err := persistence.StartConsumer(ctx, cfg.Broker, cfg.ConsumerGroup, []string{cfg.Topic}, store, wg)
	if err != nil {
		slog.Error("Consumer error", slog.Any("error", err))
		os.Exit(1)
	}
	defer consumerGroup.Close()

	slog.Info("Sarama consumer up and running...")

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	go readCLIInput(producer, cfg.Topic, cfg.Hostname, sigchan)

	<-sigchan
	slog.Info("Shutting down...")

	cancel()
	producer.AsyncClose()
	wg.Wait()
}

func readCLIInput(producer sarama.AsyncProducer, topic, hostname string, sigchan chan<- os.Signal) {
	scanner := bufio.NewScanner(os.Stdin)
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

		msg := persistence.BuildMessage(topic, hostname, input)
		producer.Input() <- msg
		slog.Info("Pushed to channel", slog.String("msg", input))

		fmt.Println("Enter message: ")
		os.Stdout.Sync()
	}

	if err := scanner.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "Failed to read input:", err)
	}
}
