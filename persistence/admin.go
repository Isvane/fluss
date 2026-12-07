package persistence

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
)

func EnsureTopic(broker, topicName string, partitions int32, replicationFactor int16) error {
	config := sarama.NewConfig()

	admin, err := sarama.NewClusterAdmin([]string{broker}, config)
	if err != nil {
		return fmt.Errorf("failed to create cluster admin: %w", err)
	}
	defer admin.Close()

	topicDetail := &sarama.TopicDetail{
		NumPartitions:     partitions,
		ReplicationFactor: replicationFactor,
	}

	err = admin.CreateTopic(topicName, topicDetail, false)
	if err != nil {
		if errors.Is(err, sarama.ErrTopicAlreadyExists) {
			slog.Info("Topic already exists", slog.String("topic", topicName))
			return nil
		}
		return fmt.Errorf("failed to create topic: %w", err)
	}

	slog.Info("Topic created successfully", slog.String("topic", topicName))
	return nil
}
