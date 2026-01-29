package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	config := kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		StartOffset:    kafka.LastOffset,
		CommitInterval: time.Second,
		MinBytes:       1,
		MaxBytes:       10e6,
		MaxWait:        time.Second,
	}

	r := kafka.NewReader(config)
	return &Consumer{reader: r}
}

func (c *Consumer) Consume(ctx context.Context, handler func(ctx context.Context, msg []byte) error) error {
	for {
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("kafka read error: %w", err)
		}

		if err := handler(ctx, m.Value); err != nil {
			// Пока просто логируем через возврат ошибки — при необходимости
			// можно добавить retry/DLQ.
			return fmt.Errorf("handler error: %w", err)
		}
	}
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
