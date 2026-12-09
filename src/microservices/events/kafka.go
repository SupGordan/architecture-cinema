package main

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type kafkaProducer struct {
	writers map[string]*kafka.Writer
}

func newKafkaProducer(brokers []string) *kafkaProducer {
	writers := make(map[string]*kafka.Writer, len(eventRoutes))
	for _, route := range eventRoutes {
		writers[route.topic] = &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  route.topic,
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: false,
			WriteTimeout:           10 * time.Second,
			ReadTimeout:            10 * time.Second,
			Completion:             completePublish,
		}
	}
	return &kafkaProducer{writers: writers}
}

func (p *kafkaProducer) Publish(ctx context.Context, topic string, key []byte, value []byte) (publishResult, error) {
	writer, exists := p.writers[topic]
	if !exists {
		return publishResult{}, &unknownTopicError{topic: topic}
	}

	completion := make(chan publishResult, 1)
	message := kafka.Message{Key: key, Value: value, WriterData: completion}
	if err := writer.WriteMessages(ctx, message); err != nil {
		return publishResult{}, err
	}
	return <-completion, nil
}

func completePublish(messages []kafka.Message, err error) {
	if err != nil {
		return
	}
	for _, message := range messages {
		if completion, ok := message.WriterData.(chan publishResult); ok {
			completion <- publishResult{partition: message.Partition, offset: message.Offset}
		}
	}
}

func (p *kafkaProducer) Close() error {
	var firstError error
	for topic, writer := range p.writers {
		if err := writer.Close(); err != nil && firstError == nil {
			firstError = err
			log.Printf("Closing Kafka writer for topic %s: %v", topic, err)
		}
	}
	return firstError
}

type unknownTopicError struct {
	topic string
}

func (e *unknownTopicError) Error() string {
	return "unknown Kafka topic: " + e.topic
}

func startConsumers(ctx context.Context, brokers []string, groupID string) []*kafka.Reader {
	readers := make([]*kafka.Reader, 0, len(eventRoutes))
	for _, route := range eventRoutes {
		reader := kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          route.topic,
			GroupID:        groupID,
			StartOffset:    kafka.FirstOffset,
			MinBytes:       1,
			MaxBytes:       maxEventBodySize,
			CommitInterval: 0,
		})
		readers = append(readers, reader)
		go consumeMessages(ctx, reader)
	}
	return readers
}

func consumeMessages(ctx context.Context, reader *kafka.Reader) {
	topic := reader.Config().Topic
	log.Printf("Starting Kafka consumer for topic %s", topic)
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Printf("Stopped Kafka consumer for topic %s", topic)
				return
			}
			log.Printf("Fetching message from topic %s: %v", topic, err)
			continue
		}

		log.Printf(
			"Consumed event topic=%s partition=%d offset=%d key=%s value=%s",
			message.Topic,
			message.Partition,
			message.Offset,
			message.Key,
			message.Value,
		)
		if err := reader.CommitMessages(ctx, message); err != nil && ctx.Err() == nil {
			log.Printf("Committing offset %d for topic %s: %v", message.Offset, topic, err)
		}
	}
}
