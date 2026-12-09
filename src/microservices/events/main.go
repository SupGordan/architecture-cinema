package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const (
	defaultPort         = "8082"
	defaultKafkaBrokers = "kafka:9092"
	consumerGroup       = "events-service"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	port := envOrDefault("PORT", defaultPort)
	brokers := splitBrokers(envOrDefault("KAFKA_BROKERS", defaultKafkaBrokers))
	if len(brokers) == 0 {
		return errors.New("KAFKA_BROKERS must contain at least one broker")
	}

	producer := newKafkaProducer(brokers)
	handler := newEventsHandler(producer)
	mux := http.NewServeMux()
	handler.registerRoutes(mux)

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	readers := startConsumers(ctx, brokers, consumerGroup)

	serverError := make(chan error, 1)
	go func() {
		log.Printf("Starting events service on port %s, Kafka brokers: %s", port, strings.Join(brokers, ","))
		serverError <- server.ListenAndServe()
	}()

	var runErr error
	select {
	case <-ctx.Done():
		log.Print("Shutting down events service")
	case err := <-serverError:
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = err
		}
	}

	stop()
	for _, reader := range readers {
		if err := reader.Close(); err != nil {
			log.Printf("Closing Kafka consumer for topic %s: %v", reader.Config().Topic, err)
		}
	}
	if err := producer.Close(); err != nil {
		log.Printf("Closing Kafka producer: %v", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil && runErr == nil {
		runErr = err
	}
	return runErr
}

func envOrDefault(name string, defaultValue string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return defaultValue
}

func splitBrokers(value string) []string {
	parts := strings.Split(value, ",")
	brokers := make([]string, 0, len(parts))
	for _, part := range parts {
		if broker := strings.TrimSpace(part); broker != "" {
			brokers = append(brokers, broker)
		}
	}
	return brokers
}
