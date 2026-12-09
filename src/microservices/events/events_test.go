package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type publishedMessage struct {
	topic string
	key   []byte
	value []byte
}

type fakePublisher struct {
	messages []publishedMessage
	result   publishResult
	err      error
}

func (p *fakePublisher) Publish(_ context.Context, topic string, key []byte, value []byte) (publishResult, error) {
	p.messages = append(p.messages, publishedMessage{topic: topic, key: key, value: value})
	return p.result, p.err
}

func newTestHandler(publisher eventPublisher) *eventsHandler {
	return &eventsHandler{
		publisher: publisher,
		now:       func() time.Time { return time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC) },
		newID:     func() (string, error) { return "event-123", nil },
	}
}

func TestCreateEvents(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		topic   string
		kind    string
		payload string
	}{
		{name: "movie", path: "/api/events/movie", topic: "movie-events", kind: "movie", payload: `{"movie_id":1,"title":"Inception","action":"viewed","user_id":7}`},
		{name: "user", path: "/api/events/user", topic: "user-events", kind: "user", payload: `{"user_id":7,"username":"test","action":"logged_in","timestamp":"2026-12-09T10:00:00Z"}`},
		{name: "payment", path: "/api/events/payment", topic: "payment-events", kind: "payment", payload: `{"payment_id":3,"user_id":7,"amount":9.99,"status":"completed","timestamp":"2026-12-09T10:00:00Z"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			publisher := &fakePublisher{result: publishResult{partition: 0, offset: 42}}
			handler := newTestHandler(publisher)
			mux := http.NewServeMux()
			handler.registerRoutes(mux)

			request := httptest.NewRequest(http.MethodPost, tt.path, bytes.NewBufferString(tt.payload))
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)

			if response.Code != http.StatusCreated {
				t.Fatalf("unexpected status %d: %s", response.Code, response.Body.String())
			}
			var body eventResponse
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if body.Status != "success" || body.Partition != 0 || body.Offset != 42 {
				t.Fatalf("unexpected publish result: %+v", body)
			}
			if body.Event.ID != "event-123" || body.Event.Type != tt.kind {
				t.Fatalf("unexpected event: %+v", body.Event)
			}
			if !body.Event.Timestamp.Equal(handler.now()) {
				t.Fatalf("unexpected timestamp: %s", body.Event.Timestamp)
			}
			if string(body.Event.Payload) != tt.payload {
				t.Fatalf("payload changed: %s", body.Event.Payload)
			}
			if len(publisher.messages) != 1 {
				t.Fatalf("published %d messages, want 1", len(publisher.messages))
			}
			message := publisher.messages[0]
			if message.topic != tt.topic || string(message.key) != "event-123" {
				t.Fatalf("unexpected Kafka message: %+v", message)
			}
			var publishedEvent event
			if err := json.Unmarshal(message.value, &publishedEvent); err != nil {
				t.Fatalf("decode published event: %v", err)
			}
			if publishedEvent.ID != body.Event.ID || publishedEvent.Type != body.Event.Type {
				t.Fatalf("published event differs from response: %+v", publishedEvent)
			}
		})
	}
}

func TestCreateEventValidation(t *testing.T) {
	tests := []struct {
		name    string
		path    string
		payload string
	}{
		{name: "invalid JSON", path: "/api/events/movie", payload: `{"movie_id":`},
		{name: "not an object", path: "/api/events/movie", payload: `[]`},
		{name: "multiple values", path: "/api/events/movie", payload: `{} {}`},
		{name: "missing required field", path: "/api/events/movie", payload: `{"movie_id":1,"title":"Inception"}`},
		{name: "null required field", path: "/api/events/user", payload: `{"user_id":7,"action":null,"timestamp":"2026-12-09T10:00:00Z"}`},
		{name: "missing amount", path: "/api/events/payment", payload: `{"payment_id":3,"user_id":7,"status":"completed","timestamp":"2026-12-09T10:00:00Z"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			publisher := &fakePublisher{}
			handler := newTestHandler(publisher)
			mux := http.NewServeMux()
			handler.registerRoutes(mux)
			request := httptest.NewRequest(http.MethodPost, tt.path, bytes.NewBufferString(tt.payload))
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)

			if response.Code != http.StatusBadRequest {
				t.Fatalf("unexpected status %d: %s", response.Code, response.Body.String())
			}
			if len(publisher.messages) != 0 {
				t.Fatal("invalid event was published")
			}
		})
	}
}

func TestCreateEventPublishFailure(t *testing.T) {
	publisher := &fakePublisher{err: errors.New("Kafka unavailable")}
	handler := newTestHandler(publisher)
	mux := http.NewServeMux()
	handler.registerRoutes(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/events/movie", bytes.NewBufferString(`{"movie_id":1,"title":"Inception","action":"viewed"}`))
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unexpected status %d: %s", response.Code, response.Body.String())
	}
}

func TestHealthAndMethodNotAllowed(t *testing.T) {
	handler := newTestHandler(&fakePublisher{})
	mux := http.NewServeMux()
	handler.registerRoutes(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/events/health", nil))
	if response.Code != http.StatusOK || response.Body.String() != `{"status":true}` {
		t.Fatalf("unexpected health response %d: %s", response.Code, response.Body.String())
	}

	response = httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/events/movie", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("unexpected method response: %d", response.Code)
	}
}
