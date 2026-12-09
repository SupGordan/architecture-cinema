package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"
)

const maxEventBodySize = 1 << 20

type eventRoute struct {
	kind           string
	path           string
	topic          string
	requiredFields []string
}

var eventRoutes = []eventRoute{
	{kind: "movie", path: "/api/events/movie", topic: "movie-events", requiredFields: []string{"movie_id", "title", "action"}},
	{kind: "user", path: "/api/events/user", topic: "user-events", requiredFields: []string{"user_id", "action", "timestamp"}},
	{kind: "payment", path: "/api/events/payment", topic: "payment-events", requiredFields: []string{"payment_id", "user_id", "amount", "status", "timestamp"}},
}

type event struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Timestamp time.Time       `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}

type eventResponse struct {
	Status    string `json:"status"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Event     event  `json:"event"`
}

type publishResult struct {
	partition int
	offset    int64
}

type eventPublisher interface {
	Publish(ctx context.Context, topic string, key []byte, value []byte) (publishResult, error)
}

type eventsHandler struct {
	publisher eventPublisher
	now       func() time.Time
	newID     func() (string, error)
}

func newEventsHandler(publisher eventPublisher) *eventsHandler {
	return &eventsHandler{
		publisher: publisher,
		now:       time.Now,
		newID:     newEventID,
	}
}

func (h *eventsHandler) registerRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/events/health", handleHealth)
	for _, route := range eventRoutes {
		mux.HandleFunc("POST "+route.path, h.createEvent(route))
	}
}

func handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"status": true})
}

func (h *eventsHandler) createEvent(route eventRoute) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		payload, err := decodePayload(w, r, route.requiredFields)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}

		id, err := h.newID()
		if err != nil {
			log.Printf("Generating event ID: %v", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not create event"})
			return
		}

		createdEvent := event{
			ID:        id,
			Type:      route.kind,
			Timestamp: h.now().UTC(),
			Payload:   payload,
		}
		message, err := json.Marshal(createdEvent)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not encode event"})
			return
		}

		publishCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		result, err := h.publisher.Publish(publishCtx, route.topic, []byte(id), message)
		if err != nil {
			log.Printf("Publishing %s event %s to %s: %v", route.kind, id, route.topic, err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "could not publish event to Kafka"})
			return
		}

		log.Printf("Published %s event %s to topic=%s partition=%d offset=%d", route.kind, id, route.topic, result.partition, result.offset)
		writeJSON(w, http.StatusCreated, eventResponse{
			Status:    "success",
			Partition: result.partition,
			Offset:    result.offset,
			Event:     createdEvent,
		})
	}
}

func decodePayload(w http.ResponseWriter, r *http.Request, requiredFields []string) (json.RawMessage, error) {
	defer r.Body.Close()
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxEventBodySize))
	var payload json.RawMessage
	if err := decoder.Decode(&payload); err != nil {
		return nil, errors.New("request body must contain valid JSON")
	}
	if err := ensureJSONEnded(decoder); err != nil {
		return nil, errors.New("request body must contain exactly one JSON object")
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return nil, errors.New("request body must be a JSON object")
	}
	for _, name := range requiredFields {
		value, exists := fields[name]
		if !exists || string(value) == "null" {
			return nil, errors.New("missing required field: " + name)
		}
	}
	return payload, nil
}

func ensureJSONEnded(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("unexpected JSON value")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		http.Error(w, `{"error":"could not encode response"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func newEventID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}
