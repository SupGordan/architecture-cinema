package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

type testBackend struct {
	server   *httptest.Server
	requests atomic.Int64
}

func newTestBackend(t *testing.T, name string) *testBackend {
	t.Helper()
	backend := &testBackend{}
	backend.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backend.requests.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "%s %s %s?%s body=%s header=%s", name, r.Method, r.URL.Path, r.URL.RawQuery, body, r.Header.Get("X-Test"))
	}))
	t.Cleanup(backend.server.Close)
	return backend
}

func TestLoadConfig(t *testing.T) {
	t.Setenv("PORT", "8000")
	t.Setenv("MONOLITH_URL", "http://monolith:8080")
	t.Setenv("MOVIES_SERVICE_URL", "http://movies-service:8081")
	t.Setenv("EVENTS_SERVICE_URL", "http://events-service:8082")
	t.Setenv("GRADUAL_MIGRATION", "true")
	t.Setenv("MOVIES_MIGRATION_PERCENT", "50")

	cfg, err := loadConfig()
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.port != 8000 || !cfg.gradualMigration || cfg.moviesMigrationPercent != 50 {
		t.Fatalf("unexpected migration config: %+v", cfg)
	}
	if cfg.monolithURL.String() != "http://monolith:8080" ||
		cfg.moviesServiceURL.String() != "http://movies-service:8081" ||
		cfg.eventsServiceURL.String() != "http://events-service:8082" {
		t.Fatalf("unexpected service URLs: %+v", cfg)
	}
}

func TestLoadConfigRejectsInvalidPercent(t *testing.T) {
	for _, value := range []string{"-1", "101", "fifty"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("MOVIES_MIGRATION_PERCENT", value)
			if _, err := loadConfig(); err == nil {
				t.Fatalf("expected error for percent %q", value)
			}
		})
	}
}

func testConfig(monolith, movies, events *testBackend) config {
	return config{
		monolithURL:      monolith.serverURL(),
		moviesServiceURL: movies.serverURL(),
		eventsServiceURL: events.serverURL(),
	}
}

func (b *testBackend) serverURL() *url.URL {
	parsed, _ := url.Parse(b.server.URL)
	return parsed
}

func TestMoviesMigrationBoundaries(t *testing.T) {
	tests := []struct {
		name             string
		gradualMigration bool
		percent          int
		randomValue      int
		wantBackend      string
	}{
		{name: "flag disabled", gradualMigration: false, percent: 100, wantBackend: "monolith"},
		{name: "zero percent", gradualMigration: true, percent: 0, wantBackend: "monolith"},
		{name: "hundred percent", gradualMigration: true, percent: 100, wantBackend: "movies"},
		{name: "below boundary", gradualMigration: true, percent: 50, randomValue: 49, wantBackend: "movies"},
		{name: "at boundary", gradualMigration: true, percent: 50, randomValue: 50, wantBackend: "monolith"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			monolith := newTestBackend(t, "monolith")
			movies := newTestBackend(t, "movies")
			events := newTestBackend(t, "events")
			cfg := testConfig(monolith, movies, events)
			cfg.gradualMigration = tt.gradualMigration
			cfg.moviesMigrationPercent = tt.percent

			handler := newProxy(cfg, func(int) int { return tt.randomValue })
			request := httptest.NewRequest(http.MethodGet, "/api/movies?id=7", nil)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)

			if response.Code != http.StatusOK {
				t.Fatalf("unexpected status: %d", response.Code)
			}
			if !strings.HasPrefix(response.Body.String(), tt.wantBackend+" ") {
				t.Fatalf("request went to wrong backend: %q", response.Body.String())
			}
		})
	}
}

func TestMoviesMigrationDistribution(t *testing.T) {
	monolith := newTestBackend(t, "monolith")
	movies := newTestBackend(t, "movies")
	events := newTestBackend(t, "events")
	cfg := testConfig(monolith, movies, events)
	cfg.gradualMigration = true
	cfg.moviesMigrationPercent = 50

	nextRandom := 0
	handler := newProxy(cfg, func(int) int {
		value := nextRandom
		nextRandom = (nextRandom + 1) % 100
		return value
	})

	for i := 0; i < 100; i++ {
		request := httptest.NewRequest(http.MethodGet, "/api/movies", nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
	}

	if got := movies.requests.Load(); got != 50 {
		t.Fatalf("movies service received %d requests, want 50", got)
	}
	if got := monolith.requests.Load(); got != 50 {
		t.Fatalf("monolith received %d requests, want 50", got)
	}
}

func TestRoutingAndRequestForwarding(t *testing.T) {
	monolith := newTestBackend(t, "monolith")
	movies := newTestBackend(t, "movies")
	events := newTestBackend(t, "events")
	cfg := testConfig(monolith, movies, events)
	cfg.gradualMigration = true
	cfg.moviesMigrationPercent = 100
	handler := newProxy(cfg, nil)

	tests := []struct {
		name        string
		method      string
		path        string
		body        string
		wantBackend string
	}{
		{name: "movie subresource", method: http.MethodGet, path: "/api/movies/health", wantBackend: "movies"},
		{name: "events", method: http.MethodPost, path: "/api/events/movie?source=test", body: `{"id":1}`, wantBackend: "events"},
		{name: "users", method: http.MethodGet, path: "/api/users", wantBackend: "monolith"},
		{name: "similar movie prefix", method: http.MethodGet, path: "/api/movies-other", wantBackend: "monolith"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			request.Header.Set("X-Test", "preserved")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)

			if response.Code != http.StatusOK {
				t.Fatalf("unexpected status: %d", response.Code)
			}
			responseBody := response.Body.String()
			if !strings.HasPrefix(responseBody, tt.wantBackend+" ") {
				t.Fatalf("request went to wrong backend: %q", responseBody)
			}
			if !strings.Contains(responseBody, "body="+tt.body) || !strings.Contains(responseBody, "header=preserved") {
				t.Fatalf("request data was not preserved: %q", responseBody)
			}
		})
	}
}

func TestHealthDoesNotRequireBackends(t *testing.T) {
	cfg := config{
		monolithURL:      &url.URL{Scheme: "http", Host: "127.0.0.1:1"},
		moviesServiceURL: &url.URL{Scheme: "http", Host: "127.0.0.1:1"},
		eventsServiceURL: &url.URL{Scheme: "http", Host: "127.0.0.1:1"},
	}
	handler := newProxy(cfg, nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/health", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("unexpected status: %d", response.Code)
	}
	if response.Body.String() != `{"status":true}` {
		t.Fatalf("unexpected body: %q", response.Body.String())
	}
}
