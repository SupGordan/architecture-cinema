package main

import (
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPort             = 8000
	defaultMonolithURL      = "http://monolith:8080"
	defaultMoviesServiceURL = "http://movies-service:8081"
	defaultEventsServiceURL = "http://events-service:8082"
	moviesPathPrefix        = "/api/movies"
	eventsPathPrefix        = "/api/events"
)

type config struct {
	port                   int
	monolithURL            *url.URL
	moviesServiceURL       *url.URL
	eventsServiceURL       *url.URL
	gradualMigration       bool
	moviesMigrationPercent int
}

type proxy struct {
	monolith               http.Handler
	moviesService          http.Handler
	eventsService          http.Handler
	gradualMigration       bool
	moviesMigrationPercent int
	randomIntn             func(int) int
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	handler := newProxy(cfg, rand.Intn)
	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.port),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	log.Printf(
		"Starting proxy on port %d (gradual migration: %t, movies traffic: %d%%)",
		cfg.port,
		cfg.gradualMigration,
		cfg.moviesMigrationPercent,
	)
	log.Fatal(server.ListenAndServe())
}

func loadConfig() (config, error) {
	port, err := envInt("PORT", defaultPort)
	if err != nil || port < 1 || port > 65535 {
		return config{}, fmt.Errorf("PORT must be an integer from 1 to 65535")
	}

	monolithURL, err := envURL("MONOLITH_URL", defaultMonolithURL)
	if err != nil {
		return config{}, err
	}
	moviesServiceURL, err := envURL("MOVIES_SERVICE_URL", defaultMoviesServiceURL)
	if err != nil {
		return config{}, err
	}
	eventsServiceURL, err := envURL("EVENTS_SERVICE_URL", defaultEventsServiceURL)
	if err != nil {
		return config{}, err
	}

	gradualMigration := false
	if value := strings.TrimSpace(os.Getenv("GRADUAL_MIGRATION")); value != "" {
		gradualMigration, err = strconv.ParseBool(value)
		if err != nil {
			return config{}, fmt.Errorf("GRADUAL_MIGRATION must be a boolean: %w", err)
		}
	}

	moviesMigrationPercent, err := envInt("MOVIES_MIGRATION_PERCENT", 0)
	if err != nil || moviesMigrationPercent < 0 || moviesMigrationPercent > 100 {
		return config{}, fmt.Errorf("MOVIES_MIGRATION_PERCENT must be an integer from 0 to 100")
	}

	return config{
		port:                   port,
		monolithURL:            monolithURL,
		moviesServiceURL:       moviesServiceURL,
		eventsServiceURL:       eventsServiceURL,
		gradualMigration:       gradualMigration,
		moviesMigrationPercent: moviesMigrationPercent,
	}, nil
}

func envInt(name string, defaultValue int) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return defaultValue, nil
	}
	return strconv.Atoi(value)
}

func envURL(name string, defaultValue string) (*url.URL, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		value = defaultValue
	}

	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, fmt.Errorf("%s must be a valid absolute HTTP(S) URL", name)
	}
	return parsed, nil
}

func newProxy(cfg config, randomIntn func(int) int) *proxy {
	if randomIntn == nil {
		randomIntn = rand.Intn
	}

	return &proxy{
		monolith:               newReverseProxy(cfg.monolithURL),
		moviesService:          newReverseProxy(cfg.moviesServiceURL),
		eventsService:          newReverseProxy(cfg.eventsServiceURL),
		gradualMigration:       cfg.gradualMigration,
		moviesMigrationPercent: cfg.moviesMigrationPercent,
		randomIntn:             randomIntn,
	}
}

func newReverseProxy(target *url.URL) *httputil.ReverseProxy {
	reverseProxy := httputil.NewSingleHostReverseProxy(target)
	reverseProxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("Proxy request %s %s to %s failed: %v", r.Method, r.URL.RequestURI(), target, err)
		http.Error(w, "Upstream service unavailable", http.StatusBadGateway)
	}
	return reverseProxy
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":true}`))
		return
	}

	switch {
	case hasPathPrefix(r.URL.Path, eventsPathPrefix):
		p.eventsService.ServeHTTP(w, r)
	case hasPathPrefix(r.URL.Path, moviesPathPrefix) && p.useMoviesService():
		p.moviesService.ServeHTTP(w, r)
	default:
		p.monolith.ServeHTTP(w, r)
	}
}

func (p *proxy) useMoviesService() bool {
	if !p.gradualMigration || p.moviesMigrationPercent == 0 {
		return false
	}
	if p.moviesMigrationPercent == 100 {
		return true
	}
	return p.randomIntn(100) < p.moviesMigrationPercent
}

func hasPathPrefix(path string, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}
