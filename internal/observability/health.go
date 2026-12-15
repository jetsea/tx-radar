package observability

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"
)

// HealthChecker runs health checks.
type HealthChecker struct {
	checks map[string]func(ctx context.Context) error
}

// NewHealthChecker creates a health checker.
func NewHealthChecker() *HealthChecker {
	return &HealthChecker{
		checks: make(map[string]func(ctx context.Context) error),
	}
}

// Register registers a check.
func (h *HealthChecker) Register(name string, check func(ctx context.Context) error) {
	h.checks[name] = check
}

// Start starts the health check server.
func (h *HealthChecker) Start(ctx context.Context, addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", h.handleHealth) // liveness check
	mux.HandleFunc("/ready", h.handleReady)   // readiness check

	server := &http.Server{
		Addr:    addr,
		Handler: mux,
	}

	go func() {
		<-ctx.Done()
		server.Shutdown(context.Background())
	}()

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("⚠️ Health check server error: %v", err)
	}

	return nil
}

// handleHealth is the liveness check: returns 200 as long as the process is alive.
func (h *HealthChecker) handleHealth(rw http.ResponseWriter, r *http.Request) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(http.StatusOK)
	json.NewEncoder(rw).Encode(map[string]string{ //encode map to json and write to response
		"status": "alive",
		"time":   time.Now().Format(time.RFC3339),
	})
}

// handleReady is the readiness check: returns 200 only when all registered checks pass.
func (h *HealthChecker) handleReady(rw http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	results := make(map[string]string)
	allOK := true

	for name, check := range h.checks {
		if err := check(ctx); err != nil {
			results[name] = "FAIL: " + err.Error()
			allOK = false
		} else {
			results[name] = "OK"
		}
	}

	rw.Header().Set("Content-Type", "application/json")
	if allOK {
		rw.WriteHeader(http.StatusOK)
		results["status"] = "ready"
	} else {
		rw.WriteHeader(http.StatusServiceUnavailable)
		results["status"] = "not ready"
	}
	json.NewEncoder(rw).Encode(results)
}
