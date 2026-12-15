package observability

import (
	"context"
	"log"
	"runtime"
	"time"

	"net/http"

	"github.com/jetsea/tx-radar/internal/config"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Observability is the observability manager.
type Observability struct {
	Config  config.ObservabilityConfig
	Metrics *Metrics
	Health  *HealthChecker
}

// New creates the observability manager.
func New(cfg config.ObservabilityConfig) (*Observability, error) {

	// 2. Metrics
	metrics := NewMetrics()

	// 3. Health checks
	health := NewHealthChecker()

	return &Observability{
		Config:  cfg,
		Metrics: metrics,
		Health:  health,
	}, nil
}

// Start starts the observability services.
func (o *Observability) Start(ctx context.Context) error {
	// 1. Start the Prometheus metrics server
	if o.Config.MetricsPort > 0 {
		go o.startMetricsServer(ctx)
	}

	// 2. Start the health check server
	if o.Config.HealthPort > 0 {
		go o.Health.Start(ctx, ":"+itoa(o.Config.HealthPort))
	}

	// 3. Start goroutine monitoring
	go o.monitorGoroutines(ctx)

	log.Printf("📊 Observability service started (metrics=:%d, health=:%d)",
		o.Config.MetricsPort, o.Config.HealthPort)

	return nil
}

// startMetricsServer starts the Prometheus metrics server.
func (o *Observability) startMetricsServer(ctx context.Context) {
	mux := http.NewServeMux()
	//used by grafana to scrape metrics
	mux.Handle("/metrics", promhttp.Handler())

	if o.Config.EnablePprof {
		// pprof endpoints for temporary performance analysis
		mux.HandleFunc("/debug/pprof/", func(rw http.ResponseWriter, r *http.Request) {
			http.DefaultServeMux.ServeHTTP(rw, r)
		})
	}

	server := &http.Server{
		Addr:    ":" + itoa(o.Config.MetricsPort),
		Handler: mux,
	}

	go func() {
		<-ctx.Done()
		server.Shutdown(context.Background())
	}()

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("⚠️ Prometheus metrics server error: %v", err)
	}
}

// monitorGoroutines monitors the goroutine count.
func (o *Observability) monitorGoroutines(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			o.Metrics.GoroutineCount.Set(float64(runtime.NumGoroutine()))
		}
	}
}

// itoa converts an int to a string (avoids importing strconv).
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
