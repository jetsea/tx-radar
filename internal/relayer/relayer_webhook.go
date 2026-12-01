package relayer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/jetsea/tx-radar/internal/config"
	"github.com/jetsea/tx-radar/internal/models"
)

// WebhookRelayer Webhook push
type WebhookRelayer struct {
	client     *http.Client
	maxRetries int

	mu        sync.RWMutex
	endpoints map[string]string // userID -> URL
	filter    *Filter
}

// NewWebhookRelayer creates a Webhook relayer
func NewWebhookRelayer(cfg config.WebhookConfig) *WebhookRelayer {
	return &WebhookRelayer{
		client: &http.Client{
			Timeout: cfg.Timeout,
		},
		maxRetries: cfg.MaxRetries,
		endpoints:  make(map[string]string),
		filter:     &Filter{MinLevel: cfg.MinLevel},
	}
}

// Register registers a Webhook endpoint
func (w *WebhookRelayer) Register(userID, url string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.endpoints[userID] = url
	log.Printf("📌 Webhook registered: %s -> %s", userID, url)
}

// Unregister unregisters an endpoint
func (w *WebhookRelayer) Unregister(userID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.endpoints, userID)
}

// Start Webhook does not need to start a service, empty implementation
func (w *WebhookRelayer) Start(ctx context.Context) error {
	return nil
}

// Push pushes transactions to all registered Webhooks
func (w *WebhookRelayer) Push(ctx context.Context, tx *models.Transaction) error {

	if !w.filter.Match(tx) {
		return nil
	}

	data, err := json.Marshal(tx)
	if err != nil {
		return err
	}

	w.mu.RLock()
	defer w.mu.RUnlock()

	for userID, url := range w.endpoints {
		go w.sendWithRetry(ctx, userID, url, data)
	}

	return nil
}

// sendWithRetry push with retry
func (w *WebhookRelayer) sendWithRetry(ctx context.Context, userID, url string, data []byte) {
	for i := 0; i <= w.maxRetries; i++ {
		err := w.send(ctx, url, data)
		if err == nil {
			return
		}

		log.Printf("⚠️ Webhook push failed (user=%s, retry=%d/%d): %v",
			userID, i+1, w.maxRetries, err)

		// Exponential backoff
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(1<<uint(i)) * 100 * time.Millisecond):
		}
	}

	log.Printf("❌ Webhook final failure (user=%s)", userID)
}

// send sends a single request
func (w *WebhookRelayer) send(ctx context.Context, url string, data []byte) error {
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}

// Stop stops the Webhook service
func (w *WebhookRelayer) Stop() error {
	return nil
}
