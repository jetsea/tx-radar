package relayer

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"strconv"

	"github.com/gorilla/websocket"
	"github.com/jetsea/tx-radar/internal/config"
	"github.com/jetsea/tx-radar/internal/models"
)

// WebSocketRelayer WebSocket push service
type WebSocketRelayer struct {
	addr     string
	upgrader websocket.Upgrader

	mu      sync.RWMutex
	clients map[*WSClient]bool
	filter  *Filter
}
type WSClient struct {
	conn   *websocket.Conn
	mu     sync.Mutex
	filter *Filter
}

func (c *WSClient) write(tx *models.Transaction, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.filter != nil && !c.filter.Match(tx) {
		return nil
	}
	return c.conn.WriteMessage(websocket.TextMessage, data)
}

// NewWebSocketRelayer creates a WebSocket relayer
func NewWebSocketRelayer(cfg config.WebSocketConfig) *WebSocketRelayer {
	return &WebSocketRelayer{
		addr: cfg.Addr,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool {
				return true // TODO: validate origin in production
			},
		},
		clients: make(map[*WSClient]bool),
		filter: &Filter{
			MinLevel: cfg.MinLevel,
		},
	}
}

// Start starts the WebSocket service
func (w *WebSocketRelayer) Start(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", w.handleConnection)

	server := &http.Server{
		Addr:    w.addr,
		Handler: mux,
	}

	go func() { // graceful shutdown
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("⚠️ WebSocket shutdown timeout or failure: %v", err)
		}
	}()

	go func() { // start the server
		log.Printf("📡 WebSocket service started: %s", w.addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("⚠️ WebSocket service error: %v", err)
		}
	}()

	return nil
}

// handleConnection handles a new WebSocket connection
func (w *WebSocketRelayer) handleConnection(rw http.ResponseWriter, r *http.Request) { //This method is called when a client visit "/ws" URL
	// ============================================================
	// 1. upgrade common HTTP connection to WebSocket connection
	// ============================================================
	conn, err := w.upgrader.Upgrade(rw, r, nil)
	if err != nil {
		log.Printf("⚠️ WebSocket upgrade failed: %v", err)
		return
	}
	// ============================================================
	//  2.use query parameters & config values to build filter for this client
	// ============================================================
	query := r.URL.Query()
	minLevel := query.Get("level")
	if minLevel == "" {
		minLevel = w.filter.MinLevel // ← from config, e.g. "MEDIUM"
	}
	minGas := uint64(0)
	if v := query.Get("min_gas"); v != "" {
		if g, err := strconv.ParseUint(v, 10, 64); err == nil { //parse the min_gas query parameter to uint64
			minGas = g
		}
	}
	filter := Filter{
		MinLevel:   minLevel,         // ?level=HIGH
		TxTypes:    query["tx_type"], // ?tx_type=DEX_SWAP&tx_type=LIQUIDATION
		MinGasGwei: minGas,           // ?min_gas=100
		FromAddrs:  query["from"],    // ?from=0x...
		ToAddrs:    query["to"],      // ?to=0x...
	}
	// ============================================================
	//  3. add client to the list of connected clients
	// ============================================================
	client := &WSClient{conn: conn, filter: &filter}
	w.mu.Lock()
	w.clients[client] = true
	w.mu.Unlock()

	log.Printf("🔌 new client connected: %s (%d current)", conn.RemoteAddr(), len(w.clients))
	// ============================================================
	//  4. listen for client disconnect
	// ============================================================
	go func() {
		defer func() {
			w.mu.Lock()
			delete(w.clients, client)
			w.mu.Unlock()
			conn.Close()
			log.Printf("🔌 client disconnected: %s", conn.RemoteAddr())
		}()

		for {
			if _, _, err := conn.ReadMessage(); err != nil { //block until client disconnect
				return
			}
		}
	}()
}

// Push pushes transactions to all connected clients
func (w *WebSocketRelayer) Push(ctx context.Context, tx *models.Transaction) error {

	if !w.filter.Match(tx) {
		return nil
	}

	data, err := json.Marshal(tx) // serialize transaction to JSON string
	if err != nil {
		return err
	}

	w.mu.RLock() // write-lock during wsclient iteration
	defer w.mu.RUnlock()

	for client := range w.clients {
		if err := client.write(tx, data); err != nil {
			log.Printf("⚠️ push failed: %v", err)
			// do not remove the connection here, handled by the read goroutine
		}
	}

	return nil
}

// Stop stops the WebSocket service
func (w *WebSocketRelayer) Stop() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for client := range w.clients {
		client.conn.Close()
	}
	w.clients = make(map[*WSClient]bool)
	return nil
}
