package relayer

import (
	"context"
	"log"

	"github.com/jetsea/tx-radar/internal/config"
	"github.com/jetsea/tx-radar/internal/models"
)

// Relayer unified interface for the relayer layer
// All push methods (WebSocket, Webhook, MQ) implement this interface
type Relayer interface {
	// Push pushes a transaction
	Push(ctx context.Context, tx *models.Transaction) error

	// Start starts the relayer service
	Start(ctx context.Context) error

	// Stop stops the relayer service
	Stop() error
}

// Manager relayer manager, manages all relayer methods
type Manager struct {
	relayers []Relayer
}

type Filter struct {
	MinLevel   string   `json:"min_level"`    // Minimum level: LOW / MEDIUM / HIGH
	TxTypes    []string `json:"tx_types"`     // Transaction types: DEX_SWAP / LIQUIDATION / ...
	MinGasGwei uint64   `json:"min_gas_gwei"` // Minimum GasPrice
	FromAddrs  []string `json:"from_addrs"`   // Specified senders
	ToAddrs    []string `json:"to_addrs"`     // Specified receivers
}

// NewManager creates a relayer manager
func NewManager(cfg config.RelayerConfig) (*Manager, error) {
	m := &Manager{}

	// WebSocket
	if cfg.WebSocket.Enabled {
		m.relayers = append(m.relayers, NewWebSocketRelayer(cfg.WebSocket))
		log.Println("✅ WebSocket relayer enabled")
	}

	// Webhook
	if cfg.Webhook.Enabled {
		m.relayers = append(m.relayers, NewWebhookRelayer(cfg.Webhook))
		log.Println("✅ Webhook relayer enabled")
	}

	// MQ
	if cfg.MQ.Enabled {
		mqRelayer, err := NewMQRelayer(cfg.MQ)
		if err != nil {
			return nil, err
		}
		m.relayers = append(m.relayers, mqRelayer)
		log.Println("✅ MQ relayer enabled")
	}

	return m, nil
}

// Start starts all relayers
func (m *Manager) Start(ctx context.Context) error {
	for _, r := range m.relayers {
		if err := r.Start(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Push pushes transactions to all relayers
func (m *Manager) Push(ctx context.Context, tx *models.Transaction) {
	for _, r := range m.relayers {
		if err := r.Push(ctx, tx); err != nil {
			log.Printf("⚠️ relayer push failed: %v", err)
		}
	}
}

// Stop stops all relayers
func (m *Manager) Stop() {
	for _, r := range m.relayers {
		if err := r.Stop(); err != nil {
			log.Printf("⚠️ relayer stop failed: %v", err)
		}
	}
}

func shouldPushByLevel(level, minLevel string) bool {
	if level == minLevel {
		return true
	}
	if level == string(models.LevelMedium) && minLevel == string(models.LevelMedium) {
		return true
	}
	if level == string(models.LevelHigh) && minLevel == string(models.LevelLow) {
		return true
	}
	return false
}

func contains[T comparable](a T, lst []T) bool {
	for _, v := range lst {
		if v == a {
			return true
		}
	}
	return false
}
func (f *Filter) Match(tx *models.Transaction) bool {
	// log.Println("shouldPushByLevel:", f.MinLevel, string(tx.Level))
	// log.Println("contains:", f.TxTypes, tx.TxType)
	// log.Println("MinGasGwei:", f.MinGasGwei, tx.GasPriceGwei())
	// log.Println("FromAddrs:", f.FromAddrs, tx.From.Hex())
	// log.Println("ToAddrs:", f.ToAddrs, tx.To.Hex())
	// log.Println("Match:", f.Match(tx))
	// 1. Level filter
	if f.MinLevel != "" && !shouldPushByLevel(string(tx.Level), f.MinLevel) {
		return false
	}

	// 2. Transaction type filter
	if len(f.TxTypes) > 0 {
		if !contains(tx.TxType, f.TxTypes) {
			return false
		}
		// found := false
		// for _, t := range f.TxTypes {
		// 	if tx.TxType == t {
		// 		found = true
		// 		break
		// 	}
		// }
		// if !found {
		// 	return false
		// }
	}

	// 3. GasPrice filter
	if f.MinGasGwei > 0 && tx.GasPriceGwei() < f.MinGasGwei {
		return false
	}

	// 4. Sender filter
	if len(f.FromAddrs) > 0 {
		if !contains(tx.From.Hex(), f.FromAddrs) {
			return false
		}
		// found := false
		// for _, addr := range f.FromAddrs {
		// 	if tx.From.Hex() == addr {
		// 		found = true
		// 		break
		// 	}
		// }
		// if !found {
		// 	return false
		// }
	}

	// 5. Receiver filter
	if len(f.ToAddrs) > 0 && tx.To != nil {
		if !contains(tx.To.Hex(), f.ToAddrs) {
			return false
		}
		// found := false
		// for _, addr := range f.ToAddrs {
		// 	if tx.To.Hex() == addr {
		// 		found = true
		// 		break
		// 	}
		// }
		// if !found {
		// 	return false
		// }
	}

	return true
}
