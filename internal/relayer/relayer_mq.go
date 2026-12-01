package relayer

import (
	"context"
	"encoding/json"
	"log"

	"github.com/IBM/sarama"
	"github.com/jetsea/tx-radar/internal/config"
	"github.com/jetsea/tx-radar/internal/models"
)

// MQRelayer message queue relayer
type MQRelayer struct {
	producer sarama.SyncProducer
	topic    string
	filter   *Filter
}

// NewMQRelayer creates an MQ relayer
func NewMQRelayer(cfg config.MQConfig) (*MQRelayer, error) {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 3
	config.Producer.Return.Successes = true

	producer, err := sarama.NewSyncProducer(cfg.Brokers, config)
	if err != nil {
		return nil, err
	}

	log.Printf("📡 Kafka producer connected: %v", cfg.Brokers)
	return &MQRelayer{
		producer: producer,
		topic:    cfg.Topic,
		filter: &Filter{
			MinLevel: cfg.MinLevel,
		},
	}, nil
}

// Start MQ does not need to be started separately
func (m *MQRelayer) Start(ctx context.Context) error {
	return nil
}

// Push pushes transactions to Kafka
func (m *MQRelayer) Push(ctx context.Context, tx *models.Transaction) error {

	if !m.filter.Match(tx) {
		return nil
	}

	data, err := json.Marshal(tx)
	if err != nil {
		return err
	}

	msg := &sarama.ProducerMessage{
		Topic: m.topic,
		Key:   sarama.StringEncoder(tx.Hash.Hex()),
		Value: sarama.ByteEncoder(data),
	}

	_, _, err = m.producer.SendMessage(msg)
	return err
}

// Stop closes the producer
func (m *MQRelayer) Stop() error {
	return m.producer.Close()
}
