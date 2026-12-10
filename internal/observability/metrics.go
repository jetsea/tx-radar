package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics holds the global set of metrics.
// Counters are used for cumulative counts, Gauges for current values, and Histograms for latency distributions.
type Metrics struct {
	// Ingestion layer
	TxReceived prometheus.Counter // raw transactions received
	TxEmitted  prometheus.Counter // successfully sent to channel
	TxDropped  prometheus.Counter // dropped due to full channel
	TxFailed   prometheus.Counter // normalization failures

	// Processing layer
	TxProcessed  prometheus.Counter // transactions processed
	TxDuplicated prometheus.Counter // skipped as duplicates
	TxHighValue  prometheus.Counter // high-value transactions
	WorkerBusy   prometheus.Gauge   // currently busy workers

	// Storage layer
	StorageWriteTotal   prometheus.Counter   // total storage writes
	StorageWriteFailed  prometheus.Counter   // failed storage writes
	StorageWriteLatency prometheus.Histogram // storage write latency

	// Relay layer
	RelayPushed   prometheus.Counter // successful pushes
	RelayFailed   prometheus.Counter // failed pushes
	WSClientCount prometheus.Gauge   // current WebSocket clients

	// System
	GoroutineCount prometheus.Gauge // current goroutines
}

// NewMetrics creates the metrics set.
func NewMetrics() *Metrics {
	return &Metrics{
		TxReceived: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_tx_received_total",
			Help: "Total number of raw transactions received",
		}),
		TxEmitted: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_tx_emitted_total",
			Help: "Total number of transactions successfully sent to the channel",
		}),
		TxDropped: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_tx_dropped_total",
			Help: "Total number of transactions dropped due to a full channel",
		}),
		TxFailed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_tx_failed_total",
			Help: "Total number of transactions that failed normalization",
		}),
		TxProcessed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_tx_processed_total",
			Help: "Total number of transactions processed",
		}),
		TxDuplicated: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_tx_duplicated_total",
			Help: "Total number of transactions skipped as duplicates",
		}),
		TxHighValue: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_tx_high_value_total",
			Help: "Total number of high-value transactions",
		}),
		WorkerBusy: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "txradar_worker_busy",
			Help: "Current number of busy workers",
		}),
		StorageWriteTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_storage_write_total",
			Help: "Total number of storage writes",
		}),
		StorageWriteFailed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_storage_write_failed_total",
			Help: "Total number of failed storage writes",
		}),
		StorageWriteLatency: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "txradar_storage_write_latency_seconds",
			Help:    "Storage write latency in seconds",
			Buckets: prometheus.DefBuckets,
		}),
		RelayPushed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_relay_pushed_total",
			Help: "Total number of successful pushes",
		}),
		RelayFailed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "txradar_relay_failed_total",
			Help: "Total number of failed pushes",
		}),
		WSClientCount: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "txradar_ws_client_count",
			Help: "Current number of WebSocket clients",
		}),
		GoroutineCount: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "txradar_goroutine_count",
			Help: "Current number of goroutines",
		}),
	}
}
