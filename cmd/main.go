package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/jetsea/tx-radar/internal/config"
	"github.com/jetsea/tx-radar/internal/ingestion"
	"github.com/jetsea/tx-radar/internal/observability"
	"github.com/jetsea/tx-radar/internal/processor"
	"github.com/jetsea/tx-radar/internal/relayer"
	"github.com/jetsea/tx-radar/internal/storage"
	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
)

// data storage: PostgreSQL + InfluxDB

func main() {

	log.Println("🚀 Starting TxRadar...")
	_ = godotenv.Load()                    //you have to run command in the correct directory (go run ./cmd), otherwise it will not work
	cfg, err := config.Load("config.yaml") //update config from env variables
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// when receiving interrupt signal, e.g. docker stop, kill <pid>, ctrl+c, etc.
	// shutdownCtx will be automatically canceled and the program will exit gracefully
	shutdownCtx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	// stop() cancels the ctx (letting the listener goroutine exit) and
	// unregisters the signal handlers, restoring default signal behavior
	defer stop()

	// ============================================================
	//  initialize observability: Prometheus metrics + health check
	//  (must start before other components so endpoints are up early)
	// ============================================================
	observ, err := observability.New(cfg.Observability)
	if err != nil {
		log.Fatalf("Failed to init observability: %v", err)
	}
	if err := observ.Start(shutdownCtx); err != nil {
		log.Fatalf("Failed to start observability: %v", err)
	}

	// ============================================================
	//  initialize storage: PostgreSQL + InfluxDB + batch writer
	// ============================================================
	postgres, err := storage.NewPostgresStorage(shutdownCtx, cfg.Storage.Postgres)
	if err != nil {
		log.Printf("⚠️ PostgreSQL init failed, running without it: %v", err)
	} else {
		defer postgres.Close()
	}

	influx, err := storage.NewInfluxStorage(cfg.Storage.Influx)
	if err != nil {
		log.Printf("⚠️ InfluxDB init failed, running without it: %v", err)
	} else {
		defer influx.Close()
	}

	batchWriter := storage.NewBatchWriter(postgres, influx, cfg.Storage.Batch)
	batchWriter.Start(shutdownCtx)
	defer batchWriter.Stop()

	// ============================================================
	//  initialize relayer: WebSocket / Webhook / MQ
	// ============================================================
	relayerMgr, err := relayer.NewManager(cfg.Relayer)
	if err != nil {
		log.Fatalf("Failed to init relayer: %v", err)
	}
	if err := relayerMgr.Start(shutdownCtx); err != nil {
		log.Fatalf("Failed to start relayer: %v", err)
	}
	defer relayerMgr.Stop()

	pipeline := ingestion.NewPipeline(cfg.Ingestion.ChannelBufferSize)

	// ============================================================
	//  initialize processor: worker pool consumes the channel
	// ============================================================
	var dedup *processor.Deduplicator
	if cfg.Processor.Dedup.Mode == "redis" {
		rdb := redis.NewClient(&redis.Options{
			Addr:     cfg.Processor.Dedup.Redis.Addr,
			Password: cfg.Processor.Dedup.Redis.Password,
			DB:       cfg.Processor.Dedup.Redis.DB,
		})
		defer rdb.Close()
		dedup = processor.NewRedisDeduplicator(rdb, cfg.Processor.Dedup.TTL)
	} else {
		dedup = processor.NewMemoryDeduplicator(cfg.Processor.Dedup.TTL)
	}
	marker := processor.NewMarker(processor.NewGasStats(cfg.Processor.GasStats.WindowSize))
	workerPool := processor.NewWorkerPool(pipeline.TxChan, marker, dedup, relayerMgr, batchWriter, cfg.Processor.WorkerCount)

	// ============================================================
	//  initialize ingestion: mempool + block ingester
	// ============================================================
	workerPool.Start(shutdownCtx)
	g, gctx := errgroup.WithContext(shutdownCtx)
	g.Go(func() error {
		return ingestion.RunMempoolLoop(gctx, cfg.Ingestion, &ingestion.MempoolIngester{}, pipeline)
	})
	g.Go(func() error {
		return ingestion.RunBlockLoop(gctx, cfg.Ingestion, &ingestion.BlockIngester{}, pipeline)
	})

	// If any of the ingester returns an error, we log it and exit the program
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("❌ Error occurred: %v", err)
	}
	pipeline.Close()
	workerPool.Wait()
	received, sent, dropped, failed := pipeline.Stats()
	log.Printf("Pipeline stats: received %v, dropped %v, failed %v, sent %v", received, dropped, failed, sent)
	log.Println("✅ System exited safely")

}
