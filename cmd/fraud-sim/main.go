// fraud-sim generates synthetic transaction streams to stress-test
// fraud detection pipelines. It produces realistic card payment events
// with configurable fraud injection patterns and pushes them to Kafka
// for downstream processing.
//
// Usage:
//
//	fraud-sim -config config.yaml
//
// If no config file is provided, sensible defaults are used (local
// Kafka on :9092, 100 tx/sec, 5% fraud ratio).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cmendezdev/fraud-sim/internal/config"
	"github.com/cmendezdev/fraud-sim/internal/generator"
	"github.com/cmendezdev/fraud-sim/internal/metrics"
	"github.com/cmendezdev/fraud-sim/internal/producer"
)

func main() {
	configPath := flag.String("config", "config.yaml", "Path to YAML configuration file")
	flag.Parse()

	logger := log.New(os.Stdout, "[fraud-sim] ", log.LstdFlags|log.Lmsgprefix)

	// Load and validate configuration.
	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Fatalf("failed to load config: %v", err)
	}
	if issues := cfg.Validate(); len(issues) > 0 {
		logger.Printf("WARNING: config validation issues:")
		for _, issue := range issues {
			logger.Printf("  - %s", issue)
		}
	}
	logger.Printf("starting with config: rate=%d tx/s, fraud=%.1f%%, cardholders=%d, kafka=%v",
		cfg.Generator.RatePerSecond, cfg.Generator.FraudRatio*100,
		cfg.Generator.CardholderCount, cfg.Kafka.Brokers)

	// --- Metrics server ---
	met := metrics.New("fraudsim")
	go func() {
		logger.Printf("metrics server listening on %s", cfg.Metrics.ListenAddr)
		if err := metrics.Serve(cfg.Metrics); err != nil {
			logger.Fatalf("metrics server error: %v", err)
		}
	}()

	// --- Generator ---
	gen := generator.New(cfg.Generator)
	gen.Start()

	// --- Producer ---
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	prod := producer.New(cfg.Kafka, logger)

	// Background goroutine: scrape generator stats into Prometheus.
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		var lastTotal, lastFraud int64
		for range ticker.C {
			total := gen.TotalGenerated()
			fraud := gen.FraudGenerated()

			// Set counters to absolute values.
			// We accumulate deltas for the rate gauges.
			deltaTotal := total - lastTotal
			deltaFraud := fraud - lastFraud
			rateTotal := float64(deltaTotal) / 5.0
			rateFraud := float64(deltaFraud) / 5.0

			met.TxGenerated.Add(float64(deltaTotal))
			met.TxFraudulent.Add(float64(deltaFraud))
			met.TxRate.Set(rateTotal)
			met.FraudRate.Set(rateFraud)

			// Producer stats.
			sent, errs := prod.Stats()
			met.KafkaSent.Add(0) // already cumulative internally; just expose gauge-style if needed
			_ = sent
			_ = errs

			lastTotal = total
			lastFraud = fraud

			logger.Printf("stats: total=%d fraud=%d rate=%.0f/s fraud_rate=%.0f/s",
				total, fraud, rateTotal, rateFraud)
		}
	}()

	// --- Signal handling ---
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Run producer in a goroutine so we can handle signals.
	producerDone := make(chan error, 1)
	go func() {
		producerDone <- prod.Run(ctx, gen.Tx())
	}()

	// Wait for either a signal or the producer to exit.
	select {
	case sig := <-sigCh:
		logger.Printf("received signal %v, shutting down gracefully...", sig)
		cancel()
		gen.Stop()

		// Give the producer a few seconds to flush.
		select {
		case <-producerDone:
			logger.Printf("producer exited cleanly")
		case <-time.After(10 * time.Second):
			logger.Printf("producer shutdown timed out after 10s")
		}

	case err := <-producerDone:
		if err != nil {
			logger.Printf("producer exited with error: %v", err)
		} else {
			logger.Printf("producer exited cleanly (channel closed)")
		}
	}

	// Final stats dump.
	total := gen.TotalGenerated()
	fraud := gen.FraudGenerated()
	sent, errs := prod.Stats()
	logger.Printf("final stats: generated=%d fraud=%d sent=%d errors=%d",
		total, fraud, sent, errs)

	fmt.Printf("\nDone. Generated %d transactions (%d fraud) in this run.\n", total, fraud)
}

