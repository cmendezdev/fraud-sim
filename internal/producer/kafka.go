// Package producer handles writing transaction batches to Kafka.
// It consumes from the generator channel and buffers writes to
// avoid overwhelming the broker with single-message requests.
package producer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/cmendezdev/fraud-sim/internal/config"
	"github.com/cmendezdev/fraud-sim/internal/models"
)

// Producer reads transactions from a channel and publishes them
// to a Kafka topic. It uses batch writes for throughput and
// supports multiple compression codecs.
type Producer struct {
	cfg    config.KafkaConfig
	writer *kafka.Writer
	logger *log.Logger

	// Stats
	mu         sync.Mutex
	totalSent  int64
	totalErrors int64
	lastError  error
}

// New creates a Producer and initializes the underlying Kafka writer.
func New(cfg config.KafkaConfig, logger *log.Logger) *Producer {
	compression := toCompression(cfg.Compression)
	requiredAcks := toRequiredAcks(cfg.RequiredAcks)

	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		Compression:  compression,
		RequiredAcks: requiredAcks,
		Async:        cfg.AsyncWrites,
		// Balancer hashes by key so same card goes to same partition.
		Balancer: &kafka.Hash{},
		// Reasonable production timeouts.
		WriteTimeout: 10 * time.Second,
		ReadTimeout:  10 * time.Second,
	}

	return &Producer{
		cfg:    cfg,
		writer: w,
		logger: logger,
	}
}

// Run starts the producer loop. It blocks until the input channel
// closes, then drains any remaining buffered messages and shuts down.
// Call this in a goroutine if you need concurrent operation.
func (p *Producer) Run(ctx context.Context, txCh <-chan *models.Transaction) error {
	p.logger.Printf("producer: starting, target topic=%s brokers=%v",
		p.cfg.Topic, p.cfg.Brokers)

	var batch []kafka.Message
	flushTimer := time.NewTimer(p.cfg.FlushInterval)
	defer flushTimer.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if err := p.sendBatch(ctx, batch); err != nil {
			p.logger.Printf("producer: batch send error: %v", err)
		}
		batch = batch[:0]
		flushTimer.Reset(p.cfg.FlushInterval)
	}

	for {
		select {
		case tx, ok := <-txCh:
			if !ok {
				// Channel closed. Final flush.
				flush()
				p.logger.Printf("producer: shutting down, sent=%d errors=%d",
					p.totalSent, p.totalErrors)
				return p.writer.Close()
			}

			data, err := json.Marshal(tx)
			if err != nil {
				p.mu.Lock()
				p.totalErrors++
				p.lastError = err
				p.mu.Unlock()
				p.logger.Printf("producer: marshal error for tx %s: %v", tx.ID, err)
				continue
			}

			msg := kafka.Message{
				Key:   tx.Key(),
				Value: data,
				Time:  tx.Timestamp,
			}
			batch = append(batch, msg)

			if len(batch) >= p.cfg.BatchSize {
				flush()
			}

		case <-flushTimer.C:
			flush()

		case <-ctx.Done():
			flush()
			p.logger.Printf("producer: context cancelled, draining")
			return p.writer.Close()
		}
	}
}

// sendBatch writes a batch of messages to Kafka with a short timeout.
func (p *Producer) sendBatch(ctx context.Context, batch []kafka.Message) error {
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	err := p.writer.WriteMessages(writeCtx, batch...)
	p.mu.Lock()
	if err != nil {
		p.totalErrors += int64(len(batch))
		p.lastError = err
	} else {
		p.totalSent += int64(len(batch))
	}
	p.mu.Unlock()
	return err
}

// Stats returns the current send and error counts.
func (p *Producer) Stats() (sent int64, errors int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.totalSent, p.totalErrors
}

// --- helpers ---

func toCompression(codec string) kafka.Compression {
	switch codec {
	case "gzip":
		return kafka.Gzip
	case "snappy":
		return kafka.Snappy
	case "lz4":
		return kafka.Lz4
	default:
		return 0 // none
	}
}

func toRequiredAcks(acks int) kafka.RequiredAcks {
	switch acks {
	case 0:
		return kafka.RequireNone
	case 1:
		return kafka.RequireOne
	case -1:
		return kafka.RequireAll
	default:
		return kafka.RequireOne
	}
}

// DrainLogging drains a transaction channel, logging each dropped transaction.
// Useful during controlled shutdown when you need to measure what was lost.
func DrainLogging(txCh <-chan *models.Transaction, logger *log.Logger) int {
	count := 0
	for tx := range txCh {
		logger.Printf("producer: draining tx %s", tx.ID)
		count++
	}
	return count
}

// Ensure interface compliance.
var _ fmt.Stringer = (*Producer)(nil)

func (p *Producer) String() string {
	sent, errs := p.Stats()
	return fmt.Sprintf("Producer(sent=%d, errors=%d)", sent, errs)
}

