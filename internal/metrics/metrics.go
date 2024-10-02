// Package metrics exposes Prometheus instrumentation for the
// fraud-sim pipeline. It tracks generation throughput, fraud rates,
// and Kafka producer health so operators can monitor the stress test
// in real time via Grafana dashboards.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/cmendezdev/fraud-sim/internal/config"
)

// Metrics bundles all the Prometheus collectors used by fraud-sim.
// Grouping them into a struct makes it easy to pass around and
// register in a single place.
type Metrics struct {
	// Generator counters
	TxGenerated  prometheus.Counter
	TxFraudulent prometheus.Counter

	// Producer counters
	KafkaSent     prometheus.Counter
	KafkaErrors   prometheus.Counter
	KafkaLatency  prometheus.Histogram

	// Current rates (gauges)
	TxRate       prometheus.Gauge
	FraudRate    prometheus.Gauge
	SpikeActive  prometheus.Gauge
}

// New creates and registers all Prometheus metrics with default
// buckets and labels suitable for a fraud simulation workload.
func New(namespace string) *Metrics {
	m := &Metrics{
		TxGenerated: promauto.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "transactions_generated_total",
			Help:      "Total number of synthetic transactions generated.",
		}),
		TxFraudulent: promauto.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "transactions_fraudulent_total",
			Help:      "Total number of fraud-labeled transactions generated.",
		}),
		KafkaSent: promauto.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "kafka_messages_sent_total",
			Help:      "Total number of messages successfully sent to Kafka.",
		}),
		KafkaErrors: promauto.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "kafka_messages_errors_total",
			Help:      "Total number of Kafka produce errors.",
		}),
		KafkaLatency: promauto.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "kafka_produce_latency_seconds",
			Help:      "Latency of Kafka produce calls in seconds.",
			Buckets:   prometheus.DefBuckets,
		}),
		TxRate: promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "transactions_rate_per_second",
			Help:      "Current transaction generation rate per second.",
		}),
		FraudRate: promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "fraud_rate_per_second",
			Help:      "Current fraud transaction rate per second.",
		}),
		SpikeActive: promauto.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "spike_active",
			Help:      "1 if a traffic spike is currently in progress, 0 otherwise.",
		}),
	}
	return m
}

// Serve starts an HTTP server exposing the /metrics endpoint.
// It blocks until the server fails, so call it in a goroutine.
func Serve(cfg config.MetricsConfig) error {
	mux := http.NewServeMux()
	mux.Handle(cfg.Path, promhttp.Handler())
	return http.ListenAndServe(cfg.ListenAddr, mux)
}

