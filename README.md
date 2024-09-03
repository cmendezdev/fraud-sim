# fraud-sim

Synthetic transaction stream generator for stress-testing fraud detection pipelines. Built to help tune JPMC's real-time fraud rules without waiting for actual production traffic spikes.

fraud-sim creates a pool of synthetic cardholders, generates realistic purchase events, and injects configurable fraud patterns (velocity attacks, amount anomalies, geographic mismatches, etc.) before pushing everything to Kafka. Prometheus metrics let you watch throughput and fraud rates in real time.

## Why this exists

We kept running into the same problem: the fraud pipeline would behave perfectly at 200 tx/s, then fall over at 800 tx/s during a coordinated attack simulation. But reproducing those spikes on demand was painful. fraud-sim gives you a knob for every variable: baseline rate, fraud ratio, spike multiplier, even the jitter that makes the stream look human instead of robotic.

## Tech stack

- **Go 1.20** - generator, producer, metrics server
- **Apache Kafka** - message transport (via segmentio/kafka-go)
- **Prometheus** - metrics exposition (via prometheus/client_golang)
- **YAML** - configuration (via gopkg.in/yaml.v3)

## Prerequisites

- Go 1.20+
- A running Kafka cluster (local or remote)
- (Optional) Prometheus and Grafana for metrics dashboards

## Installation

```bash
git clone https://github.com/cmendezdev/fraud-sim.git
cd fraud-sim
go mod download
go build -o bin/fraud-sim ./cmd/fraud-sim
```

## Quick start

1. Make sure Kafka is running on `localhost:9092` (or edit `config.yaml`).
2. Create the topic:

```bash
kafka-topics --create --topic transactions.raw --bootstrap-server localhost:9092 \
  --partitions 6 --replication-factor 1
```

3. Run fraud-sim:

```bash
./bin/fraud-sim -config config.yaml
```

4. Check metrics:

```bash
curl http://localhost:9090/metrics
```

You should see counters like `fraudsim_transactions_generated_total` and `fraudsim_transactions_fraudulent_total` climbing.

## Configuration

All knobs live in `config.yaml`. Here are the interesting ones:

| Field | Default | Notes |
|---|---|---|
| `generator.rate_per_second` | 100 | Baseline tx/s. Crank this up to really stress things. |
| `generator.fraud_ratio` | 0.05 | 5% of transactions are fraudulent. Set to 1.0 for pure fraud hell. |
| `generator.cardholder_count` | 500 | More cardholders = more diverse patterns. |
| `generator.jitter_pct` | 0.2 | ±20% variance so the stream breathes. |
| `generator.spike_multiplier` | 3.0 | During spike events, multiply the rate by this. |
| `kafka.batch_size` | 100 | Batching trades latency for throughput. Tune for your cluster. |
| `kafka.compression` | snappy | Snappy is fast; lz4 compresses better. |

## Fraud patterns

fraud-sim injects five distinct attack archetypes:

1. **Velocity spike** - burst of normal-looking transactions in rapid succession (card testing)
2. **Amount anomaly** - 10-50x the cardholder's average spend (BIN attack / account takeover)
3. **Geographic mismatch** - purchase in a city far from the cardholder's home (card-present fraud)
4. **High-risk MCC** - gambling, crypto, or wire transfer categories
5. **Device mismatch** - transaction from an unknown device (stolen credentials)

Roughly 10% of synthetic cardholders belong to a "fraud ring," making them 5x more likely to generate fraudulent transactions. This clustering mimics how real fraud rings operate.

## Architecture

```
config.yaml ──> [config] ──> [generator] ──> chan ──> [producer] ──> Kafka
                                    │                      │
                                    ▼                      ▼
                              [metrics] ◄────────── stats scraping
                                    │
                                    ▼
                              :9090/metrics (Prometheus)
```

- **generator**: maintains a cardholder pool, produces transactions on a channel at the configured rate, with jitter and periodic spikes
- **producer**: batches transactions and writes them to Kafka with configurable compression and acknowledgment guarantees
- **metrics**: exposes Prometheus counters and gauges so you can build dashboards or wire up alerts

The generator and producer are decoupled by a buffered Go channel. This means the producer can fall behind briefly without blocking generation, giving you a more realistic picture of backpressure behavior.

## A thing I'd do differently

I built the spike mechanism as a simple binary on/off toggle multiplied by a fixed factor. In production fraud attacks, spikes are rarely that clean. You get ramps, plateaus, sawtooth patterns, sometimes multiple overlapping waves. A proper implementation would use a token-bucket or leaky-bucket model with configurable burst profiles. The current approach works fine for basic stress testing, but if you're trying to reproduce a specific attack signature from your incident reports, you'll probably want to swap out the spike logic. I left it simple on purpose, but I've gone back and forth on whether that was the right call.

## Running tests

```bash
go test ./...
```

Generator tests verify card number format, fraud injection ratios, and clean shutdown behavior. The producer and metrics packages are thin wrappers around well-tested libraries, so their tests live in integration (run against a real Kafka).

## License

MIT - see LICENSE file.

