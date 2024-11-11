// Package config reads and validates the YAML configuration
// that drives the entire fraud-sim pipeline. Every tunable knob
// lives here so operators can adjust behavior without recompiling.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the top-level configuration struct.
type Config struct {
	Kafka     KafkaConfig     `yaml:"kafka"`
	Generator GeneratorConfig `yaml:"generator"`
	Metrics   MetricsConfig   `yaml:"metrics"`
}

// KafkaConfig holds everything needed to connect and produce.
type KafkaConfig struct {
	Brokers       []string      `yaml:"brokers"`
	Topic         string        `yaml:"topic"`
	BatchSize     int           `yaml:"batch_size"`
	BatchTimeout  time.Duration `yaml:"batch_timeout"`
	Compression   string        `yaml:"compression"` // none, gzip, snappy, lz4
	RequiredAcks  int           `yaml:"required_acks"` // 0, 1, or -1 (all)
	AsyncWrites   bool          `yaml:"async_writes"`
	FlushInterval time.Duration `yaml:"flush_interval"`
}

// GeneratorConfig controls transaction generation behavior.
type GeneratorConfig struct {
	RatePerSecond   int     `yaml:"rate_per_second"`
	FraudRatio      float64 `yaml:"fraud_ratio"`
	CardholderCount int     `yaml:"cardholder_count"`
	// JitterPct adds random variance to the generation rate, 0.0-1.0.
	// Helps simulate real-world burstiness instead of a flat line.
	JitterPct float64 `yaml:"jitter_pct"`
	// SpikeMultiplier temporarily multiplies the rate to simulate
	// coordinated fraud attacks. Set to 1.0 to disable.
	SpikeMultiplier float64 `yaml:"spike_multiplier"`
	// SpikeDuration controls how long a spike lasts.
	SpikeDuration time.Duration `yaml:"spike_duration"`
	// SpikeCooldown is the minimum time between spikes.
	SpikeCooldown time.Duration `yaml:"spike_cooldown"`
}

// MetricsConfig controls the Prometheus HTTP endpoint.
type MetricsConfig struct {
	ListenAddr string `yaml:"listen_addr"`
	Path       string `yaml:"path"`
}

// Default returns a Config with sensible development defaults.
// These values work out of the box against a local Kafka broker
// and produce ~100 tx/sec with 5% fraud injection.
func Default() *Config {
	return &Config{
		Kafka: KafkaConfig{
			Brokers:       []string{"localhost:9092"},
			Topic:         "transactions.raw",
			BatchSize:     100,
			BatchTimeout:  200 * time.Millisecond,
			Compression:   "snappy",
			RequiredAcks:  1,
			AsyncWrites:   true,
			FlushInterval: 1 * time.Second,
		},
		Generator: GeneratorConfig{
			RatePerSecond:   100,
			FraudRatio:      0.05,
			CardholderCount: 500,
			JitterPct:       0.2,
			SpikeMultiplier: 3.0,
			SpikeDuration:   30 * time.Second,
			SpikeCooldown:   5 * time.Minute,
		},
		Metrics: MetricsConfig{
			ListenAddr: ":9090",
			Path:       "/metrics",
		},
	}
}

// Load reads a YAML file from disk and applies it over the defaults.
// Missing fields retain their default values, making the config file
// optional for quick local runs.
func Load(path string) (*Config, error) {
	cfg := Default()

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil // use defaults
		}
		return nil, fmt.Errorf("read config: %w", err)
	}

	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	return cfg, nil
}

// Validate checks that the config values are reasonable.
// Returns a list of issues rather than failing on the first error.
func (c *Config) Validate() []string {
	var issues []string

	if len(c.Kafka.Brokers) == 0 {
		issues = append(issues, "kafka.brokers must have at least one broker")
	}
	if c.Kafka.Topic == "" {
		issues = append(issues, "kafka.topic is required")
	}
	if c.Kafka.BatchSize < 1 {
		issues = append(issues, "kafka.batch_size must be >= 1")
	}
	if c.Generator.RatePerSecond < 1 {
		issues = append(issues, "generator.rate_per_second must be >= 1")
	}
	if c.Generator.FraudRatio < 0 || c.Generator.FraudRatio > 1 {
		issues = append(issues, "generator.fraud_ratio must be between 0.0 and 1.0")
	}
	if c.Generator.CardholderCount < 1 {
		issues = append(issues, "generator.cardholder_count must be >= 1")
	}
	if c.Generator.JitterPct < 0 || c.Generator.JitterPct > 1 {
		issues = append(issues, "generator.jitter_pct must be between 0.0 and 1.0")
	}
	if c.Metrics.ListenAddr == "" {
		issues = append(issues, "metrics.listen_addr is required")
	}

	return issues
}

