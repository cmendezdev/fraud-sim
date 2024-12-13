package generator

import (
	"testing"
	"time"

	"github.com/cmendezdev/fraud-sim/internal/config"
	"github.com/cmendezdev/fraud-sim/internal/models"
)

func TestNew(t *testing.T) {
	cfg := config.GeneratorConfig{
		RatePerSecond:   10,
		FraudRatio:      0.05,
		CardholderCount: 50,
		JitterPct:       0.0,
		SpikeMultiplier: 1.0,
		SpikeDuration:   1 * time.Second,
		SpikeCooldown:   1 * time.Hour,
	}
	g := New(cfg)

	if g == nil {
		t.Fatal("expected non-nil generator")
	}
	if len(g.cardholders) != cfg.CardholderCount {
		t.Fatalf("expected %d cardholders, got %d", cfg.CardholderCount, len(g.cardholders))
	}
	if g.Tx() == nil {
		t.Fatal("expected non-nil Tx channel")
	}
}

func TestGenerateOne(t *testing.T) {
	cfg := config.GeneratorConfig{
		RatePerSecond:   10,
		FraudRatio:      0.0, // no fraud so we can test clean generation
		CardholderCount: 10,
		JitterPct:       0.0,
		SpikeMultiplier: 1.0,
		SpikeDuration:   1 * time.Second,
		SpikeCooldown:   1 * time.Hour,
	}
	g := New(cfg)
	g.Start()

	// Read a few transactions
	var txs []*models.Transaction
	timeout := time.After(2 * time.Second)

collect:
	for i := 0; i < 5; i++ {
		select {
		case tx, ok := <-g.Tx():
			if !ok {
				break collect
			}
			txs = append(txs, tx)
		case <-timeout:
			break collect
		}
	}

	g.Stop()

	if len(txs) == 0 {
		t.Fatal("expected at least one transaction")
	}
	for _, tx := range txs {
		if tx.ID == "" {
			t.Error("transaction has empty ID")
		}
		if tx.CardNumber == "" {
			t.Error("transaction has empty CardNumber")
		}
		if tx.Amount <= 0 {
			t.Errorf("transaction has non-positive amount: %.2f", tx.Amount)
		}
		if tx.Currency != "USD" {
			t.Errorf("expected USD currency, got %s", tx.Currency)
		}
		if tx.Merchant == "" {
			t.Error("transaction has empty Merchant")
		}
		if tx.Timestamp.IsZero() {
			t.Error("transaction has zero timestamp")
		}
	}
}

func TestFraudInjection(t *testing.T) {
	cfg := config.GeneratorConfig{
		RatePerSecond:   100,
		FraudRatio:      1.0, // 100% fraud
		CardholderCount: 20,
		JitterPct:       0.0,
		SpikeMultiplier: 1.0,
		SpikeDuration:   1 * time.Second,
		SpikeCooldown:   1 * time.Hour,
	}
	g := New(cfg)
	g.Start()

	var fraudCount int
	var total int
	timeout := time.After(3 * time.Second)

collect:
	for {
		select {
		case tx, ok := <-g.Tx():
			if !ok {
				break collect
			}
			total++
			if tx.IsFraud {
				fraudCount++
				if tx.FraudReason == "" {
					t.Error("fraudulent transaction has empty FraudReason")
				}
			}
			if total >= 50 {
				break collect
			}
		case <-timeout:
			break collect
		}
	}

	g.Stop()

	if total == 0 {
		t.Fatal("expected transactions with 100% fraud ratio")
	}
	// With 100% fraud ratio and some cardholders in fraud ring,
	// nearly all should be fraud. Allow small margin for edge cases.
	fraudPct := float64(fraudCount) / float64(total)
	if fraudPct < 0.90 {
		t.Errorf("expected >=90%% fraud, got %.1f%% (%d/%d)", fraudPct*100, fraudCount, total)
	}
}

func TestGenerateCardNumber(t *testing.T) {
	// We can't import the unexported function, so test via transaction generation.
	cfg := config.GeneratorConfig{
		RatePerSecond:   10,
		FraudRatio:      0.0,
		CardholderCount: 5,
		JitterPct:       0.0,
		SpikeMultiplier: 1.0,
		SpikeDuration:   1 * time.Second,
		SpikeCooldown:   1 * time.Hour,
	}
	g := New(cfg)
	g.Start()

	select {
	case tx := <-g.Tx():
		if len(tx.CardNumber) != 16 {
			t.Errorf("expected 16-digit card number, got %d digits: %s", len(tx.CardNumber), tx.CardNumber)
		}
		if tx.CardNumber[0] != '4' {
			t.Errorf("expected Visa-like BIN (starts with 4), got %s", tx.CardNumber)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timeout waiting for transaction")
	}

	g.Stop()
}

func TestStop(t *testing.T) {
	cfg := config.GeneratorConfig{
		RatePerSecond:   50,
		FraudRatio:      0.0,
		CardholderCount: 10,
		JitterPct:       0.0,
		SpikeMultiplier: 1.0,
		SpikeDuration:   1 * time.Second,
		SpikeCooldown:   1 * time.Hour,
	}
	g := New(cfg)
	g.Start()

	// Let it run briefly, then stop.
	time.Sleep(100 * time.Millisecond)
	g.Stop()

	// After stop, the channel should be closed.
	// Drain any remaining items.
	drained := 0
	for range g.Tx() {
		drained++
	}

	// We expect at least a few transactions were generated.
	if g.TotalGenerated() == 0 {
		t.Error("expected some transactions to be generated")
	}
	_ = drained

	// Calling Stop again should be safe (idempotent).
	g.Stop()
}

