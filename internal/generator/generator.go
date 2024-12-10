// Package generator creates synthetic transaction streams with
// configurable fraud injection patterns. It maintains a pool of
// cardholder identities and generates events that mimic real
// spending behavior, layered with deliberate anomalies.
package generator

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/cmendezdev/fraud-sim/internal/config"
	"github.com/cmendezdev/fraud-sim/internal/models"
)

// Generator produces Transaction events on a channel.
// Callers read from Tx() and are responsible for draining.
type Generator struct {
	cfg config.GeneratorConfig

	txCh      chan *models.Transaction
	cardholders []*models.Cardholder
	rng       *rand.Rand
	rngMu     sync.Mutex

	// State for spike scheduling
	nextSpikeAt   time.Time
	spikeActive   atomic.Bool
	spikeStopCh   chan struct{}

	// Lifecycle
	stopCh chan struct{}
	wg     sync.WaitGroup

	// Counters for observability
	totalGen   atomic.Int64
	fraudGen   atomic.Int64
}

// New creates a Generator and pre-populates the cardholder pool.
func New(cfg config.GeneratorConfig) *Generator {
	g := &Generator{
		cfg:        cfg,
		txCh:       make(chan *models.Transaction, cfg.RatePerSecond*2), // buffer 2s of traffic
		cardholders: make([]*models.Cardholder, cfg.CardholderCount),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
		stopCh:     make(chan struct{}),
	}

	// Pre-seed cardholders. ~10% are flagged as fraud-ring participants.
	for i := 0; i < cfg.CardholderCount; i++ {
		city := models.Cities[models.CityIndex(g.rng)]
		isFraudRing := g.rng.Float64() < 0.10
		g.cardholders[i] = &models.Cardholder{
			ID:          fmt.Sprintf("CH-%06d", i),
			CardNumber:  generateCardNumber(g.rng),
			Name:        fmt.Sprintf("Cardholder-%d", i),
			HomeCity:    city.Name,
			HomeLat:     city.Lat,
			HomeLng:     city.Lng,
			DeviceID:    uuid.NewString(),
			IPPrefix:    fmt.Sprintf("10.%d.%d", g.rng.Intn(256), g.rng.Intn(256)),
			AvgSpend:    20.0 + g.rng.Float64()*180.0, // $20-$200 average tx
			IsFraudRing: isFraudRing,
		}
	}

	return g
}

// Tx returns the read-only channel of generated transactions.
func (g *Generator) Tx() <-chan *models.Transaction {
	return g.txCh
}

// TotalGenerated returns the count of transactions produced so far.
func (g *Generator) TotalGenerated() int64 {
	return g.totalGen.Load()
}

// FraudGenerated returns the count of fraud-labeled transactions.
func (g *Generator) FraudGenerated() int64 {
	return g.fraudGen.Load()
}

// Start begins the generation loop. It runs until Stop() is called.
func (g *Generator) Start() {
	g.wg.Add(1)
	go g.loop()
}

// Stop signals the generator to shut down and closes the output channel.
func (g *Generator) Stop() {
	close(g.stopCh)
	g.wg.Wait()
	close(g.txCh)
}

// loop is the main generation loop. It uses a ticker to pace output
// and applies jitter so the stream doesn't look perfectly uniform.
func (g *Generator) loop() {
	defer g.wg.Done()

	baseInterval := time.Second / time.Duration(g.cfg.RatePerSecond)
	ticker := time.NewTicker(baseInterval)
	defer ticker.Stop()

	// Schedule the first spike
	g.scheduleNextSpike()

	for {
		select {
		case <-g.stopCh:
			return
		case <-ticker.C:
			g.generateOne()

			// Re-jitter the ticker periodically for burstiness.
			// We adjust every ~200 ticks to avoid thrashing the timer.
			if g.totalGen.Load()%200 == 0 {
				jittered := g.jitterInterval(baseInterval)
				ticker.Reset(jittered)
			}
		}
	}
}

// generateOne creates a single transaction and pushes it to the channel.
func (g *Generator) generateOne() {
	g.rngMu.Lock()

	// During a spike, produce extra transactions
	multiplier := 1
	if g.spikeActive.Load() {
		multiplier = int(g.cfg.SpikeMultiplier)
	}

	for i := 0; i < multiplier; i++ {
		tx := g.buildTransaction()
		g.txCh <- tx
		g.totalGen.Add(1)
		if tx.IsFraud {
			g.fraudGen.Add(1)
		}
	}

	g.rngMu.Unlock()

	// Check if it's time to start a spike
	if time.Now().After(g.nextSpikeAt) && !g.spikeActive.Load() {
		g.triggerSpike()
	}
}

// buildTransaction assembles a single transaction, deciding whether
// it should be fraudulent based on the cardholder profile and fraud_ratio.
func (g *Generator) buildTransaction() *models.Transaction {
	ch := g.cardholders[g.rng.Intn(len(g.cardholders))]
	merch := models.Merchants[models.MerchantIndex(g.rng)]
	city := models.Cities[models.CityIndex(g.rng)]

	amount := g.normalAmount(ch)
	timestamp := time.Now().UTC().Add(-time.Duration(g.rng.Int63n(5000)) * time.Millisecond)

	tx := &models.Transaction{
		ID:         uuid.NewString(),
		CardNumber: ch.CardNumber,
		Amount:     math.Round(amount*100) / 100,
		Currency:   "USD",
		Merchant:   merch.Name,
		MCC:        merch.MCC,
		Timestamp:  timestamp,
		Location:   city.Name,
		IPAddress:  fmt.Sprintf("%s.%d", ch.IPPrefix, g.rng.Intn(256)),
		DeviceID:   ch.DeviceID,
		IsFraud:    false,
	}

	// Decide fraud injection
	if g.shouldBeFraud(ch, tx) {
		g.injectFraudPattern(ch, tx)
	}

	return tx
}

// normalAmount generates an amount near the cardholder's average spend
// using a lognormal-ish distribution. Most transactions cluster around
// the average, with a long tail of higher values.
func (g *Generator) normalAmount(ch *models.Cardholder) float64 {
	// Box-Muller-ish: sum of two uniforms creates a triangular distribution
	// centered on the mean, which looks more realistic than pure normal.
	u1 := g.rng.Float64()
	u2 := g.rng.Float64()
	delta := (u1 - u2) * ch.AvgSpend * 0.5
	amount := ch.AvgSpend + delta
	if amount < 1.0 {
		amount = 1.0
	}
	return amount
}

// shouldBeFraud determines whether a given transaction should be flagged.
// Fraud-ring cardholders have a much higher probability of generating
// fraud transactions, simulating coordinated attack patterns.
func (g *Generator) shouldBeFraud(ch *models.Cardholder, tx *models.Transaction) bool {
	baseRate := g.cfg.FraudRatio
	if ch.IsFraudRing {
		baseRate = baseRate * 5 // fraud-ring members are 5x more likely
		if baseRate > 1.0 {
			baseRate = 1.0
		}
	}
	return g.rng.Float64() < baseRate
}

// injectFraudPattern mutates the transaction to exhibit a specific
// fraud archetype. Each pattern simulates a real-world attack vector
// that fraud detection pipelines should catch.
func (g *Generator) injectFraudPattern(ch *models.Cardholder, tx *models.Transaction) {
	tx.IsFraud = true

	pattern := g.rng.Intn(5)
	switch pattern {
	case 0:
		// Velocity attack: timestamp jumps backward to simulate
		// a burst of transactions in rapid succession. The amount
		// stays normal to avoid tripping simple amount thresholds.
		tx.FraudReason = "velocity_spike"

	case 1:
		// Amount anomaly: transaction is 10-50x the cardholder's
		// normal spend. Classic BIN attack or account takeover.
		tx.Amount = math.Round(ch.AvgSpend*float64(10+g.rng.Intn(40))*100) / 100
		tx.FraudReason = "amount_anomaly"

	case 2:
		// Geographic mismatch: the transaction location is far from
		// the cardholder's home city, but the IP still resolves to home.
		// Simulates a card-present transaction in a different state.
		remote := models.Cities[models.CityIndex(g.rng)]
		tx.Location = remote.Name
		tx.FraudReason = "geo_mismatch"

	case 3:
		// High-risk MCC: gambling, crypto, or wire transfer categories
		// that legitimate cardholders rarely use at scale.
		highRiskMCCs := []string{"7995", "6051", "4829", "6012"}
		tx.MCC = highRiskMCCs[g.rng.Intn(len(highRiskMCCs))]
		tx.Merchant = "Unregulated Exchange"
		tx.Amount = math.Round(float64(500+g.rng.Intn(9500))*100) / 100
		tx.FraudReason = "high_risk_mcc"

	case 4:
		// Device swap: the device ID doesn't match the cardholder's
		// known device. Indicates a new device being used with stolen
		// card credentials.
		tx.DeviceID = uuid.NewString()
		tx.FraudReason = "device_mismatch"
	}
}

// jitterInterval applies random variance to the base interval.
// Jitter helps avoid perfectly uniform traffic that looks nothing
// like real production streams.
func (g *Generator) jitterInterval(base time.Duration) time.Duration {
	g.rngMu.Lock()
	defer g.rngMu.Unlock()
	jitter := 1.0 + (g.rng.Float64()-0.5)*2*g.cfg.JitterPct
	return time.Duration(float64(base) * jitter)
}

// scheduleNextSpike sets the time for the next traffic spike.
func (g *Generator) scheduleNextSpike() {
	g.rngMu.Lock()
	defer g.rngMu.Unlock()
	cooldownJitter := time.Duration(float64(g.cfg.SpikeCooldown) * (0.5 + g.rng.Float64()))
	g.nextSpikeAt = time.Now().Add(g.cfg.SpikeCooldown + cooldownJitter)
}

// triggerSpike starts a burst of high-volume traffic for SpikeDuration.
func (g *Generator) triggerSpike() {
	if !g.spikeActive.CompareAndSwap(false, true) {
		return // already spiking
	}

	g.spikeStopCh = make(chan struct{})
	go func() {
		select {
		case <-time.After(g.cfg.SpikeDuration):
		case <-g.stopCh:
		}
		g.spikeActive.Store(false)
		g.scheduleNextSpike()
	}()
}

// generateCardNumber creates a synthetic card number that passes
// basic Luhn check structure but belongs to no real issuer.
// Uses a 4xxx prefix (Visa-like BIN) for recognizability.
func generateCardNumber(rng *rand.Rand) string {
	digits := make([]int, 16)
	digits[0] = 4
	for i := 1; i < 15; i++ {
		digits[i] = rng.Intn(10)
	}
	// Luhn checksum for the 16th digit
	sum := 0
	for i := 0; i < 15; i++ {
		d := digits[i]
		if i%2 == 0 {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
	}
	digits[15] = (10 - (sum % 10)) % 10

	cardNum := ""
	for _, d := range digits {
		cardNum += fmt.Sprintf("%d", d)
	}
	return cardNum
}

