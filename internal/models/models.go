// Package models holds shared types for the fraud-sim pipeline.
// Every struct here flows from generator to producer to Kafka,
// and eventually into downstream fraud detectors.
package models

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"time"
)

// Transaction represents a synthetic card payment event.
// Some fields are deliberately rich so downstream rules engines
// have enough signal to classify fraud vs legitimate activity.
type Transaction struct {
	ID          string    `json:"id"`
	CardNumber  string    `json:"card_number"`
	Amount      float64   `json:"amount"`
	Currency    string    `json:"currency"`
	Merchant    string    `json:"merchant"`
	MCC         string    `json:"mcc"` // Merchant Category Code
	Timestamp   time.Time `json:"timestamp"`
	Location    string    `json:"location"`
	IPAddress   string    `json:"ip_address"`
	DeviceID    string    `json:"device_id"`
	IsFraud     bool      `json:"is_fraud"`
	FraudReason string    `json:"fraud_reason,omitempty"`
}

// Cardholder is a synthetic identity that generates transactions.
// Keeping a pool of these lets the generator produce coherent
// transaction histories instead of random noise.
type Cardholder struct {
	ID         string
	CardNumber string
	Name       string
	HomeCity   string
	HomeLat    float64
	HomeLng    float64
	DeviceID   string
	IPPrefix   string
	AvgSpend   float64 // rolling average monthly spend
	IsFraudRing bool   // if true, this cardholder deliberately generates fraud patterns
}

// MarshalJSON returns the transaction as compact JSON bytes.
// Used heavily in the hot path, so we avoid unnecessary allocations.
func (t *Transaction) MarshalJSON() ([]byte, error) {
	type alias Transaction
	return json.Marshal((*alias)(t))
}

// Key returns a consistent Kafka partition key derived from the card number.
// Grouping by card ensures ordered processing per cardholder downstream.
func (t *Transaction) Key() []byte {
	return []byte(t.CardNumber)
}

// String returns a one-line summary useful for debug logging.
func (t *Transaction) String() string {
	fraudTag := "LEGIT"
	if t.IsFraud {
		fraudTag = fmt.Sprintf("FRAUD(%s)", t.FraudReason)
	}
	return fmt.Sprintf("[%s] %s $%.2f @ %s | %s | %s",
		fraudTag, t.CardNumber, t.Amount, t.Merchant, t.Location, t.Timestamp.Format(time.RFC3339))
}

// --- Synthetic data pools ---

// Merchant pool: realistic merchant names paired with MCC codes.
var Merchants = []struct {
	Name string
	MCC  string
}{
	{"Whole Foods Market", "5411"},
	{"Shell Gas Station", "5542"},
	{"Delta Airlines", "3000"},
	{"Marriott Hotels", "3501"},
	{"Apple Online Store", "5732"},
	{"Starbucks Coffee", "5814"},
	{"Home Depot", "5200"},
	{"Netflix Subscription", "4899"},
	{"Uber Rides", "4121"},
	{"Chipotle Mexican Grill", "5814"},
	{"Best Buy Electronics", "5732"},
	{"Chevron Fuel", "5542"},
	{"Amazon Marketplace", "5399"},
	{"McDonald's", "5814"},
	{"Southwest Airlines", "3000"},
	{"Walmart Supercenter", "5310"},
	{"DoorDash Delivery", "5499"},
	{"Nike Direct", "5651"},
	{"AT&T Wireless", "4814"},
	{"Costco Wholesale", "5300"},
}

// City pool with approximate lat/lng coordinates.
var Cities = []struct {
	Name string
	Lat  float64
	Lng  float64
}{
	{"New York, NY", 40.7128, -74.0060},
	{"Los Angeles, CA", 34.0522, -118.2437},
	{"Chicago, IL", 41.8781, -87.6298},
	{"Houston, TX", 29.7604, -95.3698},
	{"Phoenix, AZ", 33.4484, -112.0740},
	{"Philadelphia, PA", 39.9526, -75.1652},
	{"San Antonio, TX", 29.4241, -98.4936},
	{"San Diego, CA", 32.7157, -117.1611},
	{"Dallas, TX", 32.7767, -96.7970},
	{"Miami, FL", 25.7617, -80.1918},
	{"Austin, TX", 30.2672, -97.7431},
	{"Seattle, WA", 47.6062, -122.3321},
	{"Denver, CO", 39.7392, -104.9903},
	{"Atlanta, GA", 33.7490, -84.3880},
	{"Boston, MA", 42.3601, -71.0589},
}

// CityIndex picks a random city from the pool.
func CityIndex(rng *rand.Rand) int {
	return rng.Intn(len(Cities))
}

// MerchantIndex picks a random merchant from the pool.
func MerchantIndex(rng *rand.Rand) int {
	return rng.Intn(len(Merchants))
}

