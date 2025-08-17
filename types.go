package binancefix

import (
	"sync/atomic"
	"time"
)

// TradeData represents a single trade event
type TradeData struct {
	Symbol    string    `json:"symbol"`
	TradeID   int64     `json:"trade_id"`
	Price     float64   `json:"price"`
	Quantity  float64   `json:"quantity"`
	BuyerMaker bool     `json:"buyer_maker"`
	Timestamp time.Time `json:"timestamp"`
}

// SubscriptionRequest represents a trade stream subscription
type SubscriptionRequest struct {
	Symbols []string
	Handler func(*TradeData)
}

// ConnectionStatus represents the connection state
type ConnectionStatus int32

const (
	Disconnected ConnectionStatus = 0
	Connecting   ConnectionStatus = 1
	Connected    ConnectionStatus = 2
	Reconnecting ConnectionStatus = 3
)

// LatencyMetrics tracks performance metrics
type LatencyMetrics struct {
	ParseTime    int64 // atomic
	ProcessTime  int64 // atomic
	MessageCount int64 // atomic
}

func (m *LatencyMetrics) UpdateParseTime(duration time.Duration) {
	atomic.StoreInt64(&m.ParseTime, int64(duration))
}

func (m *LatencyMetrics) UpdateProcessTime(duration time.Duration) {
	atomic.StoreInt64(&m.ProcessTime, int64(duration))
}

func (m *LatencyMetrics) IncrementMessageCount() {
	atomic.AddInt64(&m.MessageCount, 1)
}

func (m *LatencyMetrics) GetStats() (parseTime, processTime time.Duration, messageCount int64) {
	return time.Duration(atomic.LoadInt64(&m.ParseTime)),
		   time.Duration(atomic.LoadInt64(&m.ProcessTime)),
		   atomic.LoadInt64(&m.MessageCount)
}