package binancefix

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"
)

func TestSubscribeTradeStream(t *testing.T) {
	// Generate test key pair
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("Failed to generate key pair: %v", err)
	}
	
	client := NewBinanceFIXClient("test_api_key", privateKey)
	defer client.Close()
	
	// Test trade handler
	receivedTrades := make(chan *TradeData, 100)
	tradeHandler := func(trade *TradeData) {
		receivedTrades <- trade
	}
	
	// Note: This test would require actual Binance credentials to run
	// For now, we just test the client initialization
	
	if client == nil {
		t.Fatal("Client should not be nil")
	}
	
	if !client.IsConnected() {
		// Expected when not actually connected
		t.Log("Client not connected (expected for test)")
	}
}

func BenchmarkMessagePool(b *testing.B) {
	pool := NewMessagePool()
	
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			trade := pool.GetTradeData()
			trade.Symbol = "BTCUSDT"
			trade.Price = 50000.0
			trade.Quantity = 1.0
			trade.TradeID = 12345
			pool.PutTradeData(trade)
		}
	})
}

func BenchmarkTradeDataAllocation(b *testing.B) {
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			trade := &TradeData{
				Symbol:   "BTCUSDT",
				Price:    50000.0,
				Quantity: 1.0,
				TradeID:  12345,
			}
			_ = trade
		}
	})
}

func BenchmarkStringPool(b *testing.B) {
	pool := NewStringPool()
	
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			buf := pool.GetBuffer()
			buf = append(buf, "BTCUSDT"...)
			pool.PutBuffer(buf)
		}
	})
}

func BenchmarkLatencyMetrics(b *testing.B) {
	metrics := &LatencyMetrics{}
	
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			start := time.Now()
			metrics.UpdateParseTime(time.Since(start))
			metrics.IncrementMessageCount()
		}
	})
}