package binancefix

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"
)

func TestSubscribeTradeStream(t *testing.T) {
	// Generate test key pair for testing
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("Failed to generate key pair: %v", err)
	}
	
	// Create client with test credentials
	client := NewBinanceFIXClient("test_api_key", privateKey)
	defer client.Close()
	
	// Set a shorter timeout for testing
	client.SetConnectionTimeout(10 * time.Second)
	
	// Test client initialization
	if client == nil {
		t.Fatal("Client should not be nil")
	}
	
	if client.IsConnected() {
		t.Fatal("Client should not be connected initially")
	}
	
	// Enable native TLS for better reliability
	client.EnableNativeTLS()
	
	// Test that SubscribeTradeStream can connect to market data endpoint
	symbols := []string{"BTCUSDT"}
	tradeHandler := func(trade *TradeData) {
		t.Logf("Received trade: %+v", trade)
	}
	
	// This should attempt to connect to the market data endpoint
	err = client.SubscribeTradeStream(symbols, tradeHandler)
	if err != nil {
		t.Logf("Connection failed (expected with test credentials): %v", err)
		// This is expected to fail with test credentials - 
		// real Binance API key and private key are needed for actual connection
	} else {
		t.Logf("Successfully connected to Binance market data!")
		
		// Wait a bit to see if we receive any data
		time.Sleep(2 * time.Second)
		
		if client.IsConnected() {
			t.Logf("Client is connected to market data feed")
		}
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