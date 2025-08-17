package binancefix

import (
	"sync"
)

// MessagePool provides object pooling for trade data to reduce GC pressure
type MessagePool struct {
	tradePool sync.Pool
}

// NewMessagePool creates a new message pool
func NewMessagePool() *MessagePool {
	return &MessagePool{
		tradePool: sync.Pool{
			New: func() interface{} {
				return &TradeData{}
			},
		},
	}
}

// GetTradeData gets a trade data object from the pool
func (p *MessagePool) GetTradeData() *TradeData {
	return p.tradePool.Get().(*TradeData)
}

// PutTradeData returns a trade data object to the pool
func (p *MessagePool) PutTradeData(trade *TradeData) {
	// Reset fields
	trade.Symbol = ""
	trade.TradeID = 0
	trade.Price = 0
	trade.Quantity = 0
	trade.BuyerMaker = false
	trade.Timestamp = trade.Timestamp.Truncate(0)
	
	p.tradePool.Put(trade)
}

// StringPool provides string pooling for repeated strings
type StringPool struct {
	pool sync.Pool
}

// NewStringPool creates a new string pool
func NewStringPool() *StringPool {
	return &StringPool{
		pool: sync.Pool{
			New: func() interface{} {
				return make([]byte, 0, 256)
			},
		},
	}
}

// GetBuffer gets a byte buffer from the pool
func (p *StringPool) GetBuffer() []byte {
	return p.pool.Get().([]byte)[:0]
}

// PutBuffer returns a byte buffer to the pool
func (p *StringPool) PutBuffer(buf []byte) {
	if cap(buf) > 1024 { // Don't pool large buffers
		return
	}
	p.pool.Put(buf)
}