package binancefix

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quickfixgo/quickfix"
	"github.com/quickfixgo/quickfix/config"
	"github.com/quickfixgo/quickfix/store/memory"
)

const (
	BinanceFIXHost = "fix-oe.binance.com"
	BinanceFIXPort = "9000"
	FixVersion     = "FIX.4.4"
	
	// FIX Tags
	TagMsgType                 = "35"
	TagMDReqID                = "262" 
	TagSubscriptionRequestType = "263"
	TagMDEntryType            = "269"
	TagSymbol                 = "55"
	TagMarketDepth            = "264"
	TagMDUpdateType           = "265"
	TagNoMDEntryTypes         = "267"
	TagNoRelatedSym           = "146"
	
	// Message Types
	MsgTypeMarketDataRequest = "V"
	MsgTypeMarketDataSnapshot = "W"
	MsgTypeMarketDataIncremental = "X"
	
	// Subscription Types
	SubscribeType   = "1"
	UnsubscribeType = "2"
	
	// MD Entry Types
	MDEntryTypeTrade = "2"
)

type BinanceFIXClient struct {
	apiKey     string
	privateKey ed25519.PrivateKey
	initiator  *quickfix.Initiator
	
	status       int32 // atomic ConnectionStatus
	subscriptions map[string]func(*TradeData)
	subMutex     sync.RWMutex
	
	metrics      *LatencyMetrics
	tradeChannel chan *TradeData
	errorChannel chan error
	
	// Memory pools for low-latency optimization
	messagePool *MessagePool
	stringPool  *StringPool
	
	ctx    context.Context
	cancel context.CancelFunc
}

// NewBinanceFIXClient creates a new Binance FIX API client
func NewBinanceFIXClient(apiKey string, privateKey ed25519.PrivateKey) *BinanceFIXClient {
	ctx, cancel := context.WithCancel(context.Background())
	
	client := &BinanceFIXClient{
		apiKey:        apiKey,
		privateKey:    privateKey,
		subscriptions: make(map[string]func(*TradeData)),
		metrics:       &LatencyMetrics{},
		tradeChannel:  make(chan *TradeData, 10000), // High capacity buffer
		errorChannel:  make(chan error, 100),
		messagePool:   NewMessagePool(),
		stringPool:    NewStringPool(),
		ctx:           ctx,
		cancel:        cancel,
	}
	
	return client
}

// SubscribeTradeStream subscribes to trade stream for multiple symbols
func (c *BinanceFIXClient) SubscribeTradeStream(symbols []string, handler func(*TradeData)) error {
	if len(symbols) == 0 {
		return fmt.Errorf("at least one symbol must be provided")
	}
	
	// Store subscription handlers
	c.subMutex.Lock()
	for _, symbol := range symbols {
		c.subscriptions[symbol] = handler
	}
	c.subMutex.Unlock()
	
	// Connect if not already connected
	if atomic.LoadInt32(&c.status) != int32(Connected) {
		if err := c.connect(); err != nil {
			return fmt.Errorf("failed to connect: %w", err)
		}
	}
	
	// Send market data request
	return c.sendMarketDataRequest(symbols)
}

func (c *BinanceFIXClient) connect() error {
	atomic.StoreInt32(&c.status, int32(Connecting))
	
	cfg := config.NewConfig()
	cfg.Set("BeginString", FixVersion)
	cfg.Set("SenderCompID", c.apiKey)
	cfg.Set("TargetCompID", "BINANCE")
	cfg.Set("SocketConnectHost", BinanceFIXHost)
	cfg.Set("SocketConnectPort", BinanceFIXPort)
	cfg.Set("HeartBtInt", "30")
	cfg.Set("ReconnectInterval", "5")
	cfg.Set("ResetOnLogon", "Y")
	cfg.Set("ResetOnLogout", "Y")
	cfg.Set("ResetOnDisconnect", "Y")
	cfg.Set("UseSSL", "Y")
	cfg.Set("SocketUseSSL", "Y")
	
	storeFactory := memory.NewStoreFactory()
	
	app := &fixApplication{client: c}
	initiator, err := quickfix.NewInitiator(app, storeFactory, cfg)
	if err != nil {
		atomic.StoreInt32(&c.status, int32(Disconnected))
		return fmt.Errorf("failed to create initiator: %w", err)
	}
	
	c.initiator = initiator
	
	if err := initiator.Start(); err != nil {
		atomic.StoreInt32(&c.status, int32(Disconnected))
		return fmt.Errorf("failed to start initiator: %w", err)
	}
	
	// Wait for connection with timeout
	timeout := time.After(30 * time.Second)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	
	for {
		select {
		case <-timeout:
			atomic.StoreInt32(&c.status, int32(Disconnected))
			return fmt.Errorf("connection timeout")
		case <-ticker.C:
			if atomic.LoadInt32(&c.status) == int32(Connected) {
				return nil
			}
		case <-c.ctx.Done():
			return fmt.Errorf("context cancelled")
		}
	}
}

func (c *BinanceFIXClient) sendMarketDataRequest(symbols []string) error {
	msg := quickfix.NewMessage()
	msg.Header.Set(quickfix.NewStringField(TagMsgType, MsgTypeMarketDataRequest))
	
	// Unique request ID
	reqID := fmt.Sprintf("TRADE_%d", time.Now().UnixNano())
	msg.Body.Set(quickfix.NewStringField(TagMDReqID, reqID))
	
	// Subscribe to trades
	msg.Body.Set(quickfix.NewStringField(TagSubscriptionRequestType, SubscribeType))
	msg.Body.Set(quickfix.NewStringField(TagMarketDepth, "0"))
	msg.Body.Set(quickfix.NewStringField(TagMDUpdateType, "0"))
	
	// Number of MD entry types (just trades)
	msg.Body.Set(quickfix.NewStringField(TagNoMDEntryTypes, "1"))
	msg.Body.Set(quickfix.NewStringField(TagMDEntryType, MDEntryTypeTrade))
	
	// Number of symbols
	msg.Body.Set(quickfix.NewStringField(TagNoRelatedSym, strconv.Itoa(len(symbols))))
	
	// Add symbols
	for _, symbol := range symbols {
		msg.Body.Set(quickfix.NewStringField(TagSymbol, symbol))
	}
	
	return c.sendMessage(msg)
}

func (c *BinanceFIXClient) sendMessage(msg *quickfix.Message) error {
	if c.initiator == nil {
		return fmt.Errorf("not connected")
	}
	
	session, err := c.initiator.GetSessions()[0], error(nil)
	if len(c.initiator.GetSessions()) == 0 {
		return fmt.Errorf("no active sessions")
	}
	
	return quickfix.SendToTarget(msg, session)
}

// GetMetrics returns current performance metrics
func (c *BinanceFIXClient) GetMetrics() (parseTime, processTime time.Duration, messageCount int64) {
	return c.metrics.GetStats()
}

// Close gracefully shuts down the client
func (c *BinanceFIXClient) Close() error {
	c.cancel()
	
	if c.initiator != nil {
		c.initiator.Stop()
	}
	
	close(c.tradeChannel)
	close(c.errorChannel)
	
	atomic.StoreInt32(&c.status, int32(Disconnected))
	return nil
}

// IsConnected returns true if the client is connected
func (c *BinanceFIXClient) IsConnected() bool {
	return atomic.LoadInt32(&c.status) == int32(Connected)
}

// GetTradeChannel returns the channel for receiving trade data
func (c *BinanceFIXClient) GetTradeChannel() <-chan *TradeData {
	return c.tradeChannel
}

// GetErrorChannel returns the channel for receiving errors
func (c *BinanceFIXClient) GetErrorChannel() <-chan error {
	return c.errorChannel
}

// GetMessagePool returns the message pool for efficient memory management
func (c *BinanceFIXClient) GetMessagePool() *MessagePool {
	return c.messagePool
}