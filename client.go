package binancefix

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quickfixgo/quickfix"
)

const (
	BinanceFIXHost = "fix-md.binance.com"  // Market data endpoint
	BinanceFIXPort = "9000"
	FixVersion     = "FIX.4.4"

	// FIX Tags
	TagMsgType                 = "35"
	TagMDReqID                 = "262"
	TagSubscriptionRequestType = "263"
	TagMDEntryType             = "269"
	TagSymbol                  = "55"
	TagMarketDepth             = "264"
	TagMDUpdateType            = "265"
	TagNoMDEntryTypes          = "267"
	TagNoRelatedSym            = "146"

	// Message Types
	MsgTypeMarketDataRequest     = "V"
	MsgTypeMarketDataSnapshot    = "W"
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

	// Native TLS connection (alternative to QuickFIX)
	nativeConn   *FIXConnection
	useNativeTLS bool

	status        int32 // atomic ConnectionStatus
	subscriptions map[string]func(*TradeData)
	subMutex      sync.RWMutex

	metrics      *LatencyMetrics
	tradeChannel chan *TradeData
	errorChannel chan error

	// Memory pools for low-latency optimization
	messagePool *MessagePool
	stringPool  *StringPool

	// Configuration
	connectionTimeout time.Duration

	ctx    context.Context
	cancel context.CancelFunc
}

// NewBinanceFIXClient creates a new Binance FIX API client
func NewBinanceFIXClient(apiKey string, privateKey ed25519.PrivateKey) *BinanceFIXClient {
	ctx, cancel := context.WithCancel(context.Background())

	client := &BinanceFIXClient{
		apiKey:            apiKey,
		privateKey:        privateKey,
		subscriptions:     make(map[string]func(*TradeData)),
		metrics:           &LatencyMetrics{},
		tradeChannel:      make(chan *TradeData, 10000), // High capacity buffer
		errorChannel:      make(chan error, 100),
		messagePool:       NewMessagePool(),
		stringPool:        NewStringPool(),
		connectionTimeout: 5 * time.Second, // Default timeout
		ctx:               ctx,
		cancel:            cancel,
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

	// Use native TLS connection if enabled
	if c.useNativeTLS {
		return c.connectNativeTLS()
	}

	// Otherwise use QuickFIX
	cfg := quickfix.NewSettings()
	globalSettings := cfg.GlobalSettings()
	globalSettings.Set("BeginString", FixVersion)
	globalSettings.Set("SenderCompID", c.apiKey) // API key required even for market data
	globalSettings.Set("TargetCompID", "BINANCE")
	globalSettings.Set("SocketConnectHost", BinanceFIXHost)
	globalSettings.Set("SocketConnectPort", BinanceFIXPort)
	globalSettings.Set("HeartBtInt", "30")
	globalSettings.Set("ReconnectInterval", "5")
	globalSettings.Set("ResetOnLogon", "Y")
	globalSettings.Set("ResetOnLogout", "Y")
	globalSettings.Set("ResetOnDisconnect", "Y")
	globalSettings.Set("UseSSL", "Y")
	globalSettings.Set("SocketUseSSL", "Y")

	// Binance-specific settings
	globalSettings.Set("LogonTimeout", "10")
	globalSettings.Set("LogoutTimeout", "5")

	storeFactory := quickfix.NewMemoryStoreFactory()

	app := &fixApplication{client: c}
	logFactory := quickfix.NewNullLogFactory()
	initiator, err := quickfix.NewInitiator(app, storeFactory, cfg, logFactory)
	if err != nil {
		atomic.StoreInt32(&c.status, int32(Disconnected))
		return fmt.Errorf("failed to create initiator: %w", err)
	}

	c.initiator = initiator

	if err := initiator.Start(); err != nil {
		atomic.StoreInt32(&c.status, int32(Disconnected))
		return fmt.Errorf("failed to start initiator: %w", err)
	}

	// Wait for connection with configurable timeout
	timeout := time.After(c.connectionTimeout)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			atomic.StoreInt32(&c.status, int32(Disconnected))
			if c.initiator != nil {
				c.initiator.Stop()
			}
			return fmt.Errorf("connection timeout after %v - check credentials and network connectivity", c.connectionTimeout)
		case <-ticker.C:
			if atomic.LoadInt32(&c.status) == int32(Connected) {
				return nil
			}
		case <-c.ctx.Done():
			atomic.StoreInt32(&c.status, int32(Disconnected))
			if c.initiator != nil {
				c.initiator.Stop()
			}
			return fmt.Errorf("context cancelled")
		}
	}
}

func (c *BinanceFIXClient) sendMarketDataRequest(symbols []string) error {
	// Use native connection if available
	if c.useNativeTLS && c.nativeConn != nil {
		return c.nativeConn.SendMarketDataRequest(symbols)
	}

	// Otherwise use QuickFIX
	msg := quickfix.NewMessage()
	msg.Header.SetString(quickfix.Tag(35), MsgTypeMarketDataRequest)

	// Unique request ID
	reqID := fmt.Sprintf("TRADE_%d", time.Now().UnixNano())
	msg.Body.SetString(quickfix.Tag(262), reqID)

	// Subscribe to trades
	msg.Body.SetString(quickfix.Tag(263), SubscribeType)
	msg.Body.SetString(quickfix.Tag(264), "0")
	msg.Body.SetString(quickfix.Tag(265), "0")

	// Number of MD entry types (just trades)
	msg.Body.SetString(quickfix.Tag(267), "1")
	msg.Body.SetString(quickfix.Tag(269), MDEntryTypeTrade)

	// Number of symbols
	msg.Body.SetString(quickfix.Tag(146), strconv.Itoa(len(symbols)))

	// Add symbols
	for _, symbol := range symbols {
		msg.Body.SetString(quickfix.Tag(55), symbol)
	}

	return c.sendMessage(msg)
}

func (c *BinanceFIXClient) sendMessage(msg *quickfix.Message) error {
	if c.initiator == nil {
		return fmt.Errorf("not connected")
	}

	return quickfix.Send(msg)
}

// GetMetrics returns current performance metrics
func (c *BinanceFIXClient) GetMetrics() (parseTime, processTime time.Duration, messageCount int64) {
	return c.metrics.GetStats()
}

// Close gracefully shuts down the client
func (c *BinanceFIXClient) Close() error {
	c.cancel()

	if c.nativeConn != nil {
		c.nativeConn.Close()
	}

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

// SetConnectionTimeout sets the connection timeout (useful for testing)
func (c *BinanceFIXClient) SetConnectionTimeout(timeout time.Duration) {
	c.connectionTimeout = timeout
}

// EnableNativeTLS enables native TLS connection instead of QuickFIX
func (c *BinanceFIXClient) EnableNativeTLS() {
	c.useNativeTLS = true
}

// connectNativeTLS establishes connection using native TLS
func (c *BinanceFIXClient) connectNativeTLS() error {
	c.nativeConn = NewFIXConnection(c.apiKey, c.privateKey)

	// Set up message handler
	c.nativeConn.SetMessageHandler(func(msg map[string]string) {
		c.handleNativeMessage(msg)
	})

	// Set up error handler
	c.nativeConn.SetErrorHandler(func(err error) {
		select {
		case c.errorChannel <- err:
		default:
		}
	})

	// Connect
	err := c.nativeConn.Connect(BinanceFIXHost, BinanceFIXPort)
	if err != nil {
		atomic.StoreInt32(&c.status, int32(Disconnected))
		return err
	}

	// Wait for logon confirmation
	timeout := time.After(c.connectionTimeout)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			atomic.StoreInt32(&c.status, int32(Disconnected))
			c.nativeConn.Close()
			return fmt.Errorf("logon timeout after %v", c.connectionTimeout)
		case <-ticker.C:
			if atomic.LoadInt32(&c.status) == int32(Connected) {
				return nil
			}
		case <-c.ctx.Done():
			atomic.StoreInt32(&c.status, int32(Disconnected))
			c.nativeConn.Close()
			return fmt.Errorf("context cancelled")
		}
	}
}

// handleNativeMessage processes messages from native TLS connection
func (c *BinanceFIXClient) handleNativeMessage(msg map[string]string) {
	msgType := msg["35"]

	switch msgType {
	case "A": // Logon acknowledgment
		atomic.StoreInt32(&c.status, int32(Connected))
	case "5": // Logout
		atomic.StoreInt32(&c.status, int32(Disconnected))
		if text, exists := msg["58"]; exists {
			c.errorChannel <- fmt.Errorf("logout: %s", text)
		}
	case "W", "X": // Market data
		c.processMarketData(msg)
	}
}

// processMarketData processes market data messages
func (c *BinanceFIXClient) processMarketData(msg map[string]string) {
	start := time.Now()

	// Check if it's a trade update
	if entryType := msg["269"]; entryType == "2" {
		trade := c.messagePool.GetTradeData()

		// Parse trade data
		if symbol, exists := msg["55"]; exists {
			trade.Symbol = symbol
		}

		if priceStr, exists := msg["270"]; exists {
			if price, err := strconv.ParseFloat(priceStr, 64); err == nil {
				trade.Price = price
			}
		}

		if qtyStr, exists := msg["271"]; exists {
			if qty, err := strconv.ParseFloat(qtyStr, 64); err == nil {
				trade.Quantity = qty
			}
		}

		if tradeIDStr, exists := msg["1003"]; exists {
			if tradeID, err := strconv.ParseInt(tradeIDStr, 10, 64); err == nil {
				trade.TradeID = tradeID
			}
		}

		trade.Timestamp = time.Now()

		// Update metrics
		c.metrics.UpdateParseTime(time.Since(start))
		c.metrics.IncrementMessageCount()

		// Send to channel
		select {
		case c.tradeChannel <- trade:
		default:
			// Channel full, return to pool
			c.messagePool.PutTradeData(trade)
		}

		// Call handler
		c.subMutex.RLock()
		if handler, exists := c.subscriptions[trade.Symbol]; exists {
			go handler(trade)
		}
		c.subMutex.RUnlock()
	}
}
