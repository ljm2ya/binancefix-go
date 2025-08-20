package binancefix

import (
	"bufio"
	"crypto/ed25519"
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// FIXConnection represents a native TLS FIX connection
type FIXConnection struct {
	conn        net.Conn
	reader      *bufio.Reader
	writer      *bufio.Writer
	apiKey      string
	privateKey  interface{}
	
	// Message sequence numbers
	outSeqNum   int32
	inSeqNum    int32
	
	// Connection state
	connected   int32
	lastHB      time.Time
	hbInterval  time.Duration
	
	// Callbacks
	onMessage   func(map[string]string)
	onError     func(error)
	
	// Synchronization
	writeMutex  sync.Mutex
	closeChan   chan struct{}
	wg          sync.WaitGroup
}

// NewFIXConnection creates a new native FIX connection
func NewFIXConnection(apiKey string, privateKey interface{}) *FIXConnection {
	return &FIXConnection{
		apiKey:      apiKey,
		privateKey:  privateKey,
		hbInterval:  30 * time.Second,
		closeChan:   make(chan struct{}),
		outSeqNum:   1,
		inSeqNum:    1,
	}
}

// Connect establishes TLS connection to Binance FIX
func (fc *FIXConnection) Connect(host string, port string) error {
	addr := net.JoinHostPort(host, port)
	
	// Configure TLS
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		MaxVersion: tls.VersionTLS13,
	}
	
	// Establish TLS connection
	conn, err := tls.Dial("tcp", addr, tlsConfig)
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	
	fc.conn = conn
	fc.reader = bufio.NewReader(conn)
	fc.writer = bufio.NewWriter(conn)
	
	atomic.StoreInt32(&fc.connected, 1)
	
	// Start message handlers
	fc.wg.Add(2)
	go fc.readLoop()
	go fc.heartbeatLoop()
	
	// Send logon
	return fc.sendLogon()
}

// sendLogon sends FIX logon message
func (fc *FIXConnection) sendLogon() error {
	seqNum := atomic.AddInt32(&fc.outSeqNum, 1) - 1
	sendingTime := time.Now().UTC().Format("20060102-15:04:05.000")
	
	// Build logon message fields with authentication
	fields := map[string]string{
		"35":    "A",                    // MsgType = Logon
		"34":    strconv.Itoa(int(seqNum)),
		"49":    fc.apiKey,              // SenderCompID = API Key
		"56":    "BINANCE",              // TargetCompID
		"52":    sendingTime,            // SendingTime
		"108":   "30",                   // HeartBtInt
		"141":   "Y",                    // ResetSeqNumFlag
		"98":    "0",                    // EncryptMethod
		"553":   fc.apiKey,              // Username = API Key
		"25035": "1",                    // MessageHandling = UNORDERED
	}
	
	// Add authentication signature if available
	if fc.privateKey != nil {
		if pk, ok := fc.privateKey.(ed25519.PrivateKey); ok {
			signature, err := CreateLogonSignature(pk, fc.apiKey, strconv.Itoa(int(seqNum)), sendingTime)
			if err == nil {
				fields["96"] = signature // RawData = Signature
			}
		}
	}
	
	return fc.sendMessage(fields)
}

// sendMessage sends a FIX message
func (fc *FIXConnection) sendMessage(fields map[string]string) error {
	fc.writeMutex.Lock()
	defer fc.writeMutex.Unlock()
	
	if atomic.LoadInt32(&fc.connected) == 0 {
		return fmt.Errorf("not connected")
	}
	
	// Build FIX message
	var msg strings.Builder
	
	// Header
	msg.WriteString("8=FIX.4.4\x01")
	msg.WriteString("9=")
	bodyStart := msg.Len() + 4 // account for length field
	
	// Body
	for tag, value := range fields {
		msg.WriteString(tag)
		msg.WriteString("=")
		msg.WriteString(value)
		msg.WriteString("\x01")
	}
	
	// Calculate body length and insert it
	body := msg.String()[bodyStart:]
	fullMsg := fmt.Sprintf("8=FIX.4.4\x019=%d\x01%s", len(body)-1, body)
	
	// Calculate checksum
	var checksum int
	for i := 0; i < len(fullMsg); i++ {
		checksum += int(fullMsg[i])
	}
	fullMsg += fmt.Sprintf("10=%03d\x01", checksum%256)
	
	// Send message
	_, err := fc.writer.WriteString(fullMsg)
	if err != nil {
		return err
	}
	
	return fc.writer.Flush()
}

// SendMarketDataRequest sends market data subscription request
func (fc *FIXConnection) SendMarketDataRequest(symbols []string) error {
	seqNum := atomic.AddInt32(&fc.outSeqNum, 1) - 1
	
	fields := map[string]string{
		"35":  "V",                               // MsgType = MarketDataRequest
		"34":  strconv.Itoa(int(seqNum)),
		"49":  fc.apiKey,                         // SenderCompID = API Key
		"56":  "BINANCE",
		"52":  time.Now().UTC().Format("20060102-15:04:05.000"),
		"262": fmt.Sprintf("TRADE_%d", time.Now().UnixNano()), // MDReqID
		"263": "1",                               // SubscriptionRequestType = Subscribe
		"264": "0",                               // MarketDepth
		"265": "0",                               // MDUpdateType
		"267": "1",                               // NoMDEntryTypes
		"269": "2",                               // MDEntryType = Trade
		"146": strconv.Itoa(len(symbols)),       // NoRelatedSym
	}
	
	// Add symbols
	for i, symbol := range symbols {
		fields[fmt.Sprintf("55_%d", i)] = symbol
	}
	
	return fc.sendMessage(fields)
}

// readLoop continuously reads messages from the connection
func (fc *FIXConnection) readLoop() {
	defer fc.wg.Done()
	
	var messageBuffer strings.Builder
	
	for {
		select {
		case <-fc.closeChan:
			return
		default:
			// Read bytes
			data := make([]byte, 4096)
			n, err := fc.conn.Read(data)
			if err != nil {
				if fc.onError != nil {
					fc.onError(fmt.Errorf("read error: %w", err))
				}
				atomic.StoreInt32(&fc.connected, 0)
				return
			}
			
			messageBuffer.Write(data[:n])
			
			// Process complete messages
			for {
				msg := messageBuffer.String()
				if idx := strings.Index(msg, "10="); idx >= 0 {
					// Find end of checksum (3 digits + SOH)
					endIdx := idx + 6
					if endIdx < len(msg) {
						completeMsg := msg[:endIdx+1]
						messageBuffer.Reset()
						messageBuffer.WriteString(msg[endIdx+1:])
						
						// Parse message
						parsed := fc.parseMessage(completeMsg)
						if fc.onMessage != nil && parsed != nil {
							fc.onMessage(parsed)
						}
					} else {
						break
					}
				} else {
					break
				}
			}
		}
	}
}

// parseMessage parses a FIX message into a map
func (fc *FIXConnection) parseMessage(data string) map[string]string {
	fields := make(map[string]string)
	parts := strings.Split(data, "\x01")
	
	for _, part := range parts {
		if idx := strings.Index(part, "="); idx > 0 {
			tag := part[:idx]
			value := part[idx+1:]
			fields[tag] = value
		}
	}
	
	return fields
}

// heartbeatLoop sends periodic heartbeats
func (fc *FIXConnection) heartbeatLoop() {
	defer fc.wg.Done()
	ticker := time.NewTicker(fc.hbInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-fc.closeChan:
			return
		case <-ticker.C:
			if atomic.LoadInt32(&fc.connected) == 1 {
				fc.sendHeartbeat()
			}
		}
	}
}

// sendHeartbeat sends a heartbeat message
func (fc *FIXConnection) sendHeartbeat() error {
	seqNum := atomic.AddInt32(&fc.outSeqNum, 1) - 1
	
	fields := map[string]string{
		"35": "0", // MsgType = Heartbeat
		"34": strconv.Itoa(int(seqNum)),
		"49": fc.apiKey, // SenderCompID = API Key
		"56": "BINANCE",
		"52": time.Now().UTC().Format("20060102-15:04:05.000"),
	}
	
	return fc.sendMessage(fields)
}

// SetMessageHandler sets the message callback
func (fc *FIXConnection) SetMessageHandler(handler func(map[string]string)) {
	fc.onMessage = handler
}

// SetErrorHandler sets the error callback
func (fc *FIXConnection) SetErrorHandler(handler func(error)) {
	fc.onError = handler
}

// IsConnected returns connection status
func (fc *FIXConnection) IsConnected() bool {
	return atomic.LoadInt32(&fc.connected) == 1
}

// Close closes the connection
func (fc *FIXConnection) Close() error {
	if atomic.SwapInt32(&fc.connected, 0) == 0 {
		return nil // Already closed
	}
	
	select {
	case <-fc.closeChan:
		// Already closed
	default:
		close(fc.closeChan)
	}
	
	if fc.conn != nil {
		fc.conn.Close()
	}
	
	fc.wg.Wait()
	return nil
}