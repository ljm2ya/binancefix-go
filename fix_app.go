package binancefix

import (
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/quickfixgo/quickfix"
)

type fixApplication struct {
	client *BinanceFIXClient
}

// OnCreate is called when quickfix session is created
func (app *fixApplication) OnCreate(sessionID quickfix.SessionID) {}

// OnLogon is called when session is logged on
func (app *fixApplication) OnLogon(sessionID quickfix.SessionID) {
	atomic.StoreInt32(&app.client.status, int32(Connected))
}

// OnLogout is called when session is logged out
func (app *fixApplication) OnLogout(sessionID quickfix.SessionID) {
	atomic.StoreInt32(&app.client.status, int32(Disconnected))
}

// ToAdmin is called for admin messages being sent
func (app *fixApplication) ToAdmin(message *quickfix.Message, sessionID quickfix.SessionID) {
	msgType, err := message.Header.GetString(quickfix.Tag(35))
	if err != nil {
		return
	}
	
	// Handle Logon message (MsgType = A)
	if msgType == "A" {
		app.addLogonAuthentication(message)
	}
}

// addLogonAuthentication adds Binance-specific authentication fields to logon message
func (app *fixApplication) addLogonAuthentication(message *quickfix.Message) {
	// Get sequence number and sending time from the message
	msgSeqNum, _ := message.Header.GetString(quickfix.Tag(34))
	sendingTime, _ := message.Header.GetString(quickfix.Tag(52))
	
	// Create signature
	signature, err := CreateLogonSignature(app.client.privateKey, app.client.apiKey, msgSeqNum, sendingTime)
	if err != nil {
		// Log error but don't fail - let the connection attempt proceed
		return
	}
	
	// Add required authentication fields
	message.Body.SetString(quickfix.Tag(553), app.client.apiKey)      // Username = API Key
	message.Body.SetString(quickfix.Tag(96), signature)              // RawData = Signature
	message.Body.SetString(quickfix.Tag(98), "0")                    // EncryptMethod = None
	message.Body.SetString(quickfix.Tag(141), "Y")                   // ResetSeqNumFlag = Y
	message.Body.SetString(quickfix.Tag(25035), "1")                 // MessageHandling = UNORDERED
}

// ToApp is called for application messages being sent
func (app *fixApplication) ToApp(message *quickfix.Message, sessionID quickfix.SessionID) error {
	return nil
}

// FromAdmin is called for admin messages received
func (app *fixApplication) FromAdmin(message *quickfix.Message, sessionID quickfix.SessionID) quickfix.MessageRejectError {
	msgType, err := message.Header.GetString(quickfix.Tag(35))
	if err != nil {
		return nil
	}
	
	// Handle Logout message (MsgType = 5) - check for rejection reasons
	if msgType == "5" {
		if text, err := message.Body.GetString(quickfix.Tag(58)); err == nil {
			// Send error to error channel
			select {
			case app.client.errorChannel <- fmt.Errorf("logon rejected: %s", text):
			default:
			}
		}
	}
	
	return nil
}

// FromApp is called for application messages received
func (app *fixApplication) FromApp(message *quickfix.Message, sessionID quickfix.SessionID) quickfix.MessageRejectError {
	start := time.Now()
	
	msgType, err := message.Header.GetString(quickfix.Tag(35)) // MsgType tag
	if err != nil {
		app.client.errorChannel <- err
		return nil
	}
	
	app.client.metrics.UpdateParseTime(time.Since(start))
	
	switch msgType {
	case MsgTypeMarketDataSnapshot, MsgTypeMarketDataIncremental:
		app.handleMarketData(message)
	default:
		// Ignore other message types for now
	}
	
	return nil
}

func (app *fixApplication) handleMarketData(message *quickfix.Message) {
	processStart := time.Now()
	
	// Parse trade data from market data message
	trades := app.parseTradeData(message)
	
	app.client.metrics.UpdateProcessTime(time.Since(processStart))
	
	// Send trades to subscribers
	for _, trade := range trades {
		app.client.metrics.IncrementMessageCount()
		
		// Send to channel (non-blocking)
		select {
		case app.client.tradeChannel <- trade:
		default:
			// Channel full, skip this trade to avoid blocking
		}
		
		// Call registered handler
		app.client.subMutex.RLock()
		if handler, exists := app.client.subscriptions[trade.Symbol]; exists {
			go handler(trade) // Non-blocking call
		}
		app.client.subMutex.RUnlock()
	}
}

func (app *fixApplication) parseTradeData(message *quickfix.Message) []*TradeData {
	var trades []*TradeData
	
	// Get number of entries
	noMDEntries, err := message.Body.GetString(quickfix.Tag(268)) // NoMDEntries
	if err != nil {
		return trades
	}
	
	numEntries, parseErr := strconv.Atoi(noMDEntries)
	if parseErr != nil {
		return trades
	}
	
	// Parse each entry
	for i := 0; i < numEntries; i++ {
		trade := app.parseTradeEntry(message, i)
		if trade != nil {
			trades = append(trades, trade)
		}
	}
	
	return trades
}

func (app *fixApplication) parseTradeEntry(message *quickfix.Message, index int) *TradeData {
	// Get MD entry type
	entryType, err := message.Body.GetString(quickfix.Tag(269)) // MDEntryType
	if err != nil || entryType != MDEntryTypeTrade {
		return nil // Not a trade entry
	}
	
	// Get trade data from pool for efficiency
	trade := app.client.messagePool.GetTradeData()
	
	// Symbol
	if symbol, err := message.Body.GetString(quickfix.Tag(55)); err == nil {
		trade.Symbol = symbol
	}
	
	// Price
	if priceStr, err := message.Body.GetString(quickfix.Tag(270)); err == nil {
		if price, err := strconv.ParseFloat(priceStr, 64); err == nil {
			trade.Price = price
		}
	}
	
	// Quantity
	if qtyStr, err := message.Body.GetString(quickfix.Tag(271)); err == nil {
		if qty, err := strconv.ParseFloat(qtyStr, 64); err == nil {
			trade.Quantity = qty
		}
	}
	
	// Trade ID
	if tradeIDStr, err := message.Body.GetString(quickfix.Tag(1003)); err == nil {
		if tradeID, err := strconv.ParseInt(tradeIDStr, 10, 64); err == nil {
			trade.TradeID = tradeID
		}
	}
	
	// Aggressor side (buyer/seller)
	if side, err := message.Body.GetString(quickfix.Tag(64)); err == nil {
		trade.BuyerMaker = strings.ToUpper(side) == "B"
	}
	
	// Timestamp
	if timeStr, err := message.Body.GetString(quickfix.Tag(272)); err == nil {
		if timestamp, err := time.Parse("20060102-15:04:05.000", timeStr); err == nil {
			trade.Timestamp = timestamp
		} else {
			trade.Timestamp = time.Now()
		}
	} else {
		trade.Timestamp = time.Now()
	}
	
	return trade
}