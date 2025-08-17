package binancefix

import (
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
func (app *fixApplication) ToAdmin(message *quickfix.Message, sessionID quickfix.SessionID) {}

// ToApp is called for application messages being sent
func (app *fixApplication) ToApp(message *quickfix.Message, sessionID quickfix.SessionID) error {
	return nil
}

// FromAdmin is called for admin messages received
func (app *fixApplication) FromAdmin(message *quickfix.Message, sessionID quickfix.SessionID) quickfix.MessageRejectError {
	return nil
}

// FromApp is called for application messages received
func (app *fixApplication) FromApp(message *quickfix.Message, sessionID quickfix.SessionID) quickfix.MessageRejectError {
	start := time.Now()
	
	msgType, err := message.Header.GetString(35) // MsgType tag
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
	noMDEntries, err := message.Body.GetString("268") // NoMDEntries
	if err != nil {
		return trades
	}
	
	numEntries, err := strconv.Atoi(noMDEntries)
	if err != nil {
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
	entryType, err := message.Body.GetString("269") // MDEntryType
	if err != nil || entryType != MDEntryTypeTrade {
		return nil // Not a trade entry
	}
	
	// Get trade data from pool for efficiency
	trade := app.client.messagePool.GetTradeData()
	
	// Symbol
	if symbol, err := message.Body.GetString("55"); err == nil {
		trade.Symbol = symbol
	}
	
	// Price
	if priceStr, err := message.Body.GetString("270"); err == nil {
		if price, err := strconv.ParseFloat(priceStr, 64); err == nil {
			trade.Price = price
		}
	}
	
	// Quantity
	if qtyStr, err := message.Body.GetString("271"); err == nil {
		if qty, err := strconv.ParseFloat(qtyStr, 64); err == nil {
			trade.Quantity = qty
		}
	}
	
	// Trade ID
	if tradeIDStr, err := message.Body.GetString("1003"); err == nil {
		if tradeID, err := strconv.ParseInt(tradeIDStr, 10, 64); err == nil {
			trade.TradeID = tradeID
		}
	}
	
	// Aggressor side (buyer/seller)
	if side, err := message.Body.GetString("64"); err == nil {
		trade.BuyerMaker = strings.ToUpper(side) == "B"
	}
	
	// Timestamp
	if timeStr, err := message.Body.GetString("272"); err == nil {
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