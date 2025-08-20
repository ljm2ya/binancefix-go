package binancefix

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"os"
)

// LoadPrivateKeyFromFile loads an Ed25519 private key from PEM file
func LoadPrivateKeyFromFile(filePath string) (ed25519.PrivateKey, error) {
	keyData, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read private key file: %w", err)
	}

	return ParsePrivateKey(keyData)
}

// ParsePrivateKey parses Ed25519 private key from PEM data
func ParsePrivateKey(keyData []byte) (ed25519.PrivateKey, error) {
	block, _ := pem.Decode(keyData)
	if block == nil {
		return nil, fmt.Errorf("failed to decode PEM block")
	}

	if block.Type != "PRIVATE KEY" {
		return nil, fmt.Errorf("invalid PEM block type: %s", block.Type)
	}

	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse private key: %w", err)
	}

	ed25519Key, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("key is not Ed25519 private key")
	}

	return ed25519Key, nil
}

// SignPayload signs a payload with Ed25519 private key
func SignPayload(privateKey ed25519.PrivateKey, payload []byte) []byte {
	return ed25519.Sign(privateKey, payload)
}

// CreateLogonSignature creates a Binance FIX API logon signature
func CreateLogonSignature(privateKey ed25519.PrivateKey, apiKey, msgSeqNum, sendingTime string) (string, error) {
	// Binance FIX API logon payload format:
	// MsgType + SOH + SenderCompID + SOH + TargetCompID + SOH + MsgSeqNum + SOH + SendingTime
	payload := fmt.Sprintf("A\x01%s\x01BINANCE\x01%s\x01%s", apiKey, msgSeqNum, sendingTime)
	
	signature := ed25519.Sign(privateKey, []byte(payload))
	
	// Encode signature as base64
	return base64.StdEncoding.EncodeToString(signature), nil
}
