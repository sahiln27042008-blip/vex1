package vexd

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
)

type Receipt struct {
	Seq             uint64       `json:"seq"`
	PrevReceiptHash string       `json:"prev_receipt_hash"`
	IntentKey       string       `json:"intent_key"`
	Trigger         string       `json:"trigger"`
	Resource        string       `json:"resource"`
	Action          string       `json:"action"`
	Epoch           uint64       `json:"epoch"`
	Status          EffectStatus `json:"status"`
	ReservedCost    uint64       `json:"reserved_cost"`
	ActualCost      uint64       `json:"actual_cost"`
	TimestampNs     int64        `json:"timestamp_ns"`
	NodeID          string       `json:"node_id"`
	SignatureHex    string       `json:"signature_hex"`
}

func ReceiptHash(r Receipt) []byte {
	payload := fmt.Sprintf("%d|%s|%s|%s|%s|%s|%d|%s|%d|%d|%d|%s",
		r.Seq, r.PrevReceiptHash, r.IntentKey, r.Trigger, r.Resource, r.Action,
		r.Epoch, r.Status, r.ReservedCost, r.ActualCost, r.TimestampNs, r.NodeID)
	sum := sha256.Sum256([]byte(payload))
	return sum[:]
}

// Attestor mints hash-chained, Ed25519-signed causal receipts for terminal state transitions.
type Attestor struct {
	mu       sync.Mutex
	priv     ed25519.PrivateKey
	pub      ed25519.PublicKey
	nodeID   string
	lastHash string
	receipts []Receipt
}

func NewAttestor(priv ed25519.PrivateKey) (*Attestor, error) {
	var pub ed25519.PublicKey
	if priv == nil {
		var err error
		pub, priv, err = ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
	} else {
		pub = priv.Public().(ed25519.PublicKey)
	}
	h := sha256.Sum256(pub)
	return &Attestor{
		priv:     priv,
		pub:      pub,
		nodeID:   hex.EncodeToString(h[:8]),
		lastHash: hex.EncodeToString(make([]byte, 32)),
	}, nil
}

func (a *Attestor) NodeID() string               { return a.nodeID }
func (a *Attestor) PublicKey() ed25519.PublicKey { return a.pub }
func (a *Attestor) PublicKeyHex() string         { return hex.EncodeToString(a.pub) }

func (a *Attestor) Mint(intentKey, trigger, resource, action string, epoch uint64, status EffectStatus, reserved, actual uint64) (Receipt, string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	r := Receipt{
		Seq:             uint64(len(a.receipts) + 1),
		PrevReceiptHash: a.lastHash,
		IntentKey:       intentKey,
		Trigger:         trigger,
		Resource:        resource,
		Action:          action,
		Epoch:           epoch,
		Status:          status,
		ReservedCost:    reserved,
		ActualCost:      actual,
		TimestampNs:     time.Now().UnixNano(),
		NodeID:          a.nodeID,
	}
	hashBytes := ReceiptHash(r)
	sig := ed25519.Sign(a.priv, hashBytes)
	r.SignatureHex = hex.EncodeToString(sig)

	hashHex := hex.EncodeToString(hashBytes)
	a.lastHash = hashHex
	a.receipts = append(a.receipts, r)
	return r, hashHex
}

func (a *Attestor) Receipts() []Receipt {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Receipt, len(a.receipts))
	copy(out, a.receipts)
	return out
}

// VerifyReceiptChain verifies sequence continuity, SHA256 hash chaining, and Ed25519 signatures.
func VerifyReceiptChain(pub ed25519.PublicKey, receipts []Receipt) error {
	expectedPrev := hex.EncodeToString(make([]byte, 32))
	for i, r := range receipts {
		if r.Seq != uint64(i+1) {
			return fmt.Errorf("receipt seq mismatch at %d: got %d", i, r.Seq)
		}
		if r.PrevReceiptHash != expectedPrev {
			return fmt.Errorf("receipt hash chain broken at seq %d", r.Seq)
		}
		sig, err := hex.DecodeString(r.SignatureHex)
		if err != nil {
			return fmt.Errorf("invalid signature hex at seq %d: %w", r.Seq, err)
		}
		hashBytes := ReceiptHash(r)
		if !ed25519.Verify(pub, hashBytes, sig) {
			return errors.New("ed25519 signature verification failed")
		}
		expectedPrev = hex.EncodeToString(hashBytes)
	}
	return nil
}
