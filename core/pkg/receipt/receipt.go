package receipt

import (
	"sync/atomic"
)

// AuditEvent represents a non-blocking out-of-band compliance/audit event
// emitted on terminal state transitions without blocking the hot path.
type AuditEvent struct {
	Seq         uint64 `json:"seq"`
	ReceiptHash string `json:"receipt_hash"`
	Signature   string `json:"signature_hex"`
	IntentKey   string `json:"intent_key"`
	Status      string `json:"status"`
	Epoch       uint64 `json:"epoch"`
	Cost        uint64 `json:"cost"`
}

// AsyncAuditor provides a bounded non-blocking channel for out-of-band verification.
type AsyncAuditor struct {
	ch      chan AuditEvent
	dropped atomic.Uint64
}

// NewAsyncAuditor creates a non-blocking async receipt audit channel.
func NewAsyncAuditor(bufSize int) *AsyncAuditor {
	if bufSize <= 0 {
		bufSize = 1024
	}
	return &AsyncAuditor{ch: make(chan AuditEvent, bufSize)}
}

// Emit sends an AuditEvent without blocking; if full, increments dropped counter.
func (a *AsyncAuditor) Emit(ev AuditEvent) {
	if a == nil {
		return
	}
	select {
	case a.ch <- ev:
	default:
		a.dropped.Add(1)
	}
}

// Events returns the read-only channel for out-of-band consumers.
func (a *AsyncAuditor) Events() <-chan AuditEvent {
	if a == nil {
		return nil
	}
	return a.ch
}

// Dropped returns the number of dropped audit events when consumers lag.
func (a *AsyncAuditor) Dropped() uint64 {
	if a == nil {
		return 0
	}
	return a.dropped.Load()
}
