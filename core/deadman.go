package vexd

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrPartitionIsolated = errors.New("vex: node in PARTITION_ISOLATED dead-man mode")
	ErrInvalidCoordSig   = errors.New("vex: invalid coordinator Ed25519 signature")
)

// DeadManEnvelope enforces bounded quorum liveness and transitions to PARTITION_ISOLATED on lease expiry.
type DeadManEnvelope struct {
	mu          sync.Mutex
	engine      *Engine
	apoptosis   *ApoptosisEngine
	coordPub    ed25519.PublicKey
	defaultTTL  time.Duration
	isolated    bool
	hasLease    bool
	leaseExpiry time.Time
	activeRoots map[string]bool
	stopCh      chan struct{}
}

func NewDeadManEnvelope(engine *Engine, apoptosis *ApoptosisEngine, coordPub ed25519.PublicKey, defaultTTL time.Duration) *DeadManEnvelope {
	if defaultTTL <= 0 {
		defaultTTL = 5 * time.Second
	}
	d := &DeadManEnvelope{
		engine:      engine,
		apoptosis:   apoptosis,
		coordPub:    coordPub,
		defaultTTL:  defaultTTL,
		activeRoots: make(map[string]bool),
		stopCh:      make(chan struct{}),
	}
	go d.watchLoop()
	return d
}

func (d *DeadManEnvelope) Close() {
	select {
	case <-d.stopCh:
	default:
		close(d.stopCh)
	}
}

func (d *DeadManEnvelope) SetCoordinatorPubKey(pub ed25519.PublicKey) {
	d.mu.Lock()
	d.coordPub = pub
	d.mu.Unlock()
}

func (d *DeadManEnvelope) TrackRoot(rootID string) {
	if rootID == "" {
		return
	}
	d.mu.Lock()
	d.activeRoots[rootID] = true
	d.mu.Unlock()
}

func (d *DeadManEnvelope) IsIsolated() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.isolated
}

func (d *DeadManEnvelope) RenewLease(epoch uint64, ttlMs uint64, sigHex string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.isolated {
		return ErrPartitionIsolated
	}
	curEpoch := d.engine.CurrentEpoch()
	if epoch < curEpoch {
		return ErrStaleEpoch
	}
	if d.coordPub != nil {
		sig, err := hex.DecodeString(sigHex)
		msg := []byte(fmt.Sprintf("lease:%d:%d", epoch, ttlMs))
		if err != nil || !ed25519.Verify(d.coordPub, msg, sig) {
			return ErrInvalidCoordSig
		}
	}
	ttl := d.defaultTTL
	if ttlMs > 0 {
		ttl = time.Duration(ttlMs) * time.Millisecond
	}
	d.hasLease = true
	d.leaseExpiry = time.Now().Add(ttl)
	return nil
}

func (d *DeadManEnvelope) TriggerIsolation() {
	d.mu.Lock()
	if d.isolated {
		d.mu.Unlock()
		return
	}
	d.isolated = true
	d.hasLease = false
	var roots []string
	for r := range d.activeRoots {
		roots = append(roots, r)
	}
	d.activeRoots = make(map[string]bool)
	d.mu.Unlock()

	_ = d.engine.BumpEpochPartition()
	for _, r := range roots {
		_ = d.engine.RootAbort(r)
		if d.apoptosis != nil {
			d.apoptosis.EmitCytokine(r, "deadman_partition_isolated")
		}
	}
}

func (d *DeadManEnvelope) Restore(newEpoch uint64, sigHex string) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	curEpoch := d.engine.CurrentEpoch()
	if newEpoch <= curEpoch {
		return ErrStaleEpoch
	}
	if d.coordPub != nil {
		sig, err := hex.DecodeString(sigHex)
		msg := []byte(fmt.Sprintf("restore:%d", newEpoch))
		if err != nil || !ed25519.Verify(d.coordPub, msg, sig) {
			return ErrInvalidCoordSig
		}
	}
	if err := d.engine.RestoreEpoch(newEpoch); err != nil {
		return err
	}
	d.isolated = false
	d.hasLease = false
	return nil
}

func (d *DeadManEnvelope) watchLoop() {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-d.stopCh:
			return
		case now := <-ticker.C:
			d.mu.Lock()
			expired := d.hasLease && !d.isolated && now.After(d.leaseExpiry)
			d.mu.Unlock()
			if expired {
				d.TriggerIsolation()
			}
		}
	}
}
