 package vexd

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
)

type EffectStatus string

const (
	StatusInit      EffectStatus = "Init"
	StatusEscrow    EffectStatus = "Escrow"
	StatusCommitted EffectStatus = "Committed"
	StatusUnknown   EffectStatus = "Unknown"
	StatusAborted   EffectStatus = "Aborted"
)

var (
	ErrAborted        = errors.New("vex: root execution aborted (apoptosis)")
	ErrStaleEpoch     = errors.New("vex: stale epoch fenced")
	ErrDuplicate      = errors.New("vex: intent key already executed or quarantined")
	ErrBudgetExceeded = errors.New("vex: hard economic ceiling exceeded")
	ErrInvalidState   = errors.New("vex: invalid state transition")
)

type LedgerEntry struct {
	Key      string       `json:"key"`
	RootID   string       `json:"root_id"`
	Status   EffectStatus `json:"status"`
	Epoch    uint64       `json:"epoch"`
	Reserved uint64       `json:"reserved"`
	Actual   uint64       `json:"actual"`
}

type EngineStats struct {
	Epoch          uint64                 `json:"epoch"`
	BudgetCap      uint64                 `json:"budget_cap"`
	AccountedSpend uint64                 `json:"accounted_spend"`
	Aborted        bool                   `json:"aborted"`
	Entries        map[string]LedgerEntry `json:"entries"`
}

// ComputeIntentKey computes SHA256(trigger + "\x00" + resource + "\x00" + action + "\x00" + uint64_le(epoch)).
// Agent-supplied UUIDs or Idempotency-Key headers are completely ignored.
func ComputeIntentKey(trigger, resource, action string, epoch uint64) string {
	h := sha256.New()
	h.Write([]byte(trigger))
	h.Write([]byte{0})
	h.Write([]byte(resource))
	h.Write([]byte{0})
	h.Write([]byte(action))
	h.Write([]byte{0})
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], epoch)
	h.Write(buf[:])
	return hex.EncodeToString(h.Sum(nil))
}

// Engine implements the 5-state Verified Execution Envelope state machine.
type Engine struct {
	mu             sync.Mutex
	wal            *WAL
	epoch          uint64
	budgetCap      uint64
	aborted        bool
	abortedRoots   map[string]bool
	ledger         map[string]LedgerEntry
	inFlight       map[string]bool
	accountedSpend uint64
	nextCancelID   uint64
	activeCancels  map[string]map[uint64]context.CancelFunc
}

func NewEngine(budgetCap uint64, wal *WAL) (*Engine, error) {
	e := &Engine{
		wal:           wal,
		budgetCap:     budgetCap,
		abortedRoots:  make(map[string]bool),
		ledger:        make(map[string]LedgerEntry),
		inFlight:      make(map[string]bool),
		activeCancels: make(map[string]map[uint64]context.CancelFunc),
	}
	return e, nil
}

// OpenEngine opens the WAL, replays persisted transitions, and returns a ready Engine.
func OpenEngine(budgetCap uint64, walPath string) (*Engine, error) {
	wal, records, err := OpenWAL(walPath)
	if err != nil {
		return nil, err
	}
	e, err := NewEngine(budgetCap, wal)
	if err != nil {
		_ = wal.Close()
		return nil, err
	}
	if err := e.Replay(records); err != nil {
		_ = wal.Close()
		return nil, err
	}
	return e, nil
}

func (e *Engine) Replay(records []WALRecord) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, rec := range records {
		switch rec.Op {
		case OpReserve:
			if _, exists := e.ledger[rec.Key]; exists {
				return fmt.Errorf("%w: duplicate reserve in wal for %s", ErrInvalidState, rec.Key)
			}
			e.ledger[rec.Key] = LedgerEntry{
				Key:      rec.Key,
				RootID:   rec.RootID,
				Status:   StatusEscrow,
				Epoch:    rec.Epoch,
				Reserved: rec.Reserved,
			}
			e.inFlight[rec.Key] = true
			e.accountedSpend += rec.Reserved
		case OpCommit:
			entry, ok := e.ledger[rec.Key]
			if !ok {
				return fmt.Errorf("%w: commit without reserve for %s", ErrInvalidState, rec.Key)
			}
			if entry.Status == StatusEscrow {
				e.accountedSpend -= entry.Reserved
				e.accountedSpend += rec.Actual
			}
			entry.Status = StatusCommitted
			entry.Actual = rec.Actual
			e.ledger[rec.Key] = entry
			delete(e.inFlight, rec.Key)
		case OpUnknown:
			entry, ok := e.ledger[rec.Key]
			if !ok {
				return fmt.Errorf("%w: unknown without reserve for %s", ErrInvalidState, rec.Key)
			}
			entry.Status = StatusUnknown
			e.ledger[rec.Key] = entry
			delete(e.inFlight, rec.Key)
		case OpReconcileCommit:
			entry, ok := e.ledger[rec.Key]
			if !ok {
				return fmt.Errorf("%w: reconcile_commit without reserve for %s", ErrInvalidState, rec.Key)
			}
			if entry.Status == StatusUnknown || entry.Status == StatusEscrow {
				e.accountedSpend -= entry.Reserved
				e.accountedSpend += rec.Actual
			}
			entry.Status = StatusCommitted
			entry.Actual = rec.Actual
			e.ledger[rec.Key] = entry
			delete(e.inFlight, rec.Key)
		case OpReconcileAbort:
			entry, ok := e.ledger[rec.Key]
			if !ok {
				return fmt.Errorf("%w: reconcile_abort without reserve for %s", ErrInvalidState, rec.Key)
			}
			if entry.Status == StatusUnknown || entry.Status == StatusEscrow {
				e.accountedSpend -= entry.Reserved
			}
			entry.Status = StatusAborted
			e.ledger[rec.Key] = entry
			delete(e.inFlight, rec.Key)
		case OpAbort:
			if rec.RootID != "" {
				e.abortedRoots[rec.RootID] = true
			} else {
				e.aborted = true
			}
			if rec.Epoch > e.epoch {
				e.epoch = rec.Epoch
			}
			e.inFlight = make(map[string]bool)
		case OpPartition:
			if rec.Epoch > e.epoch {
				e.epoch = rec.Epoch
			}
			e.inFlight = make(map[string]bool)
		case OpRestore:
			if rec.Epoch > e.epoch {
				e.epoch = rec.Epoch
			}
			e.aborted = false
			e.abortedRoots = make(map[string]bool)
		}
	}
	// DaemonCrashRecover: quarantine any pre-crash Escrow keys into Unknown and clear volatile inFlight.
	for k, entry := range e.ledger {
		if entry.Status == StatusEscrow {
			entry.Status = StatusUnknown
			e.ledger[k] = entry
		}
	}
	e.inFlight = make(map[string]bool)
	return nil
}

func (e *Engine) CurrentEpoch() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.epoch
}

func (e *Engine) BumpEpochPartition() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	nextEpoch := e.epoch + 1
	if err := e.wal.Append(WALRecord{Op: OpPartition, Epoch: nextEpoch}); err != nil {
		return err
	}
	e.epoch = nextEpoch
	e.inFlight = make(map[string]bool)
	return nil
}

func (e *Engine) RestoreEpoch(newEpoch uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.wal.Append(WALRecord{Op: OpRestore, Epoch: newEpoch}); err != nil {
		return err
	}
	e.epoch = newEpoch
	e.aborted = false
	e.abortedRoots = make(map[string]bool)
	return nil
}

// Reserve atomically checks apoptosis, epoch fencing, at-most-once, and budget ceiling,
// then persists Escrow(maxCost) to the WAL before returning.
func (e *Engine) Reserve(key, rootID string, reqEpoch, maxCost uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.aborted || e.abortedRoots[rootID] {
		return ErrAborted
	}
	if reqEpoch < e.epoch {
		return ErrStaleEpoch
	}
	if reqEpoch > e.epoch {
		e.epoch = reqEpoch
	}
	if entry, exists := e.ledger[key]; exists && entry.Status != StatusInit {
		return ErrDuplicate
	}
	if e.accountedSpend+maxCost > e.budgetCap {
		return ErrBudgetExceeded
	}

	if err := e.wal.Append(WALRecord{
		Op:       OpReserve,
		Key:      key,
		RootID:   rootID,
		Epoch:    reqEpoch,
		Reserved: maxCost,
	}); err != nil {
		return err
	}

	e.ledger[key] = LedgerEntry{
		Key:      key,
		RootID:   rootID,
		Status:   StatusEscrow,
		Epoch:    reqEpoch,
		Reserved: maxCost,
	}
	e.inFlight[key] = true
	e.accountedSpend += maxCost
	return nil
}

// Commit transitions Escrow(reserved) -> Committed(actual) with actual <= reserved.
func (e *Engine) Commit(key string, actualCost uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	entry, ok := e.ledger[key]
	if !ok || entry.Status != StatusEscrow {
		return ErrInvalidState
	}
	if actualCost > entry.Reserved {
		actualCost = entry.Reserved
	}

	if err := e.wal.Append(WALRecord{
		Op:     OpCommit,
		Key:    key,
		RootID: entry.RootID,
		Epoch:  entry.Epoch,
		Actual: actualCost,
	}); err != nil {
		return err
	}

	e.accountedSpend -= entry.Reserved
	e.accountedSpend += actualCost
	entry.Status = StatusCommitted
	entry.Actual = actualCost
	e.ledger[key] = entry
	delete(e.inFlight, key)
	return nil
}

// MarkUnknown transitions Escrow(reserved) -> Unknown(reserved).
// Reserved spend is NEVER released back to 0, and retries are NEVER permitted.
func (e *Engine) MarkUnknown(key string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	entry, ok := e.ledger[key]
	if !ok || entry.Status != StatusEscrow {
		return ErrInvalidState
	}

	if err := e.wal.Append(WALRecord{
		Op:       OpUnknown,
		Key:      key,
		RootID:   entry.RootID,
		Epoch:    entry.Epoch,
		Reserved: entry.Reserved,
	}); err != nil {
		return err
	}

	entry.Status = StatusUnknown
	e.ledger[key] = entry
	delete(e.inFlight, key)
	return nil
}

// Reconcile transitions an Unknown key to Committed(actual) or Aborted using an out-of-band proof.
func (e *Engine) Reconcile(key, outcome string, actualCost uint64, proof string) error {
	if proof == "" {
		return errors.New("vex: reconcile requires non-empty read-only proof")
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	entry, ok := e.ledger[key]
	if !ok || entry.Status != StatusUnknown {
		return ErrInvalidState
	}

	switch outcome {
	case "committed":
		if actualCost > entry.Reserved {
			actualCost = entry.Reserved
		}
		if err := e.wal.Append(WALRecord{
			Op:     OpReconcileCommit,
			Key:    key,
			RootID: entry.RootID,
			Epoch:  entry.Epoch,
			Actual: actualCost,
		}); err != nil {
			return err
		}
		e.accountedSpend -= entry.Reserved
		e.accountedSpend += actualCost
		entry.Status = StatusCommitted
		entry.Actual = actualCost
		e.ledger[key] = entry
		return nil
	case "aborted":
		if err := e.wal.Append(WALRecord{
			Op:     OpReconcileAbort,
			Key:    key,
			RootID: entry.RootID,
			Epoch:  entry.Epoch,
		}); err != nil {
			return err
		}
		e.accountedSpend -= entry.Reserved
		entry.Status = StatusAborted
		e.ledger[key] = entry
		return nil
	default:
		return errors.New("vex: outcome must be 'committed' or 'aborted'")
	}
}

// RegisterCancel registers an in-flight upstream context cancel func for immediate apoptosis.
func (e *Engine) RegisterCancel(rootID string, cancel context.CancelFunc) (uint64, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.aborted || e.abortedRoots[rootID] {
		cancel()
		return 0, false
	}
	e.nextCancelID++
	id := e.nextCancelID
	if e.activeCancels[rootID] == nil {
		e.activeCancels[rootID] = make(map[uint64]context.CancelFunc)
	}
	e.activeCancels[rootID][id] = cancel
	return id, true
}

func (e *Engine) UnregisterCancel(rootID string, id uint64) {
	if id == 0 {
		return
	}
	e.mu.Lock()
	if m := e.activeCancels[rootID]; m != nil {
		delete(m, id)
		if len(m) == 0 {
			delete(e.activeCancels, rootID)
		}
	}
	e.mu.Unlock()
}

// RootAbort triggers apoptosis: marks root aborted, bumps monotonic epoch, clears inFlight,
// and immediately cancels all active upstream contexts for rootID.
func (e *Engine) RootAbort(rootID string) error {
	e.mu.Lock()
	nextEpoch := e.epoch
	if rootID == "" {
		nextEpoch = e.epoch + 1
	}
	if err := e.wal.Append(WALRecord{
		Op:     OpAbort,
		RootID: rootID,
		Epoch:  nextEpoch,
	}); err != nil {
		e.mu.Unlock()
		return err
	}

	if rootID != "" {
		e.abortedRoots[rootID] = true
	} else {
		e.aborted = true
		e.epoch = nextEpoch
	}
	e.inFlight = make(map[string]bool)

	var cancels []context.CancelFunc
	if rootID != "" {
		for _, fn := range e.activeCancels[rootID] {
			cancels = append(cancels, fn)
		}
		delete(e.activeCancels, rootID)
	} else {
		for _, m := range e.activeCancels {
			for _, fn := range m {
				cancels = append(cancels, fn)
			}
		}
		e.activeCancels = make(map[string]map[uint64]context.CancelFunc)
	}
	e.mu.Unlock()

	for _, fn := range cancels {
		fn()
	}
	return nil
}

func (e *Engine) Stats() EngineStats {
	e.mu.Lock()
	defer e.mu.Unlock()

	entries := make(map[string]LedgerEntry, len(e.ledger))
	for k, v := range e.ledger {
		entries[k] = v
	}
	return EngineStats{
		Epoch:          e.epoch,
		BudgetCap:      e.budgetCap,
		AccountedSpend: e.accountedSpend,
		Aborted:        e.aborted,
		Entries:        entries,
	}
}

func (e *Engine) Close() error {
	return e.wal.Close()
}
