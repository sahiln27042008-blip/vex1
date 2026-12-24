package vexd

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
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
	ErrAborted             = errors.New("vex: root execution aborted (apoptosis)")
	ErrStaleEpoch          = errors.New("vex: stale epoch fenced")
	ErrDuplicate           = errors.New("vex: intent key already executed or quarantined")
	ErrBudgetExceeded      = errors.New("vex: hard economic ceiling exceeded")
	ErrActorEscrowExceeded = errors.New("vex: per-actor escrow sub-pool exceeded")
	ErrInvalidState        = errors.New("vex: invalid state transition")
)

const numShards = 32

type LedgerEntry struct {
	Key        string       `json:"key"`
	RootID     string       `json:"root_id"`
	ActorID    string       `json:"actor_id,omitempty"`
	Trigger    string       `json:"trigger,omitempty"`
	Resource   string       `json:"resource,omitempty"`
	Action     string       `json:"action,omitempty"`
	Status     EffectStatus `json:"status"`
	Epoch      uint64       `json:"epoch"`
	Reserved   uint64       `json:"reserved"`
	Actual     uint64       `json:"actual"`
	CreatedAt  int64        `json:"created_at_ns,omitempty"`
}

type UnknownEntry struct {
	IntentKey    string `json:"intent_key"`
	Trigger      string `json:"trigger"`
	Resource     string `json:"resource"`
	Action       string `json:"action"`
	Actor        string `json:"actor"`
	RootID       string `json:"root_id"`
	ReservedCost uint64 `json:"reserved_cost"`
	AgeMs        int64  `json:"age_ms"`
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

func keyDigest(key string) [32]byte {
	if len(key) == 64 {
		var out [32]byte
		if n, err := hex.Decode(out[:], []byte(key)); err == nil && n == 32 {
			return out
		}
	}
	return sha256.Sum256([]byte(key))
}

func fnv1a32(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

// compactEntry is stored in pointer-free [32]byte-keyed shards for hot-path lookups.
type compactEntry struct {
	status    uint8
	epoch     uint64
	reserved  uint64
	actual    uint64
	createdNs int64
}

func statusToUint8(s EffectStatus) uint8 {
	switch s {
	case StatusEscrow:
		return 1
	case StatusCommitted:
		return 2
	case StatusUnknown:
		return 3
	case StatusAborted:
		return 4
	default:
		return 0
	}
}

func uint8ToStatus(v uint8) EffectStatus {
	switch v {
	case 1:
		return StatusEscrow
	case 2:
		return StatusCommitted
	case 3:
		return StatusUnknown
	case 4:
		return StatusAborted
	default:
		return StatusInit
	}
}

type engineShard struct {
	mu      sync.Mutex
	entries map[[32]byte]compactEntry
	meta    map[[32]byte]LedgerEntry // cold metadata (only retained for non-compact inspection / Unknown)
}

type cancelShard struct {
	mu      sync.Mutex
	aborted map[string]bool
	cancels map[string]map[uint64]context.CancelFunc
}

// Engine implements the 5-state Verified Execution Envelope state machine across 32 lock-sharded partitions
// with lock-free CAS global budget accounting and per-actor escrow sub-pools.
type Engine struct {
	wal            *WAL
	budgetCap      uint64
	maxActorEscrow atomic.Uint64
	epoch          atomic.Uint64
	globalAborted  atomic.Bool
	accountedSpend atomic.Uint64
	inFlightCount  atomic.Int64
	unknownCount   atomic.Int64
	unknownEscrow  atomic.Uint64
	nextCancelID   atomic.Uint64

	shards       [numShards]engineShard
	cancelShards [numShards]cancelShard
	actorEscrow  sync.Map // actorID -> *atomic.Uint64
	compacting   atomic.Bool
	receiptTip   struct {
		mu   sync.Mutex
		seq  uint64
		hash string
	}
}

func NewEngine(budgetCap uint64, wal *WAL) (*Engine, error) {
	e := &Engine{
		wal:       wal,
		budgetCap: budgetCap,
	}
	for i := 0; i < numShards; i++ {
		e.shards[i].entries = make(map[[32]byte]compactEntry)
		e.shards[i].meta = make(map[[32]byte]LedgerEntry)
		e.cancelShards[i].aborted = make(map[string]bool)
		e.cancelShards[i].cancels = make(map[string]map[uint64]context.CancelFunc)
	}
	if wal != nil {
		wal.SetCompactHook(func() error {
			return e.CompactWAL()
		})
	}
	return e, nil
}

// OpenEngine opens the WAL, replays persisted transitions, and returns a ready Engine.
func OpenEngine(budgetCap uint64, walPath string, cfgs ...WALConfig) (*Engine, error) {
	wal, records, err := OpenWAL(walPath, cfgs...)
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

func (e *Engine) SetMaxActorEscrow(cap uint64) {
	e.maxActorEscrow.Store(cap)
}

func (e *Engine) actorPool(actorID string) *atomic.Uint64 {
	if actorID == "" {
		actorID = "_default"
	}
	if v, ok := e.actorEscrow.Load(actorID); ok {
		return v.(*atomic.Uint64)
	}
	p := &atomic.Uint64{}
	actual, _ := e.actorEscrow.LoadOrStore(actorID, p)
	return actual.(*atomic.Uint64)
}

func (e *Engine) reserveActorEscrow(actorID string, cost uint64) bool {
	cap := e.maxActorEscrow.Load()
	if cap == 0 || cost == 0 {
		if cost > 0 {
			e.actorPool(actorID).Add(cost)
		}
		return true
	}
	pool := e.actorPool(actorID)
	for {
		cur := pool.Load()
		if cur+cost > cap {
			return false
		}
		if pool.CompareAndSwap(cur, cur+cost) {
			return true
		}
	}
}

func (e *Engine) releaseActorEscrow(actorID string, cost uint64) {
	if cost == 0 {
		return
	}
	pool := e.actorPool(actorID)
	for {
		cur := pool.Load()
		next := uint64(0)
		if cur > cost {
			next = cur - cost
		}
		if pool.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (e *Engine) Replay(records []WALRecord) error {
	for _, rec := range records {
		switch rec.Op {
		case OpReserve:
			kh := keyDigest(rec.Key)
			sh := &e.shards[kh[0]&31]
			sh.mu.Lock()
			if _, exists := sh.entries[kh]; exists {
				sh.mu.Unlock()
				return fmt.Errorf("%w: duplicate reserve in wal for %s", ErrInvalidState, rec.Key)
			}
			actor := rec.ActorID
			if actor == "" {
				actor = rec.RootID
			}
			sh.entries[kh] = compactEntry{
				status:    statusToUint8(StatusEscrow),
				epoch:     rec.Epoch,
				reserved:  rec.Reserved,
				createdNs: time.Now().UnixNano(),
			}
			sh.meta[kh] = LedgerEntry{
				Key:      rec.Key,
				RootID:   rec.RootID,
				ActorID:  actor,
				Trigger:  rec.Trigger,
				Resource: rec.Resource,
				Action:   rec.Action,
				Status:   StatusEscrow,
				Epoch:    rec.Epoch,
				Reserved: rec.Reserved,
			}
			sh.mu.Unlock()
			e.accountedSpend.Add(rec.Reserved)
			e.actorPool(actor).Add(rec.Reserved)
			e.inFlightCount.Add(1)

		case OpCommit:
			kh := keyDigest(rec.Key)
			sh := &e.shards[kh[0]&31]
			sh.mu.Lock()
			ce, ok := sh.entries[kh]
			if !ok {
				sh.mu.Unlock()
				return fmt.Errorf("%w: commit without reserve for %s", ErrInvalidState, rec.Key)
			}
			meta := sh.meta[kh]
			if ce.status == statusToUint8(StatusEscrow) {
				e.accountedSpend.Add(rec.Actual - ce.reserved)
				e.releaseActorEscrow(meta.ActorID, ce.reserved)
				e.inFlightCount.Add(-1)
			}
			ce.status = statusToUint8(StatusCommitted)
			ce.actual = rec.Actual
			sh.entries[kh] = ce
			meta.Status = StatusCommitted
			meta.Actual = rec.Actual
			sh.meta[kh] = meta
			sh.mu.Unlock()

		case OpCommittedCompact:
			kh := keyDigest(rec.Key)
			sh := &e.shards[kh[0]&31]
			sh.mu.Lock()
			sh.entries[kh] = compactEntry{
				status:   statusToUint8(StatusCommitted),
				epoch:    rec.Epoch,
				reserved: rec.Reserved,
				actual:   rec.Actual,
			}
			sh.meta[kh] = LedgerEntry{
				Key:      rec.Key,
				RootID:   rec.RootID,
				Status:   StatusCommitted,
				Epoch:    rec.Epoch,
				Reserved: rec.Reserved,
				Actual:   rec.Actual,
			}
			sh.mu.Unlock()
			e.accountedSpend.Add(rec.Actual)

		case OpUnknown:
			kh := keyDigest(rec.Key)
			sh := &e.shards[kh[0]&31]
			sh.mu.Lock()
			ce, ok := sh.entries[kh]
			if !ok {
				sh.mu.Unlock()
				return fmt.Errorf("%w: unknown without reserve for %s", ErrInvalidState, rec.Key)
			}
			if ce.status == statusToUint8(StatusEscrow) {
				e.inFlightCount.Add(-1)
			}
			if ce.status != statusToUint8(StatusUnknown) {
				e.unknownCount.Add(1)
				e.unknownEscrow.Add(ce.reserved)
			}
			ce.status = statusToUint8(StatusUnknown)
			sh.entries[kh] = ce
			meta := sh.meta[kh]
			meta.Status = StatusUnknown
			sh.meta[kh] = meta
			sh.mu.Unlock()

		case OpReconcileCommit:
			kh := keyDigest(rec.Key)
			sh := &e.shards[kh[0]&31]
			sh.mu.Lock()
			ce, ok := sh.entries[kh]
			if !ok {
				sh.mu.Unlock()
				return fmt.Errorf("%w: reconcile_commit without reserve for %s", ErrInvalidState, rec.Key)
			}
			meta := sh.meta[kh]
			if ce.status == statusToUint8(StatusUnknown) {
				e.unknownCount.Add(-1)
				e.unknownEscrow.Add(^uint64(ce.reserved - 1))
			}
			if ce.status == statusToUint8(StatusUnknown) || ce.status == statusToUint8(StatusEscrow) {
				e.accountedSpend.Add(rec.Actual - ce.reserved)
				e.releaseActorEscrow(meta.ActorID, ce.reserved)
			}
			ce.status = statusToUint8(StatusCommitted)
			ce.actual = rec.Actual
			sh.entries[kh] = ce
			meta.Status = StatusCommitted
			meta.Actual = rec.Actual
			sh.meta[kh] = meta
			sh.mu.Unlock()

		case OpReconcileAbort:
			kh := keyDigest(rec.Key)
			sh := &e.shards[kh[0]&31]
			sh.mu.Lock()
			ce, ok := sh.entries[kh]
			if !ok {
				sh.mu.Unlock()
				return fmt.Errorf("%w: reconcile_abort without reserve for %s", ErrInvalidState, rec.Key)
			}
			meta := sh.meta[kh]
			if ce.status == statusToUint8(StatusUnknown) {
				e.unknownCount.Add(-1)
				e.unknownEscrow.Add(^uint64(ce.reserved - 1))
			}
			if ce.status == statusToUint8(StatusUnknown) || ce.status == statusToUint8(StatusEscrow) {
				e.accountedSpend.Add(^uint64(ce.reserved - 1))
				e.releaseActorEscrow(meta.ActorID, ce.reserved)
			}
			ce.status = statusToUint8(StatusAborted)
			sh.entries[kh] = ce
			meta.Status = StatusAborted
			sh.meta[kh] = meta
			sh.mu.Unlock()

		case OpAbort:
			if rec.RootID != "" {
				cs := &e.cancelShards[fnv1a32(rec.RootID)&31]
				cs.mu.Lock()
				cs.aborted[rec.RootID] = true
				cs.mu.Unlock()
			} else {
				e.globalAborted.Store(true)
			}
			if rec.Epoch > e.epoch.Load() {
				e.epoch.Store(rec.Epoch)
			}

		case OpPartition:
			if rec.Epoch > e.epoch.Load() {
				e.epoch.Store(rec.Epoch)
			}

		case OpRestore:
			if rec.Epoch > e.epoch.Load() {
				e.epoch.Store(rec.Epoch)
			}
			e.globalAborted.Store(false)
			for i := 0; i < numShards; i++ {
				cs := &e.cancelShards[i]
				cs.mu.Lock()
				cs.aborted = make(map[string]bool)
				cs.mu.Unlock()
			}

		case OpReceiptTip:
			e.receiptTip.mu.Lock()
			e.receiptTip.seq = rec.Seq
			e.receiptTip.hash = rec.Hash
			e.receiptTip.mu.Unlock()
		}
	}

	// DaemonCrashRecover: quarantine any pre-crash Escrow keys into Unknown and clear volatile inFlight.
	for i := 0; i < numShards; i++ {
		sh := &e.shards[i]
		sh.mu.Lock()
		for kh, ce := range sh.entries {
			if ce.status == statusToUint8(StatusEscrow) {
				ce.status = statusToUint8(StatusUnknown)
				sh.entries[kh] = ce
				meta := sh.meta[kh]
				meta.Status = StatusUnknown
				sh.meta[kh] = meta
				e.unknownCount.Add(1)
				e.unknownEscrow.Add(ce.reserved)
			}
		}
		sh.mu.Unlock()
	}
	e.inFlightCount.Store(0)
	return nil
}

func (e *Engine) SetReceiptTip(seq uint64, hash string) {
	e.receiptTip.mu.Lock()
	e.receiptTip.seq = seq
	e.receiptTip.hash = hash
	e.receiptTip.mu.Unlock()
}

func (e *Engine) ReceiptTip() (uint64, string) {
	e.receiptTip.mu.Lock()
	defer e.receiptTip.mu.Unlock()
	return e.receiptTip.seq, e.receiptTip.hash
}

func (e *Engine) CurrentEpoch() uint64 {
	return e.epoch.Load()
}

func (e *Engine) BumpEpochPartition() error {
	nextEpoch := e.epoch.Add(1)
	if err := e.wal.Append(WALRecord{Op: OpPartition, Epoch: nextEpoch}); err != nil {
		return err
	}
	return nil
}

func (e *Engine) RestoreEpoch(newEpoch uint64) error {
	if err := e.wal.Append(WALRecord{Op: OpRestore, Epoch: newEpoch}); err != nil {
		return err
	}
	e.epoch.Store(newEpoch)
	e.globalAborted.Store(false)
	for i := 0; i < numShards; i++ {
		cs := &e.cancelShards[i]
		cs.mu.Lock()
		cs.aborted = make(map[string]bool)
		cs.mu.Unlock()
	}
	return nil
}

func (e *Engine) isRootAborted(rootID string) bool {
	if e.globalAborted.Load() {
		return true
	}
	if rootID == "" {
		return false
	}
	cs := &e.cancelShards[fnv1a32(rootID)&31]
	cs.mu.Lock()
	ab := cs.aborted[rootID]
	cs.mu.Unlock()
	return ab
}

// Reserve atomically checks apoptosis, epoch fencing, at-most-once, per-actor escrow, and CAS budget ceiling,
// then persists Escrow(maxCost) via the Group-Commit WAL before returning.
func (e *Engine) Reserve(key, rootID string, reqEpoch, maxCost uint64, extras ...string) error {
	var actorID, trigger, resource, action string
	if len(extras) > 0 {
		actorID = extras[0]
	}
	if actorID == "" {
		actorID = rootID
	}
	if len(extras) > 1 {
		trigger = extras[1]
	}
	if len(extras) > 2 {
		resource = extras[2]
	}
	if len(extras) > 3 {
		action = extras[3]
	}

	if e.isRootAborted(rootID) {
		return ErrAborted
	}
	for {
		curEpoch := e.epoch.Load()
		if reqEpoch < curEpoch {
			return ErrStaleEpoch
		}
		if reqEpoch == curEpoch || e.epoch.CompareAndSwap(curEpoch, reqEpoch) {
			break
		}
	}

	kh := keyDigest(key)
	sh := &e.shards[kh[0]&31]

	// Reserve global budget via lock-free CAS
	for {
		cur := e.accountedSpend.Load()
		if cur+maxCost > e.budgetCap {
			return ErrBudgetExceeded
		}
		if e.accountedSpend.CompareAndSwap(cur, cur+maxCost) {
			break
		}
	}

	// Reserve per-actor escrow sub-pool
	if !e.reserveActorEscrow(actorID, maxCost) {
		e.accountedSpend.Add(^uint64(maxCost - 1))
		return ErrActorEscrowExceeded
	}

	// Check & insert Escrow in shard
	sh.mu.Lock()
	if ce, exists := sh.entries[kh]; exists && ce.status != 0 {
		sh.mu.Unlock()
		e.accountedSpend.Add(^uint64(maxCost - 1))
		e.releaseActorEscrow(actorID, maxCost)
		return ErrDuplicate
	}
	nowNs := time.Now().UnixNano()
	sh.entries[kh] = compactEntry{
		status:    statusToUint8(StatusEscrow),
		epoch:     reqEpoch,
		reserved:  maxCost,
		createdNs: nowNs,
	}
	sh.meta[kh] = LedgerEntry{
		Key:       key,
		RootID:    rootID,
		ActorID:   actorID,
		Trigger:   trigger,
		Resource:  resource,
		Action:    action,
		Status:    StatusEscrow,
		Epoch:     reqEpoch,
		Reserved:  maxCost,
		CreatedAt: nowNs,
	}
	sh.mu.Unlock()

	// Durable Group-Commit WAL append BEFORE dispatching upstream
	if err := e.wal.Append(WALRecord{
		Op:       OpReserve,
		Key:      key,
		RootID:   rootID,
		ActorID:  actorID,
		Epoch:    reqEpoch,
		Reserved: maxCost,
		Trigger:  trigger,
		Resource: resource,
		Action:   action,
	}); err != nil {
		// Rollback in-memory state if WAL sync fails
		sh.mu.Lock()
		delete(sh.entries, kh)
		delete(sh.meta, kh)
		sh.mu.Unlock()
		e.accountedSpend.Add(^uint64(maxCost - 1))
		e.releaseActorEscrow(actorID, maxCost)
		return err
	}

	e.inFlightCount.Add(1)
	return nil
}

// Commit transitions Escrow(reserved) -> Committed(actual) with actual <= reserved.
func (e *Engine) Commit(key string, actualCost uint64) error {
	kh := keyDigest(key)
	sh := &e.shards[kh[0]&31]

	sh.mu.Lock()
	ce, ok := sh.entries[kh]
	if !ok || ce.status != statusToUint8(StatusEscrow) {
		sh.mu.Unlock()
		return ErrInvalidState
	}
	if actualCost > ce.reserved {
		actualCost = ce.reserved
	}
	meta := sh.meta[kh]
	sh.mu.Unlock()

	if err := e.wal.Append(WALRecord{
		Op:     OpCommit,
		Key:    key,
		RootID: meta.RootID,
		Epoch:  ce.epoch,
		Actual: actualCost,
	}); err != nil {
		return err
	}

	sh.mu.Lock()
	ce.status = statusToUint8(StatusCommitted)
	ce.actual = actualCost
	sh.entries[kh] = ce
	meta.Status = StatusCommitted
	meta.Actual = actualCost
	sh.meta[kh] = meta
	sh.mu.Unlock()

	if ce.reserved > actualCost {
		e.accountedSpend.Add(^uint64(ce.reserved - actualCost - 1))
	}
	e.releaseActorEscrow(meta.ActorID, ce.reserved)
	e.inFlightCount.Add(-1)
	return nil
}

// AbortEscrow transitions Escrow(reserved) -> Aborted and releases full reserved spend (e.g. definitive 4xx).
func (e *Engine) AbortEscrow(key string) error {
	kh := keyDigest(key)
	sh := &e.shards[kh[0]&31]

	sh.mu.Lock()
	ce, ok := sh.entries[kh]
	if !ok || ce.status != statusToUint8(StatusEscrow) {
		sh.mu.Unlock()
		return ErrInvalidState
	}
	meta := sh.meta[kh]
	sh.mu.Unlock()

	if err := e.wal.Append(WALRecord{
		Op:     OpReconcileAbort,
		Key:    key,
		RootID: meta.RootID,
		Epoch:  ce.epoch,
	}); err != nil {
		return err
	}

	sh.mu.Lock()
	ce.status = statusToUint8(StatusAborted)
	sh.entries[kh] = ce
	meta.Status = StatusAborted
	sh.meta[kh] = meta
	sh.mu.Unlock()

	e.accountedSpend.Add(^uint64(ce.reserved - 1))
	e.releaseActorEscrow(meta.ActorID, ce.reserved)
	e.inFlightCount.Add(-1)
	return nil
}

// MarkUnknown transitions Escrow(reserved) -> Unknown(reserved).
// Reserved spend is NEVER released back to 0, and retries are NEVER permitted.
func (e *Engine) MarkUnknown(key string) error {
	kh := keyDigest(key)
	sh := &e.shards[kh[0]&31]

	sh.mu.Lock()
	ce, ok := sh.entries[kh]
	if !ok || ce.status != statusToUint8(StatusEscrow) {
		sh.mu.Unlock()
		return ErrInvalidState
	}
	meta := sh.meta[kh]
	sh.mu.Unlock()

	if err := e.wal.Append(WALRecord{
		Op:       OpUnknown,
		Key:      key,
		RootID:   meta.RootID,
		Epoch:    ce.epoch,
		Reserved: ce.reserved,
	}); err != nil {
		return err
	}

	sh.mu.Lock()
	ce.status = statusToUint8(StatusUnknown)
	sh.entries[kh] = ce
	meta.Status = StatusUnknown
	sh.meta[kh] = meta
	sh.mu.Unlock()

	e.inFlightCount.Add(-1)
	e.unknownCount.Add(1)
	e.unknownEscrow.Add(ce.reserved)
	return nil
}

// Reconcile transitions an Unknown key to Committed(actual) or Aborted using an out-of-band proof.
func (e *Engine) Reconcile(key, outcome string, actualCost uint64, proof string) error {
	if proof == "" {
		return errors.New("vex: reconcile requires non-empty read-only proof")
	}
	kh := keyDigest(key)
	sh := &e.shards[kh[0]&31]

	sh.mu.Lock()
	ce, ok := sh.entries[kh]
	if !ok || ce.status != statusToUint8(StatusUnknown) {
		sh.mu.Unlock()
		return ErrInvalidState
	}
	meta := sh.meta[kh]
	sh.mu.Unlock()

	switch outcome {
	case "committed":
		if actualCost > ce.reserved {
			actualCost = ce.reserved
		}
		if err := e.wal.Append(WALRecord{
			Op:     OpReconcileCommit,
			Key:    key,
			RootID: meta.RootID,
			Epoch:  ce.epoch,
			Actual: actualCost,
		}); err != nil {
			return err
		}
		sh.mu.Lock()
		ce.status = statusToUint8(StatusCommitted)
		ce.actual = actualCost
		sh.entries[kh] = ce
		meta.Status = StatusCommitted
		meta.Actual = actualCost
		sh.meta[kh] = meta
		sh.mu.Unlock()

		if ce.reserved > actualCost {
			e.accountedSpend.Add(^uint64(ce.reserved - actualCost - 1))
		}
		e.releaseActorEscrow(meta.ActorID, ce.reserved)
		e.unknownCount.Add(-1)
		e.unknownEscrow.Add(^uint64(ce.reserved - 1))
		return nil

	case "aborted":
		if err := e.wal.Append(WALRecord{
			Op:     OpReconcileAbort,
			Key:    key,
			RootID: meta.RootID,
			Epoch:  ce.epoch,
		}); err != nil {
			return err
		}
		sh.mu.Lock()
		ce.status = statusToUint8(StatusAborted)
		sh.entries[kh] = ce
		meta.Status = StatusAborted
		sh.meta[kh] = meta
		sh.mu.Unlock()

		e.accountedSpend.Add(^uint64(ce.reserved - 1))
		e.releaseActorEscrow(meta.ActorID, ce.reserved)
		e.unknownCount.Add(-1)
		e.unknownEscrow.Add(^uint64(ce.reserved - 1))
		return nil

	default:
		return errors.New("vex: outcome must be 'committed' or 'aborted'")
	}
}

func (e *Engine) UnknownEntries() []UnknownEntry {
	now := time.Now().UnixNano()
	var out []UnknownEntry
	for i := 0; i < numShards; i++ {
		sh := &e.shards[i]
		sh.mu.Lock()
		for kh, ce := range sh.entries {
			if ce.status == statusToUint8(StatusUnknown) {
				meta := sh.meta[kh]
				ageMs := int64(0)
				if ce.createdNs > 0 {
					ageMs = (now - ce.createdNs) / int64(time.Millisecond)
				}
				out = append(out, UnknownEntry{
					IntentKey:    meta.Key,
					Trigger:      meta.Trigger,
					Resource:     meta.Resource,
					Action:       meta.Action,
					Actor:        meta.ActorID,
					RootID:       meta.RootID,
					ReservedCost: ce.reserved,
					AgeMs:        ageMs,
				})
			}
		}
		sh.mu.Unlock()
	}
	return out
}

func (e *Engine) CompactWAL() error {
	if e.wal == nil || !e.compacting.CompareAndSwap(false, true) {
		return nil
	}
	defer e.compacting.Store(false)

	var snap []WALRecord
	curEpoch := e.epoch.Load()
	if e.globalAborted.Load() {
		snap = append(snap, WALRecord{Op: OpAbort, Epoch: curEpoch})
	} else if curEpoch > 0 {
		snap = append(snap, WALRecord{Op: OpRestore, Epoch: curEpoch})
	}
	seq, tipHash := e.ReceiptTip()
	if seq > 0 {
		snap = append(snap, WALRecord{Op: OpReceiptTip, Seq: seq, Hash: tipHash, Epoch: curEpoch})
	}

	for i := 0; i < numShards; i++ {
		cs := &e.cancelShards[i]
		cs.mu.Lock()
		for r := range cs.aborted {
			snap = append(snap, WALRecord{Op: OpAbort, RootID: r, Epoch: curEpoch})
		}
		cs.mu.Unlock()

		sh := &e.shards[i]
		sh.mu.Lock()
		for kh, ce := range sh.entries {
			meta := sh.meta[kh]
			switch uint8ToStatus(ce.status) {
			case StatusEscrow:
				snap = append(snap, WALRecord{
					Op: OpReserve, Key: meta.Key, RootID: meta.RootID, ActorID: meta.ActorID,
					Epoch: ce.epoch, Reserved: ce.reserved, Trigger: meta.Trigger, Resource: meta.Resource, Action: meta.Action,
				})
			case StatusUnknown:
				snap = append(snap, WALRecord{
					Op: OpReserve, Key: meta.Key, RootID: meta.RootID, ActorID: meta.ActorID,
					Epoch: ce.epoch, Reserved: ce.reserved, Trigger: meta.Trigger, Resource: meta.Resource, Action: meta.Action,
				})
				snap = append(snap, WALRecord{Op: OpUnknown, Key: meta.Key, RootID: meta.RootID, Epoch: ce.epoch, Reserved: ce.reserved})
			case StatusCommitted:
				snap = append(snap, WALRecord{
					Op: OpCommittedCompact, Key: meta.Key, RootID: meta.RootID,
					Epoch: ce.epoch, Reserved: ce.reserved, Actual: ce.actual,
				})
			}
		}
		sh.mu.Unlock()
	}

	return e.wal.Compact(snap)
}

// RegisterCancel registers an in-flight upstream context cancel func for immediate apoptosis.
func (e *Engine) RegisterCancel(rootID string, cancel context.CancelFunc) (uint64, bool) {
	if e.globalAborted.Load() {
		cancel()
		return 0, false
	}
	cs := &e.cancelShards[fnv1a32(rootID)&31]
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.aborted[rootID] {
		cancel()
		return 0, false
	}
	id := e.nextCancelID.Add(1)
	if cs.cancels[rootID] == nil {
		cs.cancels[rootID] = make(map[uint64]context.CancelFunc)
	}
	cs.cancels[rootID][id] = cancel
	return id, true
}

func (e *Engine) UnregisterCancel(rootID string, id uint64) {
	if id == 0 {
		return
	}
	cs := &e.cancelShards[fnv1a32(rootID)&31]
	cs.mu.Lock()
	if m := cs.cancels[rootID]; m != nil {
		delete(m, id)
		if len(m) == 0 {
			delete(cs.cancels, rootID)
		}
	}
	cs.mu.Unlock()
}

// RootAbort triggers apoptosis: marks root aborted and immediately cancels all active upstream contexts for rootID.
func (e *Engine) RootAbort(rootID string) error {
	nextEpoch := e.epoch.Load()
	if rootID == "" {
		nextEpoch = e.epoch.Add(1)
	}
	if err := e.wal.Append(WALRecord{
		Op:     OpAbort,
		RootID: rootID,
		Epoch:  nextEpoch,
	}); err != nil {
		return err
	}

	var cancels []context.CancelFunc
	if rootID != "" {
		cs := &e.cancelShards[fnv1a32(rootID)&31]
		cs.mu.Lock()
		cs.aborted[rootID] = true
		for _, fn := range cs.cancels[rootID] {
			cancels = append(cancels, fn)
		}
		delete(cs.cancels, rootID)
		cs.mu.Unlock()
	} else {
		e.globalAborted.Store(true)
		for i := 0; i < numShards; i++ {
			cs := &e.cancelShards[i]
			cs.mu.Lock()
			for _, m := range cs.cancels {
				for _, fn := range m {
					cancels = append(cancels, fn)
				}
			}
			cs.cancels = make(map[string]map[uint64]context.CancelFunc)
			cs.mu.Unlock()
		}
	}

	for _, fn := range cancels {
		fn()
	}
	return nil
}

func (e *Engine) Stats() EngineStats {
	entries := make(map[string]LedgerEntry)
	for i := 0; i < numShards; i++ {
		sh := &e.shards[i]
		sh.mu.Lock()
		for kh, ce := range sh.entries {
			meta := sh.meta[kh]
			meta.Status = uint8ToStatus(ce.status)
			meta.Actual = ce.actual
			entries[meta.Key] = meta
		}
		sh.mu.Unlock()
	}
	return EngineStats{
		Epoch:          e.epoch.Load(),
		BudgetCap:      e.budgetCap,
		AccountedSpend: e.accountedSpend.Load(),
		Aborted:        e.globalAborted.Load(),
		Entries:        entries,
	}
}

func (e *Engine) Close() error {
	return e.wal.Close()
}
