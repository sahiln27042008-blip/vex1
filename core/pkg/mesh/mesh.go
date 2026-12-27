package mesh

import (
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	HeaderEpoch       = "X-VEX-Epoch"
	HeaderReceiptHead = "X-VEX-Receipt-Head"
	HeaderZoneLoad    = "X-VEX-Zone-Load"
	HeaderLeaseTTL    = "X-VEX-Lease-TTL"
)

// ProofHeaders represents piggybacked fleet conservation metadata on real traffic.
type ProofHeaders struct {
	Epoch       uint64
	HasEpoch    bool
	ReceiptHead string
	ZoneLoad    string
	LeaseTTLMs  int64
}

// ReadPiggybacked parses piggybacked VEX2 headers without regex or reflection.
func ReadPiggybacked(h http.Header) ProofHeaders {
	var p ProofHeaders
	if raw := h.Get(HeaderEpoch); raw != "" {
		if v, err := strconv.ParseUint(raw, 10, 64); err == nil {
			p.Epoch = v
			p.HasEpoch = true
		}
	}
	p.ReceiptHead = h.Get(HeaderReceiptHead)
	p.ZoneLoad = h.Get(HeaderZoneLoad)
	if raw := h.Get(HeaderLeaseTTL); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			p.LeaseTTLMs = v
		}
	}
	return p
}

// WritePiggybacked attaches piggybacked VEX2 headers to an outbound/response header map.
func WritePiggybacked(h http.Header, p ProofHeaders) {
	if p.HasEpoch || p.Epoch > 0 {
		h.Set(HeaderEpoch, strconv.FormatUint(p.Epoch, 10))
	}
	if p.ReceiptHead != "" {
		h.Set(HeaderReceiptHead, p.ReceiptHead)
	}
	if p.ZoneLoad != "" {
		h.Set(HeaderZoneLoad, p.ZoneLoad)
	}
	if p.LeaseTTLMs >= 0 {
		h.Set(HeaderLeaseTTL, strconv.FormatInt(p.LeaseTTLMs, 10))
	}
}

// ControlPlane implements zero-starvation fleet conservation:
// - O(1) atomic stale-epoch edge filter
// - Passive monotonic Witness lease expiry (0% idle polling)
// - Edge-triggered trap hooks
type ControlPlane struct {
	localEpoch      atomic.Uint64
	receiptHead     atomic.Value // string
	leaseDeadlineNS atomic.Int64
	leaseTTL        time.Duration
	isolated        atomic.Bool
	trapCount       atomic.Uint64

	mu        sync.Mutex
	onIsolate func(newEpoch uint64, reason string)
}

// NewControlPlane creates a zero-polling mesh ControlPlane.
// If leaseTTL <= 0, passive Dead-Man lease expiry is disabled (always valid).
func NewControlPlane(initialEpoch uint64, leaseTTL time.Duration, onIsolate func(newEpoch uint64, reason string)) *ControlPlane {
	cp := &ControlPlane{
		leaseTTL:  leaseTTL,
		onIsolate: onIsolate,
	}
	cp.localEpoch.Store(initialEpoch)
	cp.receiptHead.Store("")
	if leaseTTL > 0 {
		cp.leaseDeadlineNS.Store(time.Now().Add(leaseTTL).UnixNano())
	}
	return cp
}

// LocalEpoch returns the current monotonic epoch.
func (cp *ControlPlane) LocalEpoch() uint64 {
	return cp.localEpoch.Load()
}

// ObserveEpoch advances localEpoch monotonically if observed > localEpoch.
func (cp *ControlPlane) ObserveEpoch(observed uint64) uint64 {
	for {
		cur := cp.localEpoch.Load()
		if observed <= cur {
			return cur
		}
		if cp.localEpoch.CompareAndSwap(cur, observed) {
			return observed
		}
	}
}

// CheckEpoch performs an O(1) stale-epoch edge filter on incoming agent requests.
// Returns (currentEpoch, ok). If ok == false, packet epoch < localEpoch.
// Untrusted agent requests NEVER advance localEpoch; only trusted peer responses
// or Witness quorum updates may call ObserveEpoch.
func (cp *ControlPlane) CheckEpoch(pktEpoch uint64, hasEpoch bool) (uint64, bool) {
	cur := cp.localEpoch.Load()
	if hasEpoch && pktEpoch < cur {
		return cur, false
	}
	return cur, true
}

// SetReceiptHead updates the latest piggybacked receipt head hash.
func (cp *ControlPlane) SetReceiptHead(head string) {
	if head != "" {
		cp.receiptHead.Store(head)
	}
}

// ReceiptHead returns the latest receipt head hash.
func (cp *ControlPlane) ReceiptHead() string {
	v, _ := cp.receiptHead.Load().(string)
	return v
}

// RenewLease refreshes the passive monotonic Witness lease.
func (cp *ControlPlane) RenewLease(epoch uint64, ttl time.Duration) bool {
	if epoch < cp.localEpoch.Load() {
		return false
	}
	cp.ObserveEpoch(epoch)
	if ttl <= 0 {
		ttl = cp.leaseTTL
	}
	if ttl > 0 {
		cp.leaseDeadlineNS.Store(time.Now().Add(ttl).UnixNano())
	}
	cp.isolated.Store(false)
	return true
}

// CheckLeasePassive checks passive monotonic lease expiry without any background polling loop.
// Returns (isolatedNow, remainingTTLMs).
func (cp *ControlPlane) CheckLeasePassive() (bool, int64) {
	if cp.isolated.Load() {
		return true, 0
	}
	if cp.leaseTTL <= 0 {
		return false, -1
	}
	remNS := cp.leaseDeadlineNS.Load() - time.Now().UnixNano()
	if remNS <= 0 {
		cp.TriggerTrap("passive_lease_expired")
		return true, 0
	}
	return false, remNS / int64(time.Millisecond)
}

// TriggerTrap is an edge-triggered conservation hook (OS signal / cgroup / lease expiry).
func (cp *ControlPlane) TriggerTrap(reason string) {
	cp.trapCount.Add(1)
	if cp.isolated.CompareAndSwap(false, true) {
		newEp := cp.localEpoch.Add(1)
		cp.mu.Lock()
		cb := cp.onIsolate
		cp.mu.Unlock()
		if cb != nil {
			cb(newEp, reason)
		}
	}
}

// TrapCount returns how many edge-triggered traps have fired.
func (cp *ControlPlane) TrapCount() uint64 {
	return cp.trapCount.Load()
}
