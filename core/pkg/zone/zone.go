package zone

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	Ring0Protected = 0
	Ring1Tool      = 1
	Ring2ReadLLM   = 2
	Ring3ShedFirst = 3
)

// Config configures zonal segregation bulkheads and priority-ring shedding.
type Config struct {
	DefaultZoneCap int `json:"default_zone_cap"`
	Ring0Reserve   int `json:"ring0_reserve"`
}

// ZoneMetrics holds a snapshot of a zone's saturation and AIMD state.
type ZoneMetrics struct {
	Zone       string `json:"zone"`
	InFlight   int64  `json:"in_flight"`
	Limit      int64  `json:"limit"`
	LoadPct    int64  `json:"load_pct"`
	ShedCount  int64  `json:"shed_count"`
	Ring0Count int64  `json:"ring0_count"`
}

type zoneBucket struct {
	name       string
	inFlight   atomic.Int64
	limit      atomic.Int64
	minLimit   int64
	maxLimit   int64
	ring0Cap   int64
	ring0In    atomic.Int64
	shedCount  atomic.Int64
	ring0Count atomic.Int64

	mu         sync.Mutex
	baselineNS int64
	ewmaNS     int64
}

// Manager isolates traffic into independent service/tenant zones with
// per-zone AIMD concurrency limits and 4-ring priority shedding.
type Manager struct {
	cfg   Config
	mu    sync.RWMutex
	zones map[string]*zoneBucket
}

// NewManager creates a Zonal Segregation + Priority-Ring manager.
func NewManager(cfg Config) *Manager {
	if cfg.DefaultZoneCap <= 0 {
		cfg.DefaultZoneCap = 64
	}
	if cfg.Ring0Reserve <= 0 {
		cfg.Ring0Reserve = 4
	}
	return &Manager{
		cfg:   cfg,
		zones: make(map[string]*zoneBucket),
	}
}

func (m *Manager) getZone(name string) *zoneBucket {
	if name == "" {
		name = "default"
	}
	m.mu.RLock()
	z, ok := m.zones[name]
	m.mu.RUnlock()
	if ok {
		return z
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if z, ok = m.zones[name]; ok {
		return z
	}
	z = &zoneBucket{
		name:     name,
		minLimit: 4,
		maxLimit: int64(m.cfg.DefaultZoneCap * 2),
		ring0Cap: int64(m.cfg.Ring0Reserve),
	}
	z.limit.Store(int64(m.cfg.DefaultZoneCap))
	m.zones[name] = z
	return z
}

// ClassifyRing assigns the effective priority ring (0-3) strictly from
// local policy/path rules so untrusted callers cannot self-promote to Ring 0.
func ClassifyRing(path, requestedHeader string, hasValidEscrow bool) int {
	// Ring 0 is reserved strictly for internal control plane & reconciliation.
	if strings.HasPrefix(path, "/vex/reconcile") ||
		strings.HasPrefix(path, "/vex/quorum/") ||
		strings.HasPrefix(path, "/vex/abort/") ||
		strings.HasPrefix(path, "/vex/heartbeat/") {
		return Ring0Protected
	}

	req := Ring2ReadLLM
	switch strings.TrimSpace(requestedHeader) {
	case "0":
		// Anti-self-promotion: untrusted callers asking for Ring 0 are clamped.
		if hasValidEscrow {
			req = Ring1Tool
		} else {
			req = Ring2ReadLLM
		}
	case "1":
		if hasValidEscrow {
			req = Ring1Tool
		} else {
			req = Ring2ReadLLM
		}
	case "2":
		req = Ring2ReadLLM
	case "3":
		req = Ring3ShedFirst
	default:
		if hasValidEscrow {
			req = Ring1Tool
		}
	}
	return req
}

// Admit checks whether the request in (zoneName, ring) may enter.
// Returns (allowed, retryAfterSec, zoneLoadHeader, releaseFunc).
func (m *Manager) Admit(zoneName string, ring int) (bool, int, string, func(time.Duration, bool)) {
	z := m.getZone(zoneName)

	// Ring 0 bypasses outer-ring queues using its dedicated reserve.
	if ring == Ring0Protected {
		z.ring0In.Add(1)
		z.ring0Count.Add(1)
		loadHdr := z.loadHeader()
		return true, 0, loadHdr, func(d time.Duration, ok bool) {
			z.ring0In.Add(-1)
		}
	}

	cur := z.inFlight.Load()
	lim := z.limit.Load()
	// Under saturation (>= 80% of limit for Ring 3, >= 100% for Ring 2), shed outer rings first.
	if ring == Ring3ShedFirst && cur >= (lim*80)/100 {
		z.shedCount.Add(1)
		return false, 1, z.loadHeader(), nil
	}
	if ring == Ring2ReadLLM && cur >= lim {
		z.shedCount.Add(1)
		return false, 1, z.loadHeader(), nil
	}
	// Ring 1 gets a small headroom above nominal limit before shedding, never touching Ring 0 reserve.
	if ring == Ring1Tool && cur >= lim+z.ring0Cap {
		z.shedCount.Add(1)
		return false, 1, z.loadHeader(), nil
	}

	z.inFlight.Add(1)
	loadHdr := z.loadHeader()
	return true, 0, loadHdr, func(d time.Duration, upstreamOK bool) {
		z.inFlight.Add(-1)
		z.observeLatency(d, upstreamOK)
	}
}

func (z *zoneBucket) loadHeader() string {
	cur := z.inFlight.Load()
	lim := z.limit.Load()
	if lim <= 0 {
		lim = 1
	}
	pct := (cur * 100) / lim
	if pct > 100 {
		pct = 100
	}
	return fmt.Sprintf("zone=%s;load=%d;inflight=%d;cap=%d", z.name, pct, cur, lim)
}

func (z *zoneBucket) observeLatency(d time.Duration, upstreamOK bool) {
	ns := d.Nanoseconds()
	if ns <= 0 {
		ns = 1
	}
	z.mu.Lock()
	defer z.mu.Unlock()
	if z.baselineNS == 0 || ns < z.baselineNS {
		z.baselineNS = ns
	}
	if z.ewmaNS == 0 {
		z.ewmaNS = ns
	} else {
		z.ewmaNS = (z.ewmaNS*7 + ns) / 8
	}

	curLim := z.limit.Load()
	if !upstreamOK || (z.baselineNS > 0 && z.ewmaNS > z.baselineNS*4) {
		next := curLim / 2
		if next < z.minLimit {
			next = z.minLimit
		}
		z.limit.Store(next)
	} else if curLim < z.maxLimit {
		z.limit.Store(curLim + 1)
	}
}

// Snapshot returns metrics for all active zones.
func (m *Manager) Snapshot() []ZoneMetrics {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ZoneMetrics, 0, len(m.zones))
	for _, z := range m.zones {
		cur := z.inFlight.Load()
		lim := z.limit.Load()
		pct := int64(0)
		if lim > 0 {
			pct = (cur * 100) / lim
		}
		out = append(out, ZoneMetrics{
			Zone:       z.name,
			InFlight:   cur,
			Limit:      lim,
			LoadPct:    pct,
			ShedCount:  z.shedCount.Load(),
			Ring0Count: z.ring0Count.Load(),
		})
	}
	return out
}

// WriteShedResponse writes a standard HTTP 429 response with Retry-After and X-VEX-Zone-Load.
func WriteShedResponse(w http.ResponseWriter, retryAfter int, zoneLoad string) {
	w.Header().Set("Retry-After", fmt.Sprintf("%d", retryAfter))
	if zoneLoad != "" {
		w.Header().Set("X-VEX-Zone-Load", zoneLoad)
	}
	http.Error(w, "vex zone saturated: priority ring shed", http.StatusTooManyRequests)
}
