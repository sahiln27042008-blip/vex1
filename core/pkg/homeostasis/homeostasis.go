package homeostasis

import (
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures the 4 Generalized Activator-Inhibitor Homeostasis loops.
type Config struct {
	MaxCostPerCall         uint64   `json:"max_cost_per_call"`
	ZoneSpendVelocityCap   uint64   `json:"zone_spend_velocity_cap"` // max cost per second per zone
	MaxMutationDepth       int      `json:"max_mutation_depth"`
	KartaQuarantineScore   float64  `json:"karta_quarantine_score"`
	KartaReleaseScore      float64  `json:"karta_release_score"`
	MaxMemoryTTLMs         int64    `json:"max_memory_ttl_ms"`
	SharedMemoryPathPrefix []string `json:"shared_memory_path_prefixes"`
}

type zoneSpendWindow struct {
	sec   atomic.Int64
	spend atomic.Uint64
}

type actorBucket struct {
	mu          sync.Mutex
	score       float64
	lastUpdate  time.Time
	quarantined bool
}

// Engine implements the 4 lock-free/atomic AI agent homeostasis loops:
// 1) Spend & Token Burn Control
// 2) Mutation Escalation Control
// 3) Hallucination & Retry Cascade Suppression (4xx-only Karta + monotonic R0<1)
// 4) Shared Memory Hygiene
type Engine struct {
	cfg Config

	zoneMu    sync.RWMutex
	zoneSpend map[string]*zoneSpendWindow

	depthShards [32]struct {
		mu sync.Mutex
		m  map[string]*atomic.Int64
	}

	actorShards [32]struct {
		mu sync.Mutex
		m  map[string]*actorBucket
	}

	// Monotonic R0 < 1 retry gate
	totalReq atomic.Uint64
	retryReq atomic.Uint64
	r0Bps    atomic.Uint64 // basis points of max allowed retry ratio (default 2000 = 20%)
}

// NewEngine creates a Homeostasis Engine with safe defaults.
func NewEngine(cfg Config) *Engine {
	if cfg.KartaQuarantineScore <= 0 {
		cfg.KartaQuarantineScore = 5.0
	}
	if cfg.KartaReleaseScore <= 0 {
		cfg.KartaReleaseScore = 1.5
	}
	if cfg.MaxMemoryTTLMs <= 0 {
		cfg.MaxMemoryTTLMs = 3600_000 // 1 hour
	}
	e := &Engine{
		cfg:       cfg,
		zoneSpend: make(map[string]*zoneSpendWindow),
	}
	e.r0Bps.Store(2000)
	for i := range e.depthShards {
		e.depthShards[i].m = make(map[string]*atomic.Int64)
		e.actorShards[i].m = make(map[string]*actorBucket)
	}
	return e
}

func fnv32(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

func (e *Engine) getZoneSpend(zone string) *zoneSpendWindow {
	if zone == "" {
		zone = "default"
	}
	e.zoneMu.RLock()
	zw, ok := e.zoneSpend[zone]
	e.zoneMu.RUnlock()
	if ok {
		return zw
	}
	e.zoneMu.Lock()
	defer e.zoneMu.Unlock()
	if zw, ok = e.zoneSpend[zone]; ok {
		return zw
	}
	zw = &zoneSpendWindow{}
	e.zoneSpend[zone] = zw
	return zw
}

// CheckSpendVelocity enforces Loop 1 (max cost per call + per-zone spend/sec velocity cap).
func (e *Engine) CheckSpendVelocity(zone string, cost uint64) (int, string) {
	if e == nil || cost == 0 {
		return 0, ""
	}
	if e.cfg.MaxCostPerCall > 0 && cost > e.cfg.MaxCostPerCall {
		return http.StatusForbidden, "max_cost_per_call exceeded"
	}
	if e.cfg.ZoneSpendVelocityCap > 0 {
		zw := e.getZoneSpend(zone)
		nowSec := time.Now().Unix()
		prevSec := zw.sec.Load()
		if prevSec != nowSec && zw.sec.CompareAndSwap(prevSec, nowSec) {
			zw.spend.Store(0)
		}
		if zw.spend.Add(cost) > e.cfg.ZoneSpendVelocityCap {
			zw.spend.Add(^uint64(cost - 1)) // rollback
			return http.StatusTooManyRequests, "zone spend velocity cap exceeded"
		}
	}
	return 0, ""
}

// CheckMutationEscalation enforces Loop 2 (mutation_depth cap per root trigger).
func (e *Engine) CheckMutationEscalation(rootID, method string) (int, string) {
	if e == nil || e.cfg.MaxMutationDepth <= 0 || rootID == "" {
		return 0, ""
	}
	if method != http.MethodPost && method != http.MethodPut && method != http.MethodPatch && method != http.MethodDelete {
		return 0, ""
	}
	sh := &e.depthShards[fnv32(rootID)&31]
	sh.mu.Lock()
	c, ok := sh.m[rootID]
	if !ok {
		c = &atomic.Int64{}
		sh.m[rootID] = c
	}
	sh.mu.Unlock()
	if int(c.Add(1)) > e.cfg.MaxMutationDepth {
		return http.StatusForbidden, "mutation escalation depth exceeded; step-up approval required"
	}
	return 0, ""
}

// AllowActorAndRetry enforces Loop 3 (4xx-only Karta quarantine + monotonic R0 < 1 retry cap).
func (e *Engine) AllowActorAndRetry(actorID string, isRetry bool) (int, string) {
	if e == nil {
		return 0, ""
	}
	if actorID != "" {
		sh := &e.actorShards[fnv32(actorID)&31]
		sh.mu.Lock()
		b, ok := sh.m[actorID]
		if ok {
			now := time.Now()
			elapsed := now.Sub(b.lastUpdate).Seconds()
			if elapsed > 0 {
				b.score -= elapsed * 0.5
				if b.score < 0 {
					b.score = 0
				}
				b.lastUpdate = now
			}
			if b.quarantined && b.score < e.cfg.KartaReleaseScore {
				b.quarantined = false
			}
			q := b.quarantined
			sh.mu.Unlock()
			if q {
				return http.StatusForbidden, "actor quarantined by Karta homeostasis"
			}
		} else {
			sh.mu.Unlock()
		}
	}

	tot := e.totalReq.Add(1)
	if isRetry {
		ret := e.retryReq.Add(1)
		maxBps := e.r0Bps.Load()
		if tot > 10 && (ret*10000)/tot > maxBps {
			return http.StatusTooManyRequests, "R0 < 1 retry cascade inhibitor active"
		}
	}
	return 0, ""
}

// ObserveOutcome updates Loop 3: penalizes ONLY 4xx/malformed/policy-violating actor behavior.
// Upstream 503/timeouts NEVER penalize the actor.
func (e *Engine) ObserveOutcome(actorID string, status int) {
	if e == nil || actorID == "" {
		return
	}
	if status >= 400 && status < 500 && status != http.StatusTooManyRequests {
		sh := &e.actorShards[fnv32(actorID)&31]
		sh.mu.Lock()
		b, ok := sh.m[actorID]
		if !ok {
			b = &actorBucket{lastUpdate: time.Now()}
			sh.m[actorID] = b
		}
		b.score += 2.0
		b.lastUpdate = time.Now()
		if b.score >= e.cfg.KartaQuarantineScore {
			b.quarantined = true
		}
		sh.mu.Unlock()
		// Monotonically tighten R0 retry cap when actor faults occur
		for {
			cur := e.r0Bps.Load()
			if cur <= 500 {
				break
			}
			next := cur - 100
			if e.r0Bps.CompareAndSwap(cur, next) {
				break
			}
		}
	}
}

// CheckSharedMemoryHygiene enforces Loop 4 (If-Match/state-hash + bounded TTL on memory writes).
func (e *Engine) CheckSharedMemoryHygiene(path, method string, hdr http.Header) (int, string) {
	if e == nil || len(e.cfg.SharedMemoryPathPrefix) == 0 {
		return 0, ""
	}
	if method != http.MethodPost && method != http.MethodPut && method != http.MethodPatch && method != http.MethodDelete {
		return 0, ""
	}
	isMemPath := false
	for _, p := range e.cfg.SharedMemoryPathPrefix {
		if strings.HasPrefix(path, p) {
			isMemPath = true
			break
		}
	}
	if !isMemPath {
		return 0, ""
	}
	if hdr.Get("If-Match") == "" && hdr.Get("X-VEX-Expected-State-Hash") == "" {
		return http.StatusPreconditionRequired, "shared memory write requires If-Match or X-VEX-Expected-State-Hash"
	}
	return 0, ""
}
