package vexd

import (
	"encoding/json"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// --- Primitive 5: Singleflight / Request Coalescer ---

type CoalescedResponse struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	Err        error
}

type sfCall struct {
	wg  sync.WaitGroup
	res CoalescedResponse
}

type Coalescer struct {
	mu    sync.Mutex
	calls map[string]*sfCall
}

func NewCoalescer() *Coalescer {
	return &Coalescer{calls: make(map[string]*sfCall)}
}

func (c *Coalescer) Do(key string, fn func() CoalescedResponse) (CoalescedResponse, bool) {
	c.mu.Lock()
	if call, ok := c.calls[key]; ok {
		c.mu.Unlock()
		call.wg.Wait()
		return call.res, true
	}
	call := &sfCall{}
	call.wg.Add(1)
	c.calls[key] = call
	c.mu.Unlock()

	call.res = fn()
	call.wg.Done()

	c.mu.Lock()
	delete(c.calls, key)
	c.mu.Unlock()
	return call.res, false
}

// --- Primitive 7: Optimistic Precondition Guard (ETag / State-Hash) ---

type StateHashCache struct {
	mu    sync.RWMutex
	cache map[string]string
}

func NewStateHashCache() *StateHashCache {
	return &StateHashCache{cache: make(map[string]string)}
}

func (s *StateHashCache) Set(resource, hash string) {
	if resource == "" || hash == "" {
		return
	}
	s.mu.Lock()
	s.cache[resource] = hash
	s.mu.Unlock()
}

func (s *StateHashCache) Check(resource, expected string) bool {
	if expected == "" {
		return true
	}
	s.mu.RLock()
	cached, ok := s.cache[resource]
	s.mu.RUnlock()
	if !ok {
		return true
	}
	return cached == expected
}

// --- Primitive 8: Loop & Oscillation Circuit Breaker ---

type loopEvent struct {
	resource string
	action   string
	status   int
}

type LoopBreaker struct {
	mu      sync.Mutex
	history map[string][]loopEvent
}

func NewLoopBreaker() *LoopBreaker {
	return &LoopBreaker{history: make(map[string][]loopEvent)}
}

// Allow checks if the root is in a tight failing loop (>=3 consecutive identical failures)
// or an A -> B -> A -> B oscillation.
func (lb *LoopBreaker) Allow(rootID, resource, action string) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	evts := lb.history[rootID]
	n := len(evts)
	// Tight repeated failing loop: last 3 events on same (resource, action) failed with 4xx agent error.
	if n >= 3 {
		a, b, c := evts[n-3], evts[n-2], evts[n-1]
		isAgentErr := func(st int) bool { return st >= 400 && st < 500 }
		if a.resource == resource && b.resource == resource && c.resource == resource &&
			a.action == action && b.action == action && c.action == action &&
			isAgentErr(a.status) && isAgentErr(b.status) && isAgentErr(c.status) {
			return false
		}
	}
	// A -> B -> A -> B oscillation.
	if n >= 4 {
		e0, e1, e2, e3 := evts[n-4], evts[n-3], evts[n-2], evts[n-1]
		sameA := e0.resource == e2.resource && e0.action == e2.action
		sameB := e1.resource == e3.resource && e1.action == e3.action
		diffAB := e0.resource != e1.resource || e0.action != e1.action
		if sameA && sameB && diffAB && e2.resource == resource && e2.action == action {
			return false
		}
	}
	return true
}

func (lb *LoopBreaker) Record(rootID, resource, action string, status int) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	evts := append(lb.history[rootID], loopEvent{resource: resource, action: action, status: status})
	if len(evts) > 16 {
		evts = evts[len(evts)-16:]
	}
	lb.history[rootID] = evts
}

// --- Primitive 9: Adaptive Concurrency Limiter (AIMD / TCP Vegas) ---

type hostLimiter struct {
	limit    float64
	inFlight int
	minRTT   time.Duration
	ewmaRTT  time.Duration
}

type AdaptiveLimiter struct {
	mu       sync.Mutex
	hosts    map[string]*hostLimiter
	initCap  float64
	minLimit float64
	maxLimit float64
}

func NewAdaptiveLimiter(initCap, minLimit, maxLimit float64) *AdaptiveLimiter {
	if initCap <= 0 {
		initCap = 16
	}
	if minLimit <= 0 {
		minLimit = 1
	}
	if maxLimit <= 0 {
		maxLimit = 128
	}
	return &AdaptiveLimiter{
		hosts:    make(map[string]*hostLimiter),
		initCap:  initCap,
		minLimit: minLimit,
		maxLimit: maxLimit,
	}
}

func (al *AdaptiveLimiter) Acquire(host string) (func(rtt time.Duration), bool) {
	al.mu.Lock()
	hl, ok := al.hosts[host]
	if !ok {
		hl = &hostLimiter{limit: al.initCap}
		al.hosts[host] = hl
	}
	if hl.inFlight >= int(hl.limit) {
		al.mu.Unlock()
		return nil, false
	}
	hl.inFlight++
	al.mu.Unlock()

	return func(rtt time.Duration) {
		al.mu.Lock()
		defer al.mu.Unlock()
		hl.inFlight--
		if rtt <= 0 {
			return
		}
		if hl.minRTT == 0 || rtt < hl.minRTT {
			hl.minRTT = rtt
		}
		if hl.ewmaRTT == 0 {
			hl.ewmaRTT = rtt
		} else {
			hl.ewmaRTT = (hl.ewmaRTT*7 + rtt) / 8
		}
		// TCP Vegas / AIMD gradient check: cut in half if ewmaRTT > 2 * minRTT (and > 5ms to ignore local jitter).
		if hl.minRTT > 0 && hl.ewmaRTT > 5*time.Millisecond && hl.ewmaRTT > hl.minRTT*2 {
			hl.limit = hl.limit / 2
			if hl.limit < al.minLimit {
				hl.limit = al.minLimit
			}
		} else {
			jitter := 0.05 * rand.Float64()
			hl.limit = hl.limit + 0.5 + jitter
			if hl.limit > al.maxLimit {
				hl.limit = al.maxLimit
			}
		}
	}, true
}

func (al *AdaptiveLimiter) Limit(host string) int {
	al.mu.Lock()
	defer al.mu.Unlock()
	if hl, ok := al.hosts[host]; ok {
		return int(hl.limit)
	}
	return int(al.initCap)
}

// --- Primitive 10: Hard Blast-Radius & Policy Enforcer ---

type Policy struct {
	MaxCostPerCall        uint64   `json:"max_cost_per_call"`
	MaxMutationsPerRoot   int      `json:"max_mutations_per_root"`
	MaxActorEscrow        uint64   `json:"max_actor_escrow"`
	AllowedHosts          []string `json:"allowed_hosts"`
	AllowedMethods        []string `json:"allowed_methods"`
	ReconcileEndpoints    []string `json:"reconcile_endpoints"`
	Definitive4xxStatuses []int    `json:"definitive_4xx_statuses"`
}

type PolicyEnforcer struct {
	policy    *Policy
	mu        sync.Mutex
	mutations map[string]int
}

func LoadPolicy(path string) (*PolicyEnforcer, error) {
	if path == "" {
		return &PolicyEnforcer{mutations: make(map[string]int)}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var p Policy
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	return &PolicyEnforcer{policy: &p, mutations: make(map[string]int)}, nil
}

func NewPolicyEnforcer(p *Policy) *PolicyEnforcer {
	return &PolicyEnforcer{policy: p, mutations: make(map[string]int)}
}

func (pe *PolicyEnforcer) Check(rootID, host, method string, maxCost uint64) string {
	if pe == nil || pe.policy == nil {
		return ""
	}
	if pe.policy.MaxCostPerCall > 0 && maxCost > pe.policy.MaxCostPerCall {
		return "cost exceeds policy max_cost_per_call"
	}
	if len(pe.policy.AllowedMethods) > 0 {
		ok := false
		for _, m := range pe.policy.AllowedMethods {
			if strings.EqualFold(m, method) {
				ok = true
				break
			}
		}
		if !ok {
			return "method not in policy allowed_methods"
		}
	}
	if len(pe.policy.AllowedHosts) > 0 && host != "" {
		ok := false
		for _, h := range pe.policy.AllowedHosts {
			if strings.EqualFold(h, host) {
				ok = true
				break
			}
		}
		if !ok {
			return "host not in policy allowed_hosts"
		}
	}
	isMut := method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch || method == http.MethodDelete
	if isMut && pe.policy.MaxMutationsPerRoot > 0 {
		pe.mu.Lock()
		cnt := pe.mutations[rootID]
		if cnt >= pe.policy.MaxMutationsPerRoot {
			pe.mu.Unlock()
			return "root exceeded policy max_mutations_per_root"
		}
		pe.mutations[rootID] = cnt + 1
		pe.mu.Unlock()
	}
	return ""
}

func (pe *PolicyEnforcer) IsDefinitive4xx(status int) bool {
	if pe != nil && pe.policy != nil && len(pe.policy.Definitive4xxStatuses) > 0 {
		for _, s := range pe.policy.Definitive4xxStatuses {
			if s == status {
				return true
			}
		}
		return false
	}
	switch status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden,
		http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusRequestEntityTooLarge,
		http.StatusUnprocessableEntity:
		return true
	default:
		return false
	}
}
