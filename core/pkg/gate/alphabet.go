package gate

import (
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
)

// CanonicalToolRule defines an allowed target host, HTTP methods, optional
// action name, and strict JSON argument schema for "0 & Infinite Tools" containment.
type CanonicalToolRule struct {
	Host          string   `json:"host"`
	Methods       []string `json:"methods"`
	Action        string   `json:"action,omitempty"`
	RequiredArgs  []string `json:"required_args,omitempty"`
	AllowedArgs   []string `json:"allowed_args,omitempty"`
	ForbiddenArgs []string `json:"forbidden_args,omitempty"`
	MaxDepth      int      `json:"max_depth,omitempty"`
}

// AlphabetConfig configures the external JSON capability allowlist.
type AlphabetConfig struct {
	Enabled                 bool                `json:"enabled"`
	DefaultMaxMutationDepth int                 `json:"default_max_mutation_depth"`
	Rules                   []CanonicalToolRule `json:"rules"`
}

type compiledRule struct {
	methods       map[string]struct{}
	action        string
	requiredArgs  []string
	allowedArgs   map[string]struct{}
	forbiddenArgs map[string]struct{}
	hasSchema     bool
	maxDepth      int
}

// AlphabetEnforcer validates target hosts, methods, argument schemas, and
// per-root mutation depth in O(1) before upstream dispatch.
type AlphabetEnforcer struct {
	enabled      bool
	defaultDepth int
	byHost       map[string][]compiledRule
	depthShards  [32]depthShard
}

type depthShard struct {
	mu sync.Mutex
	m  map[string]*atomic.Int64
}

// NewAlphabetEnforcer compiles an AlphabetConfig into an O(1) lookup table.
func NewAlphabetEnforcer(cfg AlphabetConfig) *AlphabetEnforcer {
	e := &AlphabetEnforcer{
		enabled:      cfg.Enabled,
		defaultDepth: cfg.DefaultMaxMutationDepth,
		byHost:       make(map[string][]compiledRule, len(cfg.Rules)),
	}
	for i := range e.depthShards {
		e.depthShards[i].m = make(map[string]*atomic.Int64)
	}
	for _, r := range cfg.Rules {
		host := normalizeHost(r.Host)
		cr := compiledRule{
			methods:       make(map[string]struct{}, len(r.Methods)),
			action:        strings.ToLower(strings.TrimSpace(r.Action)),
			requiredArgs:  append([]string(nil), r.RequiredArgs...),
			allowedArgs:   make(map[string]struct{}, len(r.AllowedArgs)),
			forbiddenArgs: make(map[string]struct{}, len(r.ForbiddenArgs)),
			maxDepth:      r.MaxDepth,
		}
		for _, m := range r.Methods {
			cr.methods[strings.ToUpper(strings.TrimSpace(m))] = struct{}{}
		}
		for _, a := range r.AllowedArgs {
			cr.allowedArgs[a] = struct{}{}
		}
		for _, f := range r.ForbiddenArgs {
			cr.forbiddenArgs[f] = struct{}{}
		}
		cr.hasSchema = len(cr.requiredArgs) > 0 || len(cr.allowedArgs) > 0 || len(cr.forbiddenArgs) > 0
		e.byHost[host] = append(e.byHost[host], cr)
	}
	return e
}

func normalizeHost(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	if hostOnly, _, err := net.SplitHostPort(h); err == nil {
		return hostOnly
	}
	return h
}

func fnv32(s string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}

func (e *AlphabetEnforcer) rootCounter(rootID string) *atomic.Int64 {
	sh := &e.depthShards[fnv32(rootID)&31]
	sh.mu.Lock()
	c, ok := sh.m[rootID]
	if !ok {
		c = &atomic.Int64{}
		sh.m[rootID] = c
	}
	sh.mu.Unlock()
	return c
}

// ResetRoot clears per-root mutation depth tracking.
func (e *AlphabetEnforcer) ResetRoot(rootID string) {
	if e == nil || rootID == "" {
		return
	}
	sh := &e.depthShards[fnv32(rootID)&31]
	sh.mu.Lock()
	delete(sh.m, rootID)
	sh.mu.Unlock()
}

// Check enforces the canonical action alphabet and mutation depth.
// Returns (0, "") when allowed, or (httpStatus, reason) when rejected fail-closed.
func (e *AlphabetEnforcer) Check(method, host, action, rootID string, body []byte) (int, string) {
	if e == nil || !e.enabled {
		return 0, ""
	}
	normHost := normalizeHost(host)
	rules, ok := e.byHost[normHost]
	if !ok || len(rules) == 0 {
		return http.StatusForbidden, "host not in canonical action alphabet"
	}

	upperMethod := strings.ToUpper(method)
	lowerAction := strings.ToLower(strings.TrimSpace(action))

	var matched *compiledRule
	for i := range rules {
		r := &rules[i]
		if _, mok := r.methods[upperMethod]; !mok {
			continue
		}
		if r.action != "" && r.action != lowerAction {
			continue
		}
		matched = r
		break
	}
	if matched == nil {
		return http.StatusForbidden, "method/action not in canonical action alphabet"
	}

	if matched.hasSchema && len(body) > 0 {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(body, &obj); err != nil {
			return http.StatusForbidden, "malformed JSON payload for schema-guarded tool"
		}
		for _, req := range matched.requiredArgs {
			if _, exists := obj[req]; !exists {
				return http.StatusForbidden, "missing required argument: " + req
			}
		}
		if len(matched.forbiddenArgs) > 0 {
			for k := range obj {
				if _, bad := matched.forbiddenArgs[k]; bad {
					return http.StatusForbidden, "forbidden argument: " + k
				}
			}
		}
		if len(matched.allowedArgs) > 0 {
			for k := range obj {
				if _, allowed := matched.allowedArgs[k]; !allowed {
					return http.StatusForbidden, "unlisted argument not in schema: " + k
				}
			}
		}
	}

	if isMutatingMethod(upperMethod) && rootID != "" {
		limit := matched.maxDepth
		if limit <= 0 {
			limit = e.defaultDepth
		}
		if limit > 0 {
			depth := e.rootCounter(rootID).Add(1)
			if int(depth) > limit {
				return http.StatusForbidden, "max_mutation_depth exceeded"
			}
		}
	}
	return 0, ""
}

func isMutatingMethod(m string) bool {
	switch m {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}
