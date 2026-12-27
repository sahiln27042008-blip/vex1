package vexd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/vex-protocol/vexd/pkg/gate"
	"github.com/vex-protocol/vexd/pkg/homeostasis"
	"github.com/vex-protocol/vexd/pkg/mesh"
	"github.com/vex-protocol/vexd/pkg/receipt"
	"github.com/vex-protocol/vexd/pkg/recovery"
	"github.com/vex-protocol/vexd/pkg/zone"
)

const (
	HeaderTrigger           = "X-VEX-Trigger"
	HeaderTriggerID         = "X-VEX-Trigger-Id"
	HeaderResource          = "X-VEX-Resource"
	HeaderResourceID        = "X-VEX-Resource-Id"
	HeaderAction            = "X-VEX-Action"
	HeaderEpoch             = "X-VEX-Epoch"
	HeaderMaxCost           = "X-VEX-MaxCost"
	HeaderRootID            = "X-VEX-RootId"
	HeaderTarget            = "X-VEX-Target"
	HeaderActualCost        = "X-VEX-ActualCost"
	HeaderActualCostDashed  = "X-VEX-Actual-Cost"
	HeaderDeadlineMs        = "X-VEX-Deadline-Ms"
	HeaderCoalesce          = "X-VEX-Coalesce"
	HeaderFencingToken      = "X-VEX-Fencing-Token"
	HeaderExpectedStateHash = "X-VEX-Expected-State-Hash"
	HeaderStateHash         = "X-VEX-State-Hash"
	HeaderApoptosisMode     = "X-VEX-Apoptosis-Mode"
	HeaderActorID           = "X-VEX-Actor-Id"
	HeaderRetry             = "X-VEX-Retry"
	HeaderReceiptHash       = "X-VEX-Receipt-Hash"
	HeaderReceiptSig        = "X-VEX-Receipt-Sig"
	HeaderReceiptSeq        = "X-VEX-Receipt-Seq"
	HeaderReceiptHead       = "X-VEX-Receipt-Head"
	HeaderPriorityRing      = "X-VEX-Priority-Ring"
	HeaderZone              = "X-VEX-Zone"
	HeaderZoneLoad          = "X-VEX-Zone-Load"
	HeaderLeaseTTL          = "X-VEX-Lease-TTL"
	HeaderClaimCheck        = "X-VEX-Claim-Check"
)

type Proxy struct {
	Engine                *Engine
	DefaultUpstream       string
	Bulkheads             *HostBulkheads
	Coalescer             *Coalescer
	StateHashes           *StateHashCache
	LoopBreaker           *LoopBreaker
	Limiter               *AdaptiveLimiter
	Policy                *PolicyEnforcer
	Apoptosis             *ApoptosisEngine
	Karta                 *KartaQuarantine
	StopLoss              *StopLossController
	DeadMan               *DeadManEnvelope
	Attestor              *Attestor
	Logger                *AsyncLogger
	Reconciler            *Reconciler
	MaxCanonicalBodyBytes int

	// VEX2 Multi-Node Verified Control Plane modules
	Alphabet    *gate.AlphabetEnforcer
	Zones       *zone.Manager
	Homeostasis *homeostasis.Engine
	Mesh        *mesh.ControlPlane
	Leases      *recovery.ZeroHoldLeases
	ClaimChecks *recovery.ClaimCheckStore
	Auditor     *receipt.AsyncAuditor
}

func NewProxy(engine *Engine, defaultUpstream string, opts ...func(*Proxy)) *Proxy {
	ap := NewApoptosisEngine(engine, 10*time.Second)
	att, _ := NewAttestor(nil)
	lg := NewAsyncLogger(1024, nil)
	p := &Proxy{
		Engine:                engine,
		DefaultUpstream:       strings.TrimRight(defaultUpstream, "/"),
		Bulkheads:             NewHostBulkheads(128),
		Coalescer:             NewCoalescer(),
		StateHashes:           NewStateHashCache(),
		LoopBreaker:           NewLoopBreaker(),
		Limiter:               NewAdaptiveLimiter(32, 8, 128),
		Policy:                NewPolicyEnforcer(nil),
		Apoptosis:             ap,
		Karta:                 NewKartaQuarantine(3.0, 1.0, 0.5),
		StopLoss:              NewStopLossController(1500*time.Millisecond, 0.20),
		DeadMan:               NewDeadManEnvelope(engine, ap, nil, 60*time.Second),
		Attestor:              att,
		Logger:                lg,
		MaxCanonicalBodyBytes: DefaultMaxCanonicalBodyBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if p.Policy != nil && p.Policy.policy != nil {
		if p.Policy.policy.MaxActorEscrow > 0 {
			p.Engine.SetMaxActorEscrow(p.Policy.policy.MaxActorEscrow)
		}
		if len(p.Policy.policy.ReconcileEndpoints) > 0 && p.Reconciler == nil {
			p.Reconciler = NewReconciler(p.Engine, p.Policy.policy.ReconcileEndpoints, 2*time.Second, p.Logger)
			p.Reconciler.Start()
		}
	}
	return p
}

func (p *Proxy) Close() {
	if p.Reconciler != nil {
		p.Reconciler.Close()
	}
	if p.DeadMan != nil {
		p.DeadMan.Close()
	}
	if p.Apoptosis != nil {
		p.Apoptosis.Close()
	}
	if p.Attestor != nil {
		p.Attestor.Close()
	}
	if p.Logger != nil {
		p.Logger.Close()
	}
}

func WithCoordPubKey(pub ed25519.PublicKey) func(*Proxy) {
	return func(p *Proxy) {
		if p.DeadMan != nil {
			p.DeadMan.SetCoordinatorPubKey(pub)
		}
	}
}

func WithDeadManTTL(ttl time.Duration) func(*Proxy) {
	return func(p *Proxy) {
		if p.DeadMan != nil {
			p.DeadMan.Close()
		}
		p.DeadMan = NewDeadManEnvelope(p.Engine, p.Apoptosis, nil, ttl)
	}
}

func WithPolicy(pe *PolicyEnforcer) func(*Proxy) {
	return func(p *Proxy) {
		if pe != nil {
			p.Policy = pe
		}
	}
}

func WithAttestModeOption(mode AttestMode, window time.Duration, batchSize int) func(*Proxy) {
	return func(p *Proxy) {
		if p.Attestor != nil {
			p.Attestor.Close()
		}
		p.Attestor, _ = NewAttestor(nil, WithAttestMode(mode, window, batchSize))
	}
}

func WithMaxCanonicalBodyBytes(n int) func(*Proxy) {
	return func(p *Proxy) {
		if n > 0 {
			p.MaxCanonicalBodyBytes = n
		}
	}
}

func WithAdaptiveLimiter(initCap, minLimit, maxLimit float64) func(*Proxy) {
	return func(p *Proxy) {
		p.Limiter = NewAdaptiveLimiter(initCap, minLimit, maxLimit)
	}
}

func WithAlphabet(a *gate.AlphabetEnforcer) func(*Proxy) {
	return func(p *Proxy) { p.Alphabet = a }
}

func WithZoneManager(z *zone.Manager) func(*Proxy) {
	return func(p *Proxy) { p.Zones = z }
}

func WithHomeostasis(h *homeostasis.Engine) func(*Proxy) {
	return func(p *Proxy) { p.Homeostasis = h }
}

func WithMeshControlPlane(m *mesh.ControlPlane) func(*Proxy) {
	return func(p *Proxy) { p.Mesh = m }
}

func WithClaimCheckStore(c *recovery.ClaimCheckStore) func(*Proxy) {
	return func(p *Proxy) { p.ClaimChecks = c }
}

func WithAsyncAuditor(a *receipt.AsyncAuditor) func(*Proxy) {
	return func(p *Proxy) { p.Auditor = a }
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/_vex/health" || r.URL.Path == "/vex/health":
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	case r.URL.Path == "/_vex/status" || r.URL.Path == "/vex/status":
		writeJSON(w, http.StatusOK, p.Engine.Stats())
		return
	case r.URL.Path == "/_vex/metrics" || r.URL.Path == "/vex/metrics":
		p.serveMetrics(w, r)
		return
	case r.URL.Path == "/metrics":
		q := r.URL.Query()
		q.Set("format", "prom")
		r.URL.RawQuery = q.Encode()
		p.serveMetrics(w, r)
		return
	case r.URL.Path == "/vex/unknown":
		writeJSON(w, http.StatusOK, p.Engine.UnknownEntries())
		return
	case r.URL.Path == "/vex/wal/compact":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		if err := p.Engine.CompactWAL(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"compacted": true})
		return
	case r.URL.Path == "/vex/cytokines":
		writeJSON(w, http.StatusOK, p.Apoptosis.Cytokines())
		return
	case r.URL.Path == "/vex/pubkey":
		writeJSON(w, http.StatusOK, map[string]string{
			"node_id":        p.Attestor.NodeID(),
			"public_key_hex": p.Attestor.PublicKeyHex(),
		})
		return
	case r.URL.Path == "/vex/receipts":
		writeJSON(w, http.StatusOK, p.Attestor.Receipts())
		return
	case r.URL.Path == "/vex/receipts/proof":
		seqStr := r.URL.Query().Get("seq")
		seq, err := strconv.ParseUint(seqStr, 10, 64)
		if err != nil || seq == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid seq"})
			return
		}
		proof, ok := p.Attestor.ProofForSeq(seq)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "merkle proof not found for seq"})
			return
		}
		writeJSON(w, http.StatusOK, proof)
		return
	case r.URL.Path == "/vex/quorum/lease":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req struct {
			Epoch          uint64 `json:"epoch"`
			TTLMs          uint64 `json:"ttl_ms"`
			CoordinatorSig string `json:"coordinator_sig"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if err := p.DeadMan.RenewLease(req.Epoch, req.TTLMs, req.CoordinatorSig); err != nil {
			status := http.StatusConflict
			if errors.Is(err, ErrInvalidCoordSig) {
				status = http.StatusForbidden
			} else if errors.Is(err, ErrPartitionIsolated) {
				status = http.StatusServiceUnavailable
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"leased": true, "epoch": req.Epoch})
		return
	case r.URL.Path == "/vex/quorum/restore":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req struct {
			NewEpoch       uint64 `json:"new_epoch"`
			CoordinatorSig string `json:"coordinator_sig"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if err := p.DeadMan.Restore(req.NewEpoch, req.CoordinatorSig); err != nil {
			status := http.StatusConflict
			if errors.Is(err, ErrInvalidCoordSig) {
				status = http.StatusForbidden
			}
			writeJSON(w, status, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"restored": true, "epoch": req.NewEpoch})
		return
	case strings.HasPrefix(r.URL.Path, "/vex/heartbeat/"):
		rootID := strings.TrimPrefix(r.URL.Path, "/vex/heartbeat/")
		p.Apoptosis.Heartbeat(rootID)
		writeJSON(w, http.StatusOK, map[string]any{"heartbeat": true, "root_id": rootID})
		return
	case r.URL.Path == "/_vex/abort" || strings.HasPrefix(r.URL.Path, "/vex/abort"):
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		rootID := strings.TrimPrefix(r.URL.Path, "/vex/abort/")
		if rootID == r.URL.Path || rootID == "/vex/abort" {
			rootID = ""
		}
		if rootID == "" {
			rootID = r.Header.Get(HeaderRootID)
		}
		if rootID == "" {
			var body struct {
				RootID string `json:"root_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			rootID = body.RootID
		}
		if err := p.Engine.RootAbort(rootID); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"aborted": true, "root_id": rootID})
		return
	case r.URL.Path == "/vex/reconcile":
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req struct {
			IntentKey  string `json:"intent_key"`
			Outcome    string `json:"outcome"`
			ActualCost uint64 `json:"actual_cost"`
			Proof      string `json:"proof"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if err := p.Engine.Reconcile(req.IntentKey, req.Outcome, req.ActualCost, req.Proof); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		st := StatusCommitted
		if req.Outcome == "aborted" {
			st = StatusAborted
		}
		rcpt, rhash := p.Attestor.Mint(req.IntentKey, "reconcile", "reconcile", req.Outcome, p.Engine.CurrentEpoch(), st, req.ActualCost, req.ActualCost)
		p.Engine.SetReceiptTip(rcpt.Seq, rhash)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSeq, strconv.FormatUint(rcpt.Seq, 10))
		if rcpt.SignatureHex != "" {
			w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		}
		writeJSON(w, http.StatusOK, map[string]any{"reconciled": true, "intent_key": req.IntentKey, "outcome": req.Outcome})
		return
	}

	upstreamBase := r.Header.Get(HeaderTarget)
	if upstreamBase == "" {
		upstreamBase = p.DefaultUpstream
	}
	targetURL, err := buildUpstreamURL(upstreamBase, r.URL)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid upstream url"})
		return
	}
	parsedTarget, _ := url.Parse(targetURL)
	targetHost := ""
	hostKey := upstreamBase
	if parsedTarget != nil {
		targetHost = parsedTarget.Host
		hostKey = parsedTarget.Scheme + "://" + parsedTarget.Host
	}

	// Primitive 3: Monotonic deadline check before dispatch.
	ctx := r.Context()
	var deadlineCancel context.CancelFunc
	if dlStr := r.Header.Get(HeaderDeadlineMs); dlStr != "" {
		dlMs, err := strconv.ParseInt(dlStr, 10, 64)
		if err != nil || dlMs <= 0 {
			writeJSON(w, http.StatusGatewayTimeout, map[string]string{"error": "request deadline already expired"})
			return
		}
		ctx, deadlineCancel = context.WithTimeout(ctx, time.Duration(dlMs)*time.Millisecond)
		defer deadlineCancel()
	}

	// Tier 0 Read Bypass: GET / HEAD bypass WAL, fsync, escrow, and Ed25519 signing completely.
	if IsTier0Read(r) {
		p.handleTier0Read(w, r, ctx, targetURL, targetHost, hostKey)
		return
	}

	trigger := r.Header.Get(HeaderTrigger)
	if trigger == "" {
		trigger = r.Header.Get(HeaderTriggerID)
	}
	resource := r.Header.Get(HeaderResource)
	if resource == "" {
		resource = r.Header.Get(HeaderResourceID)
	}
	action := r.Header.Get(HeaderAction)
	epochStr := r.Header.Get(HeaderEpoch)
	maxCostStr := r.Header.Get(HeaderMaxCost)
	rootID := r.Header.Get(HeaderRootID)

	if trigger == "" || resource == "" || action == "" || epochStr == "" || maxCostStr == "" || rootID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing required X-VEX-* narrow-waist headers"})
		return
	}

	reqEpoch, err := strconv.ParseUint(epochStr, 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid X-VEX-Epoch"})
		return
	}

	// VEX2 Layer D: O(1) atomic stale-epoch edge filter + passive monotonic lease check.
	if p.Mesh != nil {
		curEp, ok := p.Mesh.CheckEpoch(reqEpoch, true)
		w.Header().Set(HeaderEpoch, strconv.FormatUint(curEp, 10))
		if !ok {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "stale epoch rejected at mesh edge"})
			return
		}
		if isolated, remMs := p.Mesh.CheckLeasePassive(); isolated {
			w.Header().Set("X-VEX-DeadMan-Isolated", "true")
			w.Header().Set(HeaderLeaseTTL, "0")
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "mesh passive witness lease expired"})
			return
		} else if remMs >= 0 {
			w.Header().Set(HeaderLeaseTTL, strconv.FormatInt(remMs, 10))
		}
		if head := p.Mesh.ReceiptHead(); head != "" {
			w.Header().Set(HeaderReceiptHead, head)
		}
	}

	// VEX2 Layer B: Zonal Segregation + 4-Tier Priority-Ring admission.
	zoneName := r.Header.Get(HeaderZone)
	if zoneName == "" {
		zoneName = targetHost
	}
	if p.Zones != nil {
		ring := zone.ClassifyRing(r.URL.Path, r.Header.Get(HeaderPriorityRing), maxCostStr != "")
		allowed, retryAfter, zoneLoad, relZone := p.Zones.Admit(zoneName, ring)
		if !allowed {
			zone.WriteShedResponse(w, retryAfter, zoneLoad)
			return
		}
		if zoneLoad != "" {
			w.Header().Set(HeaderZoneLoad, zoneLoad)
		}
		zoneStart := time.Now()
		defer relZone(time.Since(zoneStart), true)
	}

	actorID := r.Header.Get(HeaderActorID)
	if actorID == "" {
		actorID = rootID
	}

	// Step 2 (B): Karta-over-Karma actor quarantine check.
	if !p.Karta.Allow(actorID) {
		w.Header().Set("X-VEX-Quarantined", "true")
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "actor quarantined by Karta", "actor_id": actorID})
		return
	}

	// Step 2 (A): Dual-Mode Apoptosis (hard vs. bypass).
	apoptosisMode := strings.ToLower(r.Header.Get(HeaderApoptosisMode))
	if apoptosisMode == "bypass" {
		if p.StopLoss.IsDegraded() {
			w.Header().Set("X-VEX-Bypass", "true")
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "apoptosis bypass shed on degraded upstream"})
			return
		}
	} else {
		p.Apoptosis.Heartbeat(rootID)
	}

	// Step 2 (C): Technical Stop-Loss & R0 < 1 retry-budget admission.
	isRetry := strings.EqualFold(r.Header.Get(HeaderRetry), "true")
	if !p.StopLoss.Allow(isRetry) {
		w.Header().Set("X-VEX-StopLoss", "true")
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "stop-loss R0 < 1 retry/admission cap"})
		return
	}

	// reqEpoch already parsed above; keep variable in scope.
	maxCost, err := strconv.ParseUint(maxCostStr, 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid X-VEX-MaxCost"})
		return
	}

	// Step 3 (1): Dead-Man Partition Envelope fail-closed on mutating calls while isolated.
	if p.DeadMan.IsIsolated() {
		w.Header().Set("X-VEX-DeadMan-Isolated", "true")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": ErrPartitionIsolated.Error()})
		return
	}

	// Primitive 7: Optimistic precondition guard on mutating requests.
	if exp := r.Header.Get(HeaderExpectedStateHash); exp != "" && !p.StateHashes.Check(resource, exp) {
		writeJSON(w, http.StatusPreconditionFailed, map[string]string{"error": "state hash mismatch (TOCTOU prevented)"})
		return
	}

	// Primitive 8: Loop & oscillation circuit breaker.
	if !p.LoopBreaker.Allow(rootID, resource, action) {
		p.Karta.RecordFault(actorID, 2.0)
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "loop or oscillation circuit breaker tripped"})
		return
	}

	// VEX2 Layer C: Generalized Activator-Inhibitor Homeostasis (4 loops).
	if p.Homeostasis != nil {
		if code, msg := p.Homeostasis.AllowActorAndRetry(actorID, isRetry); code != 0 {
			writeJSON(w, code, map[string]string{"error": msg})
			return
		}
		if code, msg := p.Homeostasis.CheckSpendVelocity(zoneName, maxCost); code != 0 {
			writeJSON(w, code, map[string]string{"error": msg})
			return
		}
		if code, msg := p.Homeostasis.CheckMutationEscalation(rootID, r.Method); code != 0 {
			writeJSON(w, code, map[string]string{"error": msg})
			return
		}
		if code, msg := p.Homeostasis.CheckSharedMemoryHygiene(r.URL.Path, r.Method, r.Header); code != 0 {
			writeJSON(w, code, map[string]string{"error": msg})
			return
		}
	}

	// Primitive 10: Hard blast-radius & policy enforcer.
	if reason := p.Policy.Check(rootID, targetHost, r.Method, maxCost); reason != "" {
		p.Karta.RecordFault(actorID, 1.5)
		writeJSON(w, http.StatusForbidden, map[string]string{"error": reason})
		return
	}

	// Fix 3: Bounded canonical JSON hashing (<= 64 KB) vs raw streaming SHA-256 (> 64 KB, no JSON map parse).
	var bodyBytes []byte
	var bodySum [32]byte
	var hasBody bool
	if r.Body != nil && r.ContentLength != 0 {
		bodyBytes, err = io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
			return
		}
		if len(bodyBytes) > 0 {
			bodySum = ComputeBodyDigest(bodyBytes, p.MaxCanonicalBodyBytes)
			hasBody = bodySum != ([32]byte{})
		}
	}

	// VEX2 Layer A: Canonical Action Alphabet ("0 & Infinite Tools" containment).
	if p.Alphabet != nil {
		if code, msg := p.Alphabet.Check(r.Method, targetHost, action, rootID, bodyBytes); code != 0 {
			if p.Homeostasis != nil {
				p.Homeostasis.ObserveOutcome(actorID, code)
			}
			writeJSON(w, code, map[string]string{"error": msg})
			return
		}
	}

	intentKey, err := ComputeIntentKeyFromDigest(trigger, resource, action, reqEpoch, bodySum, hasBody)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	client := p.Bulkheads.ClientFor(hostKey)

	// Primitive 5: Singleflight / Request Coalescer (for X-VEX-Coalesce: true or OAuth/token refresh paths).
	shouldCoalesce := strings.EqualFold(r.Header.Get(HeaderCoalesce), "true") ||
		strings.Contains(r.URL.Path, "/oauth/token") || strings.HasSuffix(r.URL.Path, "/token")
	if shouldCoalesce && bodyBytes != nil {
		sfKey := r.Method + "\x00" + r.URL.Path + "\x00" + r.URL.RawQuery + "\x00" + string(CanonicalizeBody(bodyBytes))
		res, _ := p.Coalescer.Do(sfKey, func() CoalescedResponse {
			outReq, err := http.NewRequestWithContext(ctx, r.Method, targetURL, bytes.NewReader(bodyBytes))
			if err != nil {
				return CoalescedResponse{Err: err}
			}
			outReq.GetBody = nil
			copyHeaders(outReq.Header, r.Header)
			outReq.Header.Set(HeaderFencingToken, strconv.FormatUint(reqEpoch, 10))
			resp, err := client.Do(outReq)
			if err != nil {
				return CoalescedResponse{Err: err}
			}
			defer resp.Body.Close()

	// Trusted peer response path: learn higher epoch piggybacked from upstream peer response.
	if p.Mesh != nil {
		if rawEp := resp.Header.Get(HeaderEpoch); rawEp != "" {
			if peerEp, perr := strconv.ParseUint(rawEp, 10, 64); perr == nil {
				newEp := p.Mesh.ObserveEpoch(peerEp)
				w.Header().Set(HeaderEpoch, strconv.FormatUint(newEp, 10))
			}
		}
	}
			rb, _ := io.ReadAll(resp.Body)
			hdr := make(http.Header)
			copyHeaders(hdr, resp.Header)
			return CoalescedResponse{StatusCode: resp.StatusCode, Header: hdr, Body: rb}
		})
		if res.Err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": res.Err.Error()})
			return
		}
		copyHeaders(w.Header(), res.Header)
		w.WriteHeader(res.StatusCode)
		_, _ = w.Write(res.Body)
		return
	}

	// Primitive 9: Adaptive concurrency limiter (before Reserve so rejected calls don't burn budget).
	releaseLimit, ok := p.Limiter.Acquire(targetHost)
	if !ok {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "adaptive concurrency limit reached"})
		return
	}

	// Reserve in the 32-shard CAS Engine + Group-Commit WAL BEFORE dispatching upstream.
	if err := p.Engine.Reserve(intentKey, rootID, reqEpoch, maxCost, actorID, trigger, resource, action); err != nil {
		releaseLimit(0)
		switch {
		case errors.Is(err, ErrAborted):
			writeJSON(w, http.StatusGone, map[string]string{"error": err.Error(), "intent_key": intentKey})
		case errors.Is(err, ErrStaleEpoch), errors.Is(err, ErrDuplicate):
			p.Karta.RecordFault(actorID, 1.5)
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "intent_key": intentKey})
		case errors.Is(err, ErrBudgetExceeded), errors.Is(err, ErrActorEscrowExceeded):
			p.Apoptosis.EmitCytokine(rootID, "budget_ceiling_exceeded")
			writeJSON(w, http.StatusPaymentRequired, map[string]string{"error": err.Error(), "intent_key": intentKey})
		default:
			// WAL sync failure -> fail closed 503 (never dispatch upstream!)
			p.Logger.Logf("wal reserve failure (fail-closed): %v", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		}
		return
	}

	p.DeadMan.TrackRoot(rootID)

	// Register active cancel func for immediate RootAbort propagation.
	reqCtx, reqCancel := context.WithCancel(ctx)
	defer reqCancel()
	cancelID, active := p.Engine.RegisterCancel(rootID, reqCancel)
	if !active {
		releaseLimit(0)
		_ = p.Engine.MarkUnknown(intentKey)
		writeJSON(w, http.StatusGone, map[string]string{"error": ErrAborted.Error(), "intent_key": intentKey})
		return
	}
	defer p.Engine.UnregisterCancel(rootID, cancelID)

	var bodyReader io.Reader
	if len(bodyBytes) > 0 {
		bodyReader = bytes.NewReader(bodyBytes)
	}
	outReq, err := http.NewRequestWithContext(reqCtx, r.Method, targetURL, bodyReader)
	if err != nil {
		releaseLimit(0)
		_ = p.Engine.MarkUnknown(intentKey)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	// Prevent Go's net/http.Transport from silently retrying POST/mutating requests on reused-conn EOF.
	outReq.GetBody = nil
	copyHeaders(outReq.Header, r.Header)
	outReq.Header.Set("X-VEX-Intent-Key", intentKey)
	outReq.Header.Set(HeaderFencingToken, strconv.FormatUint(reqEpoch, 10))

	start := time.Now()
	resp, err := client.Do(outReq)
	rtt := time.Since(start)
	releaseLimit(rtt)

	if err != nil {
		p.StopLoss.RecordSample(rtt, true)
		_ = p.Engine.MarkUnknown(intentKey)
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusUnknown, maxCost, 0)
		p.Engine.SetReceiptTip(rcpt.Seq, rhash)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSeq, strconv.FormatUint(rcpt.Seq, 10))
		if rcpt.SignatureHex != "" {
			w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		}
		p.LoopBreaker.Record(rootID, resource, action, http.StatusBadGateway)
		writeJSON(w, http.StatusBadGateway, map[string]string{
			"error":      "upstream transport failure; intent quarantined in Unknown",
			"intent_key": intentKey,
			"detail":     err.Error(),
		})
		return
	}
	defer resp.Body.Close()

	// Trusted peer response path: learn higher epoch piggybacked from upstream peer response.
	if p.Mesh != nil {
		if rawEp := resp.Header.Get(HeaderEpoch); rawEp != "" {
			if peerEp, perr := strconv.ParseUint(rawEp, 10, 64); perr == nil {
				newEp := p.Mesh.ObserveEpoch(peerEp)
				w.Header().Set(HeaderEpoch, strconv.FormatUint(newEp, 10))
			}
		}
	}

	// Definitive 4xx rejection: transition Escrow -> Aborted and release reserved budget immediately.
	if resp.StatusCode >= 400 && resp.StatusCode < 500 && p.Policy.IsDefinitive4xx(resp.StatusCode) {
		p.StopLoss.RecordSample(rtt, false)
		_ = p.Engine.AbortEscrow(intentKey)
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusAborted, maxCost, 0)
		p.Engine.SetReceiptTip(rcpt.Seq, rhash)
		copyHeaders(w.Header(), resp.Header)
		w.Header().Set("X-VEX-Intent-Key", intentKey)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSeq, strconv.FormatUint(rcpt.Seq, 10))
		if rcpt.SignatureHex != "" {
			w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		}
		w.WriteHeader(resp.StatusCode)
		_ = streamBody(w, resp.Body)
		p.LoopBreaker.Record(rootID, resource, action, resp.StatusCode)
		return
	}

	if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout ||
		resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests ||
		resp.StatusCode >= 500 {
		p.StopLoss.RecordSample(rtt, true)
		_ = p.Engine.MarkUnknown(intentKey)
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusUnknown, maxCost, 0)
		p.Engine.SetReceiptTip(rcpt.Seq, rhash)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSeq, strconv.FormatUint(rcpt.Seq, 10))
		if rcpt.SignatureHex != "" {
			w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		}
		p.LoopBreaker.Record(rootID, resource, action, resp.StatusCode)
		writeJSON(w, resp.StatusCode, map[string]string{
			"error":      "upstream ambiguous failure; intent quarantined in Unknown",
			"intent_key": intentKey,
		})
		return
	}
	p.StopLoss.RecordSample(rtt, false)

	// Primitive 4: Actual-cost reconciliation releasing (maxCost - actualCost).
	actualCost := maxCost
	acStr := resp.Header.Get(HeaderActualCostDashed)
	if acStr == "" {
		acStr = resp.Header.Get(HeaderActualCost)
	}
	if acStr != "" {
		if parsed, err := strconv.ParseUint(acStr, 10, 64); err == nil && parsed <= maxCost {
			actualCost = parsed
		}
	}

	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if !isSSE {
		if err := p.Engine.Commit(intentKey, actualCost); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusCommitted, maxCost, actualCost)
		p.Engine.SetReceiptTip(rcpt.Seq, rhash)
		if p.Mesh != nil {
			p.Mesh.SetReceiptHead(rhash)
		}
		if p.Auditor != nil {
			p.Auditor.Emit(receipt.AuditEvent{
				Seq: rcpt.Seq, ReceiptHash: rhash, Signature: rcpt.SignatureHex,
				IntentKey: intentKey, Status: string(StatusCommitted), Epoch: reqEpoch, Cost: actualCost,
			})
		}
		copyHeaders(w.Header(), resp.Header)
		w.Header().Set("X-VEX-Intent-Key", intentKey)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSeq, strconv.FormatUint(rcpt.Seq, 10))
		if rcpt.SignatureHex != "" {
			w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		}
		w.WriteHeader(resp.StatusCode)
		_ = streamBody(w, resp.Body)
		p.LoopBreaker.Record(rootID, resource, action, resp.StatusCode)
		return
	}

	copyHeaders(w.Header(), resp.Header)
	w.Header().Set("X-VEX-Intent-Key", intentKey)
	w.WriteHeader(resp.StatusCode)

	// Zero-copy SSE pass-through; commit on clean EOF or quarantine Unknown on mid-stream TCP RST.
	streamErr := streamBody(w, resp.Body)
	if streamErr != nil {
		_ = p.Engine.MarkUnknown(intentKey)
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusUnknown, maxCost, 0)
		p.Engine.SetReceiptTip(rcpt.Seq, rhash)
		p.LoopBreaker.Record(rootID, resource, action, http.StatusBadGateway)
		return
	}

	if err := p.Engine.Commit(intentKey, actualCost); err != nil {
		return
	}
	rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusCommitted, maxCost, actualCost)
	p.Engine.SetReceiptTip(rcpt.Seq, rhash)
	p.LoopBreaker.Record(rootID, resource, action, resp.StatusCode)
}

func (p *Proxy) handleTier0Read(w http.ResponseWriter, r *http.Request, ctx context.Context, targetURL, targetHost, hostKey string) {
	rootID := r.Header.Get(HeaderRootID)
	if reason := p.Policy.Check(rootID, targetHost, r.Method, 0); reason != "" {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": reason})
		return
	}
	resource := r.Header.Get(HeaderResource)
	client := p.Bulkheads.ClientFor(hostKey)

	doFetch := func() CoalescedResponse {
		outReq, err := http.NewRequestWithContext(ctx, r.Method, targetURL, nil)
		if err != nil {
			return CoalescedResponse{Err: err}
		}
		copyHeaders(outReq.Header, r.Header)
		if ep := r.Header.Get(HeaderEpoch); ep != "" {
			outReq.Header.Set(HeaderFencingToken, ep)
		}
		resp, err := client.Do(outReq)
		if err != nil {
			return CoalescedResponse{Err: err}
		}
		defer resp.Body.Close()

	// Trusted peer response path: learn higher epoch piggybacked from upstream peer response.
	if p.Mesh != nil {
		if rawEp := resp.Header.Get(HeaderEpoch); rawEp != "" {
			if peerEp, perr := strconv.ParseUint(rawEp, 10, 64); perr == nil {
				newEp := p.Mesh.ObserveEpoch(peerEp)
				w.Header().Set(HeaderEpoch, strconv.FormatUint(newEp, 10))
			}
		}
	}
		rb, _ := io.ReadAll(resp.Body)
		hdr := make(http.Header)
		copyHeaders(hdr, resp.Header)
		return CoalescedResponse{StatusCode: resp.StatusCode, Header: hdr, Body: rb}
	}

	releaseLimit, ok := p.Limiter.Acquire(targetHost)
	if !ok {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "adaptive concurrency limit reached"})
		return
	}
	start := time.Now()

	if strings.EqualFold(r.Header.Get(HeaderCoalesce), "true") {
		sfKey := r.Method + "\x00" + r.URL.Path + "\x00" + r.URL.RawQuery
		res, _ := p.Coalescer.Do(sfKey, doFetch)
		releaseLimit(time.Since(start))
		if res.Err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": res.Err.Error()})
			return
		}
		if resource != "" {
			if sh := res.Header.Get(HeaderStateHash); sh != "" {
				p.StateHashes.Set(resource, sh)
			} else if etag := res.Header.Get("ETag"); etag != "" {
				p.StateHashes.Set(resource, etag)
			}
		}
		copyHeaders(w.Header(), res.Header)
		w.WriteHeader(res.StatusCode)
		_, _ = w.Write(res.Body)
		return
	}

	outReq, err := http.NewRequestWithContext(ctx, r.Method, targetURL, nil)
	if err != nil {
		releaseLimit(0)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	copyHeaders(outReq.Header, r.Header)
	resp, err := client.Do(outReq)
	releaseLimit(time.Since(start))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	defer resp.Body.Close()

	// Trusted peer response path: learn higher epoch piggybacked from upstream peer response.
	if p.Mesh != nil {
		if rawEp := resp.Header.Get(HeaderEpoch); rawEp != "" {
			if peerEp, perr := strconv.ParseUint(rawEp, 10, 64); perr == nil {
				newEp := p.Mesh.ObserveEpoch(peerEp)
				w.Header().Set(HeaderEpoch, strconv.FormatUint(newEp, 10))
			}
		}
	}

	if resource != "" {
		if sh := resp.Header.Get(HeaderStateHash); sh != "" {
			p.StateHashes.Set(resource, sh)
		} else if etag := resp.Header.Get("ETag"); etag != "" {
			p.StateHashes.Set(resource, etag)
		}
	}
	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_ = streamBody(w, resp.Body)
}

func (p *Proxy) serveMetrics(w http.ResponseWriter, r *http.Request) {
	wm := p.Engine.wal.Metrics()
	avgBatch := 0.0
	if wm.BatchCount > 0 {
		avgBatch = float64(wm.TotalBatchItems) / float64(wm.BatchCount)
	}
	payload := map[string]any{
		"epoch":               p.Engine.CurrentEpoch(),
		"budget_cap":          p.Engine.budgetCap,
		"accounted_spend":     p.Engine.accountedSpend.Load(),
		"in_flight":           p.Engine.inFlightCount.Load(),
		"unknown_count":       p.Engine.unknownCount.Load(),
		"unknown_escrow":      p.Engine.unknownEscrow.Load(),
		"wal_sync_count":      wm.SyncCount,
		"wal_batch_count":     wm.BatchCount,
		"wal_avg_batch_size":  avgBatch,
		"wal_last_flush_ns":   wm.LastFlushNs,
		"wal_write_bytes":     wm.WriteBytes,
		"wal_compactions":     wm.Compactions,
		"merkle_batches":      p.Attestor.MerkleBatchCount(),
		"bulkhead_hosts":      p.Bulkheads.HostCount(),
		"dropped_logs":        p.Logger.Dropped(),
		"deadman_isolated":    p.DeadMan.IsIsolated(),
	}
	if r.URL.Query().Get("format") == "prom" {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w,
			"vex_accounted_spend %d\nvex_budget_cap %d\nvex_unknown_count %d\nvex_unknown_escrow %d\nvex_wal_sync_count %d\nvex_wal_batch_count %d\nvex_merkle_batches %d\nvex_dropped_logs %d\n",
			p.Engine.accountedSpend.Load(), p.Engine.budgetCap, p.Engine.unknownCount.Load(), p.Engine.unknownEscrow.Load(),
			wm.SyncCount, wm.BatchCount, p.Attestor.MerkleBatchCount(), p.Logger.Dropped(),
		)
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func streamBody(w http.ResponseWriter, src io.Reader) error {
	flusher, canFlush := w.(http.Flusher)
	bufPtr := digestBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer digestBufPool.Put(bufPtr)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return werr
			}
			if canFlush {
				flusher.Flush()
			}
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

func buildUpstreamURL(base string, reqURL *url.URL) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	u.Path = strings.TrimRight(u.Path, "/") + reqURL.Path
	u.RawQuery = reqURL.RawQuery
	return u.String(), nil
}

func copyHeaders(dst, src http.Header) {
	for k, vals := range src {
		lk := strings.ToLower(k)
		if lk == "connection" || lk == "keep-alive" || lk == "proxy-authenticate" ||
			lk == "proxy-authorization" || lk == "te" || lk == "trailers" ||
			lk == "transfer-encoding" || lk == "upgrade" {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
