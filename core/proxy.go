package vexd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderTrigger           = "X-VEX-Trigger"
	HeaderResource          = "X-VEX-Resource"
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
)

type Proxy struct {
	Engine          *Engine
	DefaultUpstream string
	Client          *http.Client
	Coalescer       *Coalescer
	StateHashes     *StateHashCache
	LoopBreaker     *LoopBreaker
	Limiter         *AdaptiveLimiter
	Policy          *PolicyEnforcer
	Apoptosis       *ApoptosisEngine
	Karta           *KartaQuarantine
	StopLoss        *StopLossController
	DeadMan         *DeadManEnvelope
	Attestor        *Attestor
}

func NewProxy(engine *Engine, defaultUpstream string, opts ...func(*Proxy)) *Proxy {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     false,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	ap := NewApoptosisEngine(engine, 10*time.Second)
	att, _ := NewAttestor(nil)
	p := &Proxy{
		Engine:          engine,
		DefaultUpstream: strings.TrimRight(defaultUpstream, "/"),
		Client:          &http.Client{Transport: transport},
		Coalescer:       NewCoalescer(),
		StateHashes:     NewStateHashCache(),
		LoopBreaker:     NewLoopBreaker(),
		Limiter:         NewAdaptiveLimiter(32, 8, 128),
		Policy:          NewPolicyEnforcer(nil),
		Apoptosis:       ap,
		Karta:           NewKartaQuarantine(3.0, 1.0, 0.5),
		StopLoss:        NewStopLossController(1500*time.Millisecond, 0.20),
		DeadMan:         NewDeadManEnvelope(engine, ap, nil, 60*time.Second),
		Attestor:        att,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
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

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/_vex/health" || r.URL.Path == "/vex/health":
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	case r.URL.Path == "/_vex/status" || r.URL.Path == "/vex/status":
		writeJSON(w, http.StatusOK, p.Engine.Stats())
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
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		writeJSON(w, http.StatusOK, map[string]any{"reconciled": true, "intent_key": req.IntentKey, "outcome": req.Outcome})
		return
	}

	trigger := r.Header.Get(HeaderTrigger)
	resource := r.Header.Get(HeaderResource)
	action := r.Header.Get(HeaderAction)
	epochStr := r.Header.Get(HeaderEpoch)
	maxCostStr := r.Header.Get(HeaderMaxCost)
	rootID := r.Header.Get(HeaderRootID)

	if trigger == "" || resource == "" || action == "" || epochStr == "" || maxCostStr == "" || rootID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing required X-VEX-* narrow-waist headers"})
		return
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

	reqEpoch, err := strconv.ParseUint(epochStr, 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid X-VEX-Epoch"})
		return
	}
	maxCost, err := strconv.ParseUint(maxCostStr, 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid X-VEX-MaxCost"})
		return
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

	// Step 3 (1): Dead-Man Partition Envelope fail-closed on mutating calls while isolated.
	isMutating := r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch || r.Method == http.MethodDelete
	if isMutating && p.DeadMan.IsIsolated() {
		w.Header().Set("X-VEX-DeadMan-Isolated", "true")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": ErrPartitionIsolated.Error()})
		return
	}

	// Primitive 7: Optimistic precondition guard on mutating requests.
	if isMutating {
		if exp := r.Header.Get(HeaderExpectedStateHash); exp != "" && !p.StateHashes.Check(resource, exp) {
			writeJSON(w, http.StatusPreconditionFailed, map[string]string{"error": "state hash mismatch (TOCTOU prevented)"})
			return
		}
	}

	// Primitive 8: Loop & oscillation circuit breaker.
	if !p.LoopBreaker.Allow(rootID, resource, action) {
		p.Karta.RecordFault(actorID, 2.0)
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "loop or oscillation circuit breaker tripped"})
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
	if parsedTarget != nil {
		targetHost = parsedTarget.Host
	}

	// Primitive 10: Hard blast-radius & policy enforcer.
	if reason := p.Policy.Check(rootID, targetHost, r.Method, maxCost); reason != "" {
		p.Karta.RecordFault(actorID, 1.5)
		writeJSON(w, http.StatusForbidden, map[string]string{"error": reason})
		return
	}

	// Read request body only when needed for canonical hashing or coalescing; otherwise stream.
	var bodyBytes []byte
	if r.Body != nil && r.ContentLength != 0 {
		bodyBytes, err = io.ReadAll(r.Body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
			return
		}
	}

	// Primitive 1: Canonical Intent Hasher (normalizes JSON + validates bounded action alphabet).
	intentKey, err := ComputeCanonicalIntentKey(trigger, resource, action, reqEpoch, bodyBytes)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	// Primitive 5: Singleflight / Request Coalescer (for X-VEX-Coalesce: true or OAuth/token refresh paths).
	shouldCoalesce := strings.EqualFold(r.Header.Get(HeaderCoalesce), "true") ||
		strings.Contains(r.URL.Path, "/oauth/token") || strings.HasSuffix(r.URL.Path, "/token")
	if shouldCoalesce {
		sfKey := r.Method + "\x00" + r.URL.Path + "\x00" + r.URL.RawQuery + "\x00" + string(CanonicalizeBody(bodyBytes))
		res, _ := p.Coalescer.Do(sfKey, func() CoalescedResponse {
			outReq, err := http.NewRequestWithContext(ctx, r.Method, targetURL, bytes.NewReader(bodyBytes))
			if err != nil {
				return CoalescedResponse{Err: err}
			}
			copyHeaders(outReq.Header, r.Header)
			outReq.Header.Set(HeaderFencingToken, strconv.FormatUint(reqEpoch, 10))
			resp, err := p.Client.Do(outReq)
			if err != nil {
				return CoalescedResponse{Err: err}
			}
			defer resp.Body.Close()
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

	// Reserve in the 5-state WAL engine.
	if err := p.Engine.Reserve(intentKey, rootID, reqEpoch, maxCost); err != nil {
		releaseLimit(0)
		switch {
		case errors.Is(err, ErrAborted):
			writeJSON(w, http.StatusGone, map[string]string{"error": err.Error(), "intent_key": intentKey})
		case errors.Is(err, ErrStaleEpoch), errors.Is(err, ErrDuplicate):
			p.Karta.RecordFault(actorID, 1.5)
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error(), "intent_key": intentKey})
		case errors.Is(err, ErrBudgetExceeded):
			p.Apoptosis.EmitCytokine(rootID, "budget_ceiling_exceeded")
			writeJSON(w, http.StatusPaymentRequired, map[string]string{"error": err.Error(), "intent_key": intentKey})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return
	}

	if isMutating {
		p.DeadMan.TrackRoot(rootID)
	}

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
	// Primitive 6: Monotonic Fencing-Token Stamper.
	outReq.Header.Set(HeaderFencingToken, strconv.FormatUint(reqEpoch, 10))

	start := time.Now()
	resp, err := p.Client.Do(outReq)
	rtt := time.Since(start)
	releaseLimit(rtt)

	if err != nil {
		p.StopLoss.RecordSample(rtt, true)
		_ = p.Engine.MarkUnknown(intentKey)
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusUnknown, maxCost, 0)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		p.LoopBreaker.Record(rootID, resource, action, http.StatusBadGateway)
		writeJSON(w, http.StatusBadGateway, map[string]string{
			"error":      "upstream transport failure; intent quarantined in Unknown",
			"intent_key": intentKey,
			"detail":     err.Error(),
		})
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout {
		p.StopLoss.RecordSample(rtt, true)
		_ = p.Engine.MarkUnknown(intentKey)
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusUnknown, maxCost, 0)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
		p.LoopBreaker.Record(rootID, resource, action, resp.StatusCode)
		writeJSON(w, resp.StatusCode, map[string]string{
			"error":      "upstream 503/504; intent quarantined in Unknown",
			"intent_key": intentKey,
		})
		return
	}
	p.StopLoss.RecordSample(rtt, resp.StatusCode >= 500)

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

	// Primitive 7: Cache ETag / X-VEX-State-Hash on GET responses.
	if r.Method == http.MethodGet {
		if sh := resp.Header.Get(HeaderStateHash); sh != "" {
			p.StateHashes.Set(resource, sh)
		} else if etag := resp.Header.Get("ETag"); etag != "" {
			p.StateHashes.Set(resource, etag)
		}
	}

	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if !isSSE {
		if err := p.Engine.Commit(intentKey, actualCost); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		rcpt, rhash := p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusCommitted, maxCost, actualCost)
		copyHeaders(w.Header(), resp.Header)
		w.Header().Set("X-VEX-Intent-Key", intentKey)
		w.Header().Set(HeaderReceiptHash, rhash)
		w.Header().Set(HeaderReceiptSig, rcpt.SignatureHex)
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
		p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusUnknown, maxCost, 0)
		p.LoopBreaker.Record(rootID, resource, action, http.StatusBadGateway)
		return
	}

	if err := p.Engine.Commit(intentKey, actualCost); err != nil {
		return
	}
	p.Attestor.Mint(intentKey, trigger, resource, action, reqEpoch, StatusCommitted, maxCost, actualCost)
	p.LoopBreaker.Record(rootID, resource, action, resp.StatusCode)
}

func streamBody(w http.ResponseWriter, src io.Reader) error {
	flusher, canFlush := w.(http.Flusher)
	buf := make([]byte, 32*1024)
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
