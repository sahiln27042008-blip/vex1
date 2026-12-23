package vexd

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrimitive1_CanonicalIntentHasher(t *testing.T) {
	if err := ValidateAction("bad action;drop"); err == nil {
		t.Fatal("expected invalid action to be rejected")
	}
	if err := ValidateAction("stripe.charge_v2:create"); err != nil {
		t.Fatalf("expected valid action, got %v", err)
	}
	k1, err := ComputeCanonicalIntentKey("t1", "res", "charge", 0, []byte(`{ "b": 2, "a": 1 }`))
	if err != nil {
		t.Fatal(err)
	}
	k2, err := ComputeCanonicalIntentKey("t1", "res", "charge", 0, []byte(`{"a":1,"b":2}`))
	if err != nil {
		t.Fatal(err)
	}
	if k1 != k2 {
		t.Fatalf("canonical JSON keys/whitespace should produce identical hash: %s vs %s", k1, k2)
	}
}

func TestPrimitive2_UnknownReconcile(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "vex.wal")
	eng, err := OpenEngine(500, walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	k1, _ := ComputeCanonicalIntentKey("t1", "res", "charge", 0, nil)
	if err := eng.Reserve(k1, "r1", 0, 200); err != nil {
		t.Fatal(err)
	}
	if err := eng.MarkUnknown(k1); err != nil {
		t.Fatal(err)
	}
	if eng.Stats().AccountedSpend != 200 {
		t.Fatalf("expected 200 locked in Unknown, got %d", eng.Stats().AccountedSpend)
	}
	// Blind reconcile without proof must fail.
	if err := eng.Reconcile(k1, "committed", 120, ""); err == nil {
		t.Fatal("expected reconcile without proof to fail")
	}
	// Valid out-of-band reconciliation settles actual cost (120) and releases 80.
	if err := eng.Reconcile(k1, "committed", 120, "stripe_evt_123:succeeded"); err != nil {
		t.Fatalf("reconcile commit: %v", err)
	}
	if eng.Stats().AccountedSpend != 120 {
		t.Fatalf("expected 120 after reconcile, got %d", eng.Stats().AccountedSpend)
	}

	// Also test ReconcileAbort releasing full escrow.
	k2, _ := ComputeCanonicalIntentKey("t2", "res", "charge", 0, nil)
	_ = eng.Reserve(k2, "r1", 0, 150)
	_ = eng.MarkUnknown(k2)
	if err := eng.Reconcile(k2, "aborted", 0, "stripe_evt_456:not_found"); err != nil {
		t.Fatalf("reconcile abort: %v", err)
	}
	if eng.Stats().AccountedSpend != 120 {
		t.Fatalf("expected 120 after reconcile abort, got %d", eng.Stats().AccountedSpend)
	}
}

func TestPrimitive3_RootAbortCancelsInFlightAndDeadline(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-time.After(3 * time.Second):
		}
	}))
	defer upstream.Close()

	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	defer eng.Close()
	proxy := httptest.NewServer(NewProxy(eng, upstream.URL))
	defer proxy.Close()

	// Expired deadline dropped before upstream dispatch.
	reqExp, _ := http.NewRequest(http.MethodPost, proxy.URL+"/pay", nil)
	reqExp.Header.Set(HeaderTrigger, "t_exp")
	reqExp.Header.Set(HeaderResource, "res")
	reqExp.Header.Set(HeaderAction, "pay")
	reqExp.Header.Set(HeaderEpoch, "0")
	reqExp.Header.Set(HeaderMaxCost, "10")
	reqExp.Header.Set(HeaderRootID, "r_dl")
	reqExp.Header.Set(HeaderDeadlineMs, "0")
	rExp, err := http.DefaultClient.Do(reqExp)
	if err != nil {
		t.Fatal(err)
	}
	_ = rExp.Body.Close()
	if rExp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 for expired deadline, got %d", rExp.StatusCode)
	}

	// Active request canceled immediately by POST /vex/abort/{rootId}.
	go func() {
		req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/slow", nil)
		req.Header.Set(HeaderTrigger, "t_slow")
		req.Header.Set(HeaderResource, "res")
		req.Header.Set(HeaderAction, "slow")
		req.Header.Set(HeaderEpoch, "0")
		req.Header.Set(HeaderMaxCost, "10")
		req.Header.Set(HeaderRootID, "r_abort_live")
		r, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = r.Body.Close()
		}
	}()

	<-started
	abResp, err := http.Post(proxy.URL+"/vex/abort/r_abort_live", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = abResp.Body.Close()

	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight upstream request was not canceled on RootAbort")
	}
}

func TestPrimitive4_ActualCostRefundAndPrimitive6_FencingToken(t *testing.T) {
	var seenFencing string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenFencing = r.Header.Get(HeaderFencingToken)
		w.Header().Set(HeaderActualCostDashed, "35")
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	defer eng.Close()
	proxy := httptest.NewServer(NewProxy(eng, upstream.URL))
	defer proxy.Close()

	req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/op", nil)
	req.Header.Set(HeaderTrigger, "t_cost")
	req.Header.Set(HeaderResource, "res")
	req.Header.Set(HeaderAction, "op")
	req.Header.Set(HeaderEpoch, "2")
	req.Header.Set(HeaderMaxCost, "100")
	req.Header.Set(HeaderRootID, "r_cost")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if seenFencing != "2" {
		t.Fatalf("expected X-VEX-Fencing-Token=2, got %q", seenFencing)
	}
	if eng.Stats().AccountedSpend != 35 {
		t.Fatalf("expected 35 spend after actual-cost reconciliation, got %d", eng.Stats().AccountedSpend)
	}

	// Stale epoch 1 must be rejected with 409.
	reqStale, _ := http.NewRequest(http.MethodPost, proxy.URL+"/op", nil)
	reqStale.Header.Set(HeaderTrigger, "t_stale")
	reqStale.Header.Set(HeaderResource, "res")
	reqStale.Header.Set(HeaderAction, "op")
	reqStale.Header.Set(HeaderEpoch, "1")
	reqStale.Header.Set(HeaderMaxCost, "10")
	reqStale.Header.Set(HeaderRootID, "r_cost")
	rStale, _ := http.DefaultClient.Do(reqStale)
	_ = rStale.Body.Close()
	if rStale.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 for stale epoch, got %d", rStale.StatusCode)
	}
}

func TestPrimitive5_SingleflightOAuthStampede(t *testing.T) {
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"access_token":"tok_123"}`))
	}))
	defer upstream.Close()

	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	defer eng.Close()
	proxy := httptest.NewServer(NewProxy(eng, upstream.URL))
	defer proxy.Close()

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/oauth/token", bytes.NewBufferString(`{"grant":"refresh"}`))
			req.Header.Set(HeaderTrigger, "t_oauth")
			req.Header.Set(HeaderResource, "oauth:token")
			req.Header.Set(HeaderAction, "refresh")
			req.Header.Set(HeaderEpoch, "0")
			req.Header.Set(HeaderMaxCost, "1")
			req.Header.Set(HeaderRootID, "r_oauth")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("waiter %d: %v", idx, err)
				return
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("waiter %d: expected 200, got %d", idx, resp.StatusCode)
			}
		}(i)
	}
	wg.Wait()

	if hits := upstreamHits.Load(); hits != 1 {
		t.Fatalf("expected 5-way stampede to coalesce into 1 upstream hit, got %d", hits)
	}
}

func TestPrimitive7_PreconditionAndPrimitive8_LoopBreaker(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer upstream.Close()

	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	defer eng.Close()
	proxy := httptest.NewServer(NewProxy(eng, upstream.URL))
	defer proxy.Close()

	// GET caches ETag="v1".
	reqGet, _ := http.NewRequest(http.MethodGet, proxy.URL+"/doc", nil)
	reqGet.Header.Set(HeaderTrigger, "t_get")
	reqGet.Header.Set(HeaderResource, "doc:1")
	reqGet.Header.Set(HeaderAction, "read")
	reqGet.Header.Set(HeaderEpoch, "0")
	reqGet.Header.Set(HeaderMaxCost, "0")
	reqGet.Header.Set(HeaderRootID, "r_guard")
	rg, _ := http.DefaultClient.Do(reqGet)
	_ = rg.Body.Close()

	// Mutate with stale state-hash -> 412 Precondition Failed.
	reqPre, _ := http.NewRequest(http.MethodPost, proxy.URL+"/doc", nil)
	reqPre.Header.Set(HeaderTrigger, "t_mut")
	reqPre.Header.Set(HeaderResource, "doc:1")
	reqPre.Header.Set(HeaderAction, "write")
	reqPre.Header.Set(HeaderEpoch, "0")
	reqPre.Header.Set(HeaderMaxCost, "10")
	reqPre.Header.Set(HeaderRootID, "r_guard")
	reqPre.Header.Set(HeaderExpectedStateHash, `"v0"`)
	rp, _ := http.DefaultClient.Do(reqPre)
	_ = rp.Body.Close()
	if rp.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("expected 412 on stale state hash, got %d", rp.StatusCode)
	}

	// 3 consecutive 400 failures on same (resource, action) trip LoopBreaker on 4th call (429).
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/fail", nil)
		req.Header.Set(HeaderTrigger, "t_fail_"+string(rune('a'+i)))
		req.Header.Set(HeaderResource, "doc:2")
		req.Header.Set(HeaderAction, "write")
		req.Header.Set(HeaderEpoch, "0")
		req.Header.Set(HeaderMaxCost, "1")
		req.Header.Set(HeaderRootID, "r_loop")
		r, _ := http.DefaultClient.Do(req)
		_ = r.Body.Close()
	}
	reqTrip, _ := http.NewRequest(http.MethodPost, proxy.URL+"/fail", nil)
	reqTrip.Header.Set(HeaderTrigger, "t_fail_4")
	reqTrip.Header.Set(HeaderResource, "doc:2")
	reqTrip.Header.Set(HeaderAction, "write")
	reqTrip.Header.Set(HeaderEpoch, "0")
	reqTrip.Header.Set(HeaderMaxCost, "1")
	reqTrip.Header.Set(HeaderRootID, "r_loop")
	rTrip, _ := http.DefaultClient.Do(reqTrip)
	_ = rTrip.Body.Close()
	if rTrip.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 when loop breaker trips, got %d", rTrip.StatusCode)
	}
}

func TestPrimitive9_AdaptiveLimiterAndPrimitive10_Policy(t *testing.T) {
	al := NewAdaptiveLimiter(8, 1, 32)
	// Simulate 10 fast calls (minRTT ~ 2ms), then slow calls (20ms > 2*minRTT) -> limit halves.
	for i := 0; i < 4; i++ {
		rel, ok := al.Acquire("api.stripe.com")
		if !ok {
			t.Fatal("expected acquire ok")
		}
		rel(2 * time.Millisecond)
	}
	before := al.Limit("api.stripe.com")
	for i := 0; i < 12; i++ {
		rel, ok := al.Acquire("api.stripe.com")
		if ok {
			rel(20 * time.Millisecond)
		}
	}
	after := al.Limit("api.stripe.com")
	if after >= before {
		t.Fatalf("expected AIMD/Vegas limit to cut on latency spike: before=%d after=%d", before, after)
	}

	// Policy enforcer.
	pol := NewPolicyEnforcer(&Policy{
		MaxCostPerCall:      50,
		MaxMutationsPerRoot: 1,
		AllowedMethods:      []string{"POST"},
	})
	polJSON, _ := json.Marshal(pol.policy)
	_ = polJSON

	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	defer eng.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer upstream.Close()
	proxy := httptest.NewServer(NewProxy(eng, upstream.URL, WithPolicy(pol)))
	defer proxy.Close()

	// Exceeds MaxCostPerCall (50) -> 403 Forbidden.
	req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/charge", nil)
	req.Header.Set(HeaderTrigger, "t_pol")
	req.Header.Set(HeaderResource, "res")
	req.Header.Set(HeaderAction, "charge")
	req.Header.Set(HeaderEpoch, "0")
	req.Header.Set(HeaderMaxCost, "100")
	req.Header.Set(HeaderRootID, "r_pol")
	r, _ := http.DefaultClient.Do(req)
	_ = r.Body.Close()
	if r.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 from policy enforcer, got %d", r.StatusCode)
	}
}
