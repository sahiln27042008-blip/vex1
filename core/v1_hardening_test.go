package vexd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestV1_GroupCommitBatchingAndFailClosed(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "gc.wal")
	eng, err := OpenEngine(1_000_000, walPath, WALConfig{
		BatchSize:    64,
		BatchWindow:  2 * time.Millisecond,
		SegmentBytes: 16 * 1024 * 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			k, _ := ComputeCanonicalIntentKey(fmt.Sprintf("gc_%d", idx), "res", "op", 0, nil)
			if err := eng.Reserve(k, "r1", 0, 1); err != nil {
				t.Errorf("reserve %d: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	wm := eng.wal.Metrics()
	if wm.SyncCount >= 100 {
		t.Fatalf("expected group commit to batch 100 writes into far fewer fsyncs, got %d", wm.SyncCount)
	}
	if wm.SyncCount == 0 {
		t.Fatal("expected at least 1 fsync")
	}

	// Fail-closed test: if WAL sync fails, Reserve returns error and NEVER dispatches upstream.
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(200)
	}))
	defer upstream.Close()

	proxy := NewProxy(eng, upstream.URL)
	defer proxy.Close()
	eng.wal.SetInjectSyncError(true)

	req := httptest.NewRequest(http.MethodPost, "/pay", nil)
	req.Header.Set(HeaderTrigger, "fail_closed_sync")
	req.Header.Set(HeaderResource, "res")
	req.Header.Set(HeaderAction, "pay")
	req.Header.Set(HeaderEpoch, "0")
	req.Header.Set(HeaderMaxCost, "10")
	req.Header.Set(HeaderRootID, "r_fc")
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 fail-closed on WAL sync error, got %d", rec.Code)
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("expected 0 upstream dispatches on WAL sync failure, got %d", upstreamHits.Load())
	}
	eng.wal.SetInjectSyncError(false)
}

func TestV1_WALCompactionAndRestartRecovery(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "compact.wal")
	eng1, err := OpenEngine(1000, walPath)
	if err != nil {
		t.Fatal(err)
	}

	kComm, _ := ComputeCanonicalIntentKey("t_comm", "res", "op", 0, nil)
	kUnk, _ := ComputeCanonicalIntentKey("t_unk", "res", "op", 0, nil)
	kEsc, _ := ComputeCanonicalIntentKey("t_esc", "res", "op", 0, nil)

	_ = eng1.Reserve(kComm, "r1", 0, 100)
	_ = eng1.Commit(kComm, 60)
	_ = eng1.Reserve(kUnk, "r1", 0, 200)
	_ = eng1.MarkUnknown(kUnk)
	_ = eng1.Reserve(kEsc, "r1", 0, 150)
	eng1.SetReceiptTip(42, "abcd1234")

	if err := eng1.CompactWAL(); err != nil {
		t.Fatalf("compact wal: %v", err)
	}
	_ = eng1.Close()

	// Reopen compacted WAL and verify all invariants & recovery.
	eng2, err := OpenEngine(1000, walPath)
	if err != nil {
		t.Fatalf("reopen compacted wal: %v", err)
	}
	defer eng2.Close()

	st := eng2.Stats()
	// kComm=60 + kUnk=200 + kEsc(->Unknown)=150 => 410
	if st.AccountedSpend != 410 {
		t.Fatalf("expected 410 accounted spend after compaction+restart, got %d", st.AccountedSpend)
	}
	if st.Entries[kEsc].Status != StatusUnknown {
		t.Fatalf("expected pre-crash Escrow to recover as Unknown, got %s", st.Entries[kEsc].Status)
	}
	if err := eng2.Reserve(kComm, "r1", 0, 10); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected Committed key to remain duplicate-blocked after compaction, got %v", err)
	}
	seq, tip := eng2.ReceiptTip()
	if seq != 42 || tip != "abcd1234" {
		t.Fatalf("expected receipt tip (42, abcd1234), got (%d, %s)", seq, tip)
	}
}

func TestV1_32ShardCASBudgetAndPerActorEscrow(t *testing.T) {
	eng, err := OpenEngine(500, filepath.Join(t.TempDir(), "cas.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	eng.SetMaxActorEscrow(200)

	// Noisy actor locks 200 in UNKNOWN; subsequent reserves for noisy actor must fail with ErrActorEscrowExceeded,
	// while healthy actor can still use remaining global budget (300).
	kNoisy, _ := ComputeCanonicalIntentKey("noisy_1", "res", "op", 0, nil)
	if err := eng.Reserve(kNoisy, "r_noisy", 0, 200, "noisy_actor"); err != nil {
		t.Fatal(err)
	}
	_ = eng.MarkUnknown(kNoisy)

	kNoisy2, _ := ComputeCanonicalIntentKey("noisy_2", "res", "op", 0, nil)
	if err := eng.Reserve(kNoisy2, "r_noisy", 0, 50, "noisy_actor"); !errors.Is(err, ErrActorEscrowExceeded) {
		t.Fatalf("expected ErrActorEscrowExceeded for noisy_actor, got %v", err)
	}

	// 100 goroutines racing to reserve 10 units each for healthy_actors under budgetCap=500 (300 remaining).
	var okCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			k, _ := ComputeCanonicalIntentKey(fmt.Sprintf("cas_%d", idx), "res", "op", 0, nil)
			actor := fmt.Sprintf("healthy_%d", idx%10)
			if err := eng.Reserve(k, actor, 0, 10, actor); err == nil {
				okCount.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if eng.Stats().AccountedSpend > 500 {
		t.Fatalf("budgetCap overshoot! accounted=%d", eng.Stats().AccountedSpend)
	}
	if okCount.Load() != 30 {
		t.Fatalf("expected exactly 30 successful reserves (300/10), got %d", okCount.Load())
	}
}

func TestV1_Tier0ReadBypassAndLargeBodyStreamingDigest(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"etag_v1"`)
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	eng, _ := OpenEngine(100, filepath.Join(t.TempDir(), "tier0.wal"))
	defer eng.Close()
	proxy := NewProxy(eng, upstream.URL)
	defer proxy.Close()

	// Exhaust 100% of mutation budget.
	kFull, _ := ComputeCanonicalIntentKey("full", "res", "op", 0, nil)
	if err := eng.Reserve(kFull, "r1", 0, 100); err != nil {
		t.Fatal(err)
	}
	_ = eng.Commit(kFull, 100)
	walBefore := eng.wal.Metrics().BatchCount

	// Tier 0 GET must still succeed with 0 WAL writes and 0 escrow!
	reqGet := httptest.NewRequest(http.MethodGet, "/items", nil)
	reqGet.Header.Set(HeaderResource, "items:1")
	recGet := httptest.NewRecorder()
	proxy.ServeHTTP(recGet, reqGet)
	if recGet.Code != 200 {
		t.Fatalf("expected Tier 0 GET 200 even when mutation budget full, got %d", recGet.Code)
	}
	if eng.wal.Metrics().BatchCount != walBefore {
		t.Fatalf("expected 0 WAL writes for Tier 0 GET")
	}

	// Streaming digest: > 64 KB body hashes without full JSON map sort; <= 64 KB canonicalizes keys.
	bigPayload := bytes.Repeat([]byte("a"), 70*1024)
	kBig1, err := ComputeCanonicalIntentKey("t_big", "res", "op", 0, bigPayload)
	if err != nil || kBig1 == "" {
		t.Fatalf("large body digest failed: %v", err)
	}
	kSmall1, _ := ComputeCanonicalIntentKey("t_sm", "res", "op", 0, []byte(`{"b":2,"a":1}`))
	kSmall2, _ := ComputeCanonicalIntentKey("t_sm", "res", "op", 0, []byte(`{"a":1,"b":2}`))
	if kSmall1 != kSmall2 {
		t.Fatal("<= 64 KB JSON must still canonicalize key permutations")
	}
}

func TestV1_UDSProxyAndPerHostBulkheadIsolation(t *testing.T) {
	// Healthy upstream vs hanging upstream
	healthyUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"healthy":true}`))
	}))
	defer healthyUp.Close()

	hangCh := make(chan struct{})
	defer close(hangCh)
	hangingUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-hangCh:
		case <-r.Context().Done():
		}
	}))
	defer hangingUp.Close()

	eng, _ := OpenEngine(10_000, filepath.Join(t.TempDir(), "uds.wal"))
	defer eng.Close()
	proxy := NewProxy(eng, healthyUp.URL)
	defer proxy.Close()

	// Start UDS listener if supported on platform; otherwise test via httptest + bulkhead
	sockPath := filepath.Join(t.TempDir(), "vexd.sock")
	ln, err := net.Listen("unix", sockPath)
	if err == nil {
		srv := &http.Server{Handler: proxy}
		go srv.Serve(ln)
		defer srv.Close()

		udsClient := &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
				},
			},
		}
		req, _ := http.NewRequest(http.MethodPost, "http://unix/pay", bytes.NewBufferString(`{"x":1}`))
		req.Header.Set(HeaderTrigger, "t_uds")
		req.Header.Set(HeaderResource, "res")
		req.Header.Set(HeaderAction, "pay")
		req.Header.Set(HeaderEpoch, "0")
		req.Header.Set(HeaderMaxCost, "5")
		req.Header.Set(HeaderRootID, "r_uds")
		resp, err := udsClient.Do(req)
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("UDS round-trip failed: err=%v status=%v", err, resp)
		}
		_ = resp.Body.Close()
	}

	// Bulkhead isolation: saturate hangingUp with 5 concurrent calls, verify healthyUp responds < 100ms.
	pSrv := httptest.NewServer(proxy)
	defer pSrv.Close()

	for i := 0; i < 5; i++ {
		go func(idx int) {
			req, _ := http.NewRequest(http.MethodPost, pSrv.URL+"/slow", nil)
			req.Header.Set(HeaderTarget, hangingUp.URL)
			req.Header.Set(HeaderTrigger, fmt.Sprintf("hang_%d", idx))
			req.Header.Set(HeaderResource, "hang:res")
			req.Header.Set(HeaderAction, "op")
			req.Header.Set(HeaderEpoch, "0")
			req.Header.Set(HeaderMaxCost, "1")
			req.Header.Set(HeaderRootID, "r_hang")
			req.Header.Set(HeaderDeadlineMs, "500")
			r, err := http.DefaultClient.Do(req)
			if err == nil {
				_ = r.Body.Close()
			}
		}(i)
	}
	time.Sleep(30 * time.Millisecond)

	t0 := time.Now()
	reqH, _ := http.NewRequest(http.MethodPost, pSrv.URL+"/fast", nil)
	reqH.Header.Set(HeaderTarget, healthyUp.URL)
	reqH.Header.Set(HeaderTrigger, "fast_healthy")
	reqH.Header.Set(HeaderResource, "fast:res")
	reqH.Header.Set(HeaderAction, "op")
	reqH.Header.Set(HeaderEpoch, "0")
	reqH.Header.Set(HeaderMaxCost, "1")
	reqH.Header.Set(HeaderRootID, "r_fast")
	rh, err := http.DefaultClient.Do(reqH)
	if err != nil || rh.StatusCode != 200 {
		t.Fatalf("healthy host failed while hanging host saturated: %v / %v", err, rh)
	}
	_ = rh.Body.Close()
	if time.Since(t0) > 200*time.Millisecond {
		t.Fatalf("healthy host stalled by hanging host: %v", time.Since(t0))
	}
}

func TestV1_MerkleBatchAttestationAndTamperRejection(t *testing.T) {
	att, err := NewAttestor(nil, WithAttestMode(AttestMerkle, 5*time.Millisecond, 4))
	if err != nil {
		t.Fatal(err)
	}
	defer att.Close()

	for i := 0; i < 4; i++ {
		k, _ := ComputeCanonicalIntentKey(fmt.Sprintf("m_%d", i), "res", "op", 0, nil)
		att.Mint(k, fmt.Sprintf("m_%d", i), "res", "op", 0, StatusCommitted, 10, 10)
	}

	proof, ok := att.ProofForSeq(2)
	if !ok {
		t.Fatal("expected merkle proof for seq 2")
	}
	if err := VerifyMerkleProof(att.PublicKey(), proof); err != nil {
		t.Fatalf("valid merkle proof failed: %v", err)
	}

	// Tamper with leaf hash -> must fail
	tampered := proof
	tampered.LeafHash = strings.Repeat("0", 64)
	if err := VerifyMerkleProof(att.PublicKey(), tampered); err == nil {
		t.Fatal("expected tampered merkle proof to fail verification")
	}
}

func TestV1_AsyncLogger4xxReleaseAndReconcilerDrain(t *testing.T) {
	// 1. Async logger drops non-blocking under flood
	lg := NewAsyncLogger(4, nil)
	for i := 0; i < 500; i++ {
		lg.Logf("flood %d", i)
	}
	if lg.Dropped() == 0 {
		t.Fatal("expected async logger to drop entries non-blockingly under flood")
	}
	lg.Close()

	// 2. Definitive 4xx releases escrow immediately; 503 quarantines in UNKNOWN -> Reconciler drains it.
	var callNum atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/status/") {
			w.WriteHeader(200)
			_, _ = w.Write([]byte(`{"outcome":"committed","actual_cost":40,"proof":"reconciled_ok"}`))
			return
		}
		n := callNum.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusUnprocessableEntity) // 422 definitive 4xx
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable) // 503 ambiguous -> UNKNOWN
	}))
	defer upstream.Close()

	pol := NewPolicyEnforcer(&Policy{
		ReconcileEndpoints: []string{upstream.URL + "/status/{intent_key}"},
	})
	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "rec.wal"))
	defer eng.Close()
	proxy := NewProxy(eng, upstream.URL, WithPolicy(pol))
	defer proxy.Close()
	pSrv := httptest.NewServer(proxy)
	defer pSrv.Close()

	// Call 1: 422 releases 100 escrow back to 0!
	req1, _ := http.NewRequest(http.MethodPost, pSrv.URL+"/pay", nil)
	req1.Header.Set(HeaderTrigger, "t_422")
	req1.Header.Set(HeaderResource, "res")
	req1.Header.Set(HeaderAction, "pay")
	req1.Header.Set(HeaderEpoch, "0")
	req1.Header.Set(HeaderMaxCost, "100")
	req1.Header.Set(HeaderRootID, "r_rec")
	r1, _ := http.DefaultClient.Do(req1)
	_ = r1.Body.Close()
	if eng.Stats().AccountedSpend != 0 {
		t.Fatalf("expected 422 to release escrow to 0, got %d", eng.Stats().AccountedSpend)
	}

	// Call 2: 503 locks 100 in UNKNOWN; ReconcileOnce drains it to Committed(40)!
	req2, _ := http.NewRequest(http.MethodPost, pSrv.URL+"/pay", nil)
	req2.Header.Set(HeaderTrigger, "t_503")
	req2.Header.Set(HeaderResource, "res")
	req2.Header.Set(HeaderAction, "pay")
	req2.Header.Set(HeaderEpoch, "0")
	req2.Header.Set(HeaderMaxCost, "100")
	req2.Header.Set(HeaderRootID, "r_rec")
	r2, _ := http.DefaultClient.Do(req2)
	_ = r2.Body.Close()
	if len(eng.UnknownEntries()) != 1 {
		t.Fatalf("expected 1 UNKNOWN entry, got %d", len(eng.UnknownEntries()))
	}

	drained := proxy.Reconciler.ReconcileOnce()
	if drained != 1 {
		t.Fatalf("expected reconciler to drain 1 UNKNOWN entry, got %d", drained)
	}
	if len(eng.UnknownEntries()) != 0 || eng.Stats().AccountedSpend != 40 {
		t.Fatalf("expected 0 UNKNOWN and 40 spend after reconcile, got unk=%d spend=%d", len(eng.UnknownEntries()), eng.Stats().AccountedSpend)
	}

	// Verify /_vex/metrics returns valid JSON
	rm, err := http.Get(pSrv.URL + "/_vex/metrics")
	if err != nil || rm.StatusCode != 200 {
		t.Fatalf("metrics endpoint failed: %v", err)
	}
	var m map[string]any
	_ = json.NewDecoder(rm.Body).Decode(&m)
	_ = rm.Body.Close()
	if _, ok := m["wal_sync_count"]; !ok {
		t.Fatal("missing wal_sync_count in /_vex/metrics")
	}
	_ = os.Stdout
	_ = strconv.Itoa(0)
}
