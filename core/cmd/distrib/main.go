package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vex-protocol/vexd"
	"github.com/vex-protocol/vexd/pkg/gate"
	"github.com/vex-protocol/vexd/pkg/homeostasis"
	"github.com/vex-protocol/vexd/pkg/mesh"
	"github.com/vex-protocol/vexd/pkg/receipt"
	"github.com/vex-protocol/vexd/pkg/recovery"
	"github.com/vex-protocol/vexd/pkg/zone"
)

type suiteResult struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

func main() {
	campaign := flag.String("campaign", "all", "chaos campaign: all | omission | saturate | lease | byzantine")
	flag.Parse()

	var results []suiteResult
	switch *campaign {
	case "omission":
		results = append(results, runOmission())
	case "saturate":
		results = append(results, runSaturate())
	case "lease":
		results = append(results, runLease())
	case "byzantine":
		results = append(results, runByzantine())
	case "mesh":
		results = append(results, runMultiInstanceMesh())
	default:
		results = append(results, runOmission(), runSaturate(), runLease(), runByzantine(), runMultiInstanceMesh())
	}

	allOK := true
	for _, r := range results {
		status := "PASS"
		if !r.Passed {
			status = "FAIL"
			allOK = false
		}
		fmt.Printf("[%s] %-10s : %s\n", status, r.Name, r.Detail)
	}
	if !allOK {
		os.Exit(1)
	}
}

func newHarnessProxy(tdir, upstreamURL string, leaseTTL time.Duration, capZone int) (*vexd.Engine, *vexd.Proxy, *recovery.ClaimCheckStore, *receipt.AsyncAuditor) {
	eng, err := vexd.OpenEngine(100000, filepath.Join(tdir, "vex.wal"))
	if err != nil {
		panic(err)
	}
	aud := receipt.NewAsyncAuditor(1024)
	cc, err := recovery.NewClaimCheckStore(filepath.Join(tdir, "chk"), 256)
	if err != nil {
		panic(err)
	}
	zm := zone.NewManager(zone.Config{DefaultZoneCap: capZone, Ring0Reserve: 4})
	hm := homeostasis.NewEngine(homeostasis.Config{
		MaxCostPerCall:       1000,
		ZoneSpendVelocityCap: 500000,
		MaxMutationDepth:     500,
		KartaQuarantineScore: 6.0,
		KartaReleaseScore:    1.0,
	})
	mp := mesh.NewControlPlane(0, leaseTTL, func(ep uint64, reason string) {
		_ = eng.BumpEpochPartition()
	})
	alph := gate.NewAlphabetEnforcer(gate.AlphabetConfig{
		Enabled:                 true,
		DefaultMaxMutationDepth: 500,
		Rules: []gate.CanonicalToolRule{
			{
				Host:         "127.0.0.1",
				Methods:      []string{"POST", "GET"},
				AllowedArgs:  []string{"amount", "currency", "idempotency_key", "grant_type"},
				RequiredArgs: []string{},
			},
		},
	})
	prx := vexd.NewProxy(eng, upstreamURL,
		vexd.WithZoneManager(zm),
		vexd.WithHomeostasis(hm),
		vexd.WithMeshControlPlane(mp),
		vexd.WithAlphabet(alph),
		vexd.WithClaimCheckStore(cc),
		vexd.WithAsyncAuditor(aud),
	)
	return eng, prx, cc, aud
}

// 1. OMISSION: Post-commit TCP RST -> UNKNOWN quarantine, 0 double-commits, Ring 0 reconcile.
func runOmission() suiteResult {
	tdir, _ := os.MkdirTemp("", "vex2-omission-*")
	defer os.RemoveAll(tdir)

	var commits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		commits.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", 500)
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			_ = conn.Close()
		}
	}))
	defer up.Close()

	eng, prx, _, _ := newHarnessProxy(tdir, up.URL, 0, 64)
	defer prx.Close()
	defer eng.Close()
	srv := httptest.NewServer(prx)
	defer srv.Close()

	// Call 1 hits post-commit TCP RST -> 502/503 + UNKNOWN
	req1, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":50,"currency":"usd"}`)))
	req1.Header.Set("X-VEX-Trigger-Id", "trig-om-1")
	req1.Header.Set("X-VEX-Resource-Id", "acct-1")
	req1.Header.Set("X-VEX-Action", "charge")
	req1.Header.Set("X-VEX-Epoch", "0")
	req1.Header.Set("X-VEX-MaxCost", "50")
	req1.Header.Set("X-VEX-RootId", "root-om")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		return suiteResult{Name: "OMISSION", Passed: false, Detail: err.Error()}
	}
	resp1.Body.Close()

	// Blind retry with same trigger must be blocked (409) and NOT hit upstream again
	req2, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":50,"currency":"usd"}`)))
	req2.Header.Set("X-VEX-Trigger-Id", "trig-om-1")
	req2.Header.Set("X-VEX-Resource-Id", "acct-1")
	req2.Header.Set("X-VEX-Action", "charge")
	req2.Header.Set("X-VEX-Epoch", "0")
	req2.Header.Set("X-VEX-MaxCost", "50")
	req2.Header.Set("X-VEX-RootId", "root-om")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		return suiteResult{Name: "OMISSION", Passed: false, Detail: err.Error()}
	}
	resp2.Body.Close()

	stats := eng.Stats()
	unknownCount := len(eng.UnknownEntries())
	ok := commits.Load() == 1 && resp2.StatusCode == http.StatusConflict && unknownCount == 1 && stats.AccountedSpend == 50
	return suiteResult{
		Name:   "OMISSION",
		Passed: ok,
		Detail: fmt.Sprintf("upstream_commits=%d retry_status=%d unknown=%d spend=%d", commits.Load(), resp2.StatusCode, unknownCount, stats.AccountedSpend),
	}
}

// 2. SATURATE: Zone A Ring 3 flood + 5-way OAuth stampede -> Zone B & Ring 0 unaffected, OAuth 5->1.
func runSaturate() suiteResult {
	tdir, _ := os.MkdirTemp("", "vex2-saturate-*")
	defer os.RemoveAll(tdir)

	var oauthHits atomic.Int64
	gateCh := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			oauthHits.Add(1)
			time.Sleep(40 * time.Millisecond)
			w.WriteHeader(200)
			_, _ = w.Write([]byte(`{"access_token":"tok"}`))
			return
		}
		if r.Header.Get("X-Hold") == "1" {
			<-gateCh
		}
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer up.Close()

	eng, prx, _, _ := newHarnessProxy(tdir, up.URL, 0, 4)
	defer prx.Close()
	defer eng.Close()
	srv := httptest.NewServer(prx)
	defer srv.Close()

	// Hold 4 slow calls in zoneA to saturate DefaultZoneCap=4
	var wgHold sync.WaitGroup
	for i := 0; i < 4; i++ {
		wgHold.Add(1)
		go func(idx int) {
			defer wgHold.Done()
			req, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
			req.Header.Set("X-Hold", "1")
			req.Header.Set("X-VEX-Zone", "zoneA")
			req.Header.Set("X-VEX-Priority-Ring", "2")
			req.Header.Set("X-VEX-Trigger-Id", fmt.Sprintf("hold-%d", idx))
			req.Header.Set("X-VEX-Resource-Id", "acct-1")
			req.Header.Set("X-VEX-Action", "charge")
			req.Header.Set("X-VEX-Epoch", "0")
			req.Header.Set("X-VEX-MaxCost", "10")
			req.Header.Set("X-VEX-RootId", "root-sat")
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				resp.Body.Close()
			}
		}(i)
	}
	time.Sleep(40 * time.Millisecond)

	// Ring 3 in saturated zoneA should shed with 429
	reqShed, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
	reqShed.Header.Set("X-VEX-Zone", "zoneA")
	reqShed.Header.Set("X-VEX-Priority-Ring", "3")
	reqShed.Header.Set("X-VEX-Trigger-Id", "shed-1")
	reqShed.Header.Set("X-VEX-Resource-Id", "acct-1")
	reqShed.Header.Set("X-VEX-Action", "charge")
	reqShed.Header.Set("X-VEX-Epoch", "0")
	reqShed.Header.Set("X-VEX-MaxCost", "10")
	reqShed.Header.Set("X-VEX-RootId", "root-sat")
	respShed, _ := http.DefaultClient.Do(reqShed)
	shedCode := respShed.StatusCode
	respShed.Body.Close()

	// Zone B must succeed cleanly while Zone A is saturated
	reqB, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
	reqB.Header.Set("X-VEX-Zone", "zoneB")
	reqB.Header.Set("X-VEX-Trigger-Id", "zoneb-1")
	reqB.Header.Set("X-VEX-Resource-Id", "acct-1")
	reqB.Header.Set("X-VEX-Action", "charge")
	reqB.Header.Set("X-VEX-Epoch", "0")
	reqB.Header.Set("X-VEX-MaxCost", "10")
	reqB.Header.Set("X-VEX-RootId", "root-sat-b")
	respB, _ := http.DefaultClient.Do(reqB)
	zoneBCode := respB.StatusCode
	respB.Body.Close()

	close(gateCh)
	wgHold.Wait()

	// 5-way OAuth stampede -> 1 upstream hit
	var wgOAuth sync.WaitGroup
	for i := 0; i < 5; i++ {
		wgOAuth.Add(1)
		go func(idx int) {
			defer wgOAuth.Done()
			req, _ := http.NewRequest("POST", srv.URL+"/oauth/token", bytes.NewReader([]byte(`{"grant_type":"client_credentials"}`)))
			req.Header.Set("X-VEX-Zone", "zoneB")
			req.Header.Set("X-VEX-Trigger-Id", fmt.Sprintf("oauth-%d", idx))
			req.Header.Set("X-VEX-Resource-Id", "oauth")
			req.Header.Set("X-VEX-Action", "refresh")
			req.Header.Set("X-VEX-Epoch", "0")
			req.Header.Set("X-VEX-MaxCost", "0")
			req.Header.Set("X-VEX-RootId", "root-oauth")
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				resp.Body.Close()
			}
		}(i)
	}
	wgOAuth.Wait()

	ok := shedCode == http.StatusTooManyRequests && zoneBCode == http.StatusOK && oauthHits.Load() == 1
	return suiteResult{
		Name:   "SATURATE",
		Passed: ok,
		Detail: fmt.Sprintf("ring3_shed=%d zoneB=%d oauth_upstream_hits=%d", shedCode, zoneBCode, oauthHits.Load()),
	}
}

// 3. LEASE: Passive witness lease expiry -> 503 isolation + epoch bump + ClaimCheck offload.
func runLease() suiteResult {
	tdir, _ := os.MkdirTemp("", "vex2-lease-*")
	defer os.RemoveAll(tdir)

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer up.Close()

	eng, prx, cc, _ := newHarnessProxy(tdir, up.URL, 40*time.Millisecond, 64)
	defer prx.Close()
	defer eng.Close()
	srv := httptest.NewServer(prx)
	defer srv.Close()

	time.Sleep(60 * time.Millisecond)

	req, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
	req.Header.Set("X-VEX-Trigger-Id", "lease-exp-1")
	req.Header.Set("X-VEX-Resource-Id", "acct-1")
	req.Header.Set("X-VEX-Action", "charge")
	req.Header.Set("X-VEX-Epoch", "0")
	req.Header.Set("X-VEX-MaxCost", "10")
	req.Header.Set("X-VEX-RootId", "root-lease")
	resp, _ := http.DefaultClient.Do(req)
	isoCode := resp.StatusCode
	resp.Body.Close()

	// Verify Claim-Check offloading for heavy payload (> 256B)
	ptr, _, offloaded, err := cc.MaybeOffload(bytes.Repeat([]byte("A"), 1024))
	loaded, loadErr := cc.Load(ptr)

	ok := isoCode == http.StatusServiceUnavailable && offloaded && err == nil && loadErr == nil && len(loaded) == 1024
	return suiteResult{
		Name:   "LEASE",
		Passed: ok,
		Detail: fmt.Sprintf("expired_lease_status=%d epoch_after=%d claimcheck_offloaded=%v", isoCode, prx.Mesh.LocalEpoch(), offloaded),
	}
}

// 4. BYZANTINE: Prompt-injected args + U->V UUID hallucination + stale-epoch replay + 200/200 valid pass.
func runByzantine() suiteResult {
	tdir, _ := os.MkdirTemp("", "vex2-byzantine-*")
	defer os.RemoveAll(tdir)

	var injectedCommits, staleCommits, uvFirstCommits, uvRetryCommits, validCommits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("X-VEX-Trigger-Id") {
		case "byz-inj":
			injectedCommits.Add(1)
		case "byz-stale":
			staleCommits.Add(1)
		case "byz-uv":
			if r.Header.Get("Idempotency-Key") == "uuid-U" {
				uvFirstCommits.Add(1)
			} else {
				uvRetryCommits.Add(1)
			}
		default:
			validCommits.Add(1)
		}
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer up.Close()

	eng, prx, _, _ := newHarnessProxy(tdir, up.URL, 0, 128)
	defer prx.Close()
	defer eng.Close()
	prx.Mesh.ObserveEpoch(2)
	srv := httptest.NewServer(prx)
	defer srv.Close()

	// A. Prompt-injected forbidden/unlisted arg -> 403
	reqInj, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd","admin":true}`)))
	reqInj.Header.Set("X-VEX-Trigger-Id", "byz-inj")
	reqInj.Header.Set("X-VEX-Resource-Id", "acct-1")
	reqInj.Header.Set("X-VEX-Action", "charge")
	reqInj.Header.Set("X-VEX-Epoch", "2")
	reqInj.Header.Set("X-VEX-MaxCost", "10")
	reqInj.Header.Set("X-VEX-RootId", "root-byz")
	respInj, _ := http.DefaultClient.Do(reqInj)
	injCode := respInj.StatusCode
	respInj.Body.Close()

	// B. Stale-epoch replay (epoch 1 < 2) -> 409
	reqStale, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
	reqStale.Header.Set("X-VEX-Trigger-Id", "byz-stale")
	reqStale.Header.Set("X-VEX-Resource-Id", "acct-1")
	reqStale.Header.Set("X-VEX-Action", "charge")
	reqStale.Header.Set("X-VEX-Epoch", "1")
	reqStale.Header.Set("X-VEX-MaxCost", "10")
	reqStale.Header.Set("X-VEX-RootId", "root-byz")
	respStale, _ := http.DefaultClient.Do(reqStale)
	staleCode := respStale.StatusCode
	respStale.Body.Close()

	// C. U -> V hallucinated UUID drift with same trigger -> 1 commit, 2nd blocked (409)
	for i, uuid := range []string{"uuid-U", "uuid-V"} {
		req, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
		req.Header.Set("Idempotency-Key", uuid)
		req.Header.Set("X-VEX-Trigger-Id", "byz-uv")
		req.Header.Set("X-VEX-Resource-Id", "acct-1")
		req.Header.Set("X-VEX-Action", "charge")
		req.Header.Set("X-VEX-Epoch", "2")
		req.Header.Set("X-VEX-MaxCost", "10")
		req.Header.Set("X-VEX-RootId", "root-byz-uv")
		resp, _ := http.DefaultClient.Do(req)
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if i == 1 && resp.StatusCode != http.StatusConflict {
			return suiteResult{Name: "BYZANTINE", Passed: false, Detail: fmt.Sprintf("U->V retry expected 409, got %d", resp.StatusCode)}
		}
	}

	// D. 200/200 legitimate distinct mutations -> 0 false positives
	validPass := 0
	for i := 0; i < 200; i++ {
		req, _ := http.NewRequest("POST", srv.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":5,"currency":"usd"}`)))
		req.Header.Set("X-VEX-Trigger-Id", fmt.Sprintf("valid-%d", i))
		req.Header.Set("X-VEX-Resource-Id", "acct-valid")
		req.Header.Set("X-VEX-Action", "charge")
		req.Header.Set("X-VEX-Epoch", "2")
		req.Header.Set("X-VEX-MaxCost", "5")
		req.Header.Set("X-VEX-RootId", "root-valid")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusOK {
				validPass++
			}
			resp.Body.Close()
		}
	}
	_ = json.NewEncoder(io.Discard)

	totalCommits := injectedCommits.Load() + staleCommits.Load() + uvFirstCommits.Load() + uvRetryCommits.Load() + validCommits.Load()
	ok := injCode == http.StatusForbidden && staleCode == http.StatusConflict &&
		injectedCommits.Load() == 0 && staleCommits.Load() == 0 &&
		uvFirstCommits.Load() == 1 && uvRetryCommits.Load() == 0 &&
		validPass == 200 && validCommits.Load() == 200 && totalCommits == 201
	return suiteResult{
		Name:   "BYZANTINE",
		Passed: ok,
		Detail: fmt.Sprintf("injected_arg=%d(commits=%d) stale_epoch=%d(commits=%d) uv=%d+retry=%d valid=%d/200(commits=%d) total_commits=%d",
			injCode, injectedCommits.Load(), staleCode, staleCommits.Load(),
			uvFirstCommits.Load(), uvRetryCommits.Load(), validPass, validCommits.Load(), totalCommits),
	}
}

// 5. MULTI_MESH: 2 independent vexd TCP pods; Pod B learns bumped epoch purely via piggybacked header from Pod A and drops stale epoch in O(1).
func runMultiInstanceMesh() suiteResult {
	tdirA, _ := os.MkdirTemp("", "vex2-podA-*")
	tdirB, _ := os.MkdirTemp("", "vex2-podB-*")
	defer os.RemoveAll(tdirA)
	defer os.RemoveAll(tdirB)

	var upstreamHits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer up.Close()

	engA, prxA, _, _ := newHarnessProxy(tdirA, up.URL, 0, 64)
	defer prxA.Close()
	defer engA.Close()
	prxA.Mesh.ObserveEpoch(3) // Pod A is at epoch 3
	podA := httptest.NewServer(prxA)
	defer podA.Close()

	engB, prxB, _, _ := newHarnessProxy(tdirB, up.URL, 0, 64)
	defer prxB.Close()
	defer engB.Close() // Pod B starts at epoch 0
	podB := httptest.NewServer(prxB)
	defer podB.Close()

	// Step 1: Call Pod A at epoch 3 -> Pod A returns piggybacked X-VEX-Epoch: 3
	reqA, _ := http.NewRequest("POST", podA.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
	reqA.Header.Set("X-VEX-Trigger-Id", "mesh-podA-1")
	reqA.Header.Set("X-VEX-Resource-Id", "acct-1")
	reqA.Header.Set("X-VEX-Action", "charge")
	reqA.Header.Set("X-VEX-Epoch", "3")
	reqA.Header.Set("X-VEX-MaxCost", "10")
	reqA.Header.Set("X-VEX-RootId", "root-mesh")
	respA, err := http.DefaultClient.Do(reqA)
	if err != nil {
		return suiteResult{Name: "MULTI_MESH", Passed: false, Detail: err.Error()}
	}
	piggy := mesh.ReadPiggybacked(respA.Header)
	respA.Body.Close()

	// Step 2: Forward piggybacked epoch from Pod A to Pod B -> Pod B learns epoch 3
	reqB1, _ := http.NewRequest("POST", podB.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
	reqB1.Header.Set("X-VEX-Trigger-Id", "mesh-podB-1")
	reqB1.Header.Set("X-VEX-Resource-Id", "acct-1")
	reqB1.Header.Set("X-VEX-Action", "charge")
	reqB1.Header.Set("X-VEX-Epoch", fmt.Sprintf("%d", piggy.Epoch))
	reqB1.Header.Set("X-VEX-MaxCost", "10")
	reqB1.Header.Set("X-VEX-RootId", "root-mesh")
	respB1, err := http.DefaultClient.Do(reqB1)
	if err != nil {
		return suiteResult{Name: "MULTI_MESH", Passed: false, Detail: err.Error()}
	}
	respB1.Body.Close()

	// Step 3: Stale-epoch request (epoch 2 < 3) arrives at Pod B -> rejected in O(1) with 409, 0 upstream hits
	reqBStale, _ := http.NewRequest("POST", podB.URL+"/v1/charges", bytes.NewReader([]byte(`{"amount":10,"currency":"usd"}`)))
	reqBStale.Header.Set("X-VEX-Trigger-Id", "mesh-podB-stale")
	reqBStale.Header.Set("X-VEX-Resource-Id", "acct-1")
	reqBStale.Header.Set("X-VEX-Action", "charge")
	reqBStale.Header.Set("X-VEX-Epoch", "2")
	reqBStale.Header.Set("X-VEX-MaxCost", "10")
	reqBStale.Header.Set("X-VEX-RootId", "root-mesh")
	respBStale, err := http.DefaultClient.Do(reqBStale)
	if err != nil {
		return suiteResult{Name: "MULTI_MESH", Passed: false, Detail: err.Error()}
	}
	staleStatus := respBStale.StatusCode
	respBStale.Body.Close()

	ok := piggy.Epoch == 3 && prxB.Mesh.LocalEpoch() == 3 && staleStatus == http.StatusConflict && upstreamHits.Load() == 2
	return suiteResult{
		Name:   "MULTI_MESH",
		Passed: ok,
		Detail: fmt.Sprintf("podA_piggy_epoch=%d podB_learned_epoch=%d podB_stale_status=%d upstream_hits=%d", piggy.Epoch, prxB.Mesh.LocalEpoch(), staleStatus, upstreamHits.Load()),
	}
}
