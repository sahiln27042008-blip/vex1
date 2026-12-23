package vexd

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestStep2_ApoptosisHardAndBypass(t *testing.T) {
	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	defer eng.Close()

	ae := NewApoptosisEngine(eng, 60*time.Millisecond)
	defer ae.Close()

	ae.Heartbeat("root_dead")
	time.Sleep(150 * time.Millisecond)

	cytes := ae.Cytokines()
	if len(cytes) == 0 || cytes[0].RootID != "root_dead" {
		t.Fatalf("expected cytokine for expired root_dead, got %+v", cytes)
	}
	k, _ := ComputeCanonicalIntentKey("t1", "res", "act", 0, nil)
	if err := eng.Reserve(k, "root_dead", 0, 10); err != ErrAborted {
		t.Fatalf("expected ErrAborted after TTL apoptosis, got %v", err)
	}

	// Bypass mode sheds immediately when StopLoss is degraded.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer upstream.Close()
	eng2, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex2.wal"))
	defer eng2.Close()
	proxy := NewProxy(eng2, upstream.URL)
	defer proxy.Apoptosis.Close()

	proxy.StopLoss = NewStopLossController(0, 0.20)
	for i := 0; i < 6; i++ {
		proxy.StopLoss.RecordSample(50*time.Millisecond, true)
	}

	req, _ := http.NewRequest(http.MethodPost, "/fast", nil)
	req.Header.Set(HeaderTrigger, "t_bypass")
	req.Header.Set(HeaderResource, "res")
	req.Header.Set(HeaderAction, "act")
	req.Header.Set(HeaderEpoch, "0")
	req.Header.Set(HeaderMaxCost, "1")
	req.Header.Set(HeaderRootID, "root_hft")
	req.Header.Set(HeaderApoptosisMode, "bypass")
	rec := httptest.NewRecorder()
	proxy.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("X-VEX-Bypass") != "true" {
		t.Fatalf("expected 503 X-VEX-Bypass=true, got %d (%q)", rec.Code, rec.Header().Get("X-VEX-Bypass"))
	}
}

func TestStep2_KartaHysteresisQuarantine(t *testing.T) {
	kq := NewKartaQuarantine(3.0, 1.0, 4.0)

	// Single transient blip (weight 1.0) must NOT evict healthy actor.
	if q := kq.RecordFault("healthy_actor", 1.0); q || !kq.Allow("healthy_actor") {
		t.Fatal("transient blip should not quarantine healthy actor")
	}

	// Rogue actor triggering 2x mutated retries (1.6 * 2 = 3.2 >= 3.0) gets quarantined.
	kq.RecordFault("rogue_actor", 1.6)
	kq.RecordFault("rogue_actor", 1.6)
	if kq.Allow("rogue_actor") {
		t.Fatal("expected rogue_actor to be quarantined")
	}

	// Hysteresis: after decaying below releaseThreshold (1.0), actor is released.
	time.Sleep(600 * time.Millisecond)
	if !kq.Allow("rogue_actor") {
		t.Fatal("expected rogue_actor to clear quarantine after decay below releaseThreshold")
	}
}

func TestStep2_StopLossR0Cap(t *testing.T) {
	sl := NewStopLossController(0, 0.20)
	// Admit 10 fresh requests.
	for i := 0; i < 10; i++ {
		if !sl.Allow(false) {
			t.Fatalf("fresh request %d should be admitted", i)
		}
	}
	// At most 2 retries allowed (2 / 10 = 0.20 <= maxRetryRatio); 3rd retry must be shed!
	if !sl.Allow(true) || !sl.Allow(true) {
		t.Fatal("first 2 retries within R0 < 1 budget should be allowed")
	}
	if sl.Allow(true) {
		t.Fatal("3rd retry exceeded R0 < 1 retry budget and should be shed")
	}
}
