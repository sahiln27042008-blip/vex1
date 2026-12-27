package zone

import (
	"testing"
	"time"
)

func TestAntiSelfPromotionToRing0(t *testing.T) {
	// Untrusted caller claiming Ring 0 on a normal path must be clamped.
	if got := ClassifyRing("/v1/charges", "0", false); got != Ring2ReadLLM {
		t.Fatalf("expected Ring2ReadLLM for untrusted Ring 0 claim without escrow, got %d", got)
	}
	if got := ClassifyRing("/v1/charges", "0", true); got != Ring1Tool {
		t.Fatalf("expected Ring1Tool for Ring 0 claim with escrow, got %d", got)
	}
	// Internal reconciliation path gets Ring 0.
	if got := ClassifyRing("/vex/reconcile", "3", false); got != Ring0Protected {
		t.Fatalf("expected Ring0Protected for /vex/reconcile, got %d", got)
	}
}

func TestZonalIsolationAndRing0NonStarvation(t *testing.T) {
	mgr := NewManager(Config{DefaultZoneCap: 4, Ring0Reserve: 2})

	// Saturate zoneA with Ring 2 calls (4 calls = 100% of DefaultZoneCap)
	var releases []func(time.Duration, bool)
	for i := 0; i < 4; i++ {
		ok, _, _, rel := mgr.Admit("zoneA", Ring2ReadLLM)
		if !ok {
			t.Fatalf("expected Ring 2 call %d to admit before saturation", i)
		}
		releases = append(releases, rel)
	}

	// Ring 3 & Ring 2 in zoneA must shed now
	if ok, _, _, _ := mgr.Admit("zoneA", Ring3ShedFirst); ok {
		t.Fatalf("expected Ring 3 to shed under zoneA saturation")
	}
	if ok, _, _, _ := mgr.Admit("zoneA", Ring2ReadLLM); ok {
		t.Fatalf("expected Ring 2 to shed under zoneA saturation")
	}

	// Ring 0 in saturated zoneA MUST still admit
	ok0, _, _, rel0 := mgr.Admit("zoneA", Ring0Protected)
	if !ok0 {
		t.Fatalf("Ring 0 must never be starved by saturated zoneA")
	}
	rel0(time.Millisecond, true)

	// Zone B must be completely unaffected by Zone A saturation
	okB, _, _, relB := mgr.Admit("zoneB", Ring2ReadLLM)
	if !okB {
		t.Fatalf("Zone B must remain isolated from Zone A saturation")
	}
	relB(time.Millisecond, true)

	for _, rel := range releases {
		rel(time.Millisecond, true)
	}
}
