package homeostasis

import (
	"net/http"
	"testing"
)

func TestHomeostasisFourLoops(t *testing.T) {
	eng := NewEngine(Config{
		MaxCostPerCall:         100,
		ZoneSpendVelocityCap:   150,
		MaxMutationDepth:       2,
		KartaQuarantineScore:   4.0,
		KartaReleaseScore:      1.0,
		SharedMemoryPathPrefix: []string{"/v1/memory"},
	})

	// Loop 1: Spend velocity cap
	if code, _ := eng.CheckSpendVelocity("z1", 120); code != http.StatusForbidden {
		t.Fatalf("expected 403 for exceeding max_cost_per_call, got %d", code)
	}
	if code, _ := eng.CheckSpendVelocity("z1", 80); code != 0 {
		t.Fatalf("expected 0 for 80 spend, got %d", code)
	}
	if code, _ := eng.CheckSpendVelocity("z1", 80); code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for exceeding zone velocity cap, got %d", code)
	}

	// Loop 2: Mutation escalation
	if code, _ := eng.CheckMutationEscalation("root1", "POST"); code != 0 {
		t.Fatalf("expected 0 on mutation 1, got %d", code)
	}
	if code, _ := eng.CheckMutationEscalation("root1", "POST"); code != 0 {
		t.Fatalf("expected 0 on mutation 2, got %d", code)
	}
	if code, _ := eng.CheckMutationEscalation("root1", "POST"); code != http.StatusForbidden {
		t.Fatalf("expected 403 on mutation 3, got %d", code)
	}

	// Loop 3: 503 never quarantines healthy actor; 4xx faults quarantine rogue actor
	for i := 0; i < 10; i++ {
		eng.ObserveOutcome("healthy-actor", http.StatusServiceUnavailable)
	}
	if code, _ := eng.AllowActorAndRetry("healthy-actor", false); code != 0 {
		t.Fatalf("healthy actor must NEVER be quarantined by upstream 503, got %d", code)
	}

	eng.ObserveOutcome("rogue-actor", http.StatusBadRequest)
	eng.ObserveOutcome("rogue-actor", http.StatusForbidden)
	if code, _ := eng.AllowActorAndRetry("rogue-actor", false); code != http.StatusForbidden {
		t.Fatalf("rogue actor should be quarantined after repeated 4xx, got %d", code)
	}

	// Loop 4: Shared memory hygiene requires If-Match / X-VEX-Expected-State-Hash
	hdr := make(http.Header)
	if code, _ := eng.CheckSharedMemoryHygiene("/v1/memory/upsert", "POST", hdr); code != http.StatusPreconditionRequired {
		t.Fatalf("expected 428 for shared memory write without precondition, got %d", code)
	}
	hdr.Set("If-Match", `"etag-1"`)
	if code, _ := eng.CheckSharedMemoryHygiene("/v1/memory/upsert", "POST", hdr); code != 0 {
		t.Fatalf("expected 0 with If-Match, got %d", code)
	}
}
