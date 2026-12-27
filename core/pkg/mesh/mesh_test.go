package mesh

import (
	"net/http"
	"testing"
	"time"
)

func TestPiggybackedEpochFilterAndPassiveLease(t *testing.T) {
	isolatedCalled := false
	cp := NewControlPlane(5, 40*time.Millisecond, func(newEpoch uint64, reason string) {
		isolatedCalled = true
	})

	// Stale epoch rejected in O(1)
	if _, ok := cp.CheckEpoch(4, true); ok {
		t.Fatalf("expected stale epoch 4 < 5 to be rejected")
	}
	// Current or higher epoch accepted & advances localEpoch monotonically
	if cur, ok := cp.CheckEpoch(7, true); !ok || cur != 7 {
		t.Fatalf("expected epoch 7 accepted and observed, got cur=%d ok=%v", cur, ok)
	}

	// Passive lease check before expiry
	if iso, rem := cp.CheckLeasePassive(); iso || rem <= 0 {
		t.Fatalf("expected active lease before expiry, got iso=%v rem=%d", iso, rem)
	}

	// Wait past passive lease TTL (zero polling goroutines involved)
	time.Sleep(55 * time.Millisecond)
	if iso, rem := cp.CheckLeasePassive(); !iso || rem != 0 {
		t.Fatalf("expected passive lease expiry isolation, got iso=%v rem=%d", iso, rem)
	}
	if !isolatedCalled {
		t.Fatalf("expected onIsolate edge-triggered callback to fire")
	}
	if cp.LocalEpoch() != 8 {
		t.Fatalf("expected epoch bump 7 -> 8 on isolation, got %d", cp.LocalEpoch())
	}

	// Header codec round-trip
	hdr := make(http.Header)
	WritePiggybacked(hdr, ProofHeaders{
		Epoch:       cp.LocalEpoch(),
		HasEpoch:    true,
		ReceiptHead: "abc123",
		ZoneLoad:    "zone=z1;load=40",
		LeaseTTLMs:  250,
	})
	got := ReadPiggybacked(hdr)
	if !got.HasEpoch || got.Epoch != 8 || got.ReceiptHead != "abc123" || got.LeaseTTLMs != 250 {
		t.Fatalf("unexpected piggybacked codec round-trip: %+v", got)
	}
}
