package recovery

import (
	"bytes"
	"testing"
	"time"
)

func TestZeroHoldLeasesAndClaimCheck(t *testing.T) {
	leases := NewZeroHoldLeases()
	if !leases.Acquire("k1", "h1", 30*time.Millisecond) {
		t.Fatalf("expected h1 acquire to succeed")
	}
	if leases.Acquire("k1", "h2", 30*time.Millisecond) {
		t.Fatalf("expected h2 acquire to fail while h1 lease active")
	}
	time.Sleep(40 * time.Millisecond)
	if !leases.Acquire("k1", "h2", 30*time.Millisecond) {
		t.Fatalf("expected h2 acquire to reclaim expired Zero-Hold lease")
	}

	dir := t.TempDir()
	store, err := NewClaimCheckStore(dir, 128)
	if err != nil {
		t.Fatalf("NewClaimCheckStore: %v", err)
	}
	small := []byte("small")
	ptr, inline, offloaded, err := store.MaybeOffload(small)
	if err != nil || offloaded || ptr != "" || !bytes.Equal(inline, small) {
		t.Fatalf("expected small payload inline, got ptr=%q offloaded=%v err=%v", ptr, offloaded, err)
	}

	big := bytes.Repeat([]byte("X"), 512)
	ptr, inline, offloaded, err = store.MaybeOffload(big)
	if err != nil || !offloaded || ptr == "" || inline != nil {
		t.Fatalf("expected big payload offloaded, got ptr=%q offloaded=%v err=%v", ptr, offloaded, err)
	}
	loaded, err := store.Load(ptr)
	if err != nil || !bytes.Equal(loaded, big) {
		t.Fatalf("ClaimCheck Load mismatch: err=%v len=%d", err, len(loaded))
	}
}
