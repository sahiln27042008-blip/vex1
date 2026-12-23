package vexd

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestStep3_DeadManPartitionAndEd25519Restore(t *testing.T) {
	coordPub, coordPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	eng, err := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	proxy := NewProxy(eng, upstream.URL, WithDeadManTTL(60*time.Millisecond), WithCoordPubKey(coordPub))
	defer proxy.Apoptosis.Close()
	defer proxy.DeadMan.Close()

	srv := httptest.NewServer(proxy)
	defer srv.Close()

	// 1. Acquire valid Ed25519 lease for 60ms.
	leaseSig := hex.EncodeToString(ed25519.Sign(coordPriv, []byte("lease:0:60")))
	leaseBody, _ := json.Marshal(map[string]any{"epoch": 0, "ttl_ms": 60, "coordinator_sig": leaseSig})
	rLease, err := http.Post(srv.URL+"/vex/quorum/lease", "application/json", bytes.NewReader(leaseBody))
	if err != nil || rLease.StatusCode != 200 {
		t.Fatalf("expected 200 on valid lease, got %v / %d", err, rLease.StatusCode)
	}
	_ = rLease.Body.Close()

	// 2. Execute 1 valid mutating request before partition so root_live is tracked.
	req1, _ := http.NewRequest(http.MethodPost, srv.URL+"/charge", nil)
	req1.Header.Set(HeaderTrigger, "t_pre_part")
	req1.Header.Set(HeaderResource, "res")
	req1.Header.Set(HeaderAction, "charge")
	req1.Header.Set(HeaderEpoch, "0")
	req1.Header.Set(HeaderMaxCost, "10")
	req1.Header.Set(HeaderRootID, "root_live")
	resp1, _ := http.DefaultClient.Do(req1)
	_ = resp1.Body.Close()
	if resp1.StatusCode != 200 {
		t.Fatalf("expected 200 pre-partition, got %d", resp1.StatusCode)
	}

	// 3. Wait for dead-man lease to expire -> PARTITION_ISOLATED.
	time.Sleep(120 * time.Millisecond)

	// Mutating call must fail-closed with 503 + X-VEX-DeadMan-Isolated: true.
	reqIso, _ := http.NewRequest(http.MethodPost, srv.URL+"/charge", nil)
	reqIso.Header.Set(HeaderTrigger, "t_during_part")
	reqIso.Header.Set(HeaderResource, "res")
	reqIso.Header.Set(HeaderAction, "charge")
	reqIso.Header.Set(HeaderEpoch, "1")
	reqIso.Header.Set(HeaderMaxCost, "10")
	reqIso.Header.Set(HeaderRootID, "root_new")
	respIso, _ := http.DefaultClient.Do(reqIso)
	_ = respIso.Body.Close()
	if respIso.StatusCode != http.StatusServiceUnavailable || respIso.Header.Get("X-VEX-DeadMan-Isolated") != "true" {
		t.Fatalf("expected 503 X-VEX-DeadMan-Isolated=true, got %d (%q)", respIso.StatusCode, respIso.Header.Get("X-VEX-DeadMan-Isolated"))
	}

	// Read-only health check remains available while isolated.
	rh, _ := http.Get(srv.URL + "/_vex/health")
	_ = rh.Body.Close()
	if rh.StatusCode != 200 {
		t.Fatalf("expected health 200 while isolated, got %d", rh.StatusCode)
	}

	// 4. Stale-epoch restore (epoch=1 <= current epoch 1) -> 409 Conflict.
	staleSig := hex.EncodeToString(ed25519.Sign(coordPriv, []byte("restore:1")))
	staleBody, _ := json.Marshal(map[string]any{"new_epoch": 1, "coordinator_sig": staleSig})
	rStale, _ := http.Post(srv.URL+"/vex/quorum/restore", "application/json", bytes.NewReader(staleBody))
	_ = rStale.Body.Close()
	if rStale.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on stale-epoch restore, got %d", rStale.StatusCode)
	}

	// 5. Forged Ed25519 restore at epoch=3 -> 403 Forbidden.
	forgedBody, _ := json.Marshal(map[string]any{"new_epoch": 3, "coordinator_sig": "deadbeef"})
	rForged, _ := http.Post(srv.URL+"/vex/quorum/restore", "application/json", bytes.NewReader(forgedBody))
	_ = rForged.Body.Close()
	if rForged.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on forged restore, got %d", rForged.StatusCode)
	}

	// 6. Valid higher-epoch Ed25519 restore (epoch=3) -> 200 OK & node resumes mutating calls.
	restSig := hex.EncodeToString(ed25519.Sign(coordPriv, []byte(fmt.Sprintf("restore:%d", 3))))
	restBody, _ := json.Marshal(map[string]any{"new_epoch": 3, "coordinator_sig": restSig})
	rRest, _ := http.Post(srv.URL+"/vex/quorum/restore", "application/json", bytes.NewReader(restBody))
	_ = rRest.Body.Close()
	if rRest.StatusCode != 200 {
		t.Fatalf("expected 200 on valid restore, got %d", rRest.StatusCode)
	}

	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/charge", nil)
	req2.Header.Set(HeaderTrigger, "t_post_restore")
	req2.Header.Set(HeaderResource, "res")
	req2.Header.Set(HeaderAction, "charge")
	req2.Header.Set(HeaderEpoch, "3")
	req2.Header.Set(HeaderMaxCost, "10")
	req2.Header.Set(HeaderRootID, "root_new")
	resp2, _ := http.DefaultClient.Do(req2)
	_ = resp2.Body.Close()
	if resp2.StatusCode != 200 {
		t.Fatalf("expected 200 after restore, got %d", resp2.StatusCode)
	}
}

func TestStep3_SignedCausalReceiptChainAndTamperDetection(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	eng, _ := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	defer eng.Close()
	proxy := NewProxy(eng, upstream.URL)
	defer proxy.Apoptosis.Close()
	defer proxy.DeadMan.Close()

	srv := httptest.NewServer(proxy)
	defer srv.Close()

	for i := 0; i < 3; i++ {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/op", nil)
		req.Header.Set(HeaderTrigger, fmt.Sprintf("t_rcpt_%d", i))
		req.Header.Set(HeaderResource, "res")
		req.Header.Set(HeaderAction, "op")
		req.Header.Set(HeaderEpoch, "0")
		req.Header.Set(HeaderMaxCost, "5")
		req.Header.Set(HeaderRootID, "root_rcpt")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.Header.Get(HeaderReceiptHash) == "" || resp.Header.Get(HeaderReceiptSig) == "" {
			t.Fatal("missing X-VEX-Receipt-Hash or X-VEX-Receipt-Sig header")
		}
	}

	// Fetch receipts and pubkey via HTTP and verify chain.
	pkResp, _ := http.Get(srv.URL + "/vex/pubkey")
	var pkData struct {
		PublicKeyHex string `json:"public_key_hex"`
	}
	_ = json.NewDecoder(pkResp.Body).Decode(&pkData)
	_ = pkResp.Body.Close()
	pubBytes, _ := hex.DecodeString(pkData.PublicKeyHex)

	rcResp, _ := http.Get(srv.URL + "/vex/receipts")
	var receipts []Receipt
	_ = json.NewDecoder(rcResp.Body).Decode(&receipts)
	_ = rcResp.Body.Close()

	if len(receipts) != 3 {
		t.Fatalf("expected 3 receipts, got %d", len(receipts))
	}
	if err := VerifyReceiptChain(ed25519.PublicKey(pubBytes), receipts); err != nil {
		t.Fatalf("valid receipt chain failed verification: %v", err)
	}

	// Tamper with middle receipt's ActualCost -> verification MUST fail.
	tampered := make([]Receipt, len(receipts))
	copy(tampered, receipts)
	tampered[1].ActualCost = 999
	if err := VerifyReceiptChain(ed25519.PublicKey(pubBytes), tampered); err == nil {
		t.Fatal("expected tampered receipt chain to fail verification")
	}
}

func TestStep3_DaemonCrashRecoverPreCrashEscrowToUnknown(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "crash.wal")
	eng1, err := OpenEngine(500, walPath)
	if err != nil {
		t.Fatal(err)
	}
	k1, _ := ComputeCanonicalIntentKey("t_crash", "res", "pay", 0, nil)
	if err := eng1.Reserve(k1, "r1", 0, 200); err != nil {
		t.Fatal(err)
	}
	// Simulate crash before Commit or MarkUnknown!
	_ = eng1.Close()

	eng2, err := OpenEngine(500, walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	st := eng2.Stats()
	if st.Entries[k1].Status != StatusUnknown {
		t.Fatalf("expected pre-crash Escrow to recover as Unknown, got %s", st.Entries[k1].Status)
	}
	if st.AccountedSpend != 200 {
		t.Fatalf("expected 200 reserved spend preserved after crash, got %d", st.AccountedSpend)
	}
	if err := eng2.Reserve(k1, "r1", 0, 200); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected ErrDuplicate on recovered Unknown key, got %v", err)
	}
}
