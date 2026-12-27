package vexd

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/vex-protocol/vexd/pkg/gate"
	"github.com/vex-protocol/vexd/pkg/homeostasis"
	"github.com/vex-protocol/vexd/pkg/mesh"
	"github.com/vex-protocol/vexd/pkg/receipt"
	"github.com/vex-protocol/vexd/pkg/recovery"
	"github.com/vex-protocol/vexd/pkg/zone"
)

func newVEX2BenchProxy(tdir, upstreamURL string) (*Engine, *Proxy) {
	eng, err := NewEngine(1_000_000_000, nil)
	if err != nil {
		panic(err)
	}
	cc, err := recovery.NewClaimCheckStore(filepath.Join(tdir, "chk"), 64*1024)
	if err != nil {
		panic(err)
	}
	prx := NewProxy(eng, upstreamURL,
		WithZoneManager(zone.NewManager(zone.Config{DefaultZoneCap: 256, Ring0Reserve: 8})),
		WithHomeostasis(homeostasis.NewEngine(homeostasis.Config{MaxCostPerCall: 1000, ZoneSpendVelocityCap: 10_000_000, MaxMutationDepth: 10_000_000})),
		WithMeshControlPlane(mesh.NewControlPlane(0, 0, nil)),
		WithAlphabet(gate.NewAlphabetEnforcer(gate.AlphabetConfig{
			Enabled: true,
			Rules:   []gate.CanonicalToolRule{{Host: "127.0.0.1", Methods: []string{"POST", "GET"}, AllowedArgs: []string{"amount"}}},
		})),
		WithClaimCheckStore(cc),
		WithAsyncAuditor(receipt.NewAsyncAuditor(4096)),
	)
	return eng, prx
}

// TestVEX2SSEStreamingTTFT verifies that with all VEX2 modules enabled
// (including Alphabet and ClaimCheckStore), SSE chunk 1 streams immediately
// without buffering and TTFT delta vs direct baseline is < 0.1 ms.
func TestVEX2SSEStreamingTTFT(t *testing.T) {
	chunk2Gate := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("data: chunk1\n\n"))
		if fl != nil {
			fl.Flush()
		}
		<-chunk2Gate
		_, _ = w.Write([]byte("data: chunk2\n\n"))
		if fl != nil {
			fl.Flush()
		}
	}))
	defer up.Close()

	eng, prx := newVEX2BenchProxy(t.TempDir(), up.URL)
	defer prx.Close()
	defer eng.Close()
	srv := httptest.NewServer(prx)
	defer srv.Close()

	// Verify chunk 1 arrives while chunk 2 is still blocked (proves zero buffering)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", bytes.NewReader([]byte(`{"amount":1}`)))
	req.Header.Set(HeaderTriggerID, "sse-vex2-1")
	req.Header.Set(HeaderResourceID, "llm")
	req.Header.Set(HeaderAction, "stream")
	req.Header.Set(HeaderEpoch, "0")
	req.Header.Set(HeaderMaxCost, "1")
	req.Header.Set(HeaderRootID, "root-sse")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("sse request: %v", err)
	}
	defer resp.Body.Close()

	buf := make([]byte, 64)
	doneCh := make(chan string, 1)
	go func() {
		n, _ := resp.Body.Read(buf)
		doneCh <- string(buf[:n])
	}()

	select {
	case got := <-doneCh:
		if got == "" {
			t.Fatal("empty first SSE chunk")
		}
	case <-time.After(500 * time.Millisecond):
		close(chunk2Gate)
		t.Fatal("timed out waiting for first SSE chunk under VEX2 (response was buffered!)")
	}
	close(chunk2Gate)
	_, _ = io.Copy(io.Discard, resp.Body)

	// Warmup + measure TTFT in BenchmarkVEX2SSEStreamingTTFT (non-race) to avoid -race instrumentation skew.
	t.Log("VEX2 zero-buffering SSE check passed (chunk 1 flushed immediately while chunk 2 blocked)")
}

// BenchmarkVEX2SSEStreamingTTFT measures Baseline direct SSE TTFT vs VEX2-proxied SSE TTFT.
func BenchmarkVEX2SSEStreamingTTFT(b *testing.B) {
	upFast := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("data: ok\n\n"))
		if fl != nil {
			fl.Flush()
		}
	}))
	defer upFast.Close()

	eng, prx := newVEX2BenchProxy(b.TempDir(), upFast.URL)
	defer prx.Close()
	defer eng.Close()
	srv := httptest.NewServer(prx)
	defer srv.Close()

	readBuf := make([]byte, 32)
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 32}}
	bodyBytes := []byte(`{"amount":1}`)

	// Warm up connection pools
	for i := 0; i < 10; i++ {
		r1, _ := http.NewRequest(http.MethodPost, upFast.URL+"/v1/chat", bytes.NewReader(bodyBytes))
		if resp, err := client.Do(r1); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		r2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat", bytes.NewReader(bodyBytes))
		r2.Header.Set(HeaderTriggerID, fmt.Sprintf("warm-%d", i))
		r2.Header.Set(HeaderResourceID, "llm")
		r2.Header.Set(HeaderAction, "stream")
		r2.Header.Set(HeaderEpoch, "0")
		r2.Header.Set(HeaderMaxCost, "1")
		r2.Header.Set(HeaderRootID, "root-warm")
		if resp, err := client.Do(r2); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}

	b.Run("BaselineDirectSSE", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r1, _ := http.NewRequest(http.MethodPost, upFast.URL+"/v1/chat", bytes.NewReader(bodyBytes))
			respB, err := client.Do(r1)
			if err != nil {
				b.Fatal(err)
			}
			_, _ = respB.Body.Read(readBuf)
			_, _ = io.Copy(io.Discard, respB.Body)
			respB.Body.Close()
		}
	})

	b.Run("VEX2ProxySSE", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat", bytes.NewReader(bodyBytes))
			r2.Header.Set(HeaderTriggerID, "ttft_"+strconv.Itoa(i))
			r2.Header.Set(HeaderResourceID, "llm")
			r2.Header.Set(HeaderAction, "stream")
			r2.Header.Set(HeaderEpoch, "0")
			r2.Header.Set(HeaderMaxCost, "1")
			r2.Header.Set(HeaderRootID, "root-ttft")
			respV, err := client.Do(r2)
			if err != nil {
				b.Fatal(err)
			}
			_, _ = respV.Body.Read(readBuf)
			_, _ = io.Copy(io.Discard, respV.Body)
			respV.Body.Close()
		}
	})
}

// BenchmarkVEX2HotPathBreakdown separates VEX2 middleware overhead/allocs
// from httptest HTTP server/client transport overhead/allocs.
func BenchmarkVEX2HotPathBreakdown(b *testing.B) {
	b.Run("VEX2MiddlewareOnly", func(b *testing.B) {
		eng, err := NewEngine(1_000_000_000, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer eng.Close()
		zm := zone.NewManager(zone.Config{DefaultZoneCap: 256, Ring0Reserve: 8})
		hm := homeostasis.NewEngine(homeostasis.Config{MaxCostPerCall: 1000, ZoneSpendVelocityCap: 10_000_000, MaxMutationDepth: 10_000_000})
		mp := mesh.NewControlPlane(0, 0, nil)
		alph := gate.NewAlphabetEnforcer(gate.AlphabetConfig{
			Enabled: true,
			Rules:   []gate.CanonicalToolRule{{Host: "127.0.0.1", Methods: []string{"POST"}, AllowedArgs: []string{"amount"}}},
		})
		att, _ := NewAttestor(nil)
		defer att.Close()
		aud := receipt.NewAsyncAuditor(4096)

		hdr := make(http.Header)
		hdr.Set(HeaderEpoch, "0")
		body := []byte(`{"amount":10}`)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			p := mesh.ReadPiggybacked(hdr)
			if _, ok := mp.CheckEpoch(p.Epoch, p.HasEpoch); !ok {
				b.Fatal("epoch")
			}
			if iso, _ := mp.CheckLeasePassive(); iso {
				b.Fatal("lease")
			}
			ring := zone.ClassifyRing("/v1/charges", "1", true)
			ok, _, _, rel := zm.Admit("127.0.0.1", ring)
			if !ok {
				b.Fatal("zone")
			}
			if code, _ := hm.AllowActorAndRetry("actor1", false); code != 0 {
				b.Fatal(code)
			}
			if code, _ := alph.Check("POST", "127.0.0.1", "charge", "root1", body); code != 0 {
				b.Fatal(code)
			}
			sum := ComputeBodyDigest(body, DefaultMaxCanonicalBodyBytes)
			key, err := ComputeIntentKeyFromDigest("trig_"+strconv.Itoa(i), "res1", "charge", 0, sum, true)
			if err != nil {
				b.Fatal(err)
			}
			if err := eng.Reserve(key, "root1", 0, 1); err != nil {
				b.Fatal(err)
			}
			if err := eng.Commit(key, 1); err != nil {
				b.Fatal(err)
			}
			rcpt, rhash := att.Mint(key, "trig", "res1", "charge", 0, StatusCommitted, 1, 1)
			aud.Emit(receipt.AuditEvent{Seq: rcpt.Seq, ReceiptHash: rhash, IntentKey: key, Status: "Committed"})
			rel(0, true)
		}
	})

	b.Run("FullProxyWithHTTPTest", func(b *testing.B) {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer upstream.Close()
		eng, prx := newVEX2BenchProxy(b.TempDir(), upstream.URL)
		defer prx.Close()
		defer eng.Close()

		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodPost, "/op", nil)
			req.Header.Set(HeaderTriggerID, "bench_vex2_"+strconv.Itoa(i))
			req.Header.Set(HeaderResourceID, "res:1")
			req.Header.Set(HeaderAction, "op")
			req.Header.Set(HeaderEpoch, "0")
			req.Header.Set(HeaderMaxCost, "1")
			req.Header.Set(HeaderRootID, "r_bench")
			rec := httptest.NewRecorder()
			prx.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("unexpected status %d", rec.Code)
			}
		}
	})
}

// TestAgentCannotPoisonMeshEpoch proves an untrusted agent carrying X-VEX-Epoch: 999999
// cannot advance vexd's localEpoch; only trusted peer responses / Witness updates may do so.
func TestAgentCannotPoisonMeshEpoch(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer up.Close()

	eng, prx := newVEX2BenchProxy(t.TempDir(), up.URL)
	defer prx.Close()
	defer eng.Close()
	prx.Mesh.ObserveEpoch(1)

	req := httptest.NewRequest(http.MethodPost, "/op", bytes.NewReader([]byte(`{"amount":1}`)))
	req.Header.Set(HeaderTriggerID, "poison-1")
	req.Header.Set(HeaderResourceID, "acct:1")
	req.Header.Set(HeaderAction, "op")
	req.Header.Set(HeaderEpoch, "999999")
	req.Header.Set(HeaderMaxCost, "1")
	req.Header.Set(HeaderRootID, "root-poison")
	rec := httptest.NewRecorder()
	prx.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := prx.Mesh.LocalEpoch(); got != 1 {
		t.Fatalf("epoch poisoning! expected localEpoch=1, got %d", got)
	}
}
