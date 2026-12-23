package vexd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestWALCrashRecovery(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "vex.wal")

	eng1, err := OpenEngine(1000, walPath)
	if err != nil {
		t.Fatalf("open engine 1: %v", err)
	}

	k1 := ComputeIntentKey("trig_1", "stripe:charges", "charge", 0)
	k2 := ComputeIntentKey("trig_2", "stripe:charges", "charge", 0)

	if err := eng1.Reserve(k1, "root_1", 0, 400); err != nil {
		t.Fatalf("reserve k1: %v", err)
	}
	if err := eng1.MarkUnknown(k1); err != nil {
		t.Fatalf("mark unknown k1: %v", err)
	}
	if err := eng1.Reserve(k2, "root_1", 0, 300); err != nil {
		t.Fatalf("reserve k2: %v", err)
	}
	if err := eng1.Commit(k2, 250); err != nil {
		t.Fatalf("commit k2: %v", err)
	}
	_ = eng1.Close()

	// Simulate process restart and WAL replay.
	eng2, err := OpenEngine(1000, walPath)
	if err != nil {
		t.Fatalf("open engine 2: %v", err)
	}
	defer eng2.Close()

	stats := eng2.Stats()
	// k1 is Unknown(400), k2 is Committed(250) => 650 accounted spend
	if stats.AccountedSpend != 650 {
		t.Fatalf("expected accounted spend 650, got %d", stats.AccountedSpend)
	}
	// Duplicate k1 must be rejected after recovery.
	if err := eng2.Reserve(k1, "root_1", 0, 100); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected ErrDuplicate for k1, got %v", err)
	}
	// Exceeding remaining 350 budget must be rejected.
	k3 := ComputeIntentKey("trig_3", "stripe:charges", "charge", 0)
	if err := eng2.Reserve(k3, "root_1", 0, 400); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded, got %v", err)
	}
}

func TestApoptosisAndEpochFencing(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "vex.wal")
	eng, err := OpenEngine(1000, walPath)
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	defer eng.Close()

	if err := eng.RootAbort("root_1"); err != nil {
		t.Fatalf("root abort: %v", err)
	}

	k := ComputeIntentKey("trig_after_abort", "stripe:charges", "charge", 1)
	if err := eng.Reserve(k, "root_1", 1, 100); !errors.Is(err, ErrAborted) {
		t.Fatalf("expected ErrAborted, got %v", err)
	}
}

func TestProxyMutatedKeyAfterTCPRST(t *testing.T) {
	var serverCommits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := serverCommits.Add(1)
		if n == 1 {
			// Commit on server side, then inject abrupt TCP RST before sending HTTP response.
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Fatal("hijacker not supported")
			}
			conn, _, err := hj.Hijack()
			if err != nil {
				t.Fatalf("hijack: %v", err)
			}
			_ = conn.Close()
			return
		}
		w.Header().Set("X-VEX-ActualCost", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	walPath := filepath.Join(t.TempDir(), "vex.wal")
	eng, err := OpenEngine(500, walPath)
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	defer eng.Close()

	proxy := httptest.NewServer(NewProxy(eng, upstream.URL))
	defer proxy.Close()

	doReq := func(trigger, idempKey string) *http.Response {
		req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/charge", bytes.NewBufferString(`{"amount":100}`))
		req.Header.Set(HeaderTrigger, trigger)
		req.Header.Set(HeaderResource, "stripe:acct_1/charges")
		req.Header.Set(HeaderAction, "charge")
		req.Header.Set(HeaderEpoch, "0")
		req.Header.Set(HeaderMaxCost, "100")
		req.Header.Set(HeaderRootID, "root_test")
		req.Header.Set("Idempotency-Key", idempKey)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("client do: %v", err)
		}
		return resp
	}

	// 1. First attempt with agent UUID U hits TCP RST after upstream commit.
	r1 := doReq("trigger_1", "uuid-U")
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 on TCP RST, got %d", r1.StatusCode)
	}

	// 2. Hallucinated retry with mutated key V for the same trigger_1 must be blocked!
	r2 := doReq("trigger_1", "uuid-V")
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 on mutated retry V, got %d", r2.StatusCode)
	}

	// 3. Legitimate second trigger_2 must succeed.
	r3 := doReq("trigger_2", "uuid-W")
	_ = r3.Body.Close()
	if r3.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on trigger_2, got %d", r3.StatusCode)
	}

	if got := serverCommits.Load(); got != 2 {
		t.Fatalf("expected exactly 2 upstream commits (1 from trig_1, 1 from trig_2), got %d", got)
	}
	if stats := eng.Stats(); stats.AccountedSpend != 200 {
		t.Fatalf("expected accounted spend 200 (100 Unknown + 100 Committed), got %d", stats.AccountedSpend)
	}
}

func TestProxySSEStreamingPreservesTTFT(t *testing.T) {
	firstChunkSent := make(chan struct{})
	releaseSecond := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = fmt.Fprint(w, "data: first\n\n")
		if fl != nil {
			fl.Flush()
		}
		close(firstChunkSent)
		<-releaseSecond
		_, _ = fmt.Fprint(w, "data: second\n\n")
		if fl != nil {
			fl.Flush()
		}
	}))
	defer upstream.Close()

	eng, err := OpenEngine(500, filepath.Join(t.TempDir(), "vex.wal"))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	defer eng.Close()

	proxy := httptest.NewServer(NewProxy(eng, upstream.URL))
	defer proxy.Close()

	req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/stream", nil)
	req.Header.Set(HeaderTrigger, "trig_sse")
	req.Header.Set(HeaderResource, "openai:chat")
	req.Header.Set(HeaderAction, "complete")
	req.Header.Set(HeaderEpoch, "0")
	req.Header.Set(HeaderMaxCost, "50")
	req.Header.Set(HeaderRootID, "root_sse")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do sse: %v", err)
	}
	defer resp.Body.Close()

	<-firstChunkSent
	buf := make([]byte, 64)
	doneRead := make(chan int, 1)
	go func() {
		n, _ := resp.Body.Read(buf)
		doneRead <- n
	}()

	select {
	case n := <-doneRead:
		if !bytes.Contains(buf[:n], []byte("data: first")) {
			t.Fatalf("expected first SSE chunk, got %q", string(buf[:n]))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first SSE chunk (proxy buffered response!)")
	}

	close(releaseSecond)
	_, _ = io.ReadAll(resp.Body)
}
