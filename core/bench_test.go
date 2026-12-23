package vexd

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
)

func BenchmarkProxyHotPath(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	// Use nil WAL in hot-path memory benchmark, or temp WAL for disk-synced benchmark.
	eng, err := NewEngine(1_000_000_000, nil)
	if err != nil {
		b.Fatal(err)
	}
	proxy := NewProxy(eng, upstream.URL)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/op", nil)
		req.Header.Set(HeaderTrigger, "bench_"+strconv.Itoa(i))
		req.Header.Set(HeaderResource, "res:1")
		req.Header.Set(HeaderAction, "op")
		req.Header.Set(HeaderEpoch, "0")
		req.Header.Set(HeaderMaxCost, "1")
		req.Header.Set(HeaderRootID, "r_bench")
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}

func BenchmarkProxyWithWALFsync(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	eng, err := OpenEngine(1_000_000_000, filepath.Join(b.TempDir(), "bench.wal"))
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()
	proxy := NewProxy(eng, upstream.URL)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/op", nil)
		req.Header.Set(HeaderTrigger, "bench_wal_"+strconv.Itoa(i))
		req.Header.Set(HeaderResource, "res:1")
		req.Header.Set(HeaderAction, "op")
		req.Header.Set(HeaderEpoch, "0")
		req.Header.Set(HeaderMaxCost, "1")
		req.Header.Set(HeaderRootID, "r_bench")
		rec := httptest.NewRecorder()
		proxy.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}
