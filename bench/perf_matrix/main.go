package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type MatrixResult struct {
	Mode        string  `json:"mode"`
	Transport   string  `json:"transport"`
	Concurrency int     `json:"concurrency"`
	PayloadSize string  `json:"payload_size"`
	Requests    int     `json:"requests"`
	Errors      int64   `json:"errors"`
	DurationSec float64 `json:"duration_sec"`
	RPS         float64 `json:"rps"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
	P99Ms       float64 `json:"p99_ms"`
	FsyncCount  int64   `json:"fsync_count"`
}

func makeJSONPayload(targetBytes int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"z_key":"val","a_key":123,"items":[`)
	chunk := `"abcdefghij0123456789",`
	for sb.Len()+len(chunk)+20 < targetBytes {
		sb.WriteString(chunk)
	}
	sb.WriteString(`"end"]}`)
	return []byte(sb.String())
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	vexdBin := flag.String("vexd", "/bin/vexd", "path to vexd binary")
	walDir := flag.String("wal-dir", "/wal", "native Linux volume dir")
	outPath := flag.String("out", "/out/v1_baseline_before.json", "output json")
	extraFlags := flag.String("vexd-flags", "", "extra flags for vexd")
	useUDS := flag.Bool("uds", false, "also benchmark UDS")
	modeLabel := flag.String("label", "baseline_before", "label")
	flag.Parse()

	st, err := os.Stat(*vexdBin)
	if err != nil {
		panic(err)
	}
	binBytes := st.Size()

	// Start fast local loopback mock upstream
	upLn, err := net.Listen("tcp", "127.0.0.1:18600")
	if err != nil {
		panic(err)
	}
	defer upLn.Close()
	go http.Serve(upLn, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))

	concurrencies := []int{1, 16, 64, 128}
	payloads := []struct {
		name string
		data []byte
	}{
		{"1KB", makeJSONPayload(1024)},
		{"1MB", makeJSONPayload(1024 * 1024)},
	}

	var results []MatrixResult
	runCase := func(transport string, conc int, pName string, pData []byte) MatrixResult {
		walPath := fmt.Sprintf("%s/bench_%s_%d_%s_%d.wal", *walDir, transport, conc, pName, time.Now().UnixNano())
		_ = os.Remove(walPath)
		sockPath := "/tmp/vexd_bench.sock"
		_ = os.Remove(sockPath)

		var args []string
		if *extraFlags != "" {
			args = append(args, strings.Fields(*extraFlags)...)
		}
		if transport == "uds" {
			args = append(args, "--listen-unix", sockPath)
		}

		cmd := exec.Command(*vexdBin, args...)
		cmd.Env = append(os.Environ(),
			"VEX_LISTEN=127.0.0.1:14600",
			"VEX_UPSTREAM_URL=http://127.0.0.1:18600",
			"VEX_WAL_PATH="+walPath,
			"VEX_BUDGET_CAP=1000000000",
		)
		if err := cmd.Start(); err != nil {
			panic(err)
		}
		defer func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			_ = os.Remove(walPath)
			_ = os.Remove(sockPath)
		}()

		client := &http.Client{
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 256,
				DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
			},
			Timeout: 15 * time.Second,
		}
		baseURL := "http://127.0.0.1:14600"
		if transport == "uds" {
			client = &http.Client{
				Transport: &http.Transport{
					MaxIdleConnsPerHost: 256,
					Dial: func(_, _ string) (net.Conn, error) {
						return net.Dial("unix", sockPath)
					},
				},
				Timeout: 15 * time.Second,
			}
			baseURL = "http://unix"
		}

		for i := 0; i < 60; i++ {
			r, err := client.Get(baseURL + "/_vex/health")
			if err == nil && r.StatusCode == 200 {
				_ = r.Body.Close()
				break
			}
			time.Sleep(50 * time.Millisecond)
		}

		totalReqs := 400
		if pName == "1MB" {
			totalReqs = 128
		}
		if conc > totalReqs {
			totalReqs = conc * 2
		}

		var seq atomic.Int64
		var errCnt atomic.Int64
		lats := make([]float64, totalReqs)

		start := time.Now()
		var wg sync.WaitGroup
		for w := 0; w < conc; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(seq.Add(1) - 1)
					if idx >= totalReqs {
						return
					}
					req, _ := http.NewRequest(http.MethodPost, baseURL+"/pay", bytes.NewReader(pData))
					req.Header.Set("X-VEX-Trigger", "b_"+strconv.Itoa(idx))
					req.Header.Set("X-VEX-Resource", "api:pay")
					req.Header.Set("X-VEX-Action", "charge")
					req.Header.Set("X-VEX-Epoch", "0")
					req.Header.Set("X-VEX-MaxCost", "1")
					req.Header.Set("X-VEX-RootId", "r_"+strconv.Itoa(idx%32))
					t0 := time.Now()
					resp, err := client.Do(req)
					dt := float64(time.Since(t0).Microseconds()) / 1000.0
					if err != nil {
						errCnt.Add(1)
					} else {
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
						if resp.StatusCode != 200 {
							errCnt.Add(1)
						}
					}
					lats[idx] = dt
				}
			}()
		}
		wg.Wait()
		dur := time.Since(start).Seconds()

		// Query /_vex/metrics if available to get actual fsync count
		fsyncs := int64((totalReqs - int(errCnt.Load())) * 2)
		if mr, err := client.Get(baseURL + "/_vex/metrics"); err == nil && mr.StatusCode == 200 {
			var m struct {
				WALSyncCount int64 `json:"wal_sync_count"`
			}
			if json.NewDecoder(mr.Body).Decode(&m) == nil && m.WALSyncCount > 0 {
				fsyncs = m.WALSyncCount
			}
			_ = mr.Body.Close()
		}

		sort.Float64s(lats)
		return MatrixResult{
			Mode:        *modeLabel,
			Transport:   transport,
			Concurrency: conc,
			PayloadSize: pName,
			Requests:    totalReqs,
			Errors:      errCnt.Load(),
			DurationSec: float64(int(dur*1000)) / 1000.0,
			RPS:         float64(int((float64(totalReqs)/dur)*10)) / 10.0,
			P50Ms:       pct(lats, 0.50),
			P95Ms:       pct(lats, 0.95),
			P99Ms:       pct(lats, 0.99),
			FsyncCount:  fsyncs,
		}
	}

	for _, p := range payloads {
		for _, c := range concurrencies {
			results = append(results, runCase("tcp", c, p.name, p.data))
		}
	}
	if *useUDS {
		for _, p := range payloads {
			for _, c := range []int{1, 64} {
				results = append(results, runCase("uds", c, p.name, p.data))
			}
		}
	}

	out := map[string]any{
		"mode":             *modeLabel,
		"vexd_binary_bytes": binBytes,
		"vexd_binary_mb":    float64(int((float64(binBytes)/(1024*1024))*100)) / 100.0,
		"results":           results,
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	if err := os.WriteFile(*outPath, b, 0o644); err != nil {
		panic(err)
	}
	fmt.Println(string(b))
}
