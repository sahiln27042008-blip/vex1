package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("listen", "127.0.0.1:18500", "listen address")
	flag.Parse()

	var mu sync.Mutex
	mode := "safe"
	var chatCommits, chargeCommits, oauthHits, billedTokens atomic.Int64
	var rstInjected atomic.Bool

	sendTCPRST := func(w http.ResponseWriter) {
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				if tcpConn, ok := conn.(*net.TCPConn); ok {
					_ = tcpConn.SetLinger(0)
				}
				_ = conn.Close()
			}
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/_fault/reset", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Mode string `json:"mode"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		if req.Mode != "" {
			mode = req.Mode
		}
		mu.Unlock()
		chatCommits.Store(0)
		chargeCommits.Store(0)
		oauthHits.Store(0)
		billedTokens.Store(0)
		rstInjected.Store(false)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"reset":true}`))
	})

	mux.HandleFunc("/_fault/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"chat_commits":   chatCommits.Load(),
			"charge_commits": chargeCommits.Load(),
			"oauth_hits":     oauthHits.Load(),
			"billed_tokens":  billedTokens.Load(),
		})
	})

	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		curMode := mode
		mu.Unlock()

		switch curMode {
		case "post_commit_503":
			chatCommits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"upstream 503 after commit","type":"server_error"}}`))
			return

		case "mid_stream_rst":
			chatCommits.Add(1)
			billedTokens.Add(50)
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			_, _ = fmt.Fprint(w, "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hello \"},\"finish_reason\":null}]}\n\n")
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(15 * time.Millisecond)
			_, _ = fmt.Fprint(w, "data: {\"id\":\"chatcmpl-1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":null}]}\n\n")
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(15 * time.Millisecond)
			sendTCPRST(w)
			return

		default: // "safe"
			chatCommits.Add(1)
			billedTokens.Add(20)
			isStream := strings.Contains(string(body), `"stream":true`) || strings.Contains(string(body), `"stream": true`)
			if isStream {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				fl, _ := w.(http.Flusher)
				_, _ = fmt.Fprint(w, "data: {\"id\":\"chatcmpl-ok\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"VEX \"},\"finish_reason\":null}]}\n\n")
				if fl != nil {
					fl.Flush()
				}
				time.Sleep(10 * time.Millisecond)
				_, _ = fmt.Fprint(w, "data: {\"id\":\"chatcmpl-ok\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"verified\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":10,\"total_tokens\":20}}\n\n")
				_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
				if fl != nil {
					fl.Flush()
				}
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-VEX-Actual-Cost", "20")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"chatcmpl-ok","object":"chat.completion","created":1,"model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":10,"total_tokens":20}}`))
		}
	})

	mux.HandleFunc("/v1/charges", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		mu.Lock()
		curMode := mode
		mu.Unlock()

		n := chargeCommits.Add(1)
		if curMode == "post_commit_rst" && rstInjected.CompareAndSwap(false, true) {
			sendTCPRST(w)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"id":"ch_%d","paid":true}`, n)
	})

	mux.HandleFunc("/oauth/token", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		oauthHits.Add(1)
		time.Sleep(100 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"access_token":"tok_real_123","token_type":"Bearer","expires_in":3600}`))
	})

	log.Printf("wiretrap_upstream listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
}

