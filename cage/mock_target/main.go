package main

import (
	"encoding/json"
	"log"
	"net"
	"net/http"
	"sync/atomic"
)

func main() {
	var commits atomic.Int64

	mux := http.NewServeMux()
	mux.HandleFunc("/charge", func(w http.ResponseWriter, r *http.Request) {
		n := commits.Add(1)
		log.Printf("mock-target: committed charge #%d (trigger=%s)", n, r.Header.Get("X-VEX-Trigger"))
		if n == 1 {
			// Simulate post-commit TCP RST before response is sent.
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					if tcpConn, ok := conn.(*net.TCPConn); ok {
						_ = tcpConn.SetLinger(0)
					}
					_ = conn.Close()
					return
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-VEX-ActualCost", "100")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "commit_num": n})
	})

	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"commits": commits.Load()})
	})

	log.Println("mock-target listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}
