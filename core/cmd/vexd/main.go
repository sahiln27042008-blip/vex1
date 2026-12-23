package main

import (
	"crypto/ed25519"
	"encoding/hex"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/vex-protocol/vexd"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	policyFlag := flag.String("policy", os.Getenv("VEX_POLICY_PATH"), "path to JSON policy file")
	deadmanTTLFlag := flag.Duration("deadman-ttl", 60*time.Second, "dead-man quorum lease TTL")
	coordPubHex := flag.String("coord-pubkey", os.Getenv("VEX_COORD_PUBKEY"), "coordinator Ed25519 public key hex")
	flag.Parse()

	listenAddr := envOr("VEX_LISTEN", ":4100")
	socketPath := os.Getenv("VEX_SOCKET")
	upstreamURL := envOr("VEX_UPSTREAM_URL", "http://localhost:8080")
	walPath := envOr("VEX_WAL_PATH", "./vex.wal")
	budgetCapStr := envOr("VEX_BUDGET_CAP", "100000")

	budgetCap, err := strconv.ParseUint(budgetCapStr, 10, 64)
	if err != nil {
		log.Fatalf("invalid VEX_BUDGET_CAP %q: %v", budgetCapStr, err)
	}

	policyEnforcer, err := vexd.LoadPolicy(*policyFlag)
	if err != nil {
		log.Fatalf("load policy %q: %v", *policyFlag, err)
	}

	engine, err := vexd.OpenEngine(budgetCap, walPath)
	if err != nil {
		log.Fatalf("open vex engine: %v", err)
	}
	defer engine.Close()

	opts := []func(*vexd.Proxy){vexd.WithPolicy(policyEnforcer), vexd.WithDeadManTTL(*deadmanTTLFlag)}
	if *coordPubHex != "" {
		if raw, err := hex.DecodeString(*coordPubHex); err == nil && len(raw) == ed25519.PublicKeySize {
			opts = append(opts, vexd.WithCoordPubKey(ed25519.PublicKey(raw)))
		}
	}
	proxy := vexd.NewProxy(engine, upstreamURL, opts...)

	var ln net.Listener
	if socketPath != "" {
		_ = os.Remove(socketPath)
		ln, err = net.Listen("unix", socketPath)
		if err != nil {
			log.Fatalf("listen unix %s: %v", socketPath, err)
		}
		log.Printf("vexd listening on unix://%s -> %s (cap=%d, wal=%s)", socketPath, upstreamURL, budgetCap, walPath)
	} else {
		ln, err = net.Listen("tcp", listenAddr)
		if err != nil {
			log.Fatalf("listen tcp %s: %v", listenAddr, err)
		}
		log.Printf("vexd listening on %s -> %s (cap=%d, wal=%s)", listenAddr, upstreamURL, budgetCap, walPath)
	}

	srv := &http.Server{Handler: proxy}

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		_ = srv.Close()
	}()

	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve: %v", err)
	}
}
