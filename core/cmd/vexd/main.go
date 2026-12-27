package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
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
	"github.com/vex-protocol/vexd/pkg/gate"
	"github.com/vex-protocol/vexd/pkg/homeostasis"
	"github.com/vex-protocol/vexd/pkg/mesh"
	"github.com/vex-protocol/vexd/pkg/receipt"
	"github.com/vex-protocol/vexd/pkg/recovery"
	"github.com/vex-protocol/vexd/pkg/zone"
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
	listenUnix := flag.String("listen-unix", os.Getenv("VEX_SOCKET"), "optional Unix domain socket path")
	walBatchSize := flag.Int("wal-batch-size", 64, "group-commit WAL max batch size")
	walBatchWindow := flag.Duration("wal-batch-window", 350*time.Microsecond, "group-commit WAL max batch window")
	walCompactBytes := flag.Int64("wal-compact-bytes", 32*1024*1024, "auto-compact WAL threshold in bytes")
	maxCanonicalBody := flag.Int("max-canonical-body-bytes", vexd.DefaultMaxCanonicalBodyBytes, "max JSON body bytes to canonicalize")
	maxActorEscrow := flag.Uint64("max-actor-escrow", 0, "max concurrent/unknown escrow per actor (0=unlimited)")
	attestMode := flag.String("attest-mode", envOr("VEX_ATTEST_MODE", "sync"), "attestation mode: sync | merkle")
	merkleWindow := flag.Duration("merkle-window", 3*time.Millisecond, "merkle batch flush window")
	merkleBatchSize := flag.Int("merkle-batch-size", 256, "merkle batch max leaves")
	vex2Zones := flag.Bool("vex2-zones", false, "enable VEX2 zonal segregation & priority rings")
	vex2Homeostasis := flag.Bool("vex2-homeostasis", false, "enable VEX2 4-loop homeostasis")
	vex2Mesh := flag.Bool("vex2-mesh", false, "enable VEX2 piggybacked epoch & passive lease mesh")
	vex2Alphabet := flag.String("vex2-alphabet", "", "path to VEX2 canonical action alphabet JSON")
	vex2ClaimDir := flag.String("vex2-claimcheck-dir", "", "directory for VEX2 Claim-Check offloading")
	flag.Parse()

	listenAddr := envOr("VEX_LISTEN", ":4100")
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

	walCfg := vexd.WALConfig{
		BatchSize:    *walBatchSize,
		BatchWindow:  *walBatchWindow,
		SegmentBytes: 16 * 1024 * 1024,
		CompactBytes: *walCompactBytes,
	}
	engine, err := vexd.OpenEngine(budgetCap, walPath, walCfg)
	if err != nil {
		log.Fatalf("open vex engine: %v", err)
	}
	if *maxActorEscrow > 0 {
		engine.SetMaxActorEscrow(*maxActorEscrow)
	}

	opts := []func(*vexd.Proxy){
		vexd.WithPolicy(policyEnforcer),
		vexd.WithDeadManTTL(*deadmanTTLFlag),
		vexd.WithMaxCanonicalBodyBytes(*maxCanonicalBody),
		vexd.WithAttestModeOption(vexd.AttestMode(*attestMode), *merkleWindow, *merkleBatchSize),
	}
	if *coordPubHex != "" {
		if raw, err := hex.DecodeString(*coordPubHex); err == nil && len(raw) == ed25519.PublicKeySize {
			opts = append(opts, vexd.WithCoordPubKey(ed25519.PublicKey(raw)))
		}
	}
	if *vex2Zones {
		opts = append(opts, vexd.WithZoneManager(zone.NewManager(zone.Config{})))
	}
	if *vex2Homeostasis {
		opts = append(opts, vexd.WithHomeostasis(homeostasis.NewEngine(homeostasis.Config{})))
	}
	if *vex2Mesh {
		opts = append(opts, vexd.WithMeshControlPlane(mesh.NewControlPlane(engine.CurrentEpoch(), *deadmanTTLFlag, func(ep uint64, reason string) {
			_ = engine.BumpEpochPartition()
		})))
	}
	if *vex2Alphabet != "" {
		raw, err := os.ReadFile(*vex2Alphabet)
		if err != nil {
			log.Fatalf("read vex2 alphabet %q: %v", *vex2Alphabet, err)
		}
		var cfg gate.AlphabetConfig
		if err := json.Unmarshal(raw, &cfg); err != nil {
			log.Fatalf("parse vex2 alphabet %q: %v", *vex2Alphabet, err)
		}
		opts = append(opts, vexd.WithAlphabet(gate.NewAlphabetEnforcer(cfg)))
	}
	if *vex2ClaimDir != "" {
		cc, err := recovery.NewClaimCheckStore(*vex2ClaimDir, 64*1024)
		if err != nil {
			log.Fatalf("init claimcheck store: %v", err)
		}
		opts = append(opts, vexd.WithClaimCheckStore(cc))
	}
	opts = append(opts, vexd.WithAsyncAuditor(receipt.NewAsyncAuditor(1024)))
	proxy := vexd.NewProxy(engine, upstreamURL, opts...)

	var ln net.Listener
	if *listenUnix != "" {
		_ = os.Remove(*listenUnix)
		ln, err = net.Listen("unix", *listenUnix)
		if err != nil {
			log.Fatalf("listen unix %s: %v", *listenUnix, err)
		}
		_ = os.Chmod(*listenUnix, 0o660)
		log.Printf("vexd listening on unix://%s -> %s (cap=%d, wal=%s, attest=%s)", *listenUnix, upstreamURL, budgetCap, walPath, *attestMode)
	} else {
		ln, err = net.Listen("tcp", listenAddr)
		if err != nil {
			log.Fatalf("listen tcp %s: %v", listenAddr, err)
		}
		log.Printf("vexd listening on %s -> %s (cap=%d, wal=%s, attest=%s)", listenAddr, upstreamURL, budgetCap, walPath, *attestMode)
	}

	srv := &http.Server{Handler: proxy}

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
	}()

	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve: %v", err)
	}
	proxy.Close()
	_ = engine.Close()
}
