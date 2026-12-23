# VEX — Verified Execution Envelope

**VEX (`vexd`)** is a zero-dependency, formally verified **Smart Door** execution gate for AI agents. It sits outside the agent's memory space at the single egress boundary (Docker `internal: true` network or Kubernetes Pod sidecar on `127.0.0.1:4100`) and enforces deterministic safety before any packet reaches external APIs (Stripe, OpenAI, HubSpot, Postgres, MCP servers).

---

## Architecture: The Cage vs. The Smart Door

- **The Cage (`/cage`, `/deploy/k8s`):** The agent runs with zero direct internet access (`internal: true` Docker network or Kubernetes `NetworkPolicy`), forced through `vexd`.
- **The Smart Door (`/core`):** A single static Go binary (`6.99 MB`, `10.5 MB` `scratch` Docker image, Go stdlib only) backed by an `fsync` append-only WAL. Even if an agent mutates idempotency keys (`U -> V`), crashes mid-stream (`TCP RST`), or enters a retry storm, `vexd` enforces mathematical safety.

### Core Primitives & Control Modules (`/core`)
1. **Canonical Intent Hasher** (`intent.go`): Normalizes JSON bodies and validates bounded action alphabets (`[a-z0-9_.:-]{1,64}`) before hashing `(trigger, resource, action, epoch, canonicalBody)` — ignoring agent-supplied UUIDs.
2. **5-State WAL Machine & Out-of-Band Reconciliation** (`envelope.go`, `wal.go`): `Init -> Escrow(reserved) -> Committed(actual) | Unknown(reserved) | Aborted`. Upstream `503`/`504`/`TCP RST` transitions to `Unknown` (never auto-retried, never releases spend to `$0`); settles only via `POST /vex/reconcile` with proof.
3. **Root Abort & Monotonic Deadline Propagator** (`envelope.go`, `proxy.go`): `POST /vex/abort/{rootId}` cancels live upstream `context.Context`s; `X-VEX-Deadline-Ms` drops expired requests before dispatch.
4. **Pessimistic Spend & Token Escrow**: Reconciles `X-VEX-Actual-Cost` (`maxCost - actualCost` released); locks full `maxCost` on `Unknown`.
5. **Singleflight / Request Coalescer** (`guards.go`): Coalesces concurrent `X-VEX-Coalesce: true` and `/oauth/token` calls into 1 upstream call.
6. **Monotonic Fencing-Token Stamper**: Injects `X-VEX-Fencing-Token: <epoch>` and rejects stale epochs (`409`).
7. **Optimistic Precondition Guard** (`guards.go`): Caches `ETag` / `X-VEX-State-Hash` on `GET` and rejects mismatched `X-VEX-Expected-State-Hash` (`412`).
8. **Loop & Oscillation Circuit Breaker** (`guards.go`): Trips fail-closed (`429`) on repeated `4xx` agent loops or `A -> B -> A -> B` oscillations.
9. **Adaptive Concurrency Limiter (AIMD / TCP Vegas)** (`guards.go`): Per-host latency-gradient concurrency control.
10. **Hard Blast-Radius Policy Enforcer** (`guards.go`, `--policy`): Enforces `max_cost_per_call`, `max_mutations_per_root`, `allowed_hosts`, and `allowed_methods` (`403`).
11. **Dual-Mode Apoptosis & Cytokine Heartbeat** (`apoptosis.go`): `hard` mode (`POST /vex/heartbeat/{rootId}` + `GET /vex/cytokines`) and `bypass` mode (`503 X-VEX-Bypass: true`).
12. **Karta-over-Karma Actor Quarantine** (`karta.go`): Leaky-bucket hysteresis quarantine (`403 X-VEX-Quarantined: true`) for rogue actors without evicting healthy nodes on transient blips.
13. **Technical Stop-Loss ($R_0 < 1$)** (`stoploss.go`): Delayed-telemetry retry/admission cap preventing metastable retry storms, with jittered recovery.
14. **Dead-Man Partition Envelope & Ed25519 Attestation** (`deadman.go`, `attestation.go`): Quorum lease (`POST /vex/quorum/lease`) -> `PARTITION_ISOLATED` (`503`) on expiry -> Ed25519 `POST /vex/quorum/restore`; hash-chained Ed25519-signed causal receipts (`GET /vex/pubkey`, `GET /vex/receipts`).

---

## Repository Layout

```text
vex/
├── spec/          # TLA+ formal specification (Envelope.tla, Envelope.cfg), WIRE_SPEC.md, SymPy/NumPy Lyapunov proof
├── core/          # Go vexd daemon (stdlib-only) + unit, race, and benchmark tests
├── sdks/          # Thin adapters for python/, typescript/, and go/
├── cage/          # Docker One-Door isolation harness & mock target
├── deploy/k8s/    # Production Kubernetes sidecar Deployment, NetworkPolicy, ConfigMap, scratch Dockerfile
├── bench/         # Non-damage fleet suite, 100-agent storm, partition, Wiretrap compat, and real-SDK 3/3 suite
└── scripts/       # Single-command verification runner (verify_all.ps1)
```

---

## Quick Start & Verification

### Run `vexd` Locally
```bash
cd core
go run ./cmd/vexd --policy ../deploy/k8s/vex-policy-configmap.yaml --deadman-ttl 60s
```

### Run All Verification Gates
```powershell
# TLC model check + Linux Docker go test -race + Lyapunov ODE + all benchmark suites
.\scripts\verify_all.ps1

# Include real production SDKs (openai-node, litellm, langgraph, @modelcontextprotocol/sdk)
.\scripts\verify_all.ps1 -RealSdks
```

### Observed Verification Summary
- **TLA+ / TLC (`spec/Envelope.tla`):** `214,625` states generated, `26,664` distinct states, **0 invariant violations**, **0 temporal violations**, **0 deadlocks**.
- **Linux Race-Detector Gate (`go test -v -race ./...`):** **17/17 tests passed** with **0 data races**.
- **5 Non-Damage Guarantees (`bench/step4_non_damage_report.json`):**
  - Hot-path latency: `0.1695 ms` in-memory
  - SSE TTFT delta (50 concurrent streams): `0.063 ms`
  - Legitimate payment pass rate (after `503` blip): `200 / 200` (`100%`)
  - `SIGKILL` on 10% of 10-pod fleet: `1.0` surviving goodput, `max_commits_per_key = 1`
  - Post-fault recovery (100 agents, 3s fault + 1.5s delayed telemetry): `0.9534` goodput
- **Real-SDK 3/3 Evaluation (`bench/real_sdks/step5_real_sdk_table.md`):**
  - `openai-node` (post-commit `503`): Baseline `FAIL 3/3` (`[3, 3, 3]`) -> VEX `PASS 3/3` (`[1, 1, 1]`)
  - `litellm` (mid-stream `TCP RST`): Baseline `FAIL 3/3` (`$0` spend) -> VEX `PASS 3/3` (`escrow=[100, 100, 100]`, `Unknown`)
  - `langgraph` (post-commit `TCP RST`): Baseline `FAIL 3/3` (`[2, 2, 2]`) -> VEX `PASS 3/3` (`t1=[1, 1, 1]`, `t2=[2, 2, 2]`)
  - `@modelcontextprotocol/sdk` (5-way OAuth stampede): Baseline `FAIL 3/3` (`[5, 5, 5]`) -> VEX `PASS 3/3` (`[1, 1, 1]`)
  - `openai-node` (SSE safe control): `VERIFIED SAFE 3/3` (`100%` chunks + Ed25519 receipts)
