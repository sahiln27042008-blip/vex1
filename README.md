# VEX2 (`vexd`)

**A `5.60 MiB`, zero-dependency static Go egress sidecar that unifies Distributed Reliability and Agentic Runtime Security for autonomous AI agents** — stopping double-charges, `$0` mid-stream billing leaks, retry storms, and prompt-injected tool mutations with **zero SDK or upstream API rewrites** under a `< 1 ms` hot-path budget.

[![Go 1.22](https://img.shields.io/badge/Go-1.22-00ADD8?logo=go&logoColor=white)](core/go.mod)
[![TLA+/TLC Verified](https://img.shields.io/badge/TLA%2B%2FTLC-11.4M%20states%20%7C%200%20violations-2EA44F)](spec/EnvelopeV2.tla)
[![Zero Data Races](https://img.shields.io/badge/go%20test%20-race-0%20data%20races-2EA44F)](core/)
[![Release v2.0.2](https://img.shields.io/badge/release-v2.0.2-blue)](https://github.com/sahiln27042008-blip/vex1/releases/tag/v2.0.2)
[![License](https://img.shields.io/badge/artifact-arXiv%20cs.DC-B31B1B)](https://github.com/sahiln27042008-blip/vex1)

---

## 1. The Problem (30-Second Summary)

Autonomous AI agents break assumptions that classical distributed systems rely on:

- **Stochastic retries mutate client idempotency keys (`U → V`):** When a tool call hits a post-commit `503` or `TCP RST`, frameworks like `openai-node`, `langgraph`, and `langchain-core` retry with freshly generated UUIDs — producing duplicate charges and split-brain state.
- **Mid-stream resets leak cost accounting (`$0` billed):** When an LLM stream drops mid-generation via `TCP RST`, clients record `$0` spent while upstream tokens have already been billed.
- **Prompt injection turns tool access into arbitrary mutations:** An injected argument (e.g., `admin: true`) or runaway loop executes directly against Stripe, Postgres, or MCP servers unless blocked out-of-process.

Existing layers leave the **egress side-effect boundary** open:

| Existing Layer | What It Solves | What It Leaves Open |
| :--- | :--- | :--- |
| API Gateways (Envoy / Kong) | TLS, routing, static rate limits | No canonical trigger hashing, no `UNKNOWN` WAL quarantine, no spend escrow |
| LLM Proxies (LiteLLM) | Provider routing, model fallbacks | Drops cost on mid-stream `TCP RST`, no mutating tool containment |
| Durable Workflows (Temporal) | Deterministic replay inside worker code | Requires rewriting agents into workflow SDKs; cannot fence arbitrary HTTP egress |
| Compute Sandboxes (Docker / Firecracker) | Default-Deny Compute & Network Containment | Isolates memory/syscalls, not idempotency, spend, or semantic side effects |

`vexd` sits **out-of-memory** at the single egress door (`127.0.0.1:4100` or Unix domain socket) behind Default-Deny Compute & Network Containment (`internal: true` Docker network or Kubernetes `NetworkPolicy`), enforcing deterministic invariants before any packet leaves the pod.

---

## 2. Architecture: 5-Layer Control Plane

```text
  [ Autonomous Agent / Unmodified SDK (openai-node, litellm, langgraph, langchain, MCP) ]
                                          │
                  Default-Deny Compute & Network Containment
                   (Docker internal:true / K8s NetworkPolicy)
                                          │  HTTP / SSE / UDS (X-VEX-* headers)
                                          ▼
┌──────────────────────────────────────────────────────────────────────────────────────┐
│                   vexd — Deterministic Egress Execution Gate                         │
│                                                                                      │
│  L1  Canonical Intent Gate & Action Allowlist   (pkg/gate, intent.go)                │
│  L2  Zonal Segregation & 4-Tier Priority Rings  (pkg/zone)                           │
│  L3  Closed-Loop Adaptive Admission & Guardrails(pkg/homeostasis, guards.go)         │
│  L4  Zero-Polling In-Band Epoch Propagation     (pkg/mesh, deadman.go)               │
│  L5  WAL Quarantine, Claim-Check & Attestation  (wal.go, pkg/recovery, pkg/receipt)  │
└──────────────────────────────────────────────────────────────────────────────────────┘
                                          │
                      External APIs (Stripe, OpenAI, HubSpot, MCP)
```

| Layer | Mechanism | Reliability Guarantee | Security Guarantee |
| :--- | :--- | :--- | :--- |
| **L1 — Deterministic Egress Gate** | Canonical intent hashing (`SHA256(trigger, resource, action, epoch, bodyDigest)`), Default-Deny Micro-Boundaries & Canonical Capability Allowlists | Blocks duplicate commits across mutated client UUIDs (`U → V`) | Fail-closed `403` on unlisted hosts, methods, actions, or prompt-injected JSON args |
| **L2 — Zonal Isolation & Load Shedding** | Per-zone AIMD bulkheads + 4-Tier Priority-Ring Load Shedding (`Ring 0` protected core → `Ring 3` shed first) | Zone A saturation never starves Zone B or `Ring 0` reconciliation (`429` + `Retry-After`) | Anti-self-promotion prevents untrusted callers from claiming `Ring 0` |
| **L3 — Closed-Loop Adaptive Control** | Bounded Retry Amplification Control ($R_0 < 1$), Source-Attributed Actor Isolation, singleflight coalescing | Prevents metastable retry storms and 5-way OAuth refresh stampedes (`5 → 1`) | Isolates misbehaving `4xx` actors without evicting healthy peers hit by upstream `503`s |
| **L4 — Zero-Polling Mesh Control** | Zero-Polling In-Band Epoch Propagation, Lease-Fenced Partition Isolation, Fail-Stop Worker Termination & Sub-10ms Fast-Shedding, Peer Fault-Propagation Signals | Rejects stale epochs in `O(1)` (`409`); fails closed (`503`) on lease expiry with zero background polling | Untrusted agent `X-VEX-Epoch` headers cannot advance `localEpoch` (unit-tested) |
| **L5 — Durable State & Attestation** | 5-state append-only Group-Commit WAL (`Init → Escrow → Committed \| Unknown \| Aborted`), Claim-Check offloading, Ed25519 hash-chained causal receipts | Never auto-retries or releases spend to `$0` on `503`/`TCP RST`; bounded recovery memory | Tamper-evident signed execution receipts with non-blocking async audit channel |

### Four Non-Load AI Guardrails (L3)
1. **Spend Velocity Caps:** Pre-dispatch `X-VEX-MaxCost` escrow, hard `max_cost_per_call`, and per-zone spend/sec sliding-window ceiling.
2. **Mutation Depth Limits:** Per-root `max_mutation_depth` counter halting runaway `read → write → delete` escalation chains (`403`).
3. **Source-Attributed Actor Isolation + $R_0 < 1$ Retry Bounds:** Leaky-bucket hysteresis quarantines actors emitting repeated `4xx`/policy violations (never penalizing upstream `503`s/timeouts), paired with monotonic retry-ratio tightening.
4. **Optimistic Shared-Memory Preconditions:** Requires `If-Match` / `X-VEX-Expected-State-Hash` on shared memory and vector-store writes (`428` / `412`), blocking TOCTOU overwrites.

---

## 3. Verified Benchmarks & Formal Proof (`v2.0.2`)

| Metric | Measured Result | Verification Source |
| :--- | :--- | :--- |
| **Binary Footprint** | **`5.60 MiB`** (`5,873,816` bytes) | Go 1.22.2, `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 -ldflags="-s -w"`, zero external deps |
| **Hot-Path Middleware Latency** | **`0.092 ms/op`** (`91.8 µs`), `4,105 B/op`, `57 allocs/op` | `BenchmarkVEX2HotPathBreakdown/VEX2MiddlewareOnly` (Go 1.27.4 Windows) |
| **Full Proxy Hot-Path Latency** | **`0.269 ms/op`** (`269.3 µs`) | `BenchmarkProxyHotPath` (Go 1.27.4 Windows) |
| **Streaming SSE TTFT Delta** | **`+0.0409 ms`** median (`5×2s` runs: `0.2122 ms` vs `0.2530 ms`) | `BenchmarkVEX2SSEStreamingTTFT`; zero chunk buffering verified by `TestVEX2SSEStreamingTTFT` |
| **TLA+ / TLC Verification** | **`11,441,329` states** (`952,080` distinct, depth `17`, `0` violations, `8m 27s`) | [EnvelopeV2.tla](spec/EnvelopeV2.tla) + [EnvelopeV2.cfg](spec/EnvelopeV2.cfg) incl. `Ring0Independence` & `WF_vars` Ring 0 liveness |
| **Concurrency & Race Detector** | **`0` data races** (100% pass across all packages) | `golang:1.22 go test -race -count=1 ./...` |
| **Deterministic Chaos (`cmd/distrib`)** | **`5 / 5` campaigns PASS** | `OMISSION`, `SATURATE`, `LEASE`, `BYZANTINE` (`200/200` valid, `0` injected/stale), `MULTI_MESH` (`upstream_hits=1`) |

### Unmodified Real-SDK & Framework Validation (`8 / 8` Cases, `3 / 3` Runs Each)

Run via `bench/real_sdks/run_real_sdks.py` with all VEX2 flags enabled (`--vex2-zones --vex2-homeostasis --vex2-mesh --vex2-alphabet --vex2-claimcheck-dir`):

| Case | SDK / Framework | Injected Fault | Baseline (`vexd` OFF) | Protected (`vexd` VEX2 ON) |
| :---: | :--- | :--- | :--- | :--- |
| 1 | `openai-node` (`^7.82.1`) | Post-commit `503` | FAIL 3/3 (`commits=[3, 3, 3]`) | PASS 3/3 (`commits=[1, 1, 1]`, signed receipt) |
| 2 | `litellm` | Mid-stream `TCP RST` | FAIL 3/3 (`client spend=$0`) | PASS 3/3 (`escrow=[100, 100, 100]`, `Unknown`) |
| 3 | `langgraph` | Post-commit `TCP RST` | FAIL 3/3 (`commits=[2, 2, 2]`) | PASS 3/3 (`t1=[1, 1, 1]`, `t2=[2, 2, 2]`) |
| 4 | `@modelcontextprotocol/sdk` (`^1.32.3`) | 5-way OAuth stampede | FAIL 3/3 (`hits=[5, 5, 5]`) | PASS 3/3 (`hits=[1, 1, 1]`) |
| 5 | `openai-node` (SSE stream) | None (Safe Control) | — | VERIFIED SAFE 3/3 (`100%` chunks + Ed25519 receipts) |
| 6 | `langchain-core` (`1.9.6`) | Post-commit `TCP RST` | FAIL 3/3 (`commits=[2, 2, 2]`) | PASS 3/3 (`commits=[1, 1, 1]`, signed receipt) |
| 7 | `langchain-core` (`1.9.6`) | Prompt-injected arg + `max_depth=3` | — | PASS 3/3 (`403` fail-closed, `0` leaked commits) |
| 8 | `langchain-core` (`1.9.6`) | None (Safe Control) | — | VERIFIED SAFE 3/3 (`3/3` steps `200`, `0` false positives) |

---

## 4. Quickstart

### Build Static Linux Binary
```bash
cd core
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o vexd ./cmd/vexd
```

### Run `vexd` with VEX2 Controls Enabled
```bash
VEX_LISTEN=127.0.0.1:4100 \
VEX_UPSTREAM_URL=https://api.stripe.com \
VEX_WAL_PATH=./vex.wal \
VEX_BUDGET_CAP=100000 \
./vexd \
  --vex2-zones \
  --vex2-homeostasis \
  --vex2-mesh \
  --vex2-alphabet ./alphabet.json \
  --vex2-claimcheck-dir ./claimcheck \
  --deadman-ttl 60s
```

### Run Race Detector, Chaos Harness & TLA+ Model Checker
```bash
# 1. Linux race-detector test suite (zero data races)
docker run --rm -v "$(pwd)/core:/src" -w /src golang:1.22 go test -race -count=1 ./...

# 2. All 5 deterministic chaos campaigns (OMISSION, SATURATE, LEASE, BYZANTINE, MULTI_MESH)
cd core && go run ./cmd/distrib -campaign=all

# 3. Exhaustive TLA+ / TLC check (EnvelopeV2.tla)
cd spec && java -XX:+UseParallelGC -cp /path/to/tla2tools.jar tlc2.TLC -config EnvelopeV2.cfg -workers auto EnvelopeV2.tla
```

### Internal Wire & Endpoint Reference (Preserved for `v2.0.2` Reproducibility)
```text
Core headers:   X-VEX-Trigger[-Id], X-VEX-Resource[-Id], X-VEX-Action, X-VEX-Epoch,
                X-VEX-MaxCost, X-VEX-RootId, X-VEX-Actor-Id, X-VEX-Priority-Ring,
                X-VEX-Zone, X-VEX-Zone-Load, X-VEX-Lease-TTL, X-VEX-Receipt-Head,
                X-VEX-Claim-Check, If-Match / X-VEX-Expected-State-Hash
Control paths:  POST /vex/reconcile   POST /vex/abort/{rootId}   POST /vex/heartbeat/{rootId}
                POST /vex/quorum/lease   POST /vex/quorum/restore   GET /vex/unknown
                GET /vex/receipts   GET /vex/receipts/proof   GET /vex/pubkey
                GET /vex/cytokines  GET /_vex/health   GET /_vex/status   GET /metrics
```

---

## 5. Repository Layout

```text
vex/
├── spec/          # EnvelopeV2.tla, EnvelopeV2.cfg, Envelope.tla, WIRE_SPEC.md, Lyapunov stability analysis
├── core/          # Zero-dependency Go vexd daemon, pkg/{gate,zone,homeostasis,mesh,recovery,receipt}, cmd/{vexd,distrib}
├── sdks/          # Thin wrappers for python/, typescript/, and go/
├── cage/          # Docker default-deny egress isolation harness
├── deploy/k8s/    # Kubernetes sidecar Deployment, NetworkPolicy, ConfigMap, scratch Dockerfile
├── bench/         # Non-damage suite, retry-storm bench, and real-SDK 3/3 harness (incl. langchain-core)
└── scripts/       # Automated verification runner (verify_all.ps1)
```

---

## 6. Explicit Scope & Limitations

1. **Pod-local `UNKNOWN` quarantine state:** Quarantine and WAL recovery state are scoped to the owning `vexd` pod (modeled via sticky `trigger_id` affinity `Owner(k)` in `EnvelopeV2.tla`); cross-pod `UNKNOWN` routing via consistent hashing or replicated quarantine logs is planned next.
2. **Cluster-level peer trust for in-band epoch headers:** In-band `X-VEX-Epoch` propagation assumes mTLS / Kubernetes `NetworkPolicy` trust between `vexd` peers. Untrusted incoming agent requests carrying inflated `X-VEX-Epoch` values are explicitly ignored and unit-tested (`TestAgentCannotPoisonMeshEpoch`).
3. **Deferred to VEX3:** Economic slashing, coercion-resistant multi-org consensus, and out-of-band Z3/ZKP receipt auditing are intentionally excluded from VEX2 to preserve the `< 1 ms` synchronous hot-path budget.
