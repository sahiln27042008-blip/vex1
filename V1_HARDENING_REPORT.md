 # VEX v1 Hardening & De-Bottlenecking Report

**Branch:** `perf/v1-hardening` (branched from `v1.0.0-rc1`)  
**Binary Size (`CGO_ENABLED=0 GOOS=linux GOARCH=amd64 -ldflags="-s -w"`):** `7,458,976` bytes (`7.11 MB`)  
**Docker `scratch` Image (`vexd:latest`):** `10.7 MB`  

---

## 1. Summary of V1 Hardening Changes

1. **Group-Commit WAL + Linux `fdatasync` + Pre-Allocated Segments + Compaction** ([wal.go](core/wal.go), [wal_sync_linux.go](core/wal_sync_linux.go), [wal_sync_other.go](core/wal_sync_other.go)):
   - Coalesces up to `--wal-batch-size=64` or `--wal-batch-window=350µs` per `syscall.Fdatasync` on pre-allocated `16 MB` segments; fails closed (`503`) if sync fails before upstream dispatch.
   - Atomic WAL compaction (`POST /vex/wal/compact` or `--wal-compact-bytes=32MB`) via temp file -> `fdatasync` -> `os.Rename` -> directory sync.
2. **32-Shard `Engine` + Lock-Free CAS Budget + Pointer-Free `[32]byte` Keys** ([envelope.go](core/envelope.go)):
   - 32-shard `engineShard` & `cancelShard` partitions, `[32]byte` SHA-256 keys, atomic CAS global `accountedSpend <= budgetCap`, and per-actor escrow sub-pools (`--max-actor-escrow`).
3. **Tier 0 Read Bypass & Bounded Canonical Hashing** ([intent.go](core/intent.go), [proxy.go](core/proxy.go)):
   - `GET`/`HEAD` bypass WAL, `fdatasync`, escrow, and Ed25519 signing while preserving policy, coalescing, `AIMD` limiter, and `ETag` caching.
   - JSON canonicalization is bounded to `<= 64 KB` (`--max-canonical-body-bytes`); `> 64 KB` bodies use raw SHA-256 hashing without full JSON map parsing.
4. **Unix Domain Socket (`--listen-unix`) + Per-Host Bulkheads** ([bulkhead.go](core/bulkhead.go), [sdks/](sdks/)):
   - Isolated `http.Transport` pools per `scheme://host`, `unix://` support in Go/Python/TypeScript SDKs, preserving `outReq.GetBody = nil` and deferred SSE commit/quarantine.
5. **Dual-Mode Attestation (`sync` | `merkle`)** ([attestation.go](core/attestation.go)):
   - Default `sync` (per-call Ed25519) + `merkle` batch mode (`--attest-mode=merkle`, `GET /vex/receipts/proof?seq=<n>`, `VerifyMerkleProof` / `verify_merkle_proof`).
6. **Non-Blocking Async Logger & Observability** ([logger.go](core/logger.go), [proxy.go](core/proxy.go)):
   - Bounded ring-buffered logger (`dropped_logs`), `GET /_vex/metrics` (JSON & Prometheus `?format=prom`), and `GET /vex/unknown`.
7. **Definitive `4xx` Escrow Release & Opt-In Reconciler** ([reconciler.go](core/reconciler.go), [guards.go](core/guards.go)):
   - Releases escrow immediately on definitive `4xx` (`400`, `401`, `403`, `404`, `405`, `413`, `422`); optional background `UNKNOWN` reconciler via `reconcile_endpoints`.
8. **Kubernetes Manifests & Sticky-Routing Note** ([deploy/k8s/](deploy/k8s/)):
   - Updated `vex-sidecar-deployment.yaml` (with `preStop` drain, UDS socket volume, and v1 flags), `vex-policy-configmap.yaml`, and `sticky-routing-note.md`.

---

## 2. Measured Before-vs-After Benchmarks (Native Linux Docker Volume `vex_perf_vol`)

All measurements recorded inside `python:3.11-alpine` on native Linux volume `/wal` ([v1_baseline_before.json](bench/v1_baseline_before.json), [v1_hardening_after.json](bench/v1_hardening_after.json), [v1_hardening_after_merkle.json](bench/v1_hardening_after_merkle.json)).

### Throughput & Latency Matrix (TCP)

| Payload | Concurrency | Baseline Before RPS | Hardened `sync` RPS | Hardened `merkle` RPS | Baseline `p50` / `p99` (ms) | Hardened `sync` `p50` / `p99` (ms) | Hardened `merkle` `p50` / `p99` (ms) | `fsync` Before -> `sync` |
|---|---|---|---|---|---|---|---|---|
| `1 KB` | `1` | `67.1` | `104.8` | `109.7` | `10.70` / `94.39` | `8.62` / `25.33` | `8.43` / `23.61` | `800 -> 800` |
| `1 KB` | `16` | `194.5` (`166` err) | `1,152.0` (`24` err) | `1,134.3` (`4` err) | `128.79` / `159.07` | `12.88` / `38.26` | `11.97` / `41.52` | `468 -> 103` |
| `1 KB` | `64` | `974.4` (`367` err) | `2,786.8` (`335` err) | `4,246.6` (`351` err) | `5.85` / `385.10` | `6.73` / `100.36` | `6.33` / `78.34` | `66 -> 19` |
| `1 KB` | `128` | `976.8` (`365` err) | `2,866.1` (`294` err) | `3,839.0` (`356` err) | `30.40` / `375.88` | `29.59` / `114.13` | `22.23` / `91.38` | `70 -> 11` |
| `1 MB` | `1` | `8.2` | `48.3` | `32.0` | `126.50` / `193.88` | `19.76` / `30.69` | `32.56` / `44.15` | `256 -> 256` |
| `1 MB` | `16` | `44.4` (`7` err) | `148.8` (`18` err) | `241.8` (`9` err) | `309.39` / `837.95` | `71.99` / `377.18` | `55.79` / `158.68` | `242 -> 56` |
| `1 MB` | `64` | `34.2` (`92` err) | `226.0` (`76` err) | `291.7` (`68` err) | `1,560.14` / `3,634.55` | `265.15` / `542.10` | `183.85` / `390.67` | `72 -> 17` |
| `1 MB` | `128` | `41.3` (`85` err) | `268.8` (`80` err) | `259.5` (`56` err) | `2,451.36` / `3,076.35` | `404.31` / `473.51` | `353.62` / `477.33` | `86 -> 21` |

### Unix Domain Socket (`UDS`) Highlight (`hardened_sync`)
- `1 KB`, `c=1`: `110.5 RPS`, `p50 = 8.65 ms`, `p99 = 14.64 ms` (`0` errors)
- `1 KB`, `c=64`: `4,288.0 RPS`, `p50 = 4.83 ms`, `p99 = 75.40 ms` (`344` limiter-shed errors)
- `1 MB`, `c=64`: `287.7 RPS` (`hardened_merkle`: `349.0 RPS`), `p50 = 185.54 ms`

### Go Micro-Benchmarks (`linux/amd64`)
- `BenchmarkProxyHotPath-8`:
  - **Before:** `1,063,422 ns/op` (`50,302 B/op`, `180 allocs/op`)
  - **After:** `834,814 ns/op` (**`18,509 B/op`**, `184 allocs/op`) — **63% reduction in `B/op`**

---

## 3. Verification Gates Passed

- **TLA+ / TLC (`spec/Envelope.tla`):** `214,625` states generated, `26,664` distinct states, **0 invariant violations**, **0 temporal violations**, **0 deadlocks**.
- **Linux Docker Race-Detector (`go test -v -race ./...`):** **All 24 tests passed** in `10.157s` with **0 data races** (all 17 Step 0–3 tests + all 7 new Step V1 hardening tests in `core/v1_hardening_test.go`).
- **Regression & Real-SDK Suites:**
  - `bench/wiretrap_compat_test.py`: **PASSED** (all 5 Wiretrap audit patterns blocked + reconciliation verified).
  - `bench/partition_attestation_test.py`: **PASSED** (`100` Ed25519 receipts verified, `0` split-brain commits).
  - `bench/real_sdks/run_real_sdks.py`: **PASSED** (`openai-node`, `litellm`, `langgraph`, `@modelcontextprotocol/sdk` — **5/5 cases**, `Baseline FAIL 3/3` vs `VEX PASS 3/3`).

---

## 4. Known V1 Limitations (Observed)

1. **Single-Host Burst Shedding (`c=64, 128`):** `AdaptiveLimiter` defaults to `initCap=32` per host; high-concurrency bursts against a single upstream host shed excess requests with `429` (`errors=294..356` out of `400`).
2. **SSE TTFT Under Group-Commit WAL (`k8s_non_damage_bench.py`):** Guarantee 2 measured `ttft_delta_ms = 4.233 ms` (`13.81 ms` vs `9.577 ms` baseline on a `150 ms` stream) due to the `350µs` group-commit window + `fdatasync` before upstream dispatch.
3. **`swarm_storm_test.py` Timing Sensitivity:** On fast host CPUs, the `sleep(0.55)` baseline loop recovered to `1.0` post-fault goodput instead of staying trapped in metastable collapse.
4. **Shared-Nothing Per Pod:** VEX v1 does not replicate WAL/ledger state across pods; multi-replica Kubernetes deployments require consistent-hash sticky routing on `X-VEX-Trigger` (see [sticky-routing-note.md](deploy/k8s/sticky-routing-note.md)).
