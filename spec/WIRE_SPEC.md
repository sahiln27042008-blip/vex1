# VEX Narrow-Waist Wire Specification (`WIRE_SPEC.md`)

**Version:** 0.1 (Step 0)  
**Transport:** HTTP/1.1 & HTTP/2 reverse/forward proxy (`vexd` on `:4100` or Unix domain socket)  
**Formal Kernel:** [`Envelope.tla`](./Envelope.tla) ([`Envelope.cfg`](./Envelope.cfg))

---

## 1. The Narrow-Waist Contract

Every outbound tool, API, or payment call leaving an agent's execution cage MUST pass through `vexd` and carry the 6 Narrow-Waist headers below. `vexd` **ignores** agent-generated idempotency keys (`Idempotency-Key`, `X-Request-Id`, UUIDs) and derives its own deterministic intent key from the causal envelope.

| Header | Required | Type / Format | Semantics |
|---|---|---|---|
| `X-VEX-Trigger` | Yes | String | Causal trigger identifier (e.g. `turn_001:step_2`). Distinguishes legitimate new triggers from retries. |
| `X-VEX-Resource` | Yes | String | Target resource / endpoint / account (e.g. `stripe:acct_123/charges`). |
| `X-VEX-Action` | Yes | String | Semantic action verb (e.g. `charge`, `post_message`, `write_row`). |
| `X-VEX-Epoch` | Yes | `uint64` | Monotonic fencing epoch. Requests with `epoch < currentEpoch` are rejected (`409 Conflict`). |
| `X-VEX-MaxCost` | Yes | `uint64` | Worst-case cost units (e.g. cents or micro-dollars) escrowed before dispatch. |
| `X-VEX-RootId` | Yes | String | Root execution / trace identifier for budget accounting and apoptosis (`RootAbort`). |

### Optional Routing Header
- `X-VEX-Target`: Upstream base URL when operating as a single-door gateway (or configured via `VEX_UPSTREAM_URL`).

---

## 2. Canonical Intent Key

`vexd` computes the deterministic 256-bit intent key:

```
IntentKey = SHA256( trigger + "\x00" + resource + "\x00" + action + "\x00" + uint64_le(epoch) )
```

Null-byte (`\x00`) framing prevents boundary collisions between fields. Agent-supplied UUIDs or `Idempotency-Key` headers are stripped or ignored for deduplication.

---

## 3. 5-State Machine & Failure Semantics

```
Init ──[Reserve]──▶ Escrow(reserved) ──[TargetCommit + 2xx/4xx]──▶ Committed(actual)
                          │
                          └──[NetworkRST / 503 / 504]──▶ Unknown(reserved)
```

1. **Before Dispatch (`Reserve`)**:
   - Reject (`410 Gone`) if `RootId` is `Aborted` (Apoptosis).
   - Reject (`409 Conflict`) if `X-VEX-Epoch < currentEpoch` (Epoch Fencing).
   - Reject (`409 Conflict`) if `IntentKey` is already `Escrow`, `Committed`, or `Unknown` (At-Most-Once).
   - Reject (`402 Payment Required`) if `accountedSpend + MaxCost > budgetCap` (Hard Economic Ceiling).
   - Atomically append `Escrow(MaxCost)` to the local WAL (`fsync`) **before** opening the upstream TCP connection.
2. **Upstream Failure (`NetworkRST`, `503`, `504`, EOF)**:
   - Transition `IntentKey` to `Unknown(MaxCost)` and `fsync` to WAL.
   - **NEVER auto-retry.**
   - **NEVER release `MaxCost` back to `$0`.** Quarantined spend remains counted against `budgetCap`.
   - Return `502 Bad Gateway` (or `504`) to the agent.
3. **Upstream Success (`2xx`, deterministic `4xx`)**:
   - Transition `IntentKey` to `Committed(actualCost)` (with `actualCost <= MaxCost`, defaulting to `MaxCost` if no `X-VEX-ActualCost` header is returned) and `fsync` to WAL.
   - Stream response body zero-copy (`io.Copy` / `http.Flusher`) to preserve SSE/chunked TTFT.
4. **Root Abort (`POST /_vex/abort`)**:
   - Marks `RootId` as `Aborted`, increments `epoch`, persists to WAL, and blocks all subsequent `Reserve` calls.
