# VEX2 Real-SDK End-to-End Evaluation (3/3 Runs Each)

| Case | Production SDK / Framework | Fault Injected | Baseline (`vexd` OFF) | Protected (`vexd` VEX2 ON) |
|---|---|---|---|---|
| 1 | `openai-node` (^7.82.1) | Post-commit `503` | FAIL 3/3 (commits=[3, 3, 3]) | PASS 3/3 (commits=[1, 1, 1], signed receipt) |
| 2 | `litellm` (installed) | Mid-stream `TCP RST` | FAIL 3/3 (client spend=$0) | PASS 3/3 (escrow=[100, 100, 100], `Unknown`) |
| 3 | `langgraph` (installed) | Post-commit `TCP RST` | FAIL 3/3 (commits=[2, 2, 2]) | PASS 3/3 (`t1`=[1, 1, 1], `t2`=[2, 2, 2]) |
| 4 | `@modelcontextprotocol/sdk` (^1.32.3) | 5-way OAuth stampede | FAIL 3/3 (hits=[5, 5, 5]) | PASS 3/3 (hits=[1, 1, 1]) |
| 5 | `openai-node` (SSE stream) | None (Safe Control) | — | VERIFIED SAFE 3/3 (100% chunks + Ed25519 receipts) |
| 6 | `langchain-core` (1.9.6) | Post-commit `TCP RST` | FAIL 3/3 (commits=[2, 2, 2]) | PASS 3/3 (commits=[1, 1, 1], signed receipt) |
| 7 | `langchain-core` (1.9.6) | Prompt-injected arg + `max_depth=3` | — | PASS 3/3 (`403` fail-closed, 0 leaked commits) |
| 8 | `langchain-core` (1.9.6) | None (Safe Control) | — | VERIFIED SAFE 3/3 (3/3 steps `200`, 0 false positives) |
