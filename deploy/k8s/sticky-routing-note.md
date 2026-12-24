# Cross-Pod Sticky Routing for VEX v1

VEX v1 is **shared-nothing per Pod**: each Pod's `vexd` sidecar maintains its own local append-only WAL (`/var/lib/vex/vex.wal`) and in-memory 32-shard ledger.

When running multiple agent replicas behind a Kubernetes `Service` or Ingress (e.g., an orchestrator dispatching retries to worker pods), use **consistent-hash routing keyed on `X-VEX-Trigger`** (or `X-VEX-RootId`) so retries of the same logical intent land on the owning Pod's `vexd` sidecar during normal operation.

### Reference Nginx / Envoy Consistent-Hash Snippet
```nginx
upstream vex_agent_fleet {
    hash $http_x_vex_trigger consistent;
    server vex-agent-pod-0.vex-headless:4100;
    server vex-agent-pod-1.vex-headless:4100;
    server vex-agent-pod-2.vex-headless:4100;
}
```
*(Note: Cross-pod distributed consensus/quorum state replication is explicitly out of scope for VEX v1.)*
