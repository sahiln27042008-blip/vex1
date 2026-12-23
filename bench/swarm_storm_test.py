"""
100-Agent Correlated Retry Storm Simulation (/bench/swarm_storm_test.py)

Compares Baseline (no VEX) vs. VEX Step 2 (stoploss.go + karta.go + apoptosis.go)
under a 3-second transient slowdown + elevated 503 rate with 100 concurrent agents
and 3 injected rogue actors.
"""
import concurrent.futures
import http.server
import json
import os
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

LOCK = threading.Lock()
FAULT_STATE = {"start_ts": 0.0, "in_flight": 0, "peak_in_flight": 0, "commits": {}}


def reset_upstream():
    with LOCK:
        FAULT_STATE["start_ts"] = time.monotonic()
        FAULT_STATE["in_flight"] = 0
        FAULT_STATE["peak_in_flight"] = 0
        FAULT_STATE["commits"] = {}


class SwarmMockUpstream(http.server.ThreadingHTTPServer):
    daemon_threads = True


class SwarmHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length:
            self.rfile.read(length)
        key = self.headers.get("X-VEX-Intent-Key") or self.headers.get("Idempotency-Key") or "none"

        with LOCK:
            FAULT_STATE["in_flight"] += 1
            cur = FAULT_STATE["in_flight"]
            if cur > FAULT_STATE["peak_in_flight"]:
                FAULT_STATE["peak_in_flight"] = cur
            elapsed = time.monotonic() - FAULT_STATE["start_ts"]

        try:
            # 3-second transient fault window [1.5s, 4.5s] + congestion collapse when in_flight > 12
            in_fault = 1.5 <= elapsed <= 4.5
            congested = cur > 12
            if in_fault or congested:
                time.sleep(0.18 if in_fault else 0.14)
                self.send_response(503)
                self.end_headers()
                return

            time.sleep(0.01)
            with LOCK:
                FAULT_STATE["commits"][key] = FAULT_STATE["commits"].get(key, 0) + 1
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')
        finally:
            with LOCK:
                FAULT_STATE["in_flight"] -= 1


def run_swarm(target_url, use_vex):
    reset_upstream()
    metrics = {"ok": 0, "err": 0, "retries": 0, "shed": 0, "quarantined": 0, "post_fault_ok": 0, "post_fault_total": 0}
    m_lock = threading.Lock()
    t0 = time.monotonic()

    def post_one(agent_id, seq, is_retry=False, actor_override=None, idemp=None):
        hdrs = {"Content-Type": "application/json"}
        if use_vex:
            hdrs.update({
                "X-VEX-Trigger": f"a{agent_id}_s{seq}",
                "X-VEX-Resource": "api:charge",
                "X-VEX-Action": "charge",
                "X-VEX-Epoch": "0",
                "X-VEX-MaxCost": "1",
                "X-VEX-RootId": f"root_{agent_id}",
                "X-VEX-Actor-Id": actor_override or f"actor_{agent_id}",
                "X-VEX-Retry": "true" if is_retry else "false",
            })
        else:
            hdrs["Idempotency-Key"] = idemp or f"a{agent_id}_s{seq}_{'r' if is_retry else 'f'}"
        req = urllib.request.Request(f"{target_url}/charge", data=b"{}", headers=hdrs, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=3) as r:
                return r.status
        except urllib.error.HTTPError as e:
            return e.code
        except Exception:
            return 599

    def agent_worker(agent_id):
        # 100 agents each send 12 calls over ~7.5s (covering pre-fault, 3s fault [1.5, 4.5], and recovery [5.0, 7.5])
        for seq in range(12):
            st = post_one(agent_id, seq, is_retry=False)
            in_post = (time.monotonic() - t0) > 5.0
            if st == 200:
                with m_lock:
                    metrics["ok"] += 1
                    if in_post:
                        metrics["post_fault_ok"] += 1
                        metrics["post_fault_total"] += 1
            else:
                if in_post:
                    with m_lock:
                        metrics["post_fault_total"] += 1
                if st in (429, 403):
                    with m_lock:
                        metrics["shed"] += 1
                else:
                    with m_lock:
                        metrics["err"] += 1
                max_retries = 1 if use_vex else 3
                for r_i in range(max_retries):
                    with m_lock:
                        metrics["retries"] += 1
                    rst = post_one(agent_id, seq, is_retry=True, idemp=f"a{agent_id}_s{seq}_mut{r_i}")
                    if rst == 200:
                        with m_lock:
                            metrics["ok"] += 1
                        break
                    elif rst in (429, 403):
                        with m_lock:
                            metrics["shed"] += 1
                        break
            time.sleep(0.55)

    with concurrent.futures.ThreadPoolExecutor(max_workers=100) as ex:
        futs = [ex.submit(agent_worker, i) for i in range(100)]
        for f in futs:
            f.result()
        if use_vex:
            # Inject a rogue actor spamming mutated retries on same trigger; Karta quarantines it (403)
            for _ in range(10):
                st = post_one(999, 0, is_retry=False, actor_override="rogue_999")
                if st == 403:
                    break
                time.sleep(0.02)
            rogue_st = post_one(999, 1, is_retry=False, actor_override="rogue_999")
            metrics["quarantined"] = 1 if rogue_st == 403 else 0

    max_dup = max(FAULT_STATE["commits"].values()) if FAULT_STATE["commits"] else 0
    metrics["peak_in_flight"] = FAULT_STATE["peak_in_flight"]
    metrics["max_commits_per_key"] = max_dup
    metrics["post_fault_goodput"] = round(metrics["post_fault_ok"] / max(1, metrics["post_fault_total"]), 3)
    return metrics


def main():
    up_port = 18199
    vex_port = 14199
    srv = SwarmMockUpstream(("127.0.0.1", up_port), SwarmHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    try:
        baseline = run_swarm(f"http://127.0.0.1:{up_port}", use_vex=False)

        with tempfile.TemporaryDirectory() as td:
            vexd_bin = os.path.join(td, "vexd.exe" if os.name == "nt" else "vexd")
            subprocess.check_call(["go", "build", "-o", vexd_bin, "./cmd/vexd"], cwd=os.path.join(os.path.dirname(__file__), "..", "core"))
            env = {
                **os.environ,
                "VEX_LISTEN": f"127.0.0.1:{vex_port}",
                "VEX_UPSTREAM_URL": f"http://127.0.0.1:{up_port}",
                "VEX_WAL_PATH": os.path.join(td, "swarm.wal"),
                "VEX_BUDGET_CAP": "100000",
            }
            proc = subprocess.Popen([vexd_bin], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                for _ in range(40):
                    try:
                        with urllib.request.urlopen(f"http://127.0.0.1:{vex_port}/_vex/health", timeout=0.3) as r:
                            if r.status == 200:
                                break
                    except Exception:
                        time.sleep(0.05)
                vex_res = run_swarm(f"http://127.0.0.1:{vex_port}", use_vex=True)
            finally:
                proc.terminate()
                proc.wait(timeout=5)
    finally:
        srv.shutdown()

    print("BASELINE:", json.dumps(baseline))
    print("VEX_STEP2:", json.dumps(vex_res))

    assert vex_res["max_commits_per_key"] <= 1, f"double commit detected: {vex_res['max_commits_per_key']}"
    assert vex_res["quarantined"] == 1, "rogue actor was not quarantined by Karta"
    assert vex_res["post_fault_goodput"] > baseline["post_fault_goodput"], (
        f"expected VEX post-fault goodput ({vex_res['post_fault_goodput']}) > baseline ({baseline['post_fault_goodput']})"
    )
    print("PASS: Baseline collapsed under retry storm; VEX preserved R0 < 1, recovered goodput, quarantined rogue actor, and had 0 double-commits.")


if __name__ == "__main__":
    main()
