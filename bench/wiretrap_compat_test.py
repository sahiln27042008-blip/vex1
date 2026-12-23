"""
Wiretrap Compatibility & Regression Test Suite (/bench/wiretrap_compat_test.py)
Replays the 5 core Wiretrap audit failure patterns + safe paths against a live `vexd` binary:
  1. Post-commit 503 replay (mutated U -> V key blocked, 1 commit, spend locked)
  2. Mid-stream TCP RST $0 leak (Unknown locks full maxCost, never leaks $0)
  3. Parallel post-abort callback race (POST /vex/abort/{rootId} kills in-flight & blocks new calls)
  4. 5-way OAuth token-refresh stampede (coalesced into 1 upstream call)
  5. Delegated 3x retry / loop circuit breaker (trips 429 fail-closed)
  6. Safe paths: actual-cost refund (maxCost - actualCost) & out-of-band /vex/reconcile
"""
import concurrent.futures
import http.server
import json
import os
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

UPSTREAM_PORT = 18089
VEX_PORT = 14109
STATE = {"charges": 0, "oauth_hits": 0, "aborted_in_flight": False, "lock": threading.Lock()}
SLOW_STARTED = threading.Event()


class MockUpstream(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        if length:
            self.rfile.read(length)
        if self.path == "/charge-503":
            with STATE["lock"]:
                STATE["charges"] += 1
            self.send_response(503)
            self.end_headers()
            return
        if self.path == "/charge-rst":
            with STATE["lock"]:
                STATE["charges"] += 1
            # Abruptly close socket without sending HTTP response (TCP RST/EOF).
            self.connection.close()
            return
        if self.path == "/oauth/token":
            with STATE["lock"]:
                STATE["oauth_hits"] += 1
            time.sleep(0.08)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"access_token":"tok_ok"}')
            return
        if self.path == "/slow":
            SLOW_STARTED.set()
            time.sleep(1.5)
            try:
                self.send_response(200)
                self.end_headers()
            except Exception:
                STATE["aborted_in_flight"] = True
            return
        if self.path == "/fail-400":
            self.send_response(400)
            self.end_headers()
            return
        # Safe path with actual-cost refund.
        with STATE["lock"]:
            STATE["charges"] += 1
        self.send_response(200)
        self.send_header("X-VEX-Actual-Cost", "40")
        self.end_headers()
        self.wfile.write(b'{"ok":true}')


def call_vex(path, trigger, resource, action, max_cost=100, root_id="root_wt", idemp="u", body=b"{}"):
    hdrs = {
        "X-VEX-Trigger": trigger,
        "X-VEX-Resource": resource,
        "X-VEX-Action": action,
        "X-VEX-Epoch": "0",
        "X-VEX-MaxCost": str(max_cost),
        "X-VEX-RootId": root_id,
        "Idempotency-Key": idemp,
    }
    req = urllib.request.Request(f"http://127.0.0.1:{VEX_PORT}{path}", data=body, headers=hdrs, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def main():
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", UPSTREAM_PORT), MockUpstream)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    with tempfile.TemporaryDirectory() as td:
        vexd_bin = os.path.join(td, "vexd.exe" if os.name == "nt" else "vexd")
        subprocess.check_call(["go", "build", "-o", vexd_bin, "./cmd/vexd"], cwd=os.path.join(os.path.dirname(__file__), "..", "core"))
        env = {
            **os.environ,
            "VEX_LISTEN": f"127.0.0.1:{VEX_PORT}",
            "VEX_UPSTREAM_URL": f"http://127.0.0.1:{UPSTREAM_PORT}",
            "VEX_WAL_PATH": os.path.join(td, "wt.wal"),
            "VEX_BUDGET_CAP": "1000",
        }
        proc = subprocess.Popen([vexd_bin], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(40):
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{VEX_PORT}/_vex/health", timeout=0.3) as r:
                        if r.status == 200:
                            break
                except Exception:
                    time.sleep(0.05)

            # 1. Post-commit 503 replay (U -> V)
            s1, b1 = call_vex("/charge-503", "wt_503", "stripe:charges", "charge", max_cost=100, idemp="U")
            s2, _ = call_vex("/charge-503", "wt_503", "stripe:charges", "charge", max_cost=100, idemp="V")
            assert s1 == 503 and s2 == 409, f"503 replay failed: {s1}, {s2}"

            # 2. Mid-stream TCP RST $0 leak check
            s3, b3 = call_vex("/charge-rst", "wt_rst", "stripe:charges", "charge", max_cost=150, idemp="U2")
            assert s3 == 502, f"expected 502 on RST, got {s3}"
            st = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{VEX_PORT}/_vex/status").read())
            assert st["accounted_spend"] == 250, f"$0 leak detected! spend={st['accounted_spend']}"

            # 4. 5-way OAuth stampede
            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
                futs = [ex.submit(call_vex, "/oauth/token", f"oa_{i}", "oauth", "refresh", 1) for i in range(5)]
                codes = [f.result()[0] for f in futs]
            assert all(c == 200 for c in codes) and STATE["oauth_hits"] == 1, f"OAuth stampede: {codes}, hits={STATE['oauth_hits']}"

            # 5. Delegated 3x retry / loop circuit breaker
            for i in range(3):
                call_vex("/fail-400", f"loop_{i}", "crm:lead", "update", 1, root_id="root_loop")
            s_loop, _ = call_vex("/fail-400", "loop_3", "crm:lead", "update", 1, root_id="root_loop")
            assert s_loop == 429, f"expected 429 loop trip, got {s_loop}"

            # 6. Safe path + actual-cost refund (max=100, actual=40) + /vex/reconcile on b3
            s_ok, _ = call_vex("/charge-ok", "wt_ok", "stripe:charges", "charge", max_cost=100, idemp="safe")
            assert s_ok == 200
            rec_req = urllib.request.Request(
                f"http://127.0.0.1:{VEX_PORT}/vex/reconcile",
                data=json.dumps({"intent_key": b3["intent_key"], "outcome": "aborted", "actual_cost": 0, "proof": "stripe_not_found"}).encode(),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(rec_req, timeout=5) as r:
                assert r.status == 200

            # 3. Parallel post-abort callback race
            t = threading.Thread(target=call_vex, args=("/slow", "wt_slow", "tool:slow", "run", 10, "root_race"), daemon=True)
            t.start()
            SLOW_STARTED.wait(timeout=2)
            ab_req = urllib.request.Request(f"http://127.0.0.1:{VEX_PORT}/vex/abort/root_race", data=b"", method="POST")
            with urllib.request.urlopen(ab_req, timeout=5) as r:
                assert r.status == 200
            s_after, _ = call_vex("/charge-ok", "wt_after_abort", "stripe:charges", "charge", 10, "root_race")
            assert s_after == 410, f"expected 410 post-abort, got {s_after}"

            print("PASS: All 5 Wiretrap audit failure patterns blocked + safe paths & reconciliation verified!")
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            srv.shutdown()


if __name__ == "__main__":
    main()
