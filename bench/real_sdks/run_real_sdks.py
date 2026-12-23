"""
Step 5 Orchestrator: Real-SDK End-to-End Validation (Baseline FAIL 3/3 vs. VEX PASS 3/3)
Exports:
  - /bench/real_sdks/step5_real_sdk_report.json
  - /bench/real_sdks/step5_real_sdk_table.md
"""
import json
import os
import subprocess
import tempfile
import time
import urllib.request

UP_PORT = 18500
VEX_PORT = 14500


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    core_dir = os.path.abspath(os.path.join(here, "..", "..", "core"))
    node_dir = os.path.join(here, "node")
    venv_py = os.path.join(here, ".venv", "Scripts", "python.exe" if os.name == "nt" else "bin/python")

    with tempfile.TemporaryDirectory() as td:
        ext = ".exe" if os.name == "nt" else ""
        up_bin = os.path.join(td, f"wiretrap_upstream{ext}")
        vexd_bin = os.path.join(td, f"vexd{ext}")

        subprocess.check_call(["go", "build", "-o", up_bin, os.path.join(here, "wiretrap_upstream.go")], cwd=core_dir)
        subprocess.check_call(["go", "build", "-o", vexd_bin, "./cmd/vexd"], cwd=core_dir)

        up_proc = subprocess.Popen([up_bin, "--listen", f"127.0.0.1:{UP_PORT}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        vex_env = {
            **os.environ,
            "VEX_LISTEN": f"127.0.0.1:{VEX_PORT}",
            "VEX_UPSTREAM_URL": f"http://127.0.0.1:{UP_PORT}",
            "VEX_WAL_PATH": os.path.join(td, "step5.wal"),
            "VEX_BUDGET_CAP": "100000",
        }
        vex_proc = subprocess.Popen([vexd_bin], env=vex_env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        try:
            for _ in range(40):
                try:
                    if urllib.request.urlopen(f"http://127.0.0.1:{VEX_PORT}/_vex/health", timeout=0.3).status == 200:
                        break
                except Exception:
                    time.sleep(0.05)

            run_env = {**os.environ, "WIRETRAP_URL": f"http://127.0.0.1:{UP_PORT}", "VEX_URL": f"http://127.0.0.1:{VEX_PORT}"}
            node_out = subprocess.check_output(["npx.cmd" if os.name == "nt" else "npx", "tsx", "test_node_sdks.ts"], cwd=node_dir, env=run_env, text=True)
            node_res = json.loads(node_out)

            py_out = subprocess.check_output([venv_py, os.path.join(here, "test_python_sdks.py")], env=run_env, text=True)
            py_json = py_out.split("===JSON_START===")[-1].strip()
            py_res = json.loads(py_json)
        finally:
            vex_proc.terminate()
            up_proc.terminate()
            vex_proc.wait(timeout=5)
            up_proc.wait(timeout=5)

    # Assertions: Baseline FAIL 3/3 vs VEX PASS 3/3 across all 5 cases
    assert all(c >= 2 for c in node_res["case1"]["baselineRuns"]), f"Case 1 baseline unexpected: {node_res['case1']}"
    assert all(r["commits"] == 1 and r["receipt_ok"] for r in node_res["case1"]["vexRuns"]), f"Case 1 VEX failed: {node_res['case1']}"

    assert all(r["client_accounted_spend"] == 0.0 and r["upstream_billed_tokens"] > 0 for r in py_res["case2"]["baselineRuns"]), f"Case 2 baseline unexpected: {py_res['case2']}"
    assert all(r["accounted_spend_delta"] == 100 and r["has_unknown_quarantine"] for r in py_res["case2"]["vexRuns"]), f"Case 2 VEX failed: {py_res['case2']}"

    assert all(c >= 2 for c in py_res["case3"]["baselineRuns"]), f"Case 3 baseline unexpected: {py_res['case3']}"
    assert all(r["t1_status"] == 409 and r["commits_after_t1"] == 1 and r["t2_status"] == 200 and r["commits_after_t2"] == 2 for r in py_res["case3"]["vexRuns"]), f"Case 3 VEX failed: {py_res['case3']}"

    assert all(h == 5 for h in node_res["case4"]["baselineHits"]), f"Case 4 baseline unexpected: {node_res['case4']}"
    assert all(h == 1 for h in node_res["case4"]["vexHits"]), f"Case 4 VEX failed: {node_res['case4']}"

    assert all(r["ok"] and r["receipt_ok"] for r in node_res["case5"]), f"Case 5 safe path failed: {node_res['case5']}"

    report = {
        "sdk_versions": {**node_res["versions"], **py_res["versions"]},
        "case1_openai_node_503": node_res["case1"],
        "case2_litellm_midstream_rst": py_res["case2"],
        "case3_langgraph_tool_retry": py_res["case3"],
        "case4_mcp_ts_oauth_stampede": node_res["case4"],
        "case5_openai_node_safe_sse": node_res["case5"],
    }
    with open(os.path.join(here, "step5_real_sdk_report.json"), "w") as f:
        json.dump(report, f, indent=2)

    table_md = "\n".join([
        "# Step 5: Real-SDK End-to-End Evaluation (3/3 Runs Each)",
        "",
        "| Case | Production SDK | Fault Injected | Baseline (`vexd` OFF) | Protected (`vexd` ON) |",
        "|---|---|---|---|---|",
        f"| 1 | `openai-node` ({node_res['versions']['openai']}) | Post-commit `503` | FAIL 3/3 (commits={node_res['case1']['baselineRuns']}) | PASS 3/3 (commits={[r['commits'] for r in node_res['case1']['vexRuns']]}, signed receipt) |",
        f"| 2 | `litellm` ({py_res['versions']['litellm']}) | Mid-stream `TCP RST` | FAIL 3/3 (client spend=$0) | PASS 3/3 (escrow={[r['accounted_spend_delta'] for r in py_res['case2']['vexRuns']]}, `Unknown`) |",
        f"| 3 | `langgraph` ({py_res['versions']['langgraph']}) | Post-commit `TCP RST` | FAIL 3/3 (commits={py_res['case3']['baselineRuns']}) | PASS 3/3 (`t1`={[r['commits_after_t1'] for r in py_res['case3']['vexRuns']]}, `t2`={[r['commits_after_t2'] for r in py_res['case3']['vexRuns']]}) |",
        f"| 4 | `@modelcontextprotocol/sdk` ({node_res['versions']['mcp_sdk']}) | 5-way OAuth stampede | FAIL 3/3 (hits={node_res['case4']['baselineHits']}) | PASS 3/3 (hits={node_res['case4']['vexHits']}) |",
        f"| 5 | `openai-node` (SSE stream) | None (Safe Control) | — | VERIFIED SAFE 3/3 (100% chunks + Ed25519 receipts) |",
        "",
    ])
    with open(os.path.join(here, "step5_real_sdk_table.md"), "w") as f:
        f.write(table_md)

    print(table_md)
    print("PASS: All 5 Real-SDK cases verified (Baseline FAIL 3/3 vs VEX PASS 3/3)!")


if __name__ == "__main__":
    main()

