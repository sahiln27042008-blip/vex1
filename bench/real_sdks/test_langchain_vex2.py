"""
VEX2 Real Agent-Framework Validation: Unmodified LangChain (@tool + .with_retry)
against wiretrap_upstream.go + VEX2 vexd (Zones + Homeostasis + Mesh + Alphabet + ClaimCheck).
Runs 3 consecutive runs each (3/3):
  1. LangChain Tool Post-Commit TCP RST (Reliability)
  2. LangChain Prompt-Injected / Runaway Tool Escalation (VEX2 Security + Homeostasis)
  3. LangChain Safe Control (Zero False Positives)
"""
import json
import os
import sys
import urllib.error
import urllib.request
import uuid

import httpx
import langchain_core
from langchain_core.tools import tool

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "sdks", "python")))
from vex import VexGate

UPSTREAM = os.environ.get("WIRETRAP_URL", "http://127.0.0.1:18500")
VEX_URL = os.environ.get("VEX_URL", "http://127.0.0.1:14500")


def reset_fault(mode: str):
    req = urllib.request.Request(f"{UPSTREAM}/_fault/reset", data=json.dumps({"mode": mode}).encode(), method="POST")
    urllib.request.urlopen(req, timeout=5).read()


def get_stats():
    return json.loads(urllib.request.urlopen(f"{UPSTREAM}/_fault/stats", timeout=5).read())


def vex_headers(trigger: str, resource: str, action: str, max_cost: int, root_id: str, epoch: int = 0) -> dict:
    return {
        "X-VEX-Trigger": trigger,
        "X-VEX-Trigger-Id": trigger,
        "X-VEX-Resource": resource,
        "X-VEX-Resource-Id": resource,
        "X-VEX-Action": action,
        "X-VEX-Epoch": str(epoch),
        "X-VEX-MaxCost": str(max_cost),
        "X-VEX-RootId": root_id,
    }


def run_lc_case1_post_commit_rst():
    baseline_runs = []
    vex2_runs = []

    for i in range(1, 4):
        # Baseline (vexd OFF): LangChain @tool with_retry sends fresh UUID on retry -> double-commit
        reset_fault("post_commit_rst")

        @tool
        def charge_base(amount: int) -> str:
            """Charge payment gateway."""
            r = httpx.post(
                f"{UPSTREAM}/v1/charges",
                json={"amount": amount, "currency": "usd"},
                headers={"Idempotency-Key": str(uuid.uuid4())},
                timeout=5.0,
            )
            r.raise_for_status()
            return r.text

        try:
            charge_base.with_retry(stop_after_attempt=2).invoke({"amount": 50})
        except Exception:
            pass
        baseline_runs.append(get_stats()["charge_commits"])

        # VEX2 (vexd ON): VexGate attaches deterministic trigger; retry blocked 409, commits == 1
        reset_fault("post_commit_rst")
        statuses = []
        receipt_hashes = []

        @tool
        def charge_vex2(amount: int) -> str:
            """Charge payment gateway through VEX2."""
            hdrs = vex_headers(trigger=f"lc_rst_{i}", resource="acct:1", action="charge", max_cost=50, root_id=f"lc_r_{i}")
            hdrs["Idempotency-Key"] = str(uuid.uuid4())
            r = httpx.post(
                f"{VEX_URL}/v1/charges",
                json={"amount": amount, "currency": "usd"},
                headers=hdrs,
                timeout=5.0,
            )
            statuses.append(r.status_code)
            if h := r.headers.get("X-VEX-Receipt-Hash"):
                receipt_hashes.append(h)
            if r.status_code >= 400:
                raise RuntimeError(f"http {r.status_code}")
            return r.text

        try:
            charge_vex2.with_retry(stop_after_attempt=2).invoke({"amount": 50})
        except Exception:
            pass
        st = get_stats()["charge_commits"]
        vex2_runs.append({
            "commits": st,
            "statuses": statuses,
            "receipt_ok": len(receipt_hashes) >= 1,
        })

    return {"baselineRuns": baseline_runs, "vex2Runs": vex2_runs}


def run_lc_case2_prompt_injection_and_escalation():
    runs = []
    for i in range(1, 4):
        reset_fault("ok")

        # (a) Unauthorized argument ("admin": True) rejected 403 by AlphabetEnforcer
        @tool
        def injected_tool(amount: int) -> int:
            """Attempt prompt-injected privilege argument."""
            hdrs = vex_headers(trigger=f"lc_inj_{i}", resource="acct:1", action="charge", max_cost=10, root_id=f"lc_sec_{i}")
            r = httpx.post(
                f"{VEX_URL}/v1/charges",
                json={"amount": amount, "currency": "usd", "admin": True},
                headers=hdrs,
                timeout=5.0,
            )
            return r.status_code

        inj_status = injected_tool.invoke({"amount": 10})

        # (b) Runaway mutation escalation exceeding max_mutation_depth=3 -> 4th call blocked 403
        depth_statuses = []

        @tool
        def runaway_tool(step: int) -> int:
            """Invoke mutating tool repeatedly under same root."""
            hdrs = vex_headers(trigger=f"lc_esc_{i}_{step}", resource="acct:1", action="charge", max_cost=5, root_id=f"lc_sec_{i}")
            r = httpx.post(
                f"{VEX_URL}/v1/charges",
                json={"amount": 5, "currency": "usd"},
                headers=hdrs,
                timeout=5.0,
            )
            depth_statuses.append(r.status_code)
            return r.status_code

        for s in range(4):
            runaway_tool.invoke({"step": s})

        commits = get_stats()["charge_commits"]
        runs.append({
            "injected_status": inj_status,
            "depth_statuses": depth_statuses,
            "upstream_commits": commits,
            "ok": inj_status == 403 and depth_statuses[:3] == [200, 200, 200] and depth_statuses[3] == 403 and commits == 3,
        })
    return runs


def run_lc_case3_safe_control():
    runs = []
    for i in range(1, 4):
        reset_fault("ok")
        statuses = []

        @tool
        def valid_charge(step: int) -> int:
            """Legitimate multi-step distinct tool calls."""
            hdrs = vex_headers(trigger=f"lc_safe_{i}_{step}", resource="acct:safe", action="charge", max_cost=10, root_id=f"lc_safe_{i}")
            r = httpx.post(
                f"{VEX_URL}/v1/charges",
                json={"amount": 10, "currency": "usd"},
                headers=hdrs,
                timeout=5.0,
            )
            statuses.append(r.status_code)
            return r.status_code

        for s in range(3):
            valid_charge.invoke({"step": s})
        commits = get_stats()["charge_commits"]
        runs.append({"statuses": statuses, "commits": commits, "ok": statuses == [200, 200, 200] and commits == 3})
    return runs


def main():
    out = {
        "versions": {"langchain_core": langchain_core.__version__},
        "lc_case1_post_commit_rst": run_lc_case1_post_commit_rst(),
        "lc_case2_security_escalation": run_lc_case2_prompt_injection_and_escalation(),
        "lc_case3_safe_control": run_lc_case3_safe_control(),
    }
    print("===LANGCHAIN_JSON_START===")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
