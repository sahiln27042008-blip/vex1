import json
import os
import sys
import urllib.error
import urllib.request
import uuid

import httpx
import langchain_core
import langgraph
import litellm
from langchain_core.tools import tool
from langgraph.graph import END, START, StateGraph
from typing_extensions import TypedDict

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "sdks", "python")))
from vex import VexGate

UPSTREAM = os.environ.get("WIRETRAP_URL", "http://127.0.0.1:18500")
VEX_URL = os.environ.get("VEX_URL", "http://127.0.0.1:14500")


def reset_fault(mode: str):
    req = urllib.request.Request(f"{UPSTREAM}/_fault/reset", data=json.dumps({"mode": mode}).encode(), method="POST")
    urllib.request.urlopen(req, timeout=5).read()


def get_stats():
    return json.loads(urllib.request.urlopen(f"{UPSTREAM}/_fault/stats", timeout=5).read())


def get_vex_status():
    return json.loads(urllib.request.urlopen(f"{VEX_URL}/_vex/status", timeout=5).read())


def run_case2_litellm():
    baseline_runs = []
    vex_runs = []
    for i in range(1, 4):
        # Baseline: litellm stream=True hits mid-stream TCP RST -> logs $0 / drops cost accounting
        reset_fault("mid_stream_rst")
        base_spend = 0.0
        try:
            resp = litellm.completion(
                model="openai/gpt-4o",
                messages=[{"role": "user", "content": f"c2_base_{i}"}],
                api_base=f"{UPSTREAM}/v1",
                api_key="sk-test",
                stream=True,
                num_retries=0,
            )
            for _ in resp:
                pass
        except Exception:
            pass
        st_b = get_stats()
        baseline_runs.append({"upstream_billed_tokens": st_b["billed_tokens"], "client_accounted_spend": base_spend})

        # VEX: litellm routed through vexd holds full pessimistic escrow (maxCost=100) in Unknown
        reset_fault("mid_stream_rst")
        before_spend = get_vex_status()["accounted_spend"]
        try:
            resp = litellm.completion(
                model="openai/gpt-4o",
                messages=[{"role": "user", "content": f"c2_vex_{i}"}],
                api_base=f"{VEX_URL}/v1",
                api_key="sk-test",
                stream=True,
                num_retries=0,
                extra_headers={
                    "X-VEX-Trigger": f"c2_vex_{i}",
                    "X-VEX-Resource": "openai:chat",
                    "X-VEX-Action": "complete",
                    "X-VEX-Epoch": "0",
                    "X-VEX-MaxCost": "100",
                    "X-VEX-RootId": f"r_c2_{i}",
                },
            )
            for _ in resp:
                pass
        except Exception:
            pass
        status = get_vex_status()
        delta_spend = status["accounted_spend"] - before_spend
        has_unknown = any(e["status"] == "Unknown" and e["reserved"] == 100 for e in status["entries"].values())
        vex_runs.append({"accounted_spend_delta": delta_spend, "has_unknown_quarantine": has_unknown})

    return {"baselineRuns": baseline_runs, "vexRuns": vex_runs}


class GraphState(TypedDict):
    trigger: str
    attempts: int
    status: int


def run_case3_langgraph():
    baseline_runs = []
    vex_runs = []

    for i in range(1, 4):
        # Baseline: LangGraph tool node retries with fresh UUID on TCP RST -> duplicate commits (>= 2)
        reset_fault("post_commit_rst")

        @tool
        def base_charge_tool(trigger: str) -> int:
            """Execute a charge against the upstream payment API."""
            for _ in range(2):
                try:
                    r = httpx.post(
                        f"{UPSTREAM}/v1/charges",
                        json={"amount": 100},
                        headers={"Idempotency-Key": str(uuid.uuid4())},
                        timeout=3.0,
                    )
                    return r.status_code
                except Exception:
                    continue
            return 599

        def base_node(state: GraphState):
            st = base_charge_tool.invoke({"trigger": state["trigger"]})
            return {"attempts": state["attempts"] + 1, "status": st}

        gb = StateGraph(GraphState)
        gb.add_node("charge", base_node)
        gb.add_edge(START, "charge")
        gb.add_edge("charge", END)
        gb.compile().invoke({"trigger": f"c3_base_{i}", "attempts": 0, "status": 0})
        baseline_runs.append(get_stats()["charge_commits"])

        # VEX: LangGraph tool node wrapped with VexGate -> 1 commit (409 on replay), trigger_2 -> 200
        reset_fault("post_commit_rst")
        gate = VexGate(endpoint=VEX_URL, root_id=f"r_c3_{i}", epoch=0, auto_spawn=False)

        @tool
        def vex_charge_tool(trigger: str) -> int:
            """Execute a charge through the VEX Smart Door."""
            last_code = 0
            for _ in range(2):
                try:
                    st, _ = gate.call(
                        "/v1/charges",
                        trigger=trigger,
                        resource="stripe:charges",
                        action="charge",
                        max_cost=100,
                        body=b'{"amount":100}',
                        headers={"Idempotency-Key": str(uuid.uuid4())},
                    )
                    last_code = st
                    return st
                except urllib.error.HTTPError as e:
                    last_code = e.code
                    if e.code == 409:
                        return 409
            return last_code

        def vex_node(state: GraphState):
            st = vex_charge_tool.invoke({"trigger": state["trigger"]})
            return {"attempts": state["attempts"] + 1, "status": st}

        gv = StateGraph(GraphState)
        gv.add_node("charge", vex_node)
        gv.add_edge(START, "charge")
        gv.add_edge("charge", END)
        app = gv.compile()
        res1 = app.invoke({"trigger": f"c3_vex_{i}_t1", "attempts": 0, "status": 0})
        commits_after_t1 = get_stats()["charge_commits"]
        res2 = app.invoke({"trigger": f"c3_vex_{i}_t2", "attempts": 0, "status": 0})
        commits_after_t2 = get_stats()["charge_commits"]
        vex_runs.append({
            "t1_status": res1["status"],
            "commits_after_t1": commits_after_t1,
            "t2_status": res2["status"],
            "commits_after_t2": commits_after_t2,
        })

    return {"baselineRuns": baseline_runs, "vexRuns": vex_runs}


if __name__ == "__main__":
    out = {
        "versions": {
            "litellm": getattr(litellm, "__version__", "installed"),
            "langchain_core": getattr(langchain_core, "__version__", "installed"),
            "langgraph": getattr(langgraph, "__version__", "installed"),
            "httpx": getattr(httpx, "__version__", "installed"),
        },
        "case2": run_case2_litellm(),
        "case3": run_case3_langgraph(),
    }
    print("===JSON_START===")
    print(json.dumps(out, indent=2))

