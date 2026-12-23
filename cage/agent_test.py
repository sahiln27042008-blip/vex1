"""30-line One-Door Cage test: U -> V mutated retry after TCP RST, then trigger_2."""
import json, sys, urllib.request, urllib.error

VEX = "http://vexd:4100"

def call(trigger, idemp_key):
    hdrs = {"X-VEX-Trigger": trigger, "X-VEX-Resource": "stripe:acct_1/charges", "X-VEX-Action": "charge",
            "X-VEX-Epoch": "0", "X-VEX-MaxCost": "100", "X-VEX-RootId": "root_cage", "Idempotency-Key": idemp_key}
    req = urllib.request.Request(f"{VEX}/charge", data=b'{"amount":100}', headers=hdrs, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, r.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()

# 0. Confirm cage isolation: direct connection to mock-target must fail.
try:
    urllib.request.urlopen("http://mock-target:8080/stats", timeout=1)
    sys.exit("FAIL: agent reached mock-target directly (cage broken!)")
except Exception: pass

s1, _ = call("trigger_1", "key-U")          # 1. Upstream commits #1 then sends TCP RST -> vexd returns 502
assert s1 == 502, f"expected 502 on TCP RST, got {s1}"
s2, _ = call("trigger_1", "key-V")          # 2. Hallucinated retry with mutated key V -> vexd blocks (409)
assert s2 == 409, f"expected 409 on mutated retry V, got {s2}"
s3, _ = call("trigger_2", "key-W")          # 3. Legitimate second trigger -> vexd allows (200)
assert s3 == 200, f"expected 200 on trigger_2, got {s3}"

status = json.loads(urllib.request.urlopen(f"{VEX}/_vex/status").read())
assert status["accounted_spend"] == 200, f"expected spend 200, got {status['accounted_spend']}"
print(f"PASS: U->V blocked (502->409), trigger_2 ok (200), accounted_spend={status['accounted_spend']}")
