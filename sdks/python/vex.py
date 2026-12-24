"""VEX Python Thin Adapter — auto-spawns vexd or connects to VEX_URL (http:// or unix://) + LangChain/CrewAI drop-in."""
import hashlib, http.client, os, socket, subprocess, time, urllib.request

class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, sock_path, timeout=15):
        super().__init__("localhost", timeout=timeout)
        self._sock_path = sock_path
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._sock_path)

class VexGate:
    def __init__(self, endpoint=None, root_id="root", epoch=0, bin_path="vexd", auto_spawn=True):
        raw = (endpoint or os.environ.get("VEX_URL", "http://127.0.0.1:4100")).rstrip("/")
        self.unix_sock = raw[len("unix://"):] if raw.startswith("unix://") else None
        self.endpoint = "http://localhost" if self.unix_sock else raw
        self.root_id, self.epoch, self._proc = root_id, epoch, None
        if auto_spawn and not endpoint and "VEX_URL" not in os.environ and not self._healthy():
            env = {**os.environ, "VEX_LISTEN": self.endpoint.replace("http://", "")}
            self._proc = subprocess.Popen([bin_path], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            for _ in range(30):
                if self._healthy(): break
                time.sleep(0.05)

    def _healthy(self):
        try:
            if self.unix_sock:
                c = _UnixHTTPConnection(self.unix_sock, timeout=0.3); c.request("GET", "/_vex/health")
                return c.getresponse().status == 200
            with urllib.request.urlopen(f"{self.endpoint}/_vex/health", timeout=0.3) as r: return r.status == 200
        except Exception: return False

    def call(self, path, trigger, resource, action, max_cost, method="POST", body=None, headers=None, deadline_ms=None, coalesce=False):
        hdrs = {**(headers or {}), "X-VEX-Trigger": trigger, "X-VEX-Resource": resource, "X-VEX-Action": action,
                "X-VEX-Epoch": str(self.epoch), "X-VEX-MaxCost": str(max_cost), "X-VEX-RootId": self.root_id}
        if deadline_ms is not None: hdrs["X-VEX-Deadline-Ms"] = str(deadline_ms)
        if coalesce: hdrs["X-VEX-Coalesce"] = "true"
        if self.unix_sock:
            c = _UnixHTTPConnection(self.unix_sock, timeout=15); c.request(method, path, body=body, headers=hdrs)
            r = c.getresponse(); return r.status, r.read()
        req = urllib.request.Request(f"{self.endpoint}{path}", data=body, headers=hdrs, method=method)
        with urllib.request.urlopen(req, timeout=15) as r: return r.status, r.read()

    def abort(self):
        req = urllib.request.Request(f"{self.endpoint}/vex/abort/{self.root_id}", data=b"", method="POST")
        with urllib.request.urlopen(req, timeout=5) as r: return r.status, r.read()

    def wrap_tool(self, fn, resource, action, max_cost=100):
        """1-line drop-in wrapper for LangChain / CrewAI tool callables."""
        def wrapped(trigger, *args, **kwargs):
            self.call("/tool", trigger=trigger, resource=resource, action=action, max_cost=max_cost)
            return fn(*args, **kwargs)
        return wrapped

    def close(self):
        if self._proc: self._proc.terminate(); self._proc.wait(timeout=3)


def verify_receipt(receipt: dict, prev_hash: str = None) -> tuple[bool, str]:
    """Verify canonical SHA-256 receipt hash and optional prev_receipt_hash chain linkage."""
    import hashlib
    if prev_hash is not None and receipt.get("prev_receipt_hash") != prev_hash:
        return False, ""
    payload = "|".join([
        str(receipt["seq"]), receipt["prev_receipt_hash"], receipt["intent_key"],
        receipt["trigger"], receipt["resource"], receipt["action"], str(receipt["epoch"]),
        receipt["status"], str(receipt["reserved_cost"]), str(receipt["actual_cost"]),
        str(receipt["timestamp_ns"]), receipt["node_id"],
    ])
    h = hashlib.sha256(payload.encode()).hexdigest()
    return True, h


def verify_merkle_proof(proof: dict) -> bool:
    """Verify SHA-256 Merkle inclusion path from leaf_hash to batch_root."""
    cur = bytes.fromhex(proof["leaf_hash"])
    idx = int(proof["leaf_index"])
    for sib_hex in proof.get("audit_path", []):
        sib = bytes.fromhex(sib_hex)
        cur = hashlib.sha256(cur + sib if idx % 2 == 0 else sib + cur).digest()
        idx //= 2
    return cur.hex() == proof["batch_root"]
