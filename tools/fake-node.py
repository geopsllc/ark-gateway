#!/usr/bin/env python3
"""A stand-in for the node's webhook server: sends the public testnet's real blocks as the node's
webhooks would, and passes /rpc and /rest through to it. --drop N skips every Nth block, --twice sends each block twice, --delay S is late.
--replay A B plays blocks A..B again, one every 2 s, hiding the ones that have not come yet.
--new ADDRESS R N hides a validator until one block after R, and its name until one after N; --silent sends no webhooks."""

import argparse, json, secrets, threading, time, urllib.error, urllib.request, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ap = argparse.ArgumentParser()
ap.add_argument("--port", type=int, default=4004)
ap.add_argument("--rest", default="https://testnet.mainsailhq.com/api")
ap.add_argument("--drop", type=int, default=0)
ap.add_argument("--twice", action="store_true")
ap.add_argument("--delay", type=float, default=0)
ap.add_argument("--rpc", default="https://testnet.mainsailhq.com/rpc/api")
ap.add_argument("--replay", type=int, nargs=2)
ap.add_argument("--new", nargs=3)
ap.add_argument("--silent", action="store_true")
A = ap.parse_args()
hooks = []
cap = A.replay[0] - 1 if A.replay else None  # newest block shown

class H(BaseHTTPRequestHandler):
    def out(self, code, v=None):
        b = json.dumps(v).encode() if v is not None else b""
        self.send_response(code); self.send_header("content-type", "application/json"); self.send_header("content-length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        if self.path.startswith("/rest"): return self.out(*self.rest(self.path[5:]))
        self.out(200, {"data": [{k: v for k, v in h.items() if k != "token"} for h in hooks]})
    def rest(self, p):
        if cap and p == "/blockchain":
            v = raw(p); v["data"]["block"]["number"] = cap; return 200, v
        if cap and p.startswith("/rounds?limit=100&page="):  # newest first, as of then
            behind = (raw("/blockchain")["data"]["block"]["number"] - cap) // 53 // 100
            p = "/rounds?limit=100&page=" + str(int(p.split("=")[-1]) + behind)
        try: v = raw(p)
        except urllib.error.HTTPError as e: return e.code, {}
        if cap and p.startswith("/blocks?number"): v["data"] = [b for b in v["data"] if b["number"] <= cap]
        if A.new and p.startswith("/validators"):
            who, reg, name = A.new[0], int(A.new[1]), int(A.new[2])
            v["data"] = [w for w in v["data"] if w["address"] != who or cap > reg]
            for w in v["data"]:
                if w["address"] == who and cap <= name: w["attributes"].pop("username", None)
        return 200, v
    def rpc(self, q):
        if cap and q["method"] == "eth_blockNumber": return {"id": q["id"], "jsonrpc": "2.0", "result": hex(cap)}
        if cap and q["method"] == "eth_getBlockByNumber" and int(q["params"][0], 16) > cap: return {"id": q["id"], "jsonrpc": "2.0", "result": None}
        r = urllib.request.Request(A.rpc, json.dumps(q).encode(), {"content-type": "application/json", "User-Agent": "ark-gateway-test"})
        return json.load(urllib.request.urlopen(r, timeout=10))
    def do_POST(self):
        h = json.loads(self.rfile.read(int(self.headers["content-length"])))
        if self.path == "/rpc": return self.out(200, [self.rpc(q) for q in h] if isinstance(h, list) else self.rpc(h))
        h |= {"id": str(uuid.uuid4()), "token": secrets.token_hex(32)}
        hooks.append(h | {"token": h["token"][:32]}); self.out(201, {"data": h})  # like the node: half is kept
    def do_DELETE(self):
        hooks[:] = [h for h in hooks if h["id"] != self.path.split("/")[-1]]; self.out(204)
    def log_message(self, *a): pass

def raw(p):
    with urllib.request.urlopen(urllib.request.Request(A.rest + p, headers={"User-Agent": "ark-gateway-test"}), timeout=10) as r:
        return json.load(r)
def get(p): return raw(p)["data"]
def send(event, data):
    for h in [h for h in hooks if h["event"] == event]:
        q = urllib.request.Request(h["target"], json.dumps({"data": data, "event": event, "timestamp": int(time.time() * 1000)}).encode(), {"Authorization": h["token"], "content-type": "application/json"})
        try: urllib.request.urlopen(q, timeout=1.5)
        except Exception as e: print("hook failed:", e, flush=True)
def block(b):
    """The node's block.toData(): numbers as numbers, big ones as strings, no names."""
    txs = get(f"/blocks/{b['hash']}/transactions?fullReceipt=true&limit=100") if b["transactionsCount"] else []
    out = {k: b[k] for k in ("version", "number", "round", "parentHash", "transactionsCount", "gasUsed", "fee", "reward", "payloadSize", "transactionsRoot", "proposer", "hash")}
    out["timestamp"] = int(b["timestamp"])
    out["transactions"] = []
    for i, t in enumerate(txs):
        sig = t["signature"]
        d = {k: t[k] for k in ("hash", "from", "to", "value", "nonce", "senderPublicKey")}
        d |= {"data": t["data"].removeprefix("0x"), "gasPrice": int(t["gasPrice"]), "gasLimit": int(t["gas"]), "r": sig[:64], "s": sig[64:128], "v": 11812 * 2 + 35 + int(sig[128:130], 16)}
        out["transactions"].append(d)
        threading.Thread(target=send, args=("transaction.applied", d | {"blockHash": b["hash"], "blockNumber": b["number"], "transactionIndex": i, "receipt": t["receipt"]})).start()
    out["contractEvents"] = []
    return out

threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", A.port), H).serve_forever, daemon=True).start()
while len(hooks) < 2 and not A.silent: time.sleep(0.2)
if A.replay:
    time.sleep(6)  # the gateway starts below the first one
    for b in get(f"/blocks?number.from={A.replay[0]}&number.to={A.replay[1]}&orderBy=number:asc&limit=100"):
        d = block(b); cap = b["number"]; send("block.applied", d); print("sent", cap, flush=True); time.sleep(2)
    while True: time.sleep(60)
n = get("/blockchain")["block"]["number"]
while True:
    rows = get(f"/blocks?number.from={n + 1}&orderBy=number:asc&limit=100")
    for b in rows:
        n = b["number"]
        if A.drop and n % A.drop == 0: print("dropped", n, flush=True); continue
        time.sleep(A.delay)
        d = block(b)
        for _ in range(2 if A.twice else 1): send("block.applied", d)
        print("sent", n, flush=True)
    time.sleep(0.25)
