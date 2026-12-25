#!/usr/bin/env python3
"""A stand-in for the node: passes its API through and sends block.applied webhooks the way it does.
--drop N skips every Nth webhook, --silent sends none, --twice sends each twice, --db S shows a new
block in lists only S seconds after the webhook, like the node's database.
--fork H,D,S: at block H the newest D blocks are replaced by others for S seconds, then come back.
POST /stop?S answers nothing for S seconds."""
import argparse, json, secrets, threading, time, urllib.error, urllib.parse, urllib.request, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ap = argparse.ArgumentParser()
ap.add_argument("--port", type=int, default=4004)
ap.add_argument("--api", default="http://127.0.0.1:4003/api")
ap.add_argument("--drop", type=int, default=0)
ap.add_argument("--silent", action="store_true")
ap.add_argument("--twice", action="store_true")
ap.add_argument("--db", type=float, default=0)
ap.add_argument("--fork")
A = ap.parse_args()
hooks, fork, off, seen = [], None, 0, {}

def raw(p):
    with urllib.request.urlopen(urllib.request.Request(A.api + p, headers={"User-Agent": "ark-gateway-test"}), timeout=20) as r:
        return json.load(r)
flip = lambda i: "f0f0" + i[4:]
def other(b):
    """The block as the other branch has it."""
    if fork and b["height"] > fork: b["id"] = flip(b["id"])
    if fork and b["height"] > fork + 1: b["previous"] = flip(b["previous"])
    return b

class H(BaseHTTPRequestHandler):
    def out(self, code, v=None):
        b = json.dumps(v).encode() if v is not None else b""
        self.send_response(code); self.send_header("content-type", "application/json"); self.send_header("content-length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        if time.time() < off: return self.out(503, {})
        p = self.path
        if p.startswith("/api/webhooks"): return self.out(200, {"data": [{k: v for k, v in h.items() if k != "token"} for h in hooks]})
        p = p.removeprefix("/api")
        if "/f0f0" in p:  # its transactions, under the id the node really has
            real = next((i for i in seen.values() if flip(i) in p), None)
            if real: p = p.replace(flip(real), real)
        try: v = raw(p)
        except urllib.error.HTTPError as e: return self.out(e.code, {})
        if p.startswith("/blocks/last"): other(v["data"])
        elif p.startswith("/blocks?"):
            late = lambda b: b["height"] in shown and time.time() - shown[b["height"]] < A.db
            v["data"] = [other(b) for b in v["data"] if not late(b)]
        self.out(200, v)
    def do_POST(self):
        global off
        if self.path.startswith("/stop"): off = time.time() + float(self.path.split("?")[1]); return self.out(200, {})
        h = json.loads(self.rfile.read(int(self.headers["content-length"])))
        if set(h) - {"event", "target", "enabled", "conditions"} or "conditions" not in h: return self.out(422, {})
        h |= {"id": str(uuid.uuid4()), "token": secrets.token_hex(32)}
        hooks.append(h | {"token": h["token"][:32]}); self.out(201, {"data": h})  # like the node: half is kept
    def do_DELETE(self):
        hooks[:] = [h for h in hooks if h["id"] != self.path.split("/")[-1]]; self.out(204)
    def log_message(self, *a): pass

def send(b):
    """The node's block.data: no names, big numbers as strings."""
    d = {"version": b["version"], "timestamp": b["timestamp"]["epoch"], "height": b["height"], "previousBlock": b["previous"], "numberOfTransactions": b["transactions"], "totalAmount": b["forged"]["amount"], "totalFee": b["forged"]["fee"],
         "reward": b["forged"]["reward"], "payloadLength": b["payload"]["length"], "payloadHash": b["payload"]["hash"], "generatorPublicKey": b["generator"]["publicKey"], "blockSignature": b["signature"], "id": b["id"]}
    for h in [h for h in hooks if h["event"] == "block.applied"]:
        q = urllib.request.Request(h["target"], json.dumps({"timestamp": int(time.time() * 1000), "data": d, "event": h["event"]}).encode(), {"Authorization": h["token"], "content-type": "application/json"})
        try: urllib.request.urlopen(q, timeout=5)
        except Exception as e: print("hook failed:", e, flush=True)

shown = {}
threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", A.port), H).serve_forever, daemon=True).start()
n, back = 0, 0
at, deep, secs = map(float, A.fork.split(",")) if A.fork else (0, 0, 0)
while True:
    time.sleep(0.1)
    if back and time.time() > back: fork, back = None, 0; print("the first branch is back", flush=True)
    try: b = raw("/blocks/last")["data"]
    except Exception as e: print(e, flush=True); continue
    if b["height"] == n or time.time() < off: continue
    n = b["height"]; seen[n] = b["id"]; shown[n] = time.time()
    if at and n >= at: fork, back, at = n - int(deep), time.time() + secs, 0; print("forked above", fork, flush=True)
    if A.silent: continue
    if A.drop and n % A.drop == 0: print("dropped", n, flush=True); continue
    for _ in range(2 if A.twice else 1): send(other(b))
    print("sent", n, flush=True)
