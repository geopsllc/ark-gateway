#!/usr/bin/env python3
"""Compares a running gateway with a node's API. Usage: verify.py [gateway] [api] [stretches of 100 blocks]"""
import json, random, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256

GW = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8470"
API = sys.argv[2] if len(sys.argv) > 2 else "http://127.0.0.1:4003/api"
N = int(sys.argv[3]) if len(sys.argv) > 3 else 12
bad = 0

def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "ark-gateway-verify"}), timeout=20) as r:
        return json.load(r)
def check(name, ok, detail=""):
    global bad
    bad += not ok
    print(("ok   " if ok else "FAIL ") + name, detail)
def bare(o, *more): return {k: v for k, v in o.items() if k not in ("confirmations", *more)}
def order(r):
    d = [x["publicKey"] for x in sorted(get(f"{API}/rounds/{r}/delegates")["data"], key=lambda x: (-int(x["votes"]), x["publicKey"]))]
    seed, i, n = sha256(str(r).encode()).digest(), 0, len(d)
    while i < n:
        x = 0
        while x < 4 and i < n:
            k = seed[x] % n; d[k], d[i] = d[i], d[k]; i += 1; x += 1
        seed = sha256(seed).digest(); i += 1
    return d

s = get(GW + "/v1/snapshot")
tip = s["blocks"][0]["height"]
print(f"tip {tip}, history from {s['from']} ({(tip - s['from']) // 10800} days), 24 h of missed turns complete: {s['missed']['complete']}")
check("snapshot blocks", [b["height"] for b in s["blocks"]] == list(range(tip, tip - 100, -1)))
v = get(API + "/node/configuration")["data"]
check("network", v["nethash"] == s["genesisHash"])

# blocks, their transactions and missed turns: the newest and random stretches of the history
random.seed(time.time())
seats = v["constants"]["activeDelegates"]
def stretch(hi):
    ours = get(f"{GW}/v1/blocks?before={hi + 1}&limit=100")["data"]
    lo = ours[-1]["height"]
    theirs = get(f"{API}/blocks?height.from={max(lo - 1, 1)}&height.to={hi}&orderBy=height:desc&limit=100")["data"]
    wrong = [a["height"] for a, b in zip(ours, theirs) if a != bare(b)]
    txs = misses = 0
    for b, before in zip(theirs, theirs[1:]):
        gap = b["timestamp"]["epoch"] // 8 - before["timestamp"]["epoch"] // 8 - 1
        if not gap and not b["transactions"]: continue
        ours = get(f"{GW}/v1/blocks/{b['height']}")
        want = []
        if gap:
            o, first = order((b["height"] - 1) // seats + 1), before["timestamp"]["epoch"] // 8 + 1
            want = [o[(first + k) % seats] for k in range(min(gap, seats))]
        if ours["missed"] != want or ours["round"] != (b["height"] - 1) // seats + 1: wrong.append(("missed", b["height"]))
        misses += len(want)
        if b["transactions"]:
            real = get(f"{API}/blocks/{b['id']}/transactions?limit=100")["data"]
            if [bare(t, "height", "timestamp") for t in ours["transactions"][:100]] != [bare(t) for t in real] or len(ours["transactions"]) != b["transactions"]: wrong.append(("txs", b["height"]))
            for t in ours["transactions"][:3]:
                full = get(f"{API}/transactions/{t['id']}")["data"]
                if bare(full) != bare(t, "height") or t["height"] != b["height"] or get(f"{GW}/v1/transactions/{t['id']}")["data"] != t: wrong.append(("tx", t["id"]))
            txs += len(real)
    return len(theirs) - 1, txs, misses, wrong
with ThreadPoolExecutor(6) as ex:
    res = list(ex.map(stretch, [tip] + [random.randint(min(s["from"] + 100, tip), tip) for _ in range(N - 1)]))
check("blocks, transactions, missed turns", not any(r[3] for r in res), f"{sum(r[0] for r in res)} blocks, {sum(r[1] for r in res)} transactions, {sum(r[2] for r in res)} missed, wrong {[r[3] for r in res if r[3]][:5]}")

# the newest transactions, and those of one wallet
for q, where in [("", ""), (f"&address={(w := s['transactions'][0]['sender'])}", f"&address={w}")]:
    ours = [t["id"] for t in get(f"{GW}/v1/transactions?limit=30{q}")["data"] if t["height"] >= s["from"]]
    # same second: the API's order is not the block's
    theirs = [(t["timestamp"]["epoch"], t["id"]) for t in get(f"{API}/transactions?limit=60&orderBy=timestamp:desc{where}")["data"]]
    since = get(f"{GW}/v1/blocks/{s['from']}")["block"]["timestamp"]["epoch"]
    theirs = [t for t in theirs if t[0] >= since]  # the history may still be growing
    check("newest transactions" + q[:9], set(ours[:25]) <= {t[1] for t in theirs} and {t[1] for t in theirs[:15]} <= set(ours), f"{len(ours)} here")

# the round's order
r = s["round"]
check("round", r["validators"] == order(r["number"]) and r["start"] == (r["number"] - 1) * seats + 1, r["number"])

# ranks, votes, totals, names, supply; at the same block on both sides
for _ in range(8):
    mine = get(GW + "/v1/validators")["data"]
    h0 = get(API + "/blockchain")["data"]
    with ThreadPoolExecutor(7) as ex:
        rows = [x for l in ex.map(lambda p: get(f"{API}/delegates?page={p}&limit=100")["data"], range(1, -(-s["validatorsTotal"] // 100) + 1)) for x in l]
    snap = get(GW + "/v1/snapshot")
    if h0["block"]["height"] == snap["blocks"][0]["height"] == get(API + "/blocks/last")["data"]["height"] and max(v["last"]["height"] for v in mine if "last" in v) == snap["blocks"][0]["height"]: break
    time.sleep(2)
now, off = {v["publicKey"]: v for v in mine}, []
for w in rows:
    v, last = now.get(w["publicKey"]), w["blocks"].get("last", {})
    if not v: off.append((w["username"], "missing")); continue
    for k, x, y in [("name", v["username"], w["username"]), ("address", v["address"], w["address"]), ("votes", v["votes"], w["votes"]), ("rank", v["rank"], 0 if w["isResigned"] else w["rank"]), ("resigned", v["resigned"], w["isResigned"]),
                    ("produced", v["produced"], w["blocks"]["produced"]), ("fees", v["fees"], w["forged"]["fees"]), ("rewards", v["rewards"], w["forged"]["rewards"]), ("last", v.get("last", {}).get("height"), last.get("height"))]:
        if x != y: off.append((w["username"], k, x, y))
check("validators", not off and len(mine) == len(rows), f"{len(rows)} there, {len(mine)} here, different {off[:6]}")
check("supply", snap["supply"] == h0["supply"], snap["supply"])
check("snapshot validators", [v["rank"] for v in snap["validators"]][:51] == list(range(1, 52)), f"{len(snap['validators'])} of {snap['validatorsTotal']}")
counted = [v for v in snap["validators"] if v["voters"] is not None]
some = random.sample(counted, min(8, len(counted)))
off = [(v["username"], v["voters"], n) for v in some if (n := get(f"{API}/delegates/{v['publicKey']}/voters?limit=1&balance.from=100000000")["meta"]["totalCount"]) != v["voters"]]
check("voters", not off, f"{len(counted)} counted, {len(some)} compared, different {off}")
m = get(GW + "/v1/missed?days=30")
check("missed in 30 days", m["complete"], f"{sum(v['missed'] for v in m['data'].values())} turns by {len(m['data'])} validators")
sys.exit(1 if bad else 0)
