#!/usr/bin/env python3
"""Compares a running gateway with the public REST API. Usage: verify.py [gateway] [rest]"""
import json, random, sys, urllib.request
from concurrent.futures import ThreadPoolExecutor

GW = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8470"
REST = sys.argv[2] if len(sys.argv) > 2 else "https://testnet.mainsailhq.com/api"
bad = 0

def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "ark-gateway-verify"}), timeout=20) as r:
        return json.load(r)

def check(name, ok, detail=""):
    global bad
    bad += not ok
    print(("ok   " if ok else "FAIL ") + name, detail)

s = get(GW + "/v1/snapshot")
tip = s["blocks"][0]["number"]
print(f"tip {tip}, history from {s['from']}, missed window complete: {s['missed']['complete']}")

# blocks: the newest 100 and random stretches of the history
def same(b, r):
    pairs = [("hash", "hash"), ("proposer", "proposer"), ("round", "round"), ("fee", "fee"), ("reward", "reward"), ("gasUsed", "gasUsed"), ("transactionsCount", "transactionsCount")]
    return all(b[a] == r[c] for a, c in pairs) and str(b["timestamp"]) == r["timestamp"]

def stretch(hi):
    ours = get(f"{GW}/v1/blocks?before={hi + 1}&limit=100")["data"]
    theirs = {r["number"]: r for r in get(f"{REST}/blocks?number.from={ours[-1]['number']}&number.to={hi}&limit=100")["data"]}
    wrong = [b["number"] for b in ours if b["exact"] and b["number"] in theirs and not same(b, theirs[b["number"]])]
    gaps = [a["number"] for a, b in zip(ours, ours[1:]) if a["number"] - b["number"] != 1]
    return len(ours), sum(not b["exact"] for b in ours), wrong, gaps

random.seed(1)
tops = [tip] + [random.randint(s["from"] + 100, tip) for _ in range(11)]
with ThreadPoolExecutor(4) as ex:
    res = list(ex.map(stretch, tops))
check("blocks", not any(r[2] or r[3] for r in res), f"{sum(r[0] for r in res)} compared, {sum(r[1] for r in res)} not confirmed yet, wrong {[r[2] for r in res if r[2]]}, gaps {[r[3] for r in res if r[3]]}")

# transactions: all of them, newest first
ours, before = [], None
while True:
    p = get(f"{GW}/v1/transactions?limit=100" + (f"&before={before}" if before else ""))
    ours += p["data"]
    before = p["next"]
    if not before: break
theirs = []
for page in range(1, 100):
    p = get(f"{REST}/transactions?limit=100&page={page}&fullReceipt=true")
    theirs += p["data"]
    if page >= p["meta"]["pageCount"]: break
first = get(f"{REST}/blocks?number.from={s['genesis']}&number.to={s['genesis']}")["data"][0]["hash"]
check("first block's hash", s.get("genesisHash") == first, first[:16])
if s["from"] == s["genesis"] + 1:
    a, b = {t["hash"]: t for t in ours}, {t["hash"]: t for t in theirs}
    genesis = get(f"{REST}/blocks?number.from={s['genesis']}&number.to={s['genesis']}")["data"][0]["hash"]
    missing = [h for h in b if h not in a and b[h]["blockHash"] != genesis]
    fields = ["from", "to", "value", "gasPrice", "nonce", "blockHash", "signature", "senderPublicKey"]
    diff = [(h, f) for h in a if h in b for f in fields if a[h].get(f) != b[h].get(f)]
    check("transactions", not missing and not diff and len(a) > 0, f"{len(a)} here, {len(b)} there ({sum(t['blockHash'] == genesis for t in theirs)} in the genesis block), missing {missing[:3]}, different {diff[:3]}")

# ranks, votes, totals
rows = []
for page in range(1, 20):
    p = get(f"{REST}/validators?limit=100&page={page}")
    rows += p["data"]
    if page >= p["meta"]["pageCount"]: break
now = {v["address"]: v for v in get(GW + "/v1/snapshot")["validators"]}
off = []
for w in rows:
    a, v = w["attributes"], now.get(w["address"])
    if not v: off.append((w["address"], "missing")); continue
    if (v.get("last") or {}).get("number") != a.get("validatorLastBlock", {}).get("number"): continue  # a block moved on in between
    for k, x, y in [("rank", v["rank"], a.get("validatorRank") or 0), ("produced", v["produced"], a.get("validatorProducedBlocks", 0)), ("rewards", v["rewards"], str(a.get("validatorForgedRewards", "0"))), ("fees", v["fees"], str(a.get("validatorForgedFees", "0"))), ("voters", v["voters"], a.get("validatorVotersCount", 0)), ("name", v["username"], a.get("username", ""))]:
        if x != y: off.append((a.get("username"), k, x, y))
check("validators", not off, f"{len(rows)} there, {len(now)} here, different {off[:6]}")

# the round's order, up to where it starts
r = s["round"]
t = get(f"{REST}/rounds/{r['number']}")["data"]["validators"]
i = t.index(r["validators"][0]) if r["validators"][0] in t else 0
check("round", t[i:] + t[:i] == r["validators"], f"{r['number']}, starts {i} turns later than REST's")

# missed turns, recomputed from REST alone for the newest 500 blocks
rounds = {int(x["round"]): x for x in get(f"{REST}/rounds?limit=100")["data"]}
want = []
for k in range(5):
    for b in get(f"{REST}/blocks?number.from={tip - 100 * k - 99}&number.to={tip - 100 * k}&limit=100")["data"]:
        if b["round"]:
            x = next(x for x in rounds.values() if int(x["roundHeight"]) <= b["number"] < int(x["roundHeight"]) + len(x["validators"]))
            l, j = x["validators"], x["validators"].index(b["proposer"])
            want += [(b["number"], q, l[(j - b["round"] + q) % len(l)]) for q in range(b["round"])]
have = [(m[0], m[1], m[3]) for m in s["missed"]["turns"] if tip - 500 < m[0] <= tip]
check("missed", sorted(want) == sorted(have), f"{len(want)} in the last 500 blocks, {len(s['missed']['turns'])} in 24 h")
# and where the chain began, once the history reaches it
if s["from"] == s["genesis"] + 1:
    first = {}
    for x in get(f"{REST}/rounds?limit=100&page={(r['number'] - 1) // 100 + 1}")["data"]: first[int(x["roundHeight"])] = x["validators"]
    want, have = [], []
    for b in get(f"{REST}/blocks?number.from={s['from']}&number.to={s['from'] + 99}&limit=100")["data"]:
        if b["round"]:
            l = first[max(h for h in first if h <= b["number"])]
            j = l.index(b["proposer"])
            want.append((b["number"], [l[(j - b["round"] + q) % len(l)] for q in range(b["round"])]))
            have.append((b["number"], get(f"{GW}/v1/blocks/{b['number']}")["missed"]))
    check("missed at the start", want == have and len(want) > 0, f"{sum(len(w[1]) for w in want)} in the first 100 blocks")
    m = get(GW + "/v1/missed?days=30")
    check("missed in 30 days", m["complete"], f"{sum(v['missed'] for v in m['data'].values())} turns by {len(m['data'])} validators")
sys.exit(1 if bad else 0)
