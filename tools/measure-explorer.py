#!/usr/bin/env python3
"""Counts what a first visit to an explorer asks its APIs for, in a throwaway headless Chrome."""
import collections, json, subprocess, sys, tempfile, time
url, secs = sys.argv[1], int(sys.argv[2])
with tempfile.TemporaryDirectory() as d:
    p = subprocess.Popen(["/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", "--headless=new", f"--user-data-dir={d}/p", f"--log-net-log={d}/n.json", "--no-first-run", "--remote-debugging-port=0", url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(secs); p.terminate(); p.wait(10)
    n = json.load(open(d + "/n.json"))
types = {v: k for k, v in n["constants"]["logEventTypes"].items()}
start, seen, size = {}, [], collections.Counter()
for e in n["events"]:
    t, i, q = types[e["type"]], e["source"]["id"], e.get("params", {})
    if t == "URL_REQUEST_START_JOB" and q.get("url", "").startswith("http") and i not in start:
        start[i] = q["url"]; seen.append((int(e["time"]), q["url"], q.get("method")))
    if t in ("URL_REQUEST_JOB_BYTES_READ", "URL_REQUEST_JOB_FILTERED_BYTES_READ") and i in start and t.endswith("JOB_BYTES_READ"): size[start[i].split("/")[2]] += q.get("byte_count", 0)
by = collections.Counter(u.split("/")[2] for _, u, m in seen if m != "OPTIONS")
print(f"{secs} s:", dict(by)); print("bytes:", dict(size))
api = [t for t, u, m in seen if "/api" in u and m != "OPTIONS"]
if api: print("API requests in the first 5/15/30 s:", [sum(t - api[0] < s * 1000 for t in api) for s in (5, 15, 30)])
