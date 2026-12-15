#!/usr/bin/env python3
"""Compare galeed-logs answers with an upstream node, field by field.

    python3 tools/compare.py --service http://127.0.0.1:8545/11155111 \
        --upstream https://rpc.sepolia.ethpandaops.io --width 10000 --admin http://127.0.0.1:8546 --chain 11155111

For every collected contract it reads the whole covered range from the service in one
request and from the upstream in segments, and checks the 8 compared fields byte for
byte, the count and the order. Then it asks address-less subject queries built from the
service's own logs and checks them the same way.
"""
import argparse, json, random, subprocess, sys, time

FIELDS = ["address", "blockHash", "blockNumber", "data", "logIndex", "topics", "transactionHash", "transactionIndex"]

def rpc(url, method, params, tries=8):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    for i in range(tries):
        out = subprocess.run(["curl", "-s", "--compressed", "-m", "120", "-H", "content-type: application/json", "-d", body, url], capture_output=True, text=True).stdout
        try:
            v = json.loads(out)
        except ValueError:
            time.sleep(2 * (i + 1))  # rate-limit pages are not JSON
            continue
        if "error" in v:
            if "rate" in str(v["error"]).lower() and i + 1 < tries:
                time.sleep(2 * (i + 1))
                continue
            raise RuntimeError(f"{url.split('/')[2]}: {v['error']}")
        return v["result"]
    raise RuntimeError(f"{url.split('/')[2]}: no JSON answer after {tries} tries")

def get(url):
    return json.loads(subprocess.run(["curl", "-s", "-m", "60", url], capture_output=True, text=True).stdout)

def facts(logs):
    return [tuple(json.dumps(l[k]) for k in FIELDS) for l in logs]

def upstream_range(up, width, flt, frm, to):
    out = []
    a = frm
    while a <= to:
        b = min(to, a + width - 1)
        f = dict(flt, fromBlock=hex(a), toBlock=hex(b))
        out += rpc(up, "eth_getLogs", [f])
        a = b + 1
    return out

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--service", required=True)
    p.add_argument("--upstream", required=True)
    p.add_argument("--width", type=int, default=10000)
    p.add_argument("--admin", required=True)
    p.add_argument("--chain", type=int, required=True)
    p.add_argument("--subjects", type=int, default=60)
    p.add_argument("--contracts", type=int, default=30)
    a = p.parse_args()
    random.seed(7)
    w = get(f"{a.admin}/admin/watch?chain={a.chain}")
    head = w["head"]
    bad = 0
    checked = 0
    contracts = [c for c in w["contracts"] if c["covered_to"] >= head]
    random.shuffle(contracts)
    fixed = [c for c in contracts if c["origin"] == "config"]
    sample = fixed + [c for c in contracts if c["origin"] != "config"][: max(0, a.contracts - len(fixed))]
    to = head - 5
    all_logs = []
    for c in sample:
        flt = {"address": [c["address"]]}
        mine = rpc(a.service, "eth_getLogs", [dict(flt, fromBlock=hex(c["from"]), toBlock=hex(to))])
        theirs = upstream_range(a.upstream, a.width, flt, c["from"], to)
        all_logs += mine
        checked += 1
        if facts(mine) != facts(theirs):
            bad += 1
            print(f"MISMATCH contract {c['label']} {c['address']}: service {len(mine)} upstream {len(theirs)}")
        else:
            print(f"ok contract {c['label'] or c['origin']:28} {c['address']} {len(mine)} logs")
    sigs = {s["topic0"] for s in w["signatures"]}
    subj = [l for l in all_logs if l["topics"] and l["topics"][0] in sigs and len(l["topics"]) > 1]
    random.shuffle(subj)
    start = min(c["from"] for c in w["contracts"] if c["origin"] == "config")
    for l in subj[: a.subjects]:
        pos = random.choice(range(1, len(l["topics"])))
        topics = [l["topics"][0]] + [None] * (pos - 1) + [l["topics"][pos]]
        frm = max(int(l["blockNumber"], 16) - 150000, start)
        flt = {"address": [], "topics": topics}
        mine = rpc(a.service, "eth_getLogs", [dict(flt, fromBlock=hex(frm), toBlock=hex(to))])
        theirs = upstream_range(a.upstream, a.width, {"topics": topics}, frm, to)
        checked += 1
        if facts(mine) != facts(theirs):
            bad += 1
            print(f"MISMATCH subject topic{pos} {l['topics'][pos]}: service {len(mine)} upstream {len(theirs)}")
        else:
            print(f"ok subject topic{pos} {len(mine)} logs over {to - frm + 1} blocks")
    print(f"{checked} queries, {bad} mismatches")
    sys.exit(1 if bad else 0)

if __name__ == "__main__":
    main()
