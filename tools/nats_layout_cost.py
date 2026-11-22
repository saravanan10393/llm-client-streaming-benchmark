"""NATS cost for C layouts back to back (Bun app, 5,000 clients): varz deltas, CPU profile, goroutine count.

usage: uv run python tools/nats_layout_cost.py <layout> [<layout> ...]     e.g.  grouped per_key grouped

Needs nats-server started with its profiling port, instead of letting the dashboard start it:
  GOMAXPROCS=4 bin/nats-server -a 127.0.0.1 -p 4224 -m 8224 -js -sd results/brokers/natsjs --profile 6062
Writes results/cost/nats-<layout>.pprof, goroutines-<layout>.txt and layoutcost.json
(read a profile with: go tool pprof -top bin/nats-server results/cost/nats-grouped.pprof).
"""
import os
import json
import subprocess
import sys
import threading
import time
import urllib.request

SP = "results/cost"
os.makedirs(SP, exist_ok=True)
NM = "http://127.0.0.1:8224"
PROF = "http://127.0.0.1:6062/debug/pprof"


def get(url, timeout=30):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read()


def varz():
    v = json.loads(get(NM + "/varz"))
    return {k: v[k] for k in ("in_msgs", "out_msgs", "in_bytes", "out_bytes", "cpu")}


out = {}
for layout in sys.argv[1:]:
    name = f"cost/layout-{layout}"
    v0 = varz()
    p = subprocess.Popen(["uv", "run", "python", "run.py", "--name", name, "--runtime", "bun", "--design", "nats",
                          "--nats-stream", layout, "--sessions", "5000", "--rate", "10", "--tokens", "100"],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(300):
        try:
            if json.load(open(f"results/{name}/status.json"))["phase"] == "streaming":
                break
        except Exception:
            pass
        time.sleep(0.5)
    time.sleep(3)
    prof = {}
    th = threading.Thread(target=lambda: prof.setdefault("cpu", get(PROF + "/profile?seconds=8", 60)))
    th.start()
    time.sleep(4)
    gor = get(PROF + "/goroutine?debug=1").decode()
    th.join()
    open(f"{SP}/nats-{layout}.pprof", "wb").write(prof["cpu"])
    open(f"{SP}/goroutines-{layout}.txt", "w").write(gor)
    p.wait()
    v1 = varz()
    r = json.load(open(f"results/{name}/result.json"))
    out[layout] = {"delta": {k: v1[k] - v0[k] for k in v0 if k != "cpu"}, "goroutines": gor.split("\n", 1)[0],
                   "latency_ms": r["latency_ms"], "loss": r["loss"]["missing"] + r["loss"]["duplicates"],
                   "nats_cpu": r["redis"], "app_cpu": r["server"]["cpu_pct_avg"]}
    print(layout, json.dumps(out[layout]), flush=True)
json.dump(out, open(f"{SP}/layoutcost.json", "w"), indent=1)
