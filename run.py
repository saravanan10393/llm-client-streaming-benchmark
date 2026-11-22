"""Orchestrates one load-test scenario end to end and writes results/<name>.json.

uv run python run.py --name steady-5k --sessions 5000 --rate 20 --tokens 200
uv run python run.py --name churn --mode staggered --sessions 3000 --window 60 --think 0.5 2 --wakeup
"""
import argparse
import atexit
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np
import psutil
import redis

import nats_setup

HERE = Path(__file__).parent
PY = sys.executable
BUN = shutil.which("bun") or os.path.expanduser("~/.bun/bin/bun")
CHILDREN: list[subprocess.Popen] = []


@atexit.register
def _kill_children():  # never leave an orphaned server / client / publisher behind if a run fails
    for p in CHILDREN:
        if p.poll() is None:
            p.kill()


def get_stats(url, timeout=5):
    with urllib.request.urlopen(f"{url}/stats", timeout=timeout) as r:
        return json.load(r)


def try_stats(url):
    """An overloaded app server (Python at 5,000 clients) can take longer than the poll interval to answer /stats:
    skip that sample instead of aborting the run."""
    try:
        return get_stats(url, timeout=10)
    except Exception as e:
        print(f"!! /stats did not answer: {e!r}")
        return None


def pct(a, ps=(50, 75, 90, 95, 99, 99.9)):
    a = np.asarray(a, dtype=np.float64)
    if a.size == 0:
        return {}
    d = {f"p{p:g}": round(float(np.percentile(a, p)), 2) for p in ps}
    d["max"] = round(float(a.max()), 2)
    return d


class ValkeySampler:
    def __init__(self, url, io_threads):
        self.r = redis.Redis.from_url(url)
        self.r.flushall()
        # Valkey runs commands on its main thread; io-threads (main thread included) take socket reads/writes off it.
        # Default 1 (single-threaded). Settable at runtime, so this works on a running server.
        self.r.config_set("io-threads", io_threads)
        self.io_threads = int(self.r.config_get("io-threads")["io-threads"])
        self.base = int(self.r.info("clients")["connected_clients"])  # this sampler
        self.prev, self.prev_t = None, None

    def sample(self):
        cpu, now = self.r.info("cpu"), time.time()
        busy = cpu["used_cpu_sys"] + cpu["used_cpu_user"]
        pct = 0.0 if self.prev is None else round(100 * (busy - self.prev) / (now - self.prev_t), 1)
        self.prev, self.prev_t = busy, now
        return int(self.r.info("clients")["connected_clients"]) - self.base, pct


class NatsSampler:
    """NATS /varz: `connections` (the sampler uses HTTP, so it isn't one) and `cpu` (process %, one core = 100)."""

    def __init__(self, monitor):
        self.url = monitor.rstrip("/") + "/varz"

    def sample(self):
        with urllib.request.urlopen(self.url, timeout=5) as resp:
            v = json.load(resp)
        return int(v["connections"]), round(float(v["cpu"]), 1)


def sample_of(part):
    """One session's tokens as ms offsets from its first publish: [[pub_ms, recv_ms], ...]."""
    s = part["sample"]
    if len(s) < 2:
        return []
    t0 = s[0][0]
    return [[round((p - t0) / 1e6, 1), round((r - t0) / 1e6, 1)] for p, r in s.tolist()]


def resilience(parts):
    """Per client behaviour: how many sessions' checked connection showed the whole answer (0..n-1 once, in order, done)."""
    from loadclient import BEHAVIORS
    cat = lambda k: np.concatenate([p[k] for p in parts])
    beh, miss, dup, ooo, done = cat("v_beh"), cat("v_missing"), cat("v_dups"), cat("v_ooo"), cat("v_done")
    out = {}
    for b, name in enumerate(BEHAVIORS):
        m = beh == b
        if not m.any():
            continue
        ok = (miss[m] == 0) & (dup[m] == 0) & (ooo[m] == 0) & (done[m] == 1)
        out[name] = {"sessions": int(m.sum()), "complete": int(ok.sum()), "missing_tokens": int(miss[m].sum()),
                     "sessions_missing": int((miss[m] > 0).sum()), "duplicate_tokens": int(dup[m].sum()),
                     "out_of_order": int(ooo[m].sum()), "no_done": int((done[m] == 0).sum())}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--sessions", type=int, default=5000)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--tokens", type=int, default=200)
    ap.add_argument("--mode", default="steady", choices=["steady", "staggered"])
    ap.add_argument("--window", type=float, default=60)
    ap.add_argument("--think", type=float, nargs=2, default=[0, 0])
    ap.add_argument("--pause", type=float, nargs=3, default=[0, 0, 0], help="prob min max")
    ap.add_argument("--workers", type=int, default=50)
    ap.add_argument("--per-worker", type=int, default=100)
    ap.add_argument("--design", default="pool", choices=["pool", "pubsub", "nats"],
                    help="pool = spec consumer pool; pubsub = PUBLISH notify + single-key XREAD; "
                         "nats = JetStream, one stream per session")
    ap.add_argument("--runtime", default="python", choices=["python", "bun"],
                    help="app server runtime: python = FastAPI/uvicorn (server.py); bun = bunserver/server.ts")
    ap.add_argument("--nats-url", default="nats://127.0.0.1:4224")  # native nats-server (bin/)
    ap.add_argument("--nats-stream", default="grouped", choices=["per_key", "single", "grouped"],
                    help="design C stream layout: one stream + one consumer per 100 sessions (grouped, default), "
                         "one stream per session (per_key), or one shared stream for tok.> (single)")
    ap.add_argument("--nats-monitor", default="http://127.0.0.1:8224")
    ap.add_argument("--pubsub-unbatched", action="store_true",
                    help="design B: one XREAD round trip per notification instead of batched pipelines")
    ap.add_argument("--behavior", default="normal", choices=["normal", "late", "reload", "overlap"],
                    help="what every client does: normal; late = joins after the answer started, no id (needs it all); "
                         "reload = reads part, reconnects with Last-Event-ID; overlap = same, but the new connection "
                         "opens before the old one closes. Every session's page is checked: each token once, in order")
    ap.add_argument("--wakeup", action="store_true")
    ap.add_argument("--coalesce", action="store_true")
    ap.add_argument("--clients-procs", type=int, default=6)
    ap.add_argument("--pub-procs", type=int, default=3)
    ap.add_argument("--redis-url", default="redis://127.0.0.1:6391")  # native valkey-server (bin/)
    ap.add_argument("--valkey-io-threads", type=int, default=1,
                    help="Valkey io-threads incl. the main thread; default 1 = single-threaded")
    ap.add_argument("--port", type=int, default=8077)
    a = ap.parse_args()

    out = HERE / "results" / a.name
    out.mkdir(parents=True, exist_ok=True)

    def status(phase, **kw):  # read by the dashboard
        (out / "status.json").write_text(json.dumps({"phase": phase, "ts": time.time(), "design": a.design,
                                                         "runtime": a.runtime, **kw}))

    status("starting")
    server_url = f"http://127.0.0.1:{a.port}"
    if a.design == "nats":
        status("setup")
        for layout in ("single", "per_key", "grouped"):  # leftovers from an aborted run, either layout
            nats_setup.main("delete", a.sessions, a.nats_url, layout)
        setup_s = nats_setup.main("create", a.sessions, a.nats_url, a.nats_stream)
        broker = NatsSampler(a.nats_monitor)
    else:
        setup_s = 0.0
        broker = ValkeySampler(a.redis_url, a.valkey_io_threads)

    env = dict(os.environ, REDIS_URL=a.redis_url, NUM_WORKERS=str(a.workers),
               STREAMS_PER_WORKER=str(a.per_worker), WAKEUP="1" if a.wakeup else "0",
               COALESCE="1" if a.coalesce else "0", DESIGN=a.design, NATS_URL=a.nats_url, NATS_STREAM=a.nats_stream,
               NOTIFY_BATCH="0" if a.pubsub_unbatched else "1", PORT=str(a.port))
    if a.runtime == "bun":
        srv = subprocess.Popen([BUN, "server.ts"], cwd=HERE / "bunserver", env=env)
    else:
        srv = subprocess.Popen([PY, "-m", "uvicorn", "server:app", "--port", str(a.port), "--loop", "uvloop",
                                "--http", "httptools", "--log-level", "warning", "--backlog", "8192",
                                "--timeout-keep-alive", "120"], cwd=HERE, env=env)
    for _ in range(100):
        try:
            get_stats(server_url)
            break
        except Exception:
            time.sleep(0.1)
    CHILDREN.append(srv)
    if srv.poll() is not None:
        raise SystemExit(f"test server exited at startup (port {a.port} in use?)")
    sproc = psutil.Process(srv.pid)
    sproc.cpu_percent()

    start_at = time.time() + (8 if a.mode == "staggered" else 0)
    scenario = dict(sessions=a.sessions, rate=a.rate, tokens=a.tokens, start_at=start_at, mode=a.mode,
                    window=a.window, think_min=a.think[0], think_max=a.think[1], pause_prob=a.pause[0],
                    pause_min=a.pause[1], pause_max=a.pause[2])
    cfg = {"scenario": scenario, "redis_url": a.redis_url, "server_url": server_url, "design": a.design,
           "nats_url": a.nats_url,
           "notify": a.design == "pubsub", "behavior": a.behavior}
    (out / "client_cfg.json").write_text(json.dumps(cfg))

    def slices(n):
        step = -(-a.sessions // n)
        return [(i, min(i + step, a.sessions)) for i in range(0, a.sessions, step)]

    status("connecting", sessions=a.sessions, watch_sid=0, server_url=server_url)
    clients = [subprocess.Popen([PY, "loadclient.py", str(out / "client_cfg.json"), str(lo), str(hi),
                                 str(out / f"client_{k}.npz")], cwd=HERE)
               for k, (lo, hi) in enumerate(slices(a.clients_procs))]
    CHILDREN.extend(clients)

    if a.mode == "steady":  # wait until every SSE connection is registered, then start generating
        t0 = time.time()
        on_time = 0 if a.behavior == "late" else a.sessions  # late joiners connect after the answers start
        while (st := try_stats(server_url)) is None or st["sessions"]["active"] < on_time:
            if time.time() - t0 > 120:
                print("!! not all clients connected", st and st["sessions"])
                break
            time.sleep(0.5)
        print(f"all {on_time} on-time SSE clients connected in {time.time() - t0:.1f}s")
        scenario["start_at"] = time.time() + 2
    (out / "pub_cfg.json").write_text(json.dumps(cfg | {"scenario": scenario}))
    status("streaming", sessions=a.sessions, watch_sid=0, server_url=server_url, start_at=scenario["start_at"])
    pubs = [subprocess.Popen([PY, "publisher.py", str(out / "pub_cfg.json"), str(lo), str(hi),
                              str(out / f"pub_{k}.json")], cwd=HERE)
            for k, (lo, hi) in enumerate(slices(a.pub_procs))]
    CHILDREN.extend(pubs)

    # sample Valkey + server once per second until clients finish
    timeline = []
    get_stats(server_url)  # reset counters
    broker.sample()
    while any(c.poll() is None for c in clients):
        time.sleep(1)
        now = time.time()
        conns, cpu_pct = broker.sample()
        s = try_stats(server_url)
        if s is None:
            continue
        timeline.append({
            "t": round(now - start_at, 1),
            "redis_clients": conns,     # broker connections (Valkey or NATS), excluding this sampler
            "redis_cpu_pct": cpu_pct,   # broker process CPU, % of one core
            "server_cpu_pct": sproc.cpu_percent(),
            "active": s["sessions"]["active"], "msgs_per_s": s["msgs"], "xreads_per_s": s["xreads"],
            "xread_timeouts": s["timeouts"], "max_batch": s["max_batch"], "max_qdepth": s["sessions"]["max_qdepth"],
            "loop_lag_p99": round(s["loop_lag_ms"]["p99"], 1), "loop_lag_max": round(s["loop_lag_ms"]["max"], 1),
        })
        (out / "live.json").write_text(json.dumps(timeline))
        tl = timeline[-1]
        print(f"t={tl['t']:6.1f}s active={tl['active']:5d} tok/s={tl['msgs_per_s']:6d} xread/s={tl['xreads_per_s']:5d} "
              f"broker_conns={tl['redis_clients']:3d} broker_cpu={tl['redis_cpu_pct']:5.1f}% "
              f"srv_cpu={tl['server_cpu_pct']:5.1f}% loop_lag_p99/max={tl['loop_lag_p99']}/{tl['loop_lag_max']}ms")
        if now - start_at > 600:
            print("!! timeout")
            for c in clients:
                c.kill()
    for p in pubs:
        p.wait(timeout=60)
    srv.terminate()
    srv.wait()
    if a.design == "nats":
        nats_setup.main("delete", a.sessions, a.nats_url, a.nats_stream)
    status("analyzing")

    # aggregate
    parts = [np.load(out / f"client_{k}.npz") for k in range(len(clients))]
    cat = lambda k: np.concatenate([p[k] for p in parts])
    lat, gap_extra, client_gap = cat("lat"), cat("gap_extra"), cat("client_gap")
    expected_total = a.sessions * a.tokens
    received_total = int(cat("received").sum())
    pubstats = [json.load(open(out / f"pub_{k}.json")) for k in range(len(pubs))]
    active_tl = [x for x in timeline if x["msgs_per_s"] > 0] or timeline
    res = {
        "name": a.name, "args": vars(a),
        "loss": {"expected_tokens": expected_total, "received_tokens": received_total,
                 "missing": int(cat("missing").sum()), "duplicates": int(sum(int(p["dups"][0]) for p in parts)),
                 "sessions_with_errors": int(sum(int(p["nerrors"][0]) for p in parts)),
                 "sample_errors": [e for p in parts for e in p["errors"].tolist() if e][:5]},
        "behavior": a.behavior,
        "resilience": resilience(parts),
        "latency_ms": pct(lat),
        "latency_breakdown_ms": {"pub_to_worker": pct(cat("srv_lat")), "worker_to_client": pct(cat("deliver"))},
        "ttft_extra_ms": pct(cat("ttft_extra")),
        "jank": {
            "intended_interval_ms": round(1000 / a.rate, 1),
            "extra_gap_ms": pct(gap_extra),
            "pct_tokens_delayed_gt_50ms": round(100 * float((gap_extra > 50).mean()), 3),
            "pct_tokens_delayed_gt_100ms": round(100 * float((gap_extra > 100).mean()), 3),
            "pct_tokens_delayed_gt_250ms": round(100 * float((gap_extra > 250).mean()), 3),
            "pct_tokens_bursted_lt_2ms": round(100 * float((client_gap < 2).mean()), 3),
        },
        "broker": "nats" if a.design == "nats" else "valkey",
        "broker_threads": None if a.design == "nats" else broker.io_threads,
        "runtime": a.runtime,
        "setup_s": round(setup_s, 2),
        "redis": {"max_connections": max(x["redis_clients"] for x in timeline),
                  "cpu_pct_avg": round(float(np.mean([x["redis_cpu_pct"] for x in active_tl])), 1),
                  "cpu_pct_max": max(x["redis_cpu_pct"] for x in timeline)},
        "server": {"cpu_pct_avg": round(float(np.mean([x["server_cpu_pct"] for x in active_tl])), 1),
                   "cpu_pct_max": max(x["server_cpu_pct"] for x in timeline),
                   "loop_lag_max_ms": max(x["loop_lag_max"] for x in timeline),
                   "peak_tok_per_s": max(x["msgs_per_s"] for x in timeline)},
        "confounds": {"publisher_sched_lag_ms_max": max(p["sched_lag_ms"]["max"] for p in pubstats),
                      "publisher_sched_lag_ms_p99": max(p["sched_lag_ms"]["p99"] for p in pubstats),
                      "client_loop_lag_ms": pct(cat("loop_lag"), (50, 99))},
        "timeline": timeline,
        "sample": sample_of(parts[0]),
    }
    (out / "result.json").write_text(json.dumps(res, indent=2))
    status("done")
    show = {k: v for k, v in res.items() if k not in ("timeline", "args")}
    print(json.dumps(show, indent=2))


if __name__ == "__main__":
    main()
