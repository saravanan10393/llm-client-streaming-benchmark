"""Run one local workload on a disposable benchmark broker."""
import argparse
import asyncio
import fcntl
import hashlib
import json
import math
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import numpy as np
import psutil
import redis

import nats_setup
from loadclient import BEHAVIORS, replica_indexes

HERE = Path(__file__).resolve().parent
PY = sys.executable
BUN = shutil.which("bun") or os.path.expanduser("~/.bun/bin/bun")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


HTTP = urllib.request.build_opener(NoRedirect)


def read_url(url, timeout=5, headers=None):
    with HTTP.open(urllib.request.Request(url, headers=headers or {}), timeout=timeout) as response:
        return json.load(response)


def clock_bracket(before_ns, after_ns, app_epoch_s):
    if not isinstance(app_epoch_s, (int, float)) or not math.isfinite(app_epoch_s):
        raise RuntimeError("Server did not report a finite wall timestamp")
    server_ns = round(app_epoch_s * 1e9)
    if not 0 <= after_ns - before_ns <= 100_000_000 or not before_ns - 2_000_000 <= server_ns <= after_ns + 2_000_000:
        raise RuntimeError("Same-host wall clock did not pass request bracket; use --clock-mode correctness-only")
    return {"rtt_ms": (after_ns - before_ns) / 1e6, "offset_min_ms": (server_ns - after_ns) / 1e6,
            "offset_max_ms": (server_ns - before_ns) / 1e6}


def read_stats(base, timeout=5, clock=False):
    key = os.getenv("SSE_INTERNAL_KEY")
    before = time.time_ns()
    stats = read_url(base + "/stats", timeout, {"X-SSE-Internal-Key": key} if key else None)
    after = time.time_ns()
    if clock:
        stats["_clock_evidence"] = clock_bracket(before, after, stats.get("ts"))
    return stats



def write_json(path, data):
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(data, indent=2, allow_nan=False))
    temp.replace(path)


def pct(values, ps=(50, 75, 90, 95, 99, 99.9)):
    values = np.asarray(values, dtype=np.float64)
    if not values.size:
        return {}
    result = {f"p{p:g}": round(float(np.percentile(values, p)), 2) for p in ps}
    result["max"] = round(float(values.max()), 2)
    return result


def local_process(pid, expected_names):
    try:
        proc = psutil.Process(int(pid))
        if proc.name() in expected_names:
            return proc
    except (TypeError, ValueError, psutil.Error):
        pass
    return None


class ProcessCpu:
    """Compute process CPU seconds / elapsed real seconds, for either local broker or app."""

    def __init__(self, proc):
        self.proc = proc
        self.last = None

    def sample(self):
        if self.proc is None:
            return None
        now = time.monotonic()
        times = self.proc.cpu_times()
        busy = times.user + times.system
        previous, self.last = self.last, (busy, now)
        if previous is None:
            return None
        return round(100 * (busy - previous[0]) / (now - previous[1]), 1)


class ValkeySampler:
    def __init__(self, url):
        self.r = redis.Redis.from_url(url, socket_connect_timeout=5, socket_timeout=5)
        self.original_threads = self.io_threads = None
        self.previous = None

    def prepare(self, io_threads, sessions):
        self.original_threads = int(self.r.config_get("io-threads")["io-threads"])
        if self.original_threads != io_threads:
            self.r.config_set("io-threads", io_threads)
        self.io_threads = int(self.r.config_get("io-threads")["io-threads"])
        # Delete exactly the fixtures used for this run, never an entire database.
        for lo in range(0, sessions, 500):
            self.r.delete(*(f"tok:{i}" for i in range(lo, min(lo + 500, sessions))))
        self.base = int(self.r.info("clients")["connected_clients"])
        info = self.r.info("server")
        self.cpu = ProcessCpu(local_process(info.get("process_id"), ("valkey-server", "redis-server")))
        config = self.r.config_get("appendonly", "appendfsync", "save", "maxmemory", "maxmemory-policy", "maxclients")
        self.identity = {"version": info.get("valkey_version") or info.get("redis_version"),
                         "mode": info.get("redis_mode"), "io_threads": self.io_threads,
                         "version_field": "valkey_version" if info.get("valkey_version") else "redis_version",
                         "config": config, "cpu_metric": ("local process CPU delta via psutil" if self.cpu.proc
                                                           else "INFO cpu cumulative process CPU delta")}

    def close(self):
        try:
            if self.original_threads is not None and self.io_threads != self.original_threads:
                self.r.config_set("io-threads", self.original_threads)
        finally:
            self.r.close()

    def sample(self):
        if self.cpu.proc:
            pct_cpu = self.cpu.sample()
        else:
            cpu, now = self.r.info("cpu"), time.monotonic()
            busy = cpu["used_cpu_sys"] + cpu["used_cpu_user"]
            pct_cpu = None if self.previous is None else round(100 * (busy - self.previous[0]) / (now - self.previous[1]), 1)
            self.previous = (busy, now)
        return int(self.r.info("clients")["connected_clients"]) - self.base, pct_cpu


class NatsSampler:
    def __init__(self, monitor):
        self.url = monitor.rstrip("/") + "/varz"
        info = read_url(self.url)
        self.identity = {k: info.get(k) for k in ("version", "go", "gomaxprocs", "max_connections", "jetstream")}
        self.cpu = ProcessCpu(local_process(info.get("pid"), ("nats-server",)))
        self.identity["cpu_metric"] = ("local process CPU delta via psutil" if self.cpu.proc
                                       else "/varz server-reported process CPU (unmatched estimator)")

    def sample(self):
        v = read_url(self.url)
        return int(v["connections"]), self.cpu.sample() if self.cpu.proc else round(float(v["cpu"]), 1)


class BorrowedSampler:
    def __init__(self, identity):
        self.identity = identity | {"writes": "synthetic fixture only; no reset/configuration/cleanup",
                                    "cpu_metric": "not sampled for borrowed broker"}

    def sample(self):
        return None, None


def check_borrowed_valkey(url, first, count, cluster):
    cls = redis.RedisCluster if cluster else redis.Redis
    r = cls.from_url(url, socket_connect_timeout=5, socket_timeout=5)
    try:
        for lo in range(first, first + count, 500):
            pipe = r.pipeline(transaction=False)
            for sid in range(lo, min(lo + 500, first + count)):
                pipe.exists(f"tok:{sid}")
            if any(pipe.execute()):
                raise RuntimeError("Borrowed Valkey fixture already contains data; choose a fresh reserved --sid-start")
    finally:
        r.close()


def phase_ok(behavior, requested, headers, bounds):
    """Prove the connection phase using conservative publisher ACK/dispatch bounds."""
    first_sent, first_ack, final_token_sent, done_sent, done_ack = bounds
    if (not 0 < requested <= headers or not 0 < first_sent <= final_token_sent <= done_sent <= done_ack
            or not first_sent <= first_ack <= done_sent):
        return False
    if behavior == "late":
        return first_ack <= requested <= headers < final_token_sent
    if behavior == "post_done":
        return done_ack <= requested
    return headers <= first_sent


def combine(parts, key):
    return np.concatenate([p[key] for p in parts])


def resilience(parts, bounds, sessions, first=0, verify_phase=True):
    keys = ("sids", "request_ns", "headers_ns", "v_beh", "missing", "dups", "extra", "ooo", "cursor_dups", "done")
    rows = list(zip(*(combine(parts, k).tolist() for k in keys), strict=True))
    if sorted(row[0] for row in rows) != list(range(first, first + sessions)) or sorted(bounds) != list(range(first, first + sessions)):
        raise RuntimeError("publisher/client output does not cover exactly the expected sessions")
    out = {}
    for i, requested, headers, b, miss, dup, extra, ooo, cdup, done in rows:
        name = BEHAVIORS[b]
        r = out.setdefault(name, dict.fromkeys(("sessions", "complete", "missing_tokens", "sessions_missing",
                                                  "duplicate_tokens", "extra_tokens", "duplicate_cursors",
                                                  "out_of_order", "no_done", "wrong_phase"), 0))
        phase = phase_ok(name, requested, headers, bounds[i]) if verify_phase else True
        r["sessions"] += 1
        r["complete"] += int(miss == dup == extra == ooo == cdup == 0 and done == 1 and phase)
        r["missing_tokens"] += miss
        r["sessions_missing"] += int(miss > 0)
        r["duplicate_tokens"] += dup
        r["extra_tokens"] += extra
        r["duplicate_cursors"] += cdup
        r["out_of_order"] += ooo
        r["no_done"] += int(done != 1)
        r["wrong_phase"] += int(not phase)
    return out


def public_endpoint(url):
    p = urlsplit(url)
    host = f"[{p.hostname}]" if p.hostname and ":" in p.hostname else p.hostname
    return f"{p.scheme}://{host}{f':{p.port}' if p.port else ''}{p.path}"


def local_endpoint(url, schemes):
    p = urlsplit(url)
    return p.scheme in schemes and p.hostname in ("127.0.0.1", "localhost", "::1")


def provenance(a, broker, scenario, server_urls, stats):
    def cmd(*argv):
        try:
            return subprocess.check_output(argv, cwd=HERE, stderr=subprocess.DEVNULL, timeout=5, text=True).strip()
        except (OSError, subprocess.SubprocessError):
            return None

    paths = ("run.py", "schedule.py", "publisher.py", "loadclient.py", "nats_setup.py", "server.py",
             "bunserver/server.ts", "uv.lock", "bunserver/bun.lock")
    git_status = cmd("git", "status", "--porcelain")
    return {
        "schema": 2, "run_id": uuid.uuid4().hex, "created_ns": time.time_ns(),
        "args": vars(a) | {k: public_endpoint(getattr(a, k)) for k in ("redis_url", "nats_url", "nats_monitor")},
        "scenario": scenario, "server_url": server_urls[0], "app_config": stats[0].get("config"),
        "replica_routing": "jetstream-group" if a.design == "nats" and a.nats_stream == "grouped" else "session",
        "replicas": [{"url": base, "config": st.get("config"), "start_clock": st.get("_clock_evidence")}
                     for base, st in zip(server_urls, stats, strict=True)],
        "source": {"git_sha": cmd("git", "rev-parse", "HEAD"),
                   "dirty": bool(git_status) if git_status is not None else None,
                   "sha256": {path: hashlib.sha256((HERE / path).read_bytes()).hexdigest() for path in paths}},
        "environment": {"os": platform.platform(), "cpu_arch": platform.machine(), "cpu_count": os.cpu_count(),
                        "memory_bytes": psutil.virtual_memory().total, "python": platform.python_version(),
                        "bun": cmd(BUN, "--version") if a.runtime == "bun" else None},
        "broker": broker.identity,
        "timing": {"policy": a.clock_mode,
                   "one_way": (a.clock_mode == "same-host"),
                   "driver_phase_clock_shared": not (a.client_wrapper or a.publisher_wrapper),
                   "client_duration": "client monotonic time",
                   "done_is_not_token": True},
    }


def check_running(process, label):
    if (rc := process.poll()) is not None:
        raise RuntimeError(f"{label} {process.pid} exited unexpectedly ({rc})")


def check_success(processes, label):
    for p in processes:
        rc = p.poll()
        if rc not in (None, 0):
            raise RuntimeError(f"{label} {p.pid} failed with exit {rc}")


def kill_all(children):
    for p in reversed(children):
        if p.poll() is None:
            p.terminate()
    for p in reversed(children):
        try:
            p.wait(timeout=2)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


def arguments():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--name", required=True)
    ap.add_argument("--sessions", type=int, default=5000)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--tokens", type=int, default=200)
    ap.add_argument("--mode", choices=("steady", "staggered"), default="steady")
    ap.add_argument("--window", type=float, default=60)
    ap.add_argument("--think", type=float, nargs=2, default=[0, 0])
    ap.add_argument("--pause", type=float, nargs=3, default=[0, 0, 0], help="prob min max")
    ap.add_argument("--workers", type=int, default=50)
    ap.add_argument("--per-worker", type=int, default=100)
    ap.add_argument("--design", choices=("pool", "pubsub", "nats"), default="pool")
    ap.add_argument("--runtime", choices=("python", "bun"), default="python")
    ap.add_argument("--nats-url", default="nats://127.0.0.1:4224")
    ap.add_argument("--nats-stream", choices=("per_key", "single", "grouped"), default="grouped")
    ap.add_argument("--nats-storage", choices=("memory", "file"), default="memory")
    ap.add_argument("--nats-replicas", type=int, default=1)
    ap.add_argument("--nats-max-age-s", type=int, default=3600)
    ap.add_argument("--nats-monitor", default="http://127.0.0.1:8224")
    ap.add_argument("--pubsub-unbatched", action="store_true")
    ap.add_argument("--behavior", choices=BEHAVIORS, default="normal")
    ap.add_argument("--wakeup", action="store_true")
    ap.add_argument("--coalesce", action="store_true")
    ap.add_argument("--clients-procs", type=int, default=6)
    ap.add_argument("--pub-procs", type=int, default=3)
    ap.add_argument("--redis-url", default="redis://127.0.0.1:6391")
    ap.add_argument("--valkey-io-threads", type=int, default=1)
    ap.add_argument("--port", type=int, default=8077)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--local-broker-pid", action="append", type=int, default=[],
                    help="sample cumulative CPU and simultaneous RSS for local managed app and listed broker PIDs")
    ap.add_argument("--app-replicas", type=int, default=1, help="managed replica processes on adjacent local ports")
    ap.add_argument("--browser-demo", action="store_true", help="allow one extra local SSE stream for the dashboard")
    ap.add_argument("--app-endpoint", action="append", default=[], help="direct prestarted app URL; repeat per replica")
    ap.add_argument("--clock-mode", choices=("same-host", "correctness-only"),
                    help="external defaults to correctness-only; same-host explicitly attests native, untunneled wall-clock sharing")
    ap.add_argument("--publisher-wrapper", help="executable wrapper for absolute Python, script, config, bounds, output argv; shared paths")
    ap.add_argument("--client-wrapper", help="executable wrapper for absolute Python, script, config, bounds, output argv; shared paths")
    ap.add_argument("--sid-start", type=int, default=0, help="first session ID in a reserved, fresh borrowed fixture range")
    ap.add_argument("--borrowed-broker", action="store_true", help="never create/delete fixtures or change broker config")
    ap.add_argument("--valkey-cluster", action="store_true", default=os.getenv("VALKEY_CLUSTER") == "1")
    ap.add_argument("--allow-insecure-app-http", action="store_true", help="allow internal key over non-loopback HTTP (local test network only)")
    ap.add_argument("--dedicated-local-broker", action="store_true",
                    help="required: broker is disposable and local; this run deletes benchmark fixtures")
    a = ap.parse_args()
    if a.dedicated_local_broker == a.borrowed_broker:
        ap.error("choose exactly one of --dedicated-local-broker or --borrowed-broker")
    broker_endpoints = ((a.nats_url, {"nats"}), (a.nats_monitor, {"http"})) if a.design == "nats" else (
        (a.redis_url, {"redis", "rediss"}),)
    if a.dedicated_local_broker and not all(local_endpoint(url, schemes) for url, schemes in broker_endpoints):
        ap.error("disposable benchmark endpoints must be local loopback URLs")
    if a.valkey_cluster and (not a.borrowed_broker or a.design != "pubsub"
                           or urlsplit(a.redis_url).path not in ("", "/", "/0")):
        ap.error("Valkey Cluster supports only Design B with --borrowed-broker and database zero")
    if a.sid_start < 0 or a.sid_start + a.sessions > 1_000_000_000 or (a.sid_start and not a.borrowed_broker):
        ap.error("nonzero session IDs require a fresh reserved borrowed-broker range within [0, 999999999]")
    if not 1 <= a.app_replicas <= 256 or not 0 < a.port <= 65536 - a.app_replicas:
        ap.error("invalid managed replica count or port range")
    if a.local_broker_pid and (a.app_endpoint or len(set(a.local_broker_pid)) != len(a.local_broker_pid)
                               or min(a.local_broker_pid) <= 1):
        ap.error("resource sampling requires managed apps and distinct local broker PIDs >1")
    if a.browser_demo and (a.app_endpoint or os.getenv("SSE_INTERNAL_KEY")
                           or os.getenv("SSE_PRODUCTION") == "1"
                           or os.getenv("SSE_HOST", "127.0.0.1") != "127.0.0.1"):
        ap.error("--browser-demo requires locally managed loopback apps without production ingress")
    if a.app_endpoint and a.app_replicas != 1:
        ap.error("use either managed --app-replicas or explicit external --app-endpoint")
    a.app_endpoint = [base.rstrip("/") for base in a.app_endpoint]
    for base in a.app_endpoint:
        try:
            p = urlsplit(base)
            valid = p.scheme in ("http", "https") and p.hostname and p.port != 0
        except ValueError:
            valid = False
        if (not valid or p.username is not None or p.password is not None or p.query or p.fragment or p.path):
            ap.error("app endpoints must be direct HTTP(S) origins without credentials, path or query")
        if (os.getenv("SSE_INTERNAL_KEY") and p.scheme == "http" and not local_endpoint(base, {"http"})
                and not a.allow_insecure_app_http):
            ap.error("use HTTPS for the SSE internal key unless the HTTP origin is loopback or explicitly permitted")
    if len(set(a.app_endpoint)) != len(a.app_endpoint):
        ap.error("each app endpoint must identify a separate replica")
    wrapped = a.publisher_wrapper or a.client_wrapper
    if a.clock_mode is None:
        a.clock_mode = "correctness-only" if a.app_endpoint or wrapped else "same-host"
    if a.clock_mode == "same-host" and (wrapped or any(not local_endpoint(base, {"http", "https"}) for base in a.app_endpoint)):
        ap.error("same-host timing requires unwrapped local drivers and untunneled loopback app endpoints")
    if wrapped and (a.mode != "steady" or a.behavior in ("late", "post_done")):
        ap.error("independent driver clocks support steady normal/reload/overlap only")
    positive = (a.sessions, a.tokens, a.rate, a.workers, a.per_worker, a.clients_procs, a.pub_procs, a.valkey_io_threads)
    if any(n <= 0 or not math.isfinite(n) for n in positive):
        ap.error("sessions, tokens, rate, worker/process counts and broker threads must be finite and positive")
    if not (1 <= a.nats_replicas <= 5) or a.nats_max_age_s < 1:
        ap.error("JetStream replicas must be 1–5 and max age at least one second")
    if not 0 < a.port <= 65535:
        ap.error("invalid server port")
    if a.behavior in ("late", "reload", "overlap") and a.tokens < 2:
        ap.error("late, reload and overlap require at least two tokens")
    if (not all(math.isfinite(n) and n >= 0 for n in (a.window, *a.think, *a.pause))
            or not a.think[0] <= a.think[1] or not a.pause[1] <= a.pause[2] or a.pause[0] > 1):
        ap.error("invalid schedule: durations must be finite/nonnegative, ranges ordered, pause probability ≤ 1")
    root = (HERE / "results").resolve()
    out = (root / a.name).resolve()
    if out == root or root not in out.parents or ".." in Path(a.name).parts or Path(a.name).is_absolute():
        ap.error("run name must identify a new directory under results/")
    return a, root, out


def measure(a, out, status, children, broker, setup_s):
    server_urls = a.app_endpoint or [f"http://127.0.0.1:{a.port + i}" for i in range(a.app_replicas)]
    server_url, servers = server_urls[0], []
    routing = "jetstream-group" if a.design == "nats" and a.nats_stream == "grouped" else "session"
    demo_replica, _ = replica_indexes(a.sid_start, a.sid_start, len(server_urls), routing)
    demo_key = uuid.uuid4().hex if a.browser_demo else None
    demo = {"demo_url": f"{server_urls[demo_replica]}/stream/{a.sid_start}?demo={demo_key}"} if demo_key else {}
    if not a.app_endpoint:
        for i in range(a.app_replicas):
            port = a.port + i
            env = dict(os.environ, REDIS_URL=a.redis_url, NUM_WORKERS=str(a.workers),
                       STREAMS_PER_WORKER=str(a.per_worker), WAKEUP="1" if a.wakeup else "0",
                       COALESCE="1" if a.coalesce else "0", DESIGN=a.design, NATS_URL=a.nats_url, NATS_STREAM=a.nats_stream,
                       NOTIFY_BATCH="0" if a.pubsub_unbatched else "1", PORT=str(port), VALKEY_CLUSTER="1" if a.valkey_cluster else "0")
            env.pop("SSE_DEMO_KEY", None)
            env.pop("SSE_DEMO_SID", None)
            if demo_key and i == demo_replica:
                env.update(SSE_DEMO_KEY=demo_key, SSE_DEMO_SID=str(a.sid_start), SSE_HOST="127.0.0.1")
            if a.runtime == "bun":
                argv, cwd = [BUN, "server.ts"], HERE / "bunserver"
            else:
                argv, cwd = [PY, "-m", "uvicorn", "server:app", "--port", str(port), "--loop", "uvloop",
                             "--http", "httptools", "--log-level", "warning", "--backlog", "8192",
                             "--timeout-keep-alive", "120"], HERE
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind(("127.0.0.1", port))
            srv = subprocess.Popen(argv, cwd=cwd, env=env)
            children.append(srv)
            servers.append(srv)

    def check_servers():
        for srv in servers:
            check_running(srv, "server")

    one_way = a.clock_mode == "same-host"
    readiness_stats = []
    for base in server_urls:
        for _ in range(100):
            check_servers()
            try:
                stats = read_stats(base, timeout=0.5)
                break
            except (OSError, ValueError):
                time.sleep(0.1)
        else:
            raise RuntimeError(f"App never became ready at {base}")
        if stats.get("design") != a.design or ("runtime" in stats and stats["runtime"] != a.runtime):
            raise RuntimeError(f"App at {base} reported an unexpected design or runtime")
        if one_way:
            stats = read_stats(base, clock=True)
        readiness_stats.append(stats)
    check_servers()
    if any(x.get("sessions", {}).get("active") != 0 for x in readiness_stats):
        raise RuntimeError("Benchmark requires dedicated app replica endpoints with no other active SSE clients")
    configs = [x.get("config") for x in readiness_stats]
    if any(x != configs[0] for x in configs):
        raise RuntimeError("App replicas must expose the same effective configuration")
    app_cpus = [ProcessCpu(psutil.Process(srv.pid)) for srv in servers]

    on_time_barrier = a.mode == "steady" and a.behavior not in ("late", "post_done")
    start_at = 0.0 if on_time_barrier else time.time() + 8
    scenario = dict(sessions=a.sessions, rate=a.rate, tokens=a.tokens, start_at=start_at, mode=a.mode,
                    window=a.window, think_min=a.think[0], think_max=a.think[1], pause_prob=a.pause[0],
                    pause_min=a.pause[1], pause_max=a.pause[2], seed=a.seed)
    # Local temporaries are in a mode-0700 run directory; manifests redact URL userinfo.
    cfg = {"scenario": scenario, "redis_url": a.redis_url, "server_url": server_url, "design": a.design,
           "nats_url": a.nats_url, "behavior": a.behavior, "server_urls": server_urls,
           "sid_start": a.sid_start, "one_way_timing": one_way, "valkey_cluster": a.valkey_cluster,
           "routing": routing,
           "independent_worker_clock": bool(a.publisher_wrapper or a.client_wrapper)}

    def workers(module, config, stem, count, extension, wrapper=None):
        step = -(-a.sessions // count)
        result = []
        for k, lo in enumerate(range(a.sid_start, a.sid_start + a.sessions, step)):
            argv = [PY, str(HERE / module), str(out / config), str(lo),
                    str(min(lo + step, a.sid_start + a.sessions)), str(out / f"{stem}_{k}.{extension}")]
            child = subprocess.Popen(([wrapper] if wrapper else []) + argv, cwd=HERE)
            result.append(child)
            children.append(child)
        return result

    write_json(out / "client_cfg.json", cfg)
    status("connecting", sessions=a.sessions, **demo)
    clients = workers("loadclient.py", "client_cfg.json", "client", a.clients_procs, "npz", a.client_wrapper)
    if on_time_barrier:
        t0 = time.monotonic()
        while not all((out / f"client_{k}.ready").is_file() for k in range(len(clients))):
            check_success(clients, "client")
            check_servers()
            if any(c.poll() is not None for c in clients) or time.monotonic() - t0 > 120:
                raise RuntimeError("not all planned SSE clients opened successfully before the start barrier")
            time.sleep(0.05)
        print(f"all {a.sessions} planned SSE clients ready in {time.monotonic() - t0:.1f}s")
        start_at = scenario["start_at"] = time.time() + 2
    manifest = provenance(a, broker, scenario, server_urls, readiness_stats)
    write_json(out / "manifest.json", manifest)
    write_json(out / "pub_cfg.json", cfg)
    status("streaming", sessions=a.sessions, start_at=start_at, **demo)
    sampler = None
    if a.local_broker_pid:
        names = ("nats-server",) if a.design == "nats" else ("valkey-server", "redis-server")
        if any(local_process(pid, names) is None for pid in a.local_broker_pid):
            raise RuntimeError("resource sampling received a PID that does not identify a local broker")
        argv = [PY, str(HERE / "tools/sample_process_resources.py"), "--out", str(out / "resources.json")]
        argv += [val for child in servers for val in ("--app", str(child.pid))]
        argv += [val for pid in a.local_broker_pid for val in ("--broker", str(pid))]
        sampler = subprocess.Popen(argv, cwd=HERE)
        children.append(sampler)
    pubs = workers("publisher.py", "pub_cfg.json", "pub", a.pub_procs, "json", a.publisher_wrapper)

    timeline = []
    for base in server_urls:
        read_stats(base)  # reset interval counters
    broker.sample()
    for app_cpu in app_cpus:
        app_cpu.sample()
    sampled_at = time.monotonic()
    failed_stats = 0
    duration = (a.window if a.mode == "staggered" else 0) + a.think[1] + (a.tokens + 1) * (1 / a.rate + a.pause[2])
    deadline = time.monotonic() + max(0, start_at - time.time()) + duration + 75
    while any(p.poll() is None for p in clients + pubs):
        check_success(clients, "client")
        check_success(pubs, "publisher")
        check_servers()
        if time.monotonic() > deadline:
            raise RuntimeError("benchmark exceeded its workload-derived deadline")
        time.sleep(1)
        conns, cpu = broker.sample()
        try:
            stats = [read_stats(base, timeout=5) for base in server_urls]
        except Exception as e:
            failed_stats += 1
            print(f"!! stats sample unavailable: {e!r}")
            continue
        now_mono = time.monotonic()
        interval = now_mono - sampled_at
        sampled_at = now_mono
        replica_cpus = [cpu_sampler.sample() for cpu_sampler in app_cpus]
        timeline.append({
            "t": round(time.time() - start_at, 3), "interval_s": round(interval, 3),
            "redis_clients": conns, "redis_cpu_pct": cpu, "server_cpu_pct": sum(replica_cpus) if replica_cpus else None,
            "replica_cpu_pct": replica_cpus,
            "active": sum(r["sessions"]["active"] - r.get("browser_demo", {}).get("active", 0) for r in stats),
            "demo_active": sum(r.get("browser_demo", {}).get("active", 0) for r in stats),
            "msgs_per_s": round(sum(r["msgs"] for r in stats) / interval, 1),
            "xreads_per_s": round(sum(r["xreads"] for r in stats) / interval, 1), "xread_timeouts": sum(r["timeouts"] for r in stats),
            "max_batch": max(r["max_batch"] for r in stats), "max_qdepth": max(r["sessions"]["max_qdepth"] for r in stats),
            "loop_lag_p99": round(max(r["loop_lag_ms"]["p99"] for r in stats), 1), "loop_lag_max": round(max(r["loop_lag_ms"]["max"] for r in stats), 1),
            "missed_stats_since_last": failed_stats,
        })
        failed_stats = 0
        write_json(out / "live.json", timeline)
        tl = timeline[-1]
        print(f"t={tl['t']:6.1f}s active={tl['active']:5d} events/s={tl['msgs_per_s']:8.1f} "
              f"broker_conns={conns} broker_cpu={cpu}% srv_cpu={tl['server_cpu_pct']}%")
    check_success(clients, "client")
    check_success(pubs, "publisher")
    check_servers()
    if sampler:
        check_running(sampler, "resource sampler")
        sampler.terminate()
        if sampler.wait(timeout=5) or not (out / "resources.json").is_file():
            raise RuntimeError("resource sampler did not produce a result")
    status("analyzing")
    parts = []
    for k in range(len(clients)):
        with np.load(out / f"client_{k}.npz", allow_pickle=False) as part:
            parts.append(dict(part))
    pubstats = [json.loads((out / f"pub_{k}.json").read_text()) for k in range(len(pubs))]
    terminal = [read_stats(base, clock=one_way) for base in server_urls]
    terminal_sessions = [st["sessions"] for st in terminal]
    for replica, initial, final in zip(manifest["replicas"], readiness_stats, terminal, strict=True):
        demo_opens = final.get("browser_demo", {}).get("opened", 0) - initial.get("browser_demo", {}).get("opened", 0)
        replica["demo_opened_delta"] = demo_opens
        replica["opened_delta"] = final["sessions"]["opened"] - initial["sessions"]["opened"] - demo_opens
        replica["end_clock"] = final.get("_clock_evidence")
    write_json(out / "manifest.json", manifest)
    return aggregate(a, parts, pubstats, timeline, manifest, setup_s, out, status, terminal_sessions)


def aggregate(a, parts, pubstats, timeline, manifest, setup_s, out, status, terminal_sessions):
    bounds = {}
    for p in pubstats:
        for i, v in p.pop("bounds").items():
            i = int(i)
            if i in bounds:
                raise RuntimeError("duplicate session in publisher output")
            bounds[i] = v
    pub_total = sum(p["xadds"] for p in pubstats)
    if pub_total != a.sessions * (a.tokens + 1):
        raise RuntimeError("publisher outputs do not account for every token and DONE")
    driver_phase_verified = manifest["timing"]["driver_phase_clock_shared"]
    recovered = resilience(parts, bounds, a.sessions, a.sid_start, driver_phase_verified)
    nerrors = int(sum(int(p["nerrors"][0]) for p in parts))
    opened_per_replica = [r["opened_delta"] for r in manifest["replicas"]]
    count = len(opened_per_replica)
    expected_per_replica = [0] * count
    for sid in range(a.sid_start, a.sid_start + a.sessions):
        primary, resume = replica_indexes(sid, a.sid_start, count, manifest["replica_routing"])
        expected_per_replica[primary] += 1
        if a.behavior in ("reload", "overlap"):
            expected_per_replica[resume] += 1
    opened, expected_opens = sum(opened_per_replica), sum(expected_per_replica)
    demo_opened = sum(r["demo_opened_delta"] for r in manifest["replicas"])
    valid = (nerrors == 0 and opened_per_replica == expected_per_replica
             and 0 <= demo_opened <= int(a.browser_demo)
             and all(r["complete"] == r["sessions"] for r in recovered.values()))
    cat = lambda key: combine(parts, key)
    lat = cat("lat")
    expected = a.sessions * a.tokens
    negative = int(((cat("srv_lat") < 0) | (cat("deliver") < 0)).sum())
    one_way = manifest["timing"]["one_way"]
    latency_valid = one_way and a.behavior == "normal" and valid and lat.size == expected and cat("scheduled_to_delivery_ms").size == expected and not negative
    if one_way and a.behavior == "normal":
        valid = latency_valid
    active_tl = [x for x in timeline if x["msgs_per_s"] > 0] or timeline

    def peak(key):
        return max((x[key] for x in timeline if x[key] is not None), default=None)

    def avg(key):
        xs = [x[key] for x in active_tl if x[key] is not None]
        return round(float(np.mean(xs)), 1) if xs else None

    def quant(key):
        return pct(cat(key)) if latency_valid else {}

    def percentage(pred):
        return round(100 * float(pred.mean()), 3) if latency_valid and pred.size else None

    sample = parts[0]["sample"]
    strip = [] if not len(sample) else [[round((p - sample[0, 0]) / 1e6, 1), round((r - sample[0, 0]) / 1e6, 1)]
                                       for p, r in sample]
    extra_gap = cat("gap_extra")
    actual_sec = ((max(v[4] for v in bounds.values()) - min(v[0] for v in bounds.values())) / 1e9
                  if driver_phase_verified else None)
    res = {
        "name": a.name, "args": manifest["args"], "manifest_id": manifest["run_id"],
        "valid": valid, "latency_comparable": latency_valid, "live_latency_samples": int(lat.size),
        "publish_events_including_done": pub_total, "publisher_parts": pubstats,
        "connection_check": {"expected_opens": expected_opens, "observed_opens": opened,
                             "expected_per_replica": expected_per_replica, "observed_per_replica": opened_per_replica,
                             "browser_demo_opens": demo_opened,
                             "terminal_server_sessions": terminal_sessions[0] if count == 1 else terminal_sessions},
        "driver_phase_verified": driver_phase_verified,
        "publisher_tokens_per_second": round(expected / actual_sec, 1) if actual_sec and actual_sec > 0 else None,
        "loss": {"expected_tokens": expected, "received_tokens": int(cat("received").sum()),
                 "missing": int(cat("missing").sum()), "duplicates": int(cat("dups").sum()),
                 "extra": int(cat("extra").sum()), "sessions_with_errors": nerrors,
                 "sample_errors": [e for p in parts for e in p["errors"].tolist() if e][:5]},
        "behavior": a.behavior, "resilience": recovered,
        "latency_ms": quant("lat"),
        "latency_breakdown_ms": {"pub_to_worker": quant("srv_lat"), "worker_to_client": quant("deliver")},
        "scheduled_to_delivery_ms": quant("scheduled_to_delivery_ms"),
        "ttft_extra_ms": quant("ttft_extra"),
        "http_request_to_first_frame_ms": pct(cat("request_to_first_ms")),
        "clock_order_violations": negative,
        "jank": {
            "intended_interval_ms": round(1000 / a.rate, 1), "extra_gap_ms": quant("gap_extra"),
            "pct_tokens_delayed_gt_50ms": percentage(extra_gap > 50),
            "pct_tokens_delayed_gt_100ms": percentage(extra_gap > 100),
            "pct_tokens_delayed_gt_250ms": percentage(extra_gap > 250),
            "pct_tokens_bursted_lt_2ms": percentage(cat("client_gap") < 2),
        },
        "broker": "nats" if a.design == "nats" else "valkey",
        "broker_threads": manifest["broker"].get("io_threads"),
        "runtime": a.runtime, "setup_s": round(setup_s, 2),
        "redis": {"max_connections": peak("redis_clients"), "cpu_pct_avg": avg("redis_cpu_pct"),
                  "cpu_pct_max": peak("redis_cpu_pct")},
        "server": {"cpu_pct_avg": avg("server_cpu_pct"), "cpu_pct_max": peak("server_cpu_pct"),
                   "loop_lag_max_ms": peak("loop_lag_max"), "peak_tok_per_s": peak("msgs_per_s")},
        "confounds": {"publisher_sched_lag_ms_max": max(p["sched_lag_ms"]["max"] for p in pubstats),
                      "publisher_sched_lag_ms_p99": max(p["sched_lag_ms"]["p99"] for p in pubstats),
                      "client_loop_lag_ms": pct(cat("loop_lag"), (50, 99))},
        "timeline": timeline, "sample": strip if latency_valid else [],
    }
    write_json(out / "result.json", res)
    status("done" if valid else "invalid", valid=valid)
    print(json.dumps({k: v for k, v in res.items() if k not in ("timeline", "args", "publisher_parts")},
                     indent=2, allow_nan=False))
    return 0 if valid else 2


def main():
    a, root, out = arguments()
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".run.lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("another benchmark run is using this checkout") from None
        try:
            out.mkdir(parents=True, exist_ok=False, mode=0o700)
        except FileExistsError:
            raise SystemExit(f"run {a.name!r} already exists; choose a fresh name") from None

        def status(phase, **kw):
            write_json(out / "status.json", {"phase": phase, "ts": time.time(), "design": a.design,
                                             "runtime": a.runtime, **kw})

        signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
        children, valkey, nats_prepared = [], None, False
        try:
            status("setup")
            if a.borrowed_broker:
                setup_s = 0.0
                if a.design == "nats":
                    profiles = asyncio.run(nats_setup.verify_borrowed(a.sessions, a.sid_start, a.nats_url, a.nats_stream))
                    broker = BorrowedSampler({"layout": a.nats_stream, "observed_stream_profiles": profiles})
                else:
                    check_borrowed_valkey(a.redis_url, a.sid_start, a.sessions, a.valkey_cluster)
                    broker = BorrowedSampler({"mode": "cluster" if a.valkey_cluster else "standalone"})
            elif a.design == "nats":
                broker = NatsSampler(a.nats_monitor)
                nats_prepared = True
                for layout in ("single", "per_key", "grouped"):
                    nats_setup.main("delete", a.sessions, a.nats_url, layout)
                broker.identity["fixture"] = {"layout": a.nats_stream, "storage": a.nats_storage,
                                              "replicas": a.nats_replicas, "max_age_s": a.nats_max_age_s}
                setup_s = nats_setup.main("create", a.sessions, a.nats_url, a.nats_stream,
                                          storage=a.nats_storage, replicas=a.nats_replicas,
                                          max_age_s=a.nats_max_age_s)
            else:
                broker = valkey = ValkeySampler(a.redis_url)
                broker.prepare(a.valkey_io_threads, a.sessions)
                setup_s = 0.0
            return measure(a, out, status, children, broker, setup_s)
        except BaseException as e:
            status("failed", error_type=type(e).__name__)
            raise
        finally:
            kill_all(children)
            if nats_prepared:
                nats_setup.main("delete", a.sessions, a.nats_url, a.nats_stream)
            if valkey:
                valkey.close()


if __name__ == "__main__":
    sys.exit(main())
