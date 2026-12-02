"""Control app: start client-count sweeps, watch one session stream live, compare results.

uv run python dashboard.py    ->  http://127.0.0.1:8090
"""
import asyncio
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path

import redis.asyncio as aioredis
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

HERE = Path(__file__).parent
SWEEPS = HERE / "results" / "sweeps"
REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6391")
NATS_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4224")
NATS_MONITOR = os.getenv("NATS_MONITOR", "http://127.0.0.1:8224")
# Brokers run natively from bin/ (start.sh installs them): valkey-server 9.0.3, nats-server 2.12.15.
# NATS_PROCS caps nats-server at 4 cores; Valkey stays single-threaded (VALKEY_IO_THREADS=1).
BIN = HERE / "bin"
BROKER_DIR = HERE / "results" / "brokers"
NATS_PROCS = os.getenv("NATS_PROCS", "4")
VALKEY_IO_THREADS = os.getenv("VALKEY_IO_THREADS", "1")  # single-threaded; run.py also sets it per run

app = FastAPI()
state = {"running": False, "stop": False, "valkey": False, "nats": False, "sweep_id": None, "counts": [], "designs": [], "runtimes": [],
         "current": None, "current_design": None, "current_runtime": None, "error": None}
RUNTIMES = ("python", "bun")


def run_dir(design: str, runtime: str, n: int) -> str:
    """python keeps the original name so older sweeps still load"""
    return f"{design}-n{n}" if runtime == "python" else f"{design}-{runtime}-n{n}"
proc: asyncio.subprocess.Process | None = None


class SweepReq(BaseModel):
    counts: list[int]
    rate: float = 10
    tokens: int = 100
    designs: list[str] = ["pool", "pubsub"]
    runtimes: list[str] = ["python"]
    wakeup: bool = False
    b_unbatched: bool = False
    c_stream: str = "grouped"  # grouped | per_key | single
    coalesce: bool = False
    behavior: str = "normal"  # normal | late | reload | overlap: what every client does (run.py --behavior)


async def valkey_ok() -> bool:
    r = aioredis.Redis.from_url(REDIS_URL, socket_connect_timeout=1, socket_timeout=1)
    try:
        return bool(await r.ping())
    except Exception:
        return False
    finally:
        await r.aclose()


def start_native(name: str, cmd: list[str], env: dict | None = None):
    """Start a broker in its own session so it outlives a dashboard restart; log to results/brokers/."""
    BROKER_DIR.mkdir(parents=True, exist_ok=True)
    log = open(BROKER_DIR / f"{name}.log", "a")
    subprocess.Popen(cmd, cwd=BROKER_DIR, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                     env=dict(os.environ, **(env or {})),
                     preexec_fn=lambda: __import__("resource").setrlimit(
                         __import__("resource").RLIMIT_NOFILE, (20000, 20000)))


async def ensure_valkey():
    if await valkey_ok():
        return
    port = REDIS_URL.rsplit(":", 1)[1].split("/")[0]
    start_native("valkey", [str(BIN / "valkey-server"), "--port", port, "--bind", "127.0.0.1", "--maxclients", "10000",
                            "--save", "", "--appendonly", "no", "--io-threads", VALKEY_IO_THREADS])
    for _ in range(30):
        if await valkey_ok():
            return
        await asyncio.sleep(0.3)
    raise RuntimeError("native Valkey did not come up on " + REDIS_URL + " (see results/brokers/valkey.log)")


def nats_ok() -> bool:
    try:
        with urllib.request.urlopen(NATS_MONITOR + "/healthz?js-enabled-only=true", timeout=1) as r:
            return r.status == 200
    except Exception:
        return False


async def ensure_nats():
    if nats_ok():
        return
    port = NATS_URL.rsplit(":", 1)[1]
    mport = NATS_MONITOR.rsplit(":", 1)[1]
    (BROKER_DIR / "natsjs").mkdir(parents=True, exist_ok=True)
    start_native("nats", [str(BIN / "nats-server"), "-a", "127.0.0.1", "-p", port, "-m", mport, "-js",
                          "-sd", str(BROKER_DIR / "natsjs")], env={"GOMAXPROCS": NATS_PROCS})
    for _ in range(30):
        if nats_ok():
            return
        await asyncio.sleep(0.3)
    raise RuntimeError("native NATS JetStream did not come up on " + NATS_URL + " (see results/brokers/nats.log)")


async def run_sweep(sweep_id: str, req: SweepReq):
    global proc
    d = SWEEPS / sweep_id
    d.mkdir(parents=True, exist_ok=True)
    (d / "sweep.json").write_text(json.dumps({"id": sweep_id, "started": time.time(), **req.model_dump()}))
    try:
        if any(d != "nats" for d in req.designs):
            await ensure_valkey()
            state["valkey"] = True
        if "nats" in req.designs:
            await ensure_nats()
            state["nats"] = True
        for n, design, rt in [(n, d, rt) for n in req.counts for d in req.designs for rt in req.runtimes]:
            if state["stop"]:
                break
            state.update(current=n, current_design=design, current_runtime=rt)
            name = run_dir(design, rt, n)
            args = [sys.executable, "run.py", "--dedicated-local-broker", "--name", f"sweeps/{sweep_id}/{name}", "--sessions", str(n),
                    "--design", design, "--runtime", rt, "--redis-url", REDIS_URL, "--nats-url", NATS_URL,
                    "--nats-monitor", NATS_MONITOR,
                    "--rate", str(req.rate), "--tokens", str(req.tokens),
                    "--valkey-io-threads", VALKEY_IO_THREADS,
                    "--clients-procs", str(min(6, max(1, n // 400))), "--pub-procs", str(min(3, max(1, n // 1500)))]
            args += ["--wakeup"] if req.wakeup else []
            args += ["--pubsub-unbatched"] if req.b_unbatched else []
            args += ["--nats-stream", req.c_stream if req.c_stream in ("single", "per_key", "grouped") else "grouped"]
            args += ["--coalesce"] if req.coalesce else []
            args += ["--behavior", req.behavior if req.behavior in ("normal", "late", "post_done", "reload", "overlap") else "normal"]
            with open(d / f"{name}.log", "w") as log:
                proc = await asyncio.create_subprocess_exec(*args, cwd=HERE, stdout=log, stderr=subprocess.STDOUT,
                                                            start_new_session=True)
                rc = await proc.wait()
            if rc != 0 and not state["stop"]:
                state["error"] = (f"{design} ({rt}) run for {n} clients exited with {rc}; "
                                  f"see results/sweeps/{sweep_id}/{name}.log")
                break
            await asyncio.sleep(1)  # let ports and sockets settle between runs
    except Exception as e:
        state["error"] = repr(e)
    finally:
        state.update(running=False, current=None, current_design=None, current_runtime=None)
        proc = None


@app.post("/api/sweep")
async def start(req: SweepReq):
    if state["running"]:
        raise HTTPException(409, "a sweep is already running")
    counts = sorted({c for c in req.counts if 1 <= c <= 8000})
    if not counts:
        raise HTTPException(400, "give client counts between 1 and 8000")
    req.counts = counts
    req.designs = [d for d in ("pool", "pubsub", "nats") if d in req.designs]
    if not req.designs:
        raise HTTPException(400, "pick at least one design")
    req.runtimes = [r for r in RUNTIMES if r in req.runtimes]
    if not req.runtimes:
        raise HTTPException(400, "pick at least one runtime")
    sweep_id = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    state.update(running=True, stop=False, sweep_id=sweep_id, counts=counts, designs=req.designs,
                 runtimes=req.runtimes, current=None, current_design=None, current_runtime=None, error=None)
    asyncio.create_task(run_sweep(sweep_id, req))
    return {"sweep_id": sweep_id}


@app.post("/api/stop")
async def stop():
    state["stop"] = True
    if proc and proc.returncode is None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    return {"ok": True}


def read_json(p: Path):
    try:
        return json.loads(p.read_text())
    except Exception:
        return None


@app.get("/api/state")
async def get_state():
    # The status dashboard must not open extra broker connections during a measurement.
    if not state["running"]:
        state.update(valkey=await valkey_ok(), nats=nats_ok())
    out = dict(state)
    if state["running"] and state["current"]:
        rd = SWEEPS / state["sweep_id"] / run_dir(state["current_design"], state["current_runtime"], state["current"])
        out["run"] = read_json(rd / "status.json")
        out["live"] = (read_json(rd / "live.json") or [])[-60:]
    return out


def summarize(r: dict) -> dict:
    return {k: r[k] for k in ("loss", "latency_ms", "latency_breakdown_ms", "ttft_extra_ms", "jank", "redis",
                              "server", "confounds", "sample")} | {"sessions": r["args"]["sessions"],
                                                                     "design": r["args"].get("design", "pool"),
                                                                     "runtime": r["args"].get("runtime", "python"),
                                                                     "resilience": r.get("resilience"),
                                                                     "behavior": r.get("behavior", "normal"),
                                                                     "valid": r.get("valid"),
                                                                     "latency_comparable": r.get("latency_comparable"),
                                                                     "scheduled_to_delivery_ms": r.get("scheduled_to_delivery_ms"),
                                                                     "manifest_id": r.get("manifest_id"),
                                                                     "broker_threads": r.get("broker_threads")}


@app.get("/api/sweeps")
async def sweeps():
    out = []
    for d in sorted(SWEEPS.glob("*"), reverse=True):
        meta = read_json(d / "sweep.json")
        if not meta:
            continue
        runs = [summarize(r) for r in (read_json(p / "result.json") for p in d.iterdir() if p.is_dir()) if r]
        meta.setdefault("designs", ["pool"])
        meta.setdefault("runtimes", ["python"])
        meta["runs"] = sorted(runs, key=lambda r: (r["sessions"], r["design"], r["runtime"]))
        out.append(meta)
    return out


@app.get("/")
async def index():
    return FileResponse(HERE / "static" / "index.html", headers={"Cache-Control": "no-store"})


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("PORT", "8091")), log_level="warning")
