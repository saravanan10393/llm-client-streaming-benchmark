"""Local control UI for comparable single-broker or replicated-process sweeps."""
import asyncio
from contextlib import asynccontextmanager, suppress
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import sys
import tempfile
import time
from typing import Literal
import uuid

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

HERE = Path(__file__).resolve().parent
SWEEPS = HERE / "results" / "sweeps"
BIN = HERE / "bin"
RUNTIMES = ("python", "bun")
DESIGNS = ("pool", "pubsub", "nats")
proc: asyncio.subprocess.Process | None = None
task: asyncio.Task | None = None
state = {"running": False, "stop": False, "valkey": False, "nats": False, "sweep_id": None,
         "profile": "baseline", "replicas": 1, "nats_stream_replicas": 1, "counts": [], "designs": [], "runtimes": [],
         "current": None, "current_design": None, "current_runtime": None, "error": None,
         "case_errors": [], "completed": 0, "browser_demo": False}


class SweepReq(BaseModel):
    counts: list[int] = Field(min_length=1, max_length=20)
    rate: float = Field(default=10, gt=0, le=1000, allow_inf_nan=False)
    tokens: int = Field(default=100, ge=1, le=2000)
    designs: list[Literal["pool", "pubsub", "nats"]] = Field(default_factory=lambda: ["pool", "pubsub"])
    runtimes: list[Literal["python", "bun"]] = Field(default_factory=lambda: ["python"])
    wakeup: bool = False
    b_unbatched: bool = False
    c_stream: Literal["grouped", "per_key", "single"] = "grouped"
    coalesce: bool = False
    browser_demo: bool = False
    behavior: Literal["normal", "late", "post_done", "reload", "overlap"] = "normal"
    profile: Literal["baseline", "replicated"] = "baseline"
    replicas: int | None = Field(default=None, ge=1, le=4)
    nats_stream_replicas: Literal[1, 3] = 1


def run_dir(design: str, runtime: str, n: int) -> str:
    return f"{design}-n{n}" if runtime == "python" else f"{design}-{runtime}-n{n}"


def write_json(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, allow_nan=False))
    tmp.replace(path)


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def app_port(count):
    """Pick a loopback-only contiguous free port block for managed replica processes."""
    for _ in range(100):
        sockets = [socket.socket() for _ in range(count)]
        try:
            sockets[0].bind(("127.0.0.1", 0))
            first = sockets[0].getsockname()[1]
            if first + count - 1 > 65535:
                continue
            for i, sock in enumerate(sockets[1:], start=1):
                sock.bind(("127.0.0.1", first + i))
            return first
        except OSError:
            pass
        finally:
            for sock in sockets:
                sock.close()
    raise RuntimeError("could not reserve local app replica ports")


def signal_group(child, sig):
    if child and child.returncode is None:
        with suppress(ProcessLookupError):
            os.killpg(child.pid, sig)


async def stop_child(child, *, fixture=False):
    if not child:
        return
    if child.returncode is None:
        # The fixture handles SIGTERM itself; let it close/wait for native servers.
        if fixture:
            with suppress(ProcessLookupError):
                child.terminate()
        else:
            signal_group(child, signal.SIGTERM)
        try:
            await asyncio.wait_for(child.wait(), timeout=8)
        except TimeoutError:
            signal_group(child, signal.SIGKILL)
            await child.wait()


async def fixture_ready(child, path):
    deadline = time.monotonic() + 45
    while not state["stop"] and time.monotonic() < deadline:
        if child.returncode is not None:
            raise RuntimeError(f"broker fixture exited with status {child.returncode}; see fixture logs")
        if data := read_json(path):
            return data
        await asyncio.sleep(.15)
    if not state["stop"]:
        raise RuntimeError("timed out waiting for the local broker fixture; see fixture logs")
    return None


async def run_case(d, sweep_id, req, n, design, rt):
    global proc
    name = run_dir(design, rt, n)
    env = dict(os.environ)
    env.pop("SSE_INTERNAL_KEY", None)
    env.update(PATH=f"{BIN}{os.pathsep}{env.get('PATH', '')}", VALKEY_CLUSTER="0",
               SSE_PRODUCTION="0", SSE_HOST="127.0.0.1", KEY_PREFIX="tok:", NOTIFY_PREFIX="n:")
    log_dir = d / "broker-logs" / name
    log_dir.mkdir(parents=True)
    fixture = None
    rdir = d / name
    fixture_parent = SWEEPS.parent / ".dashboard-fixtures"
    fixture_parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="sse-brokers-", dir=fixture_parent) as work:
        state_dir = Path(work) / "state"
        try:
            with (log_dir / "fixture.log").open("w") as log:
                fixture = await asyncio.create_subprocess_exec(
                    sys.executable, str(HERE / "tools" / "dashboard_brokers.py"),
                    "--work-dir", str(state_dir), "--design", design, "--profile", req.profile,
                    "--stream-replicas", str(req.nats_stream_replicas),
                    cwd=HERE, env=env, stdout=log, stderr=asyncio.subprocess.STDOUT, start_new_session=True)
            broker = await fixture_ready(fixture, state_dir / "topology.json")
            if broker is None:
                return
            state.update(valkey=design != "nats", nats=design == "nats")
            topology = {k: v for k, v in broker.items()
                        if k not in ("pids", "redis_url", "nats_urls", "nats_monitor")}
            topology["app_replicas"] = req.replicas
            write_json(log_dir / "topology.json", topology)
            args = [sys.executable, "run.py", "--name", f"sweeps/{sweep_id}/{name}", "--sessions", str(n),
                    "--design", design, "--runtime", rt, "--rate", str(req.rate), "--tokens", str(req.tokens),
                    "--app-replicas", str(req.replicas), "--port", str(app_port(req.replicas)),
                    "--clients-procs", str(min(6, max(1, n // 400))), "--pub-procs", str(min(3, max(1, n // 1500))),
                    "--nats-stream", req.c_stream, "--behavior", req.behavior]
            for pid in broker["pids"]:
                args.extend(("--local-broker-pid", str(pid)))
            if design == "nats":
                env["NATS_SERVERS"] = ",".join(broker["nats_urls"])
                args.extend(("--dedicated-local-broker", "--nats-url", broker["nats_urls"][0],
                             "--nats-monitor", broker["nats_monitor"], "--nats-replicas",
                             str(broker["stream_replicas"]), "--nats-storage", broker["storage"]))
            else:
                args.extend(("--borrowed-broker", "--sid-start", "100000", "--redis-url", broker["redis_url"]))
            if req.wakeup:
                args.append("--wakeup")
            if req.b_unbatched:
                args.append("--pubsub-unbatched")
            if req.browser_demo:
                args.append("--browser-demo")
            if req.coalesce:
                args.append("--coalesce")
            if state["stop"]:
                return
            with (d / f"{name}.log").open("w") as log:
                proc = await asyncio.create_subprocess_exec(*args, cwd=HERE, env=env, stdout=log,
                                                            stderr=asyncio.subprocess.STDOUT, start_new_session=True)
                # A stop may have arrived while create_subprocess_exec yielded.
                if state["stop"]:
                    signal_group(proc, signal.SIGTERM)
                bench_exit = asyncio.create_task(proc.wait())
                broker_exit = asyncio.create_task(fixture.wait())
                try:
                    done, _ = await asyncio.wait((bench_exit, broker_exit), return_when=asyncio.FIRST_COMPLETED)
                    if broker_exit in done and not state["stop"]:
                        raise RuntimeError(f"broker fixture exited during run with status {broker_exit.result()}")
                    rc = await bench_exit
                finally:
                    for waiter in (bench_exit, broker_exit):
                        if not waiter.done():
                            waiter.cancel()
                    await asyncio.gather(bench_exit, broker_exit, return_exceptions=True)
            if rdir.is_dir():
                write_json(rdir / "broker_topology.json", topology)
            if rc != 0 and not state["stop"]:
                raise RuntimeError(f"runner exited {rc}; see results/sweeps/{sweep_id}/{name}.log")
        finally:
            await stop_child(proc)
            proc = None
            await stop_child(fixture, fixture=True)
            for log in state_dir.glob("*.log"):
                shutil.copyfile(log, log_dir / log.name)
            state.update(valkey=False, nats=False)


async def run_sweep(sweep_id, req):
    d = SWEEPS / sweep_id
    meta = {"id": sweep_id, "started": time.time(), **req.model_dump(), "failures": []}
    try:
        d.mkdir(parents=True, exist_ok=False)
        write_json(d / "sweep.json", meta)
        for n in req.counts:
            for design in req.designs:
                for rt in req.runtimes:
                    if state["stop"]:
                        return
                    state.update(current=n, current_design=design, current_runtime=rt)
                    try:
                        await run_case(d, sweep_id, req, n, design, rt)
                    except Exception as e:
                        summary = {"sessions": n, "design": design, "runtime": rt, "error": str(e)}
                        state["case_errors"].append(summary)
                        meta["failures"].append(summary)
                        state["error"] = f"{design} ({rt}), {n} clients: {e}"
                        write_json(d / "sweep.json", meta)
                    finally:
                        state["completed"] += 1
    except Exception as e:
        state["error"] = str(e)
    finally:
        state.update(running=False, current=None, current_design=None, current_runtime=None,
                     valkey=False, nats=False)
        if d.is_dir():
            meta.update(finished=time.time(), stopped=state["stop"], completed=state["completed"])
            write_json(d / "sweep.json", meta)


async def start(req: SweepReq):
    global task
    if state["running"]:
        raise HTTPException(409, "a sweep is already running")
    if any(not 1 <= c <= 8000 for c in req.counts):
        raise HTTPException(400, "give client counts between 1 and 8000")
    if req.behavior in ("late", "reload", "overlap") and req.tokens < 2:
        raise HTTPException(400, "late, reload and overlap require at least two tokens")
    req.counts = sorted(set(req.counts))
    req.designs = [d for d in DESIGNS if d in req.designs]
    req.runtimes = [r for r in RUNTIMES if r in req.runtimes]
    if not req.designs or not req.runtimes:
        raise HTTPException(400, "choose at least one design and one runtime")
    req.replicas = req.replicas or (2 if req.profile == "replicated" else 1)
    if req.nats_stream_replicas == 3 and req.profile != "replicated":
        raise HTTPException(400, "JetStream R3 requires the three-broker profile")
    if req.profile == "replicated" and "nats" in req.designs and req.c_stream == "per_key" and max(req.counts) > 200:
        raise HTTPException(400, "replicated per-key JetStream is limited to 200 sessions; use grouped layout for larger runs")
    sweep_id = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    state.update(running=True, stop=False, sweep_id=sweep_id, profile=req.profile, replicas=req.replicas,
                 nats_stream_replicas=req.nats_stream_replicas, counts=req.counts, designs=req.designs, runtimes=req.runtimes, current=None, current_design=None,
                 current_runtime=None, error=None, case_errors=[], completed=0, browser_demo=req.browser_demo)
    task = asyncio.create_task(run_sweep(sweep_id, req))
    return {"sweep_id": sweep_id}


async def stop():
    state["stop"] = True
    signal_group(proc, signal.SIGTERM)
    return {"ok": True}


@asynccontextmanager
async def lifespan(_app):
    autorun = os.getenv("SSE_DASHBOARD_AUTORUN")
    if autorun in ("replicated", "replicated-r3"):
        await start(SweepReq(counts=[2500, 5000], designs=list(DESIGNS), runtimes=list(RUNTIMES),
                             profile="replicated", replicas=2, rate=10, tokens=100, wakeup=True, browser_demo=True,
                             nats_stream_replicas=3 if autorun == "replicated-r3" else 1))
    elif autorun:
        raise RuntimeError("SSE_DASHBOARD_AUTORUN must be replicated, replicated-r3 or unset")
    try:
        yield
    finally:
        if task and not task.done():
            await stop()
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=15)
            except TimeoutError:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task


app = FastAPI(lifespan=lifespan)
app.post("/api/sweep")(start)
app.post("/api/stop")(stop)


@app.get("/api/state")
async def get_state():
    out = dict(state)
    if state["running"] and state["current"] is not None:
        rd = SWEEPS / state["sweep_id"] / run_dir(state["current_design"], state["current_runtime"], state["current"])
        out["run"] = read_json(rd / "status.json")
        out["live"] = (read_json(rd / "live.json") or [])[-60:]
    return out


def summarize(r, directory):
    result = {k: r[k] for k in ("loss", "latency_ms", "latency_breakdown_ms", "ttft_extra_ms",
                                "jank", "redis", "server", "confounds", "sample")}
    result.update(sessions=r["args"]["sessions"], design=r["args"].get("design", "pool"),
                  runtime=r["args"].get("runtime", "python"))
    fields = ("resilience", "behavior", "valid", "latency_comparable", "scheduled_to_delivery_ms",
              "manifest_id", "broker_threads", "connection_check", "publisher_tokens_per_second")
    result.update({k: r.get(k) for k in fields})
    result["resources"] = read_json(directory / "resources.json")
    result["broker_topology"] = read_json(directory / "broker_topology.json")
    return result


@app.get("/api/sweeps")
async def sweeps():
    out = []
    for d in sorted(SWEEPS.glob("*"), reverse=True):
        meta = read_json(d / "sweep.json")
        if not meta:
            continue
        runs = [summarize(r, p) for p in d.iterdir() if p.is_dir() and (r := read_json(p / "result.json"))]
        meta.setdefault("designs", ["pool"])
        meta.setdefault("runtimes", ["python"])
        meta.setdefault("profile", "baseline")
        meta.setdefault("replicas", 1)
        meta["runs"] = sorted(runs, key=lambda r: (r["sessions"], r["design"], r["runtime"]))
        out.append(meta)
    return out


@app.get("/")
async def index():
    return FileResponse(HERE / "static" / "index.html", headers={"Cache-Control": "no-store"})


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("PORT", "8091")), log_level="warning")
