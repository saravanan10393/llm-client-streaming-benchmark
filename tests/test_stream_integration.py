"""Real socket contracts against isolated Valkey/NATS and both app runtimes.
Run: PATH=<bun,valkey-server,nats-server>:$PATH uv run --frozen python -m unittest discover -s tests -p test_stream_integration.py
"""
import asyncio
from contextlib import asynccontextmanager
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

import aiohttp
import nats
from nats.js.api import StorageType
from redis.asyncio import Redis

ROOT = Path(__file__).resolve().parents[1]


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def eventually(check, timeout=7):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        try:
            result = await check()
            if result:
                return result
        except (OSError, aiohttp.ClientError):
            pass
        await asyncio.sleep(0.025)
    raise AssertionError("condition not reached")


async def tcp_ready(p):
    try:
        _, writer = await asyncio.open_connection("127.0.0.1", p)
    except OSError:
        return False
    writer.close()
    await writer.wait_closed()
    return True


@asynccontextmanager
async def process(args, *, env=None, newdir=None):
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(args, cwd=newdir or ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            yield proc
        except Exception:
            log.seek(0)
            print(log.read().decode(errors="replace")[-5000:], file=sys.stderr)
            raise
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    await asyncio.to_thread(proc.wait, 4)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    await asyncio.to_thread(proc.wait)


@asynccontextmanager
async def broker(design):
    p = port()
    with tempfile.TemporaryDirectory() as db:
        if design == "nats":
            args = ["nats-server", "-a", "127.0.0.1", "-p", str(p), "-js", "-sd", db]
        else:
            args = ["valkey-server", "--port", str(p), "--bind", "127.0.0.1", "--save", "",
                    "--appendonly", "no", "--dir", db]
        async with process(args):
            await eventually(lambda: tcp_ready(p))
            if design == "nats":
                nc = await nats.connect(f"nats://127.0.0.1:{p}")
                js = nc.jetstream()
                await js.add_stream(name="TOK_G0", subjects=["tok.0", "tok.1"], storage=StorageType.MEMORY)

                async def send(sid, seq, *, done=False, notify=True):
                    payload = f"{seq}|{time.time_ns()}|{'__done__' if done else 'word'}".encode()
                    return (await js.publish(f"tok.{sid}", payload)).seq
                try:
                    yield {"NATS_URL": f"nats://127.0.0.1:{p}"}, send, None
                finally:
                    await nc.close()
            else:
                url = f"redis://127.0.0.1:{p}"
                redis = Redis.from_url(url)

                async def send(sid, seq, *, done=False, notify=True):
                    eid = await redis.xadd(f"tok:{sid}", {"s": seq, "p": time.time_ns(),
                                                        "t": "__done__" if done else "word"})
                    if notify:
                        await redis.publish(f"n:{sid}", "1")
                    return eid.decode()
                try:
                    yield {"REDIS_URL": url}, send, redis
                finally:
                    await redis.aclose()


@asynccontextmanager
async def app(http, runtime, design, broker_env, **overrides):
    p = port()
    url = f"http://127.0.0.1:{p}"
    env = dict(os.environ, **broker_env, DESIGN=design, PORT=str(p), NUM_WORKERS="1",
               STREAMS_PER_WORKER="3", BLOCK_MS="3500", WAKEUP="1", NOTIFY_RECONCILE_S="0.25",
               SSE_HEARTBEAT_S="0.1", SSE_ACTIVE_MAX="4", MAX_INFLIGHT="2", READ_CONNS="2")
    env.update(overrides)
    args = [sys.executable, "-m", "uvicorn", "server:app", "--host", "127.0.0.1", "--port", str(p),
            "--log-level", "error"] if runtime == "python" else ["bun", "run", "bunserver/server.ts"]
    async with process(args, env=env):
        async def ready():
            key = env.get("SSE_INTERNAL_KEY")
            headers = {"X-SSE-Internal-Key": key} if key else None
            async with http.get(url + "/stats", headers=headers) as response:
                return response.status == 200
        await eventually(ready)
        yield url


async def stats(http, url):
    async with http.get(url + "/stats") as response:
        return await response.json()


async def frame(response):
    fields = {}
    async with asyncio.timeout(5):
        while True:
            line = (await response.content.readline()).decode()
            if not line:
                raise EOFError(fields)
            if line == "\n":
                if fields:
                    return fields
                continue
            k, _, v = line.rstrip("\r\n").partition(":")
            fields[k] = v.lstrip()


async def message(response):
    while True:
        fields = await frame(response)
        if "data" in fields:
            return fields


async def open_sse(http, url, sid, cursor=None):
    r = await http.get(f"{url}/stream/{sid}", headers={"Last-Event-ID": str(cursor)} if cursor else {})
    try:
        assert r.status == 200, r.status
        assert (await frame(r))[""] == "connected"
    except BaseException:
        r.close()
        raise
    return r


def requires(*bins):
    return unittest.skipUnless(all(shutil.which(b) for b in bins), f"requires {', '.join(bins)}")


class StreamingContracts(unittest.IsolatedAsyncioTestCase):
    async def recover(self, runtime, design):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as http:
            async with broker(design) as (env, publish, redis), app(http, runtime, design, env) as u:
                first = await open_sse(http, u, 0)
                async with first:
                    self.assertEqual((await frame(first))[""], "heartbeat")
                    await publish(0, 0)
                    event = await message(first)
                    self.assertTrue(event["data"].startswith("0|"))
                    resume_id = event["id"]
                    if design == "pubsub":
                        async def kill_subscriber():
                            try:
                                return await redis.client_kill_filter(_type="pubsub")
                            except Exception as e:
                                if "No such client" not in str(e):
                                    raise
                                return 0
                        await eventually(kill_subscriber)
                        await publish(0, 1, notify=False)
                        await publish(0, 2, notify=False)
                        await publish(0, 3, done=True, notify=False)
                        self.assertTrue((await message(first))["data"].startswith("1|"))
                        self.assertTrue((await message(first))["data"].startswith("2|"))
                        self.assertEqual(await message(first), {"event": "done", "data": "3"})
                    else:
                        # A: blocked worker must notice a newly added key. C: SID 1 is new even
                        # though the group has advanced on a different subject.
                        second = await open_sse(http, u, 1)
                        async with second:
                            await publish(1, 0)
                            async with asyncio.timeout(2):
                                self.assertTrue((await message(second))["data"].startswith("0|"))
                        await publish(0, 1)
                        self.assertTrue((await message(first))["data"].startswith("1|"))
                        await publish(0, 2)
                        self.assertTrue((await message(first))["data"].startswith("2|"))
                # Reconnect against another app process without sharing any app state.
                async with app(http, runtime, design, env) as replica:
                    new = await open_sse(http, replica, 0, resume_id)
                    async with new:
                        if design != "pubsub":
                            await publish(0, 3, done=True)
                        self.assertTrue((await message(new))["data"].startswith("1|"))
                        self.assertTrue((await message(new))["data"].startswith("2|"))
                        self.assertEqual(await message(new), {"event": "done", "data": "3"})
                        self.assertEqual(await new.content.read(), b"")
                    async with http.get(replica + "/stream/nope") as response:
                        self.assertEqual(response.status, 400)
                    async with http.get(replica + "/stream/0?last_id=bogus") as response:
                        self.assertEqual(response.status, 400)

    async def handoff(self, runtime):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as http:
            async with broker("nats") as (env, publish, _), app(http, runtime, "nats", env) as u:
                first = await open_sse(http, u, 0)
                async with first:
                    seq1 = await publish(0, 0)
                    self.assertTrue((await message(first))["data"].startswith("0|"))
                    await publish(0, 1)
                    self.assertTrue((await message(first))["data"].startswith("1|"))
                    other = await open_sse(http, u, 0, seq1)
                    async with other:
                        self.assertTrue((await message(other))["data"].startswith("1|"))
                        counters = await stats(http, u)
                        self.assertEqual(counters["nats_replay"], 0)
                        self.assertEqual(counters["nats_shared"], 1)
                        await publish(0, 2)
                        await publish(0, 3, done=True)
                        for response in (first, other):
                            self.assertTrue((await message(response))["data"].startswith("2|"))
                            self.assertEqual(await message(response), {"event": "done", "data": "3"})

    async def admission(self, runtime):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as http:
            async with broker("pool") as (env, _, _), app(http, runtime, "pool", env, STREAMS_PER_WORKER="1") as u:
                first = await open_sse(http, u, 0)
                async with first:
                    again = await open_sse(http, u, 0)
                    async with again:
                        async with http.get(u + "/stream/1") as denied:
                            self.assertEqual(denied.status, 503)
                            self.assertEqual(denied.headers.get("Retry-After"), "1")
                        self.assertEqual((await stats(http, u))["streams_per_worker_max"], 1)

    async def history(self, runtime, design):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as http:
            async with broker(design) as (env, publish, redis), app(http, runtime, design, env) as u:
                await publish(0, 1)  # a missing sequence 0 must not silently produce a partial answer
                r = await open_sse(http, u, 0)
                async with r:
                    self.assertEqual(await message(r), {"event": "reset", "data": "history_gap"})
                    self.assertEqual(await r.content.read(), b"")
                other_cursor = await publish(1, 0)
                async with http.get(u + "/stream/0", headers={"Last-Event-ID": str(other_cursor)}) as r:
                    self.assertEqual(r.status, 409)
                if redis:
                    own_cursor = await publish(2, 0)
                    await redis.xdel("tok:2", own_cursor)
                    async with http.get(u + "/stream/2", headers={"Last-Event-ID": own_cursor}) as r:
                        self.assertEqual(r.status, 409)

    async def overflow(self, runtime):
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as http:
            async with broker("pool") as (env, publish, _), app(http, runtime, "pool", env, SSE_QUEUE_MAX="2") as u:
                for seq in range(10):
                    await publish(0, seq)
                r = await open_sse(http, u, 0)
                async with r:
                    async with asyncio.timeout(3):
                        await r.content.read()
                counters = await stats(http, u)
                self.assertEqual(counters["sessions"]["slow_disconnects"], 1)
                self.assertEqual(counters["sessions"]["active"], 0)
                first = await open_sse(http, u, 1)
                async with first:
                    await publish(1, 0)
                    await publish(1, 1, done=True)
                    self.assertTrue((await message(first))["data"].startswith("0|"))
                    self.assertEqual(await message(first), {"event": "done", "data": "1"})

    async def durable_restart(self, runtime, design):
        # Persistence across an orderly single broker restart, not failover or crash durability.
        p = port()
        with tempfile.TemporaryDirectory() as db:
            if design == "nats":
                args = ["nats-server", "-a", "127.0.0.1", "-p", str(p), "-js", "-sd", db]
                env = {"NATS_URL": f"nats://127.0.0.1:{p}"}
            else:
                args = ["valkey-server", "--port", str(p), "--bind", "127.0.0.1", "--save", "",
                        "--appendonly", "yes", "--appendfsync", "always", "--dir", db]
                env = {"REDIS_URL": f"redis://127.0.0.1:{p}"}

            async with process(args):
                await eventually(lambda: tcp_ready(p))
                if design == "nats":
                    nc = await nats.connect(env["NATS_URL"])
                    try:
                        js = nc.jetstream()
                        await js.add_stream(name="TOK_G0", subjects=["tok.0"], storage=StorageType.FILE)
                        start = (await js.publish("tok.0", f"0|{time.time_ns()}|word".encode())).seq
                        await js.publish("tok.0", f"1|{time.time_ns()}|word".encode())
                        await js.publish("tok.0", f"2|{time.time_ns()}|__done__".encode())
                    finally:
                        await nc.close()
                else:
                    async with Redis.from_url(env["REDIS_URL"]) as r:
                        start = (await r.xadd("tok:0", {"s": 0, "p": time.time_ns(), "t": "word"})).decode()
                        await r.xadd("tok:0", {"s": 1, "p": time.time_ns(), "t": "word"})
                        await r.xadd("tok:0", {"s": 2, "p": time.time_ns(), "t": "__done__"})

            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12)) as http:
                async with process(args), app(http, runtime, design, env) as u:
                    response = await open_sse(http, u, 0, start)
                    async with response:
                        self.assertTrue((await message(response))["data"].startswith("1|"))
                        self.assertEqual(await message(response), {"event": "done", "data": "2"})

    @requires("valkey-server", "nats-server", "bun")
    async def test_durable_replay_after_orderly_broker_restart(self):
        for runtime in ("python", "bun"):
            for design in ("pool", "pubsub", "nats"):
                with self.subTest(runtime=runtime, design=design):
                    await self.durable_restart(runtime, design)

    @requires("valkey-server", "nats-server", "bun")
    async def test_gap_and_wrong_or_expired_cursor_all_designs(self):
        for runtime in ("python", "bun"):
            for design in ("pool", "pubsub", "nats"):
                with self.subTest(runtime=runtime, design=design):
                    await self.history(runtime, design)

    @requires("valkey-server", "bun")
    async def test_bounded_queue_overflow_isolated_from_other_sessions(self):
        for runtime in ("python", "bun"):
            with self.subTest(runtime=runtime):
                await self.overflow(runtime)

    @requires("valkey-server")
    async def test_python_a_wakeup_resume_and_admission(self):
        await self.recover("python", "pool")
        await self.admission("python")

    @requires("bun", "valkey-server")
    async def test_bun_a_wakeup_resume_and_admission(self):
        await self.recover("bun", "pool")
        await self.admission("bun")

    @requires("valkey-server")
    async def test_python_b_subscriber_loss_and_terminal_replay(self):
        await self.recover("python", "pubsub")

    @requires("bun", "valkey-server")
    async def test_bun_b_subscriber_loss_and_terminal_replay(self):
        await self.recover("bun", "pubsub")

    @requires("nats-server")
    async def test_python_c_handoff_and_resume(self):
        await self.recover("python", "nats")
        await self.handoff("python")

    @requires("bun", "nats-server")
    async def test_bun_c_handoff_and_resume(self):
        await self.recover("bun", "nats")
        await self.handoff("bun")
