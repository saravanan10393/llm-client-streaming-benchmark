"""Real three-node JetStream quorum test over loopback on a single host."""
import asyncio
import shutil
import tempfile
import time
import unittest
from contextlib import AsyncExitStack
from pathlib import Path

import aiohttp
import nats
from nats.js.api import StorageType

from production_publish import Event, append_jetstream, decode_token
from test_stream_integration import app, eventually, frame, message, port, process, tcp_ready


class JetStreamQuorum(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless(shutil.which("nats-server") and shutil.which("bun"), "requires nats-server and bun")
    async def test_r3_leader_loss_and_cross_replica_resume(self):
        # Allocate distinct ports for all child listeners before startup.
        ports = set()
        while len(ports) < 6:
            ports.add(port())
        selected = list(ports)
        clients, routes = selected[:3], selected[3:]
        urls = [f"nats://127.0.0.1:{p}" for p in clients]

        async with AsyncExitStack() as stack:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            children = {}
            for i, (client, route) in enumerate(zip(clients, routes)):
                path = root / f"node-{i}.conf"
                peers = ",".join(f'"nats://127.0.0.1:{p}"' for p in routes if p != route)
                path.write_text(f"""server_name: fixture-{i}
listen: 127.0.0.1:{client}
jetstream {{ store_dir: "{root}/store-{i}" }}
cluster {{ name: quorum-fixture, listen: 127.0.0.1:{route}, routes: [{peers}] }}
""")
                children[f"fixture-{i}"] = await stack.enter_async_context(
                    process(["nats-server", "-c", str(path)]))
            for p in clients:
                await eventually(lambda p=p: tcp_ready(p))
            nc = await nats.connect(urls, reconnect_time_wait=0.1, max_reconnect_attempts=50)
            stack.push_async_callback(nc.close)
            js = nc.jetstream(timeout=1)
            creation_deadline = time.monotonic() + 15
            while True:
                try:
                    await js.add_stream(name="TOK_G0", subjects=["tok.0"], storage=StorageType.FILE,
                                        num_replicas=3, max_age=60)
                    break
                except nats.errors.Error:
                    if time.monotonic() >= creation_deadline:
                        raise
                    await asyncio.sleep(0.2)

            http = await stack.enter_async_context(aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=18)))
            env = {"NATS_SERVERS": ",".join(urls)}
            key = "fixture-secret-not-for-production-123"
            headers = {"X-SSE-Internal-Key": key}
            one = await stack.enter_async_context(app(
                http, "python", "nats", env, SSE_PRODUCTION="1", SSE_INTERNAL_KEY=key))
            two = await stack.enter_async_context(app(
                http, "bun", "nats", env, SSE_PRODUCTION="1", SSE_INTERNAL_KEY=key))
            async with http.get(one + "/stream/0", headers={"X-SSE-Internal-Key": "incorrect"}) as denied:
                self.assertEqual(denied.status, 401)
            ns = time.time_ns()
            async with http.get(one + "/stream/0", headers=headers) as first:
                self.assertEqual(first.status, 200)
                await frame(first)
                await append_jetstream(js, "0", (Event(0, ns, b"start"),), stream="TOK_G0")
                item = await message(first)
                self.assertEqual(decode_token(item["data"].split("|", 3)[3].encode()), "start")
                first_id = item["id"]

            leader = (await js.stream_info("TOK_G0")).cluster.leader
            children[leader].terminate()
            await asyncio.to_thread(children[leader].wait, 4)

            async def re_elected():
                try:
                    info = await js.stream_info("TOK_G0")
                    return bool(info.cluster.leader and info.cluster.leader != leader)
                except nats.errors.Error:
                    return False

            await eventually(re_elected, timeout=15)
            token = Event(1, ns, "line 1\r\nline 2 | தமிழ்".encode())
            batch = (token, Event(2, ns, done=True))
            await append_jetstream(js, "0", batch, stream="TOK_G0")
            receipt = await append_jetstream(js, "0", batch, stream="TOK_G0")
            self.assertTrue(all(r.duplicate for r in receipt))
            async with http.get(two + "/stream/0", headers=headers | {"Last-Event-ID": first_id}) as replay:
                self.assertEqual(replay.status, 200)
                replayed = await message(replay)
                self.assertTrue(replayed["data"].startswith("1|"))
                self.assertEqual(decode_token(replayed["data"].split("|", 3)[3].encode()), token.text.decode())
                self.assertEqual(await message(replay), {"event": "done", "data": "2"})
                self.assertEqual(await replay.content.read(), b"")
