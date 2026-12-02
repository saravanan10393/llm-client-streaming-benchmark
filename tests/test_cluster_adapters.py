"""Three local Valkey primaries, two app replicas, no shared external services."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
import unittest

import aiohttp
from redis.asyncio import Redis
from redis.asyncio.cluster import RedisCluster

from test_stream_integration import app, eventually, message, open_sse, process, stats, tcp_ready


def cluster_port():
    # Valkey also listens on the cluster-bus port (client port + 10,000).
    for _ in range(128):
        with socket.socket() as client, socket.socket() as bus:
            client.bind(("127.0.0.1", 0))
            p = client.getsockname()[1]
            if p > 55000:
                continue
            try:
                bus.bind(("127.0.0.1", p + 10000))
            except OSError:
                continue
            return p
    raise RuntimeError("no Valkey cluster port pairs available")


@asynccontextmanager
async def cluster():
    ports = []
    while len(ports) < 3:
        p = cluster_port()
        if all(p != x and abs(p - x) != 10000 for x in ports):
            ports.append(p)
    with tempfile.TemporaryDirectory() as tmp:
        async with AsyncExitStack() as stack:
            for i, p in enumerate(ports):
                root = Path(tmp) / str(i)
                root.mkdir()
                await stack.enter_async_context(process([
                    "valkey-server", "--bind", "127.0.0.1", "--port", str(p),
                    "--save", "", "--appendonly", "no", "--dir", str(root),
                    "--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf",
                ]))
                await eventually(lambda: tcp_ready(p))
            setup = await asyncio.create_subprocess_exec(
                "valkey-cli", "--cluster", "create",
                *(f"127.0.0.1:{p}" for p in ports), "--cluster-yes",
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            )
            out, _ = await asyncio.wait_for(setup.communicate(), timeout=20)
            if setup.returncode:
                raise AssertionError(out.decode(errors="replace"))
            url = f"redis://127.0.0.1:{ports[0]}"
            seed = Redis.from_url(url)
            redis = RedisCluster.from_url(url, socket_timeout=2)
            try:
                async def ready():
                    info = await seed.execute_command("CLUSTER INFO")
                    return info.get("cluster_state") == "ok"
                await eventually(ready)
                await redis.initialize()
                yield url, redis
            finally:
                await redis.aclose()
                await seed.aclose()


@unittest.skipUnless(all(shutil.which(x) for x in ("valkey-cli", "valkey-server", "bun")), "cluster tools missing")
class ClusterAdapters(unittest.IsolatedAsyncioTestCase):
    async def test_routed_multi_shard_batch_and_resume_on_other_replica(self):
        async with cluster() as (redis_url, redis), aiohttp.ClientSession() as http:
            for offset, runtime in enumerate(("python", "bun")):
                with self.subTest(runtime=runtime):
                    # Select one session on each primary so a single explicit pipeline cannot process the batch.
                    candidates = range(1000 + offset * 100, 1100 + offset * 100)
                    by_primary = {}
                    for sid in candidates:
                        node = redis.get_node_from_key(f"tok:{sid}")
                        by_primary.setdefault(node.name, sid)
                    sids = list(by_primary.values())
                    self.assertEqual(len(sids), 3)
                    env = {"REDIS_URL": redis_url, "VALKEY_CLUSTER": "1"}
                    async with app(http, runtime, "pubsub", env, NOTIFY_RECONCILE_S="120") as first, app(
                        http, runtime, "pubsub", env, NOTIFY_RECONCILE_S="0.25"
                    ) as second:
                        async with AsyncExitStack() as stack:
                            live = []
                            for sid in sids:
                                connection = await open_sse(http, first, sid)
                                stack.callback(connection.close)
                                live.append(connection)
                            initial_reads = 0

                            async def all_subscribed():
                                nonlocal initial_reads
                                initial_reads += (await stats(http, first))["xreads"]
                                return initial_reads >= len(sids)

                            await eventually(all_subscribed)
                            # Messages must reach the app watching a different primary in less than the 12s reconciling tick.
                            async def append(sid, seq, value="word"):
                                return await redis.xadd(f"tok:{sid}", {"s": seq, "p": time.time_ns(), "t": value})

                            cursors = await asyncio.gather(*(append(sid, 0) for sid in sids))
                            await asyncio.gather(*(redis.publish(f"n:{sid}", "1") for sid in sids))
                            for connection, cursor in zip(live, cursors):
                                got = await message(connection)
                                self.assertEqual(got["id"], cursor.decode())
                                self.assertTrue(got["data"].startswith("0|"))
                        # No final notification: use broker data, then resume on the other replica.
                        await asyncio.gather(*(append(sid, 1, "__done__") for sid in sids))
                        for sid, cursor in zip(sids, cursors):
                            async with await open_sse(http, second, sid, cursor.decode()) as replay:
                                done = await message(replay)
                                self.assertEqual(done, {"event": "done", "data": "1"})
