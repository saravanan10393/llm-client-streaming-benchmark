"""Socket-level acceptance tests for production writer semantics."""
import shutil
import time
import unittest

import nats
from nats.js.api import StorageType
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from production_publish import Event, append_jetstream, append_valkey, decode_token
from test_stream_integration import broker


class ProductionPublishTests(unittest.IsolatedAsyncioTestCase):
    async def test_valkey_retry_fixed_expiry_and_conflict(self):
        async with broker("pubsub") as (env, _, _):
            async with Redis.from_url(env["REDIS_URL"]) as redis:
                ns = time.time_ns()
                created = ns // 1_000_000
                opts = dict(created_ms=created, retention_ms=15_000)
                items = (Event(0, ns, b"a"), Event(1, ns, "க".encode()))
                async with redis.pubsub() as subscription:
                    await subscription.subscribe("n:0")
                    await subscription.get_message(timeout=1)
                    self.assertEqual(await append_valkey(redis, "0", items, **opts), [b"1-0", b"2-0"])
                    self.assertIsNotNone(await subscription.get_message(ignore_subscribe_messages=True, timeout=1))
                deadline = await redis.pexpiretime("tok:0")
                self.assertEqual(deadline, created + 15_000)
                self.assertEqual(await append_valkey(redis, "0", items, **opts), [b"1-0", b"2-0"])
                self.assertEqual(await redis.pexpiretime("tok:0"), deadline)
                with self.assertRaisesRegex(ResponseError, "SSE_RETRY_MISMATCH"):
                    await append_valkey(redis, "0", (Event(1, ns, b"conflict"),), **opts)
                with self.assertRaisesRegex(ResponseError, "SSE_SEQUENCE_CONFLICT"):
                    await append_valkey(redis, "0", (Event(3, ns, b"gap"),), **opts)
                with self.assertRaisesRegex(ResponseError, "SSE_GENERATION_EXPIRED"):
                    await append_valkey(redis, "1", (items[0],), created_ms=created - 20_000, retention_ms=1000)
                self.assertFalse(await redis.exists("tok:1"))
                done = Event(2, ns, done=True)
                await append_valkey(redis, "0", (items[1], done), **opts)
                await append_valkey(redis, "0", (done,), **opts)
                with self.assertRaisesRegex(ResponseError, "SSE_SEQUENCE_CONFLICT"):
                    await append_valkey(redis, "0", (Event(3, ns, b"too-late"),), **opts)
                self.assertEqual(await redis.xlen("tok:0"), 3)

    @unittest.skipUnless(shutil.which("valkey-cli") and shutil.which("valkey-server"), "requires Valkey Cluster")
    async def test_valkey_atomic_retry_on_every_primary(self):
        from test_cluster_adapters import cluster

        async with cluster() as (_, redis):
            owners = {}
            for sid in range(1000, 1100):
                owners.setdefault(redis.get_node_from_key(f"tok:{sid}").name, str(sid))
            self.assertEqual(len(owners), 3)
            ns = time.time_ns()
            items = (Event(0, ns, b"one"), Event(1, ns, done=True))
            for sid in owners.values():
                kwargs = dict(created_ms=ns // 1_000_000, retention_ms=15_000)
                self.assertEqual(await append_valkey(redis, sid, items, **kwargs), [b"1-0", b"2-0"])
                self.assertEqual(await append_valkey(redis, sid, items, **kwargs), [b"1-0", b"2-0"])
                self.assertEqual(await redis.xlen(f"tok:{sid}"), 2)

    async def test_jetstream_reuses_message_ids(self):
        async with broker("nats") as (env, _, _):
            nc = await nats.connect(env["NATS_URL"])
            try:
                js = nc.jetstream()
                await js.add_stream(name="PROD_TEST", subjects=["tok.5"], storage=StorageType.MEMORY)
                ns = time.time_ns()
                items = (Event(0, ns, b"hello"), Event(1, ns, done=True))
                first = await append_jetstream(js, "5", items, stream="PROD_TEST")
                repeat = await append_jetstream(js, "5", items, stream="PROD_TEST")
                self.assertEqual([r.seq for r in first], [r.seq for r in repeat])
                self.assertTrue(all(r.duplicate for r in repeat))
                self.assertEqual((await js.stream_info("PROD_TEST")).state.messages, 2)
            finally:
                await nc.close()

    def test_framing(self):
        for text in ("x\r\ndata: real text", "__done__", "க|字", "nul\0"):
            payload = Event(0, 1, text.encode()).payload()
            self.assertNotIn(b"\n", payload)
            self.assertNotIn(b"\r", payload)
            self.assertEqual(decode_token(payload), text)
        with self.assertRaises(UnicodeDecodeError):
            Event(0, 1, b"\xff").payload()
        with self.assertRaisesRegex(ValueError, "DONE"):
            Event(0, 1, b"text", done=True).payload()
