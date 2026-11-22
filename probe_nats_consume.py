"""Probe: how fast can ONE asyncio process consume JetStream messages via per-session ordered consumers?

No FastAPI/SSE: just subscribe N ordered consumers, preload M msgs per stream, measure drain rate, and
cProfile the drain. Compare with the same messages read from Valkey via batched XREAD (design A's read path).

usage: probe_nats_consume.py [sessions=5000] [msgs_per_session=30]
"""
import asyncio
import cProfile
import io
import pstats
import sys
import time

import nats
import redis.asyncio as aioredis
from nats.js.api import DeliverPolicy

import nats_setup

N = int(sys.argv[1]) if len(sys.argv) > 1 else 5000
M = int(sys.argv[2]) if len(sys.argv) > 2 else 30
NATS_URL = "nats://127.0.0.1:4223"
REDIS_URL = "redis://127.0.0.1:6390"
PAYLOAD = b"12|1732000000000000000|word "


FLOOD = """
import asyncio, sys, nats
async def m():
    nc = await nats.connect("%s", pending_size=64 * 1024 * 1024)
    for _ in range(%d):
        for i in range(%d):
            await nc.publish(f"tok.{i}", %r)
    await nc.flush()
    await nc.close()
asyncio.run(m())
"""


async def drain_nats(profile: bool):
    """Subscribe N ordered consumers on empty streams, then a SEPARATE process floods N*M messages
    (core publish, captured by the streams). Measures first->last delivery in this process."""
    nc = await nats.connect(NATS_URL)
    js = nc.jetstream()
    got = 0
    total = N * M
    done = asyncio.Event()
    t = {}

    async def cb(msg):
        nonlocal got
        if got == 0:
            t["first"] = time.perf_counter()
        got += 1
        if got == total:
            t["last"] = time.perf_counter()
            done.set()

    subs = [await js.subscribe(f"tok.{i}", stream=f"TOK_{i}", ordered_consumer=True,
                               deliver_policy=DeliverPolicy.ALL, cb=cb) for i in range(N)]
    pr = cProfile.Profile() if profile else None
    if pr:
        pr.enable()
    flood = await asyncio.create_subprocess_exec(sys.executable, "-c", FLOOD % (NATS_URL, M, N, PAYLOAD))
    await done.wait()
    if pr:
        pr.disable()
    await flood.wait()
    for s_ in subs:
        await s_.unsubscribe()
    await nc.close()
    return t["last"] - t["first"], pr


async def redis_compare():
    r = aioredis.Redis.from_url(REDIS_URL)
    await r.flushall()
    pipe = r.pipeline(transaction=False)
    for i in range(N):
        for _ in range(M):
            pipe.xadd(f"tok:{i}", {"s": b"12", "p": b"1732000000000000000", "t": b"word "})
    await pipe.execute()
    # design A's read path: 50 workers x 100 keys, read everything with XREAD (no BLOCK needed: data is there)
    keys = [f"tok:{i}" for i in range(N)]
    groups = [keys[k:k + 100] for k in range(0, N, 100)]
    conns = [aioredis.Redis.from_url(REDIS_URL, single_connection_client=True) for _ in groups]
    t0 = time.perf_counter()

    async def worker(c, ks):
        n = 0
        cur = {k: "0-0" for k in ks}
        while n < len(ks) * M:
            resp = await c.xread(cur)
            for k, entries in resp:
                cur[k.decode()] = entries[-1][0]
                n += len(entries)

    await asyncio.gather(*(worker(c, g) for c, g in zip(conns, groups)))
    dt = time.perf_counter() - t0
    await r.flushall()
    for c in conns:
        await c.aclose()
    await r.aclose()
    return dt


async def main():
    total = N * M
    await nats_setup.run("delete", N, NATS_URL)
    await nats_setup.run("create", N, NATS_URL)
    dt, _ = await drain_nats(profile=False)
    print(f"NATS ordered consumers: {total} msgs in {dt:.2f}s = {total / dt:,.0f} msg/s  ({1e6 * dt / total:.1f} us/msg)")
    await nats_setup.run("delete", N, NATS_URL)
    await nats_setup.run("create", N, NATS_URL)
    _, pr = await drain_nats(profile=True)
    s = io.StringIO()
    pstats.Stats(pr, stream=s).sort_stats("tottime").print_stats(16)
    print("\n".join(l for l in s.getvalue().splitlines() if l.strip())[:4000])
    await nats_setup.run("delete", N, NATS_URL)
    dt = await redis_compare()
    print(f"Valkey batched XREAD (design A read path): {total} msgs in {dt:.2f}s = {total / dt:,.0f} msg/s  ({1e6 * dt / total:.1f} us/msg)")


asyncio.run(main())
