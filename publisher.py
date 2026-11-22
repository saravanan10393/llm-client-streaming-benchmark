"""Simulated LLM: XADD <key> * t <tok> s <seq> p <pub_ns> on a per-session timeline.

usage: publisher.py <scenario.json> <lo> <hi> <out.json>
"""
import asyncio
import heapq
import json
import sys
import time

import redis.asyncio as aioredis
import uvloop

from schedule import Scenario

WORDS = [w.encode() + b" " for w in (
    "Streaming tokens through a shared pool of blocking readers looks efficient on paper, but every "
    "wake-up re-registers one hundred keys, the event loop falls behind, and the words you are reading "
    "start arriving in clumps instead of a steady flow. Watch the gaps grow as more clients connect."
).split()]


async def main_nats(cfg: dict, lo: int, hi: int, out: str):
    """Design C: js.publish_async to tok.<sid> (stream TOK_<sid>), then wait for all PubAcks of the tick."""
    import nats
    sc = Scenario(**cfg["scenario"])
    nc = await nats.connect(cfg["nats_url"])
    js = nc.jetstream(publish_async_max_pending=20000)
    timelines = {i: sc.timeline(i) for i in range(lo, hi)}
    heap = [(tl[0], i, 0) for i, tl in timelines.items()]
    heapq.heapify(heap)
    lags, xadds = [], 0
    send_s, ack_s, cpu0, t_start = [], [], time.process_time(), time.time()  # per tick: sending vs awaiting PubAcks
    while heap:
        now = time.time()
        if heap[0][0] > now:
            await asyncio.sleep(min(heap[0][0] - now, 0.05))
            continue
        due = []
        while heap and heap[0][0] <= now:
            due.append(heapq.heappop(heap))
        t_send = time.perf_counter()
        for t, i, seq in due:
            lags.append(now - t)
            last = seq == sc.tokens
            tok = b"__done__" if last else WORDS[seq % len(WORDS)]
            # stamp each message right before it is handed to the client (not once per tick)
            await js.publish_async(f"tok.{i}", str(sc.tokens if last else seq).encode() + b"|"
                                   + str(time.time_ns()).encode() + b"|" + tok)
            if not last:
                heapq.heappush(heap, (timelines[i][seq + 1], i, seq + 1))
        t_ack = time.perf_counter()
        await js.publish_async_completed()
        send_s.append(t_ack - t_send)
        ack_s.append(time.perf_counter() - t_ack)
        xadds += len(due)
    lags.sort()
    n = len(lags)
    q = lambda a, p: sorted(a)[int(len(a) * p)] * 1e3 if a else 0.0
    json.dump({"xadds": xadds, "sched_lag_ms": {"p50": lags[n // 2] * 1e3, "p99": lags[int(n * .99)] * 1e3,
                                                 "max": lags[-1] * 1e3},
               "ticks": len(ack_s), "send_ms_total": round(sum(send_s) * 1e3), "ack_wait_ms_total": round(sum(ack_s) * 1e3),
               "ack_wait_ms": {"p50": q(ack_s, .5), "p99": q(ack_s, .99), "max": max(ack_s, default=0) * 1e3},
               "cpu_s": round(time.process_time() - cpu0, 2), "wall_s": round(time.time() - t_start, 2)}, open(out, "w"))
    await nc.close()


async def main(cfg: dict, lo: int, hi: int, out: str):
    sc = Scenario(**cfg["scenario"])
    prefix = cfg.get("key_prefix", "tok:")
    notify = cfg.get("notify", False)
    r = aioredis.Redis.from_url(cfg["redis_url"])
    timelines = {i: sc.timeline(i) for i in range(lo, hi)}
    heap = [(tl[0], i, 0) for i, tl in timelines.items()]
    heapq.heapify(heap)
    lags = []
    xadds = 0
    while heap:
        now = time.time()
        if heap[0][0] > now:
            await asyncio.sleep(min(heap[0][0] - now, 0.05))
            continue
        due = []
        while heap and heap[0][0] <= now:
            due.append(heapq.heappop(heap))
        pipe = r.pipeline(transaction=False)
        pub_ns = str(time.time_ns()).encode()
        for t, i, seq in due:
            lags.append(now - t)
            last = seq == sc.tokens
            pipe.xadd(f"{prefix}{i}", {"t": b"__done__" if last else WORDS[seq % len(WORDS)], "s": str(sc.tokens if last else seq),
                                        "p": pub_ns})
            if notify:
                pipe.publish(f"n:{i}", b"")  # design B: per-session channel, payload-free nudge
            if not last:
                heapq.heappush(heap, (timelines[i][seq + 1], i, seq + 1))
        await pipe.execute()
        xadds += len(due)
    lags.sort()
    n = len(lags)
    json.dump({"xadds": xadds, "sched_lag_ms": {"p50": lags[n // 2] * 1e3, "p99": lags[int(n * .99)] * 1e3,
                                                 "max": lags[-1] * 1e3}}, open(out, "w"))
    await r.aclose()


if __name__ == "__main__":
    uvloop.install()
    cfg = json.load(open(sys.argv[1]))
    entry = main_nats if cfg.get("design") == "nats" else main
    asyncio.run(entry(cfg, int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]))
