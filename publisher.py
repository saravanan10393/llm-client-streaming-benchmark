"""Simulated LLM publisher driven by a deterministic, shared open-loop schedule."""
import asyncio
import heapq
import json
import os
import sys
import time
from pathlib import Path

import redis.asyncio as aioredis
import uvloop

from schedule import Scenario, WORDS



def quantiles_ms(values):
    values = sorted(values)
    n = len(values)
    return {"p50": values[n // 2] * 1e3, "p99": values[int(n * .99)] * 1e3,
            "max": values[-1] * 1e3} if n else {}


async def main(cfg: dict, lo: int, hi: int, out: str):
    sc = Scenario(**cfg["scenario"])
    nats_design = cfg["design"] == "nats"
    cluster = cfg.get("valkey_cluster", os.getenv("VALKEY_CLUSTER") == "1")
    if cluster and cfg["design"] != "pubsub":
        raise ValueError("Valkey Cluster publisher is only supported for Design B")
    if cfg.get("independent_worker_clock"):
        sc.start_at = time.time() + 2
    nc = r = notifier = None
    if nats_design:
        import nats
        nc = await nats.connect(cfg["nats_url"])
        js = nc.jetstream(publish_async_max_pending=20000)
    else:
        redis_class = aioredis.RedisCluster if cluster else aioredis.Redis
        r = redis_class.from_url(cfg["redis_url"])
        if cluster:
            notifier = aioredis.Redis.from_url(cfg["redis_url"])
    timelines = {i: sc.timeline(i - cfg.get("sid_start", 0)) for i in range(lo, hi)}
    heap = [(tl[0], i, 0) for i, tl in timelines.items()]
    heapq.heapify(heap)
    lags, sends, waits = [], [], []
    # For phase validation, bound broker acceptance between dispatch and batch ACK.
    bounds = {i: [0, 0, 0, 0, 0] for i in range(lo, hi)}  # first dispatched/acked, final token dispatched, DONE dispatched/acked
    xadds, cpu0, wall0 = 0, time.process_time(), time.monotonic()
    try:
        while heap:
            now = time.time()
            if heap[0][0] > now:
                await asyncio.sleep(min(heap[0][0] - now, 0.05))
                continue
            due = []
            while heap and heap[0][0] <= now:
                due.append(heapq.heappop(heap))
            pipe = r.pipeline(transaction=False) if r is not None else None
            ack_futures = []
            t_send = time.perf_counter()
            for scheduled, i, seq in due:
                is_done = seq == sc.tokens
                tok = b"__done__" if is_done else WORDS[seq % len(WORDS)]
                dispatch_ns = time.time_ns()
                lags.append(dispatch_ns / 1e9 - scheduled)
                if seq == 0:
                    bounds[i][0] = dispatch_ns
                if seq == sc.tokens - 1:
                    bounds[i][2] = dispatch_ns
                if is_done:
                    bounds[i][3] = dispatch_ns
                # Same boundary: immediately before handing a token to the client library.
                # Redis's later pipeline flush is included in measured delivery time.
                if pipe is None:
                    ack_futures.append(await js.publish_async(f"tok.{i}",
                                        f"{seq}|{dispatch_ns}|".encode() + tok))
                else:
                    pipe.xadd(f"tok:{i}", {"t": tok, "s": str(seq), "p": str(dispatch_ns)})
                    if cfg["design"] == "pubsub" and not cluster:
                        pipe.publish(f"n:{i}", b"")
                if not is_done:
                    heapq.heappush(heap, (timelines[i][seq + 1], i, seq + 1))
            t_ack = time.perf_counter()
            if pipe is None:
                # Waiting on the drain event alone does not surface individual PubAck errors.
                acknowledgments = await asyncio.wait_for(asyncio.gather(*ack_futures, return_exceptions=True),
                                                         timeout=30)
                for ack in acknowledgments:
                    if isinstance(ack, BaseException):
                        raise RuntimeError("JetStream publish failed") from ack
            else:
                await asyncio.wait_for(pipe.execute(), timeout=30)
                if cluster:
                    # Classic publish can be dispatched by a different cluster primary.
                    # The XADD pipeline must have acknowledged before notifications are sent.
                    notices = notifier.pipeline(transaction=False)
                    for _, i, _ in due:
                        notices.publish(f"n:{i}", b"")
                    await asyncio.wait_for(notices.execute(), timeout=30)
            ack_ns = time.time_ns()
            sends.append(t_ack - t_send)
            waits.append(time.perf_counter() - t_ack)
            for _, i, seq in due:
                if seq == 0:
                    bounds[i][1] = ack_ns
                if seq == sc.tokens:
                    bounds[i][4] = ack_ns
            xadds += len(due)
        Path(out).write_text(json.dumps({
            "xadds": xadds, "sched_lag_ms": quantiles_ms(lags),
            "ticks": len(waits), "send_ms_total": round(sum(sends) * 1e3),
            "ack_wait_ms_total": round(sum(waits) * 1e3), "ack_wait_ms": quantiles_ms(waits),
            "cpu_s": round(time.process_time() - cpu0, 3), "wall_s": round(time.monotonic() - wall0, 3),
            "bounds": bounds,
        }, allow_nan=False))
    finally:
        if nc is not None:
            await nc.close()
        if r is not None:
            await r.aclose()
        if notifier is not None:
            await notifier.aclose()


if __name__ == "__main__":
    uvloop.install()
    with open(sys.argv[1]) as f:
        cfg = json.load(f)
    asyncio.run(main(cfg, int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]))
