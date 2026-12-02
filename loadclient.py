"""Simulated frontends: validate complete SSE frames and record timing for live tokens."""
import asyncio
from dataclasses import dataclass, field
import json
import os
import random
import sys
import time
from pathlib import Path

import aiohttp
import numpy as np
import uvloop

from schedule import Scenario, WORDS

BEHAVIORS = ("normal", "late", "reload", "overlap", "post_done")


@dataclass
class Measurements:
    lat: list = field(default_factory=list)
    srv_lat: list = field(default_factory=list)
    deliver: list = field(default_factory=list)
    gap_extra: list = field(default_factory=list)
    client_gap: list = field(default_factory=list)
    ttft_extra: list = field(default_factory=list)
    scheduled_to_delivery_ms: list = field(default_factory=list)
    request_to_first_ms: list = field(default_factory=list)
    loop_lag: list = field(default_factory=list)
    sample: list = field(default_factory=list)
    sessions: list = field(default_factory=list)
    errors: list = field(default_factory=list)
    sample_sid: int = -1


@dataclass
class Connection:
    requested_ns: int = 0
    requested_mono_ns: int = 0
    headers_ns: int = 0
    seqs: list[int] = field(default_factory=list)
    ids: list[str] = field(default_factory=list)
    done: list[int] = field(default_factory=list)


async def lag_monitor(metrics):
    while True:
        t = time.perf_counter()
        await asyncio.sleep(0.01)
        metrics.loop_lag.append((time.perf_counter() - t - 0.01) * 1e3)


async def frames(content):
    """Frames, not individual data lines, are the browser's delivery unit."""
    event, cursor, data = b"message", None, []
    async for raw in content:
        if not raw.endswith(b"\n"):
            break  # EOF without a complete line cannot dispatch an event
        line = raw.rstrip(b"\r\n")
        if not line:
            if data:
                yield event, cursor, b"\n".join(data)
            event, cursor, data = b"message", None, []
            continue
        key, _, value = line.partition(b":")
        value = value.removeprefix(b" ")
        if key == b"event":
            event = value
        elif key == b"id":
            cursor = value.decode()
        elif key == b"data":
            data.append(value)
    if data:
        raise ValueError("truncated SSE event")


async def conn(http, base, i, result, metrics, record, *, until=None, last_id=None, on_ready=None, schedule=None):
    result.requested_ns = time.time_ns()
    result.requested_mono_ns = time.monotonic_ns()
    prev_recv = prev_pub = None
    seen = set()
    headers = {"Last-Event-ID": last_id} if last_id is not None else {}
    if internal_key := os.getenv("SSE_INTERNAL_KEY"):
        headers["X-SSE-Internal-Key"] = internal_key
    async with http.get(f"{base}/stream/{i}", headers=headers, allow_redirects=False,
                        timeout=aiohttp.ClientTimeout(total=None, connect=15, sock_read=60)) as resp:
        if resp.status != 200 or resp.content_type != "text/event-stream":
            raise ValueError(f"expected HTTP 200 SSE, got {resp.status} {resp.content_type}")
        result.headers_ns = time.time_ns()
        if on_ready:
            on_ready()
        async for event, cursor, data in frames(resp.content):
            now = time.time_ns()
            if event == b"done":
                result.done.append(int(data))
                continue  # verify there is exactly one DONE and no following token
            if event != b"message":
                raise ValueError(f"unexpected SSE event: {event!r}")
            if result.done:
                raise ValueError("token after DONE")
            if not cursor:
                raise ValueError("token without an SSE cursor")
            seq_raw, pub_raw, srv_raw, word = data.split(b"|", 3)
            seq, pub, srv = int(seq_raw), int(pub_raw), int(srv_raw)
            if word != WORDS[seq % len(WORDS)]:
                raise ValueError("token payload did not match the scheduled sequence")
            if not result.seqs:
                metrics.request_to_first_ms.append((time.monotonic_ns() - result.requested_mono_ns) / 1e6)
            result.seqs.append(seq)
            result.ids.append(cursor)
            if record and seq not in seen and pub >= result.headers_ns:
                if i == metrics.sample_sid:
                    metrics.sample.append((pub, now))
                metrics.lat.append((now - pub) / 1e6)
                if schedule is not None:
                    metrics.scheduled_to_delivery_ms.append((now - schedule(seq)) / 1e6)
                metrics.srv_lat.append((srv - pub) / 1e6)
                metrics.deliver.append((now - srv) / 1e6)
                if prev_recv is None:
                    metrics.ttft_extra.append((now - pub) / 1e6)
                else:
                    metrics.client_gap.append((now - prev_recv) / 1e6)
                    metrics.gap_extra.append(((now - prev_recv) - (pub - prev_pub)) / 1e6)
                prev_recv, prev_pub = now, pub
            seen.add(seq)
            if until and until(result):
                return


def outcome(seqs, done, cursors, tokens):
    unique = set(seqs)
    return {
        "received": len(unique.intersection(range(tokens))),
        "missing": tokens - len(unique.intersection(range(tokens))),
        "dups": len(seqs) - len(unique),
        "extra": sum(not 0 <= s < tokens for s in seqs),
        "ooo": sum(a >= b for a, b in zip(seqs, seqs[1:])),
        "cursor_dups": len(cursors) - len(set(cursors)),
        "done": int(done == [tokens]),
    }


def replica_indexes(sid, sid_start, count, routing):
    # Match NATS grouped stream construction. Other backends spread sessions evenly.
    unit = sid // 100 if routing == "jetstream-group" else sid - sid_start
    primary = unit % count
    return primary, (primary + 1) % count


def replica_routes(sid, sid_start, bases, routing="session"):
    primary, resume = replica_indexes(sid, sid_start, len(bases), routing)
    return bases[primary], bases[resume]


async def one(http, base, cfg, sc, i, metrics, on_ready, planned_start_ns):
    beh = cfg["behavior"]
    index = i - cfg.get("sid_start", 0)
    base, next_base = replica_routes(i, cfg.get("sid_start", 0), cfg.get("server_urls", [base]), cfg.get("routing", "session"))
    rng = random.Random(sc.seed * 1_000_003 + index * 31 + 17)
    first, second = Connection(), Connection()
    shown, shown_ids = first.seqs, first.ids
    old = waiter = None
    try:
        if beh in ("late", "post_done"):
            connect_at = sc.replay_connect_at(index, beh)
        else:
            connect_at = sc.connect_at(index)
        if connect_at:
            await asyncio.sleep(max(0.0, connect_at - time.time()))
        else:  # spread connection creation to avoid overflowing the accept backlog
            await asyncio.sleep((i % 1000) * 0.003)
        if beh in ("normal", "late", "post_done"):
            timeline = sc.timeline(index) if beh == "normal" and cfg.get("one_way_timing", True) else None
            def scheduled_ns(seq):
                return planned_start_ns() + int((timeline[seq] - sc.start_at) * 1e9)
            await conn(http, base, i, first, metrics, timeline is not None, on_ready=on_ready,
                       schedule=scheduled_ns if timeline is not None else None)
        else:
            cutoff = rng.randint(max(1, sc.tokens // 10), min(sc.tokens - 1, max(1, sc.tokens * 9 // 10)))
            if beh == "reload":
                await conn(http, base, i, first, metrics, False, on_ready=on_ready,
                           until=lambda c: len(c.seqs) >= cutoff)
                if len(first.seqs) < cutoff:
                    raise ValueError("old connection closed before reload cutoff")
                await asyncio.sleep(rng.uniform(0.05, 1.0))
            else:
                reached = asyncio.Event()
                shown, shown_ids = [], []

                def mark(c):
                    if len(c.seqs) >= cutoff and not reached.is_set():
                        shown.extend(c.seqs[:cutoff])
                        shown_ids.extend(c.ids[:cutoff])
                        reached.set()
                    return False

                old = asyncio.create_task(conn(http, base, i, first, metrics, False, until=mark, on_ready=on_ready))
                waiter = asyncio.create_task(reached.wait())
                await asyncio.wait({old, waiter}, return_when=asyncio.FIRST_COMPLETED)
                if old.done():
                    old.result()
                if not reached.is_set() or old.done():
                    raise ValueError("old connection closed before overlap")
            async def check_overlap():
                await asyncio.sleep(rng.uniform(0.1, 0.5))
                old.cancel()
            overlap_check = None
            def second_ready():
                nonlocal overlap_check
                if old.done():
                    raise ValueError("old connection was no longer open at second connection headers")
                overlap_check = asyncio.create_task(check_overlap())
            try:
                await conn(http, next_base, i, second, metrics, False,
                           last_id=shown_ids[-1], on_ready=second_ready if old else None)
            finally:
                if overlap_check:
                    await overlap_check
    except Exception as e:
        metrics.errors.append(f"{beh} {i}: {e!r}"[:200])
    finally:
        for task in (old, waiter):
            if task:
                task.cancel()
        await asyncio.gather(*(t for t in (old, waiter) if t), return_exceptions=True)
    o = outcome(shown + second.seqs, (second if beh in ("reload", "overlap") else first).done,
                shown_ids + second.ids, sc.tokens)
    metrics.sessions.append((i, first.requested_ns, first.headers_ns, BEHAVIORS.index(beh), o))


async def main(cfg, lo, hi, out):
    sc = Scenario(**cfg["scenario"])
    metrics = Measurements(sample_sid=lo)
    monitor = asyncio.create_task(lag_monitor(metrics))
    ready = 0
    def on_ready():
        nonlocal ready
        ready += 1
        if ready == hi - lo:
            Path(out).with_suffix(".ready").touch()
    start_ns = int(sc.start_at * 1e9)
    def planned_start_ns():
        nonlocal start_ns
        if not start_ns:
            # The run writes the final timestamp atomically before launching the publisher.
            start = json.loads(Path(out).with_name("pub_cfg.json").read_text())["scenario"]["start_at"]
            start_ns = int(start * 1e9)
        return start_ns
    connector = aiohttp.TCPConnector(limit=0, force_close=True)
    async with aiohttp.ClientSession(connector=connector) as http:
        await asyncio.gather(*(one(http, cfg["server_url"], cfg, sc, i, metrics, on_ready, planned_start_ns) for i in range(lo, hi)))
    monitor.cancel()
    await asyncio.gather(monitor, return_exceptions=True)
    f = lambda x: np.asarray(x, dtype=np.float64)
    sessions = metrics.sessions
    np.savez(out, **{k: f(getattr(metrics, k)) for k in (
        "lat", "srv_lat", "deliver", "gap_extra", "client_gap", "ttft_extra", "scheduled_to_delivery_ms", "request_to_first_ms", "loop_lag"
    )}, sample=np.asarray(metrics.sample, dtype=np.int64).reshape(-1, 2),
             errors=np.asarray(metrics.errors[:20] or [""]), nerrors=np.asarray([len(metrics.errors)]),
             sids=np.asarray([s[0] for s in sessions]), request_ns=np.asarray([s[1] for s in sessions]),
             headers_ns=np.asarray([s[2] for s in sessions]), v_beh=np.asarray([s[3] for s in sessions]),
             **{k: np.asarray([s[4][k] for s in sessions]) for k in
                ("received", "missing", "dups", "extra", "ooo", "cursor_dups", "done")})


if __name__ == "__main__":
    uvloop.install()
    with open(sys.argv[1]) as f:
        cfg = json.load(f)
    asyncio.run(main(cfg, int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]))
