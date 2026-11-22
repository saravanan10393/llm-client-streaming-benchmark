"""Simulated frontends: one SSE connection per session, records per-token timing.

usage: loadclient.py <scenario.json> <lo> <hi> <out.npz>
Each SSE data line is "seq|pub_ns|srv_ns"; recv_ns is stamped when the line is read.
cfg["behavior"] makes clients join late or reload mid-answer instead (see behavior()).
"""
import asyncio
import json
import random
import sys
import time
from pathlib import Path

import aiohttp
import numpy as np
import uvloop

from schedule import Scenario

lat, srv_lat, deliver, gap_extra, client_gap = [], [], [], [], []
ttft_extra, received, expected, missing, dups, errors = [], [], [], [], [], []
loop_lag = []
sample_sid = -1
sample = []  # (pub_ns, recv_ns) of one session, for the arrival-strip chart
v_beh, v_missing, v_dups, v_ooo, v_done = [], [], [], [], []  # per session: the checked connection


async def lag_monitor():
    while True:
        t = time.perf_counter()
        await asyncio.sleep(0.01)
        loop_lag.append((time.perf_counter() - t - 0.01) * 1e3)


BEHAVIORS = ("normal", "late", "reload", "overlap")


def behavior(cfg, i: int) -> str:
    """--behavior (run.py) sets what every client in the run does:
    normal   connect before the answer starts and read it to the end
    late     connect at a random time after the answer started (up to 1.3x its length, so some join after it ended)
    late     no id to send: the page must get the whole answer from the start
    reload   read part of the answer, close, wait 0.05-1 s, reconnect sending the last id it shows (Last-Event-ID)
    overlap  same, but the new connection opens while the old one is still open and the old one closes 0.1-0.5 s
             later (the server hasn't noticed the reload yet)
    Checked per session: what the page shows (tokens before the reload + the new connection's) must be tokens 0..n-1,
    each once, in order, then the done event."""
    return cfg.get("behavior", "normal")


async def wait_start_at(cfg_dir: Path) -> float:
    """start_at is only known once run.py has every on-time client connected; it then writes pub_cfg.json."""
    p = cfg_dir / "pub_cfg.json"
    while True:
        try:
            return json.loads(p.read_text())["scenario"]["start_at"]
        except (FileNotFoundError, ValueError, KeyError):
            await asyncio.sleep(0.2)


async def conn(http, base, i: int, record: bool, until=None, last_id=None):
    """One SSE connection to /stream/<i>, resuming after last_id (an SSE id) if given.
    Returns (seqs in arrival order, done or -1, SSE ids in order). until(seqs, ids) is checked after each token;
    Latency/jank are recorded only for tokens published after this connection opened (replayed ones are old).
    returning True closes the connection."""
    seqs, exp, ids = [], -1, []
    open_ns = time.time_ns()
    prev_recv = prev_pub = None
    first = True
    headers = {"Last-Event-ID": str(last_id)} if last_id is not None else {}
    async with http.get(f"{base}/stream/{i}", headers=headers,
                        timeout=aiohttp.ClientTimeout(total=None, sock_read=60)) as resp:
        event = None
        async for raw in resp.content:
            now = time.time_ns()
            line = raw.rstrip(b"\r\n")
            if line.startswith(b"event: "):
                event = line[7:]
                continue
            if line.startswith(b"id: "):  # the broker position of the token that follows: what a reload sends back
                ids.append(line[4:].decode())
                continue
            if not line.startswith(b"data: "):
                continue
            if event == b"done":
                exp = int(line[6:])
                break
            parts = line[6:].split(b"|")
            seq, pub, srv = int(parts[0]), int(parts[1]), int(parts[2])
            dup = seq in seqs
            seqs.append(seq)
            if record and not dup and pub >= open_ns:
                if i == sample_sid:
                    sample.append((pub, now))
                lat.append((now - pub) / 1e6)
                srv_lat.append((srv - pub) / 1e6)
                deliver.append((now - srv) / 1e6)
                if first:
                    ttft_extra.append((now - pub) / 1e6)
                    first = False
                else:
                    client_gap.append((now - prev_recv) / 1e6)
                    gap_extra.append(((now - prev_recv) - (pub - prev_pub)) / 1e6)
                prev_recv, prev_pub = now, pub
            if until and until(seqs, ids):
                break
    return seqs, exp, ids


async def one(http, base, cfg, sc: Scenario, i: int, cfg_dir: Path):
    beh = behavior(cfg, i)
    rng = random.Random(i * 31 + 17)
    length = sc.tokens / sc.rate
    if beh == "late":
        start_at = await wait_start_at(cfg_dir)
        await asyncio.sleep(max(0.0, start_at + rng.uniform(0, 1.3 * length) - time.time()))
    else:
        ca = sc.connect_at(i)
        if ca:
            await asyncio.sleep(max(0.0, ca - time.time()))
        else:  # steady: spread connects over ~3s so the accept backlog (macOS somaxconn=128) isn't flooded
            await asyncio.sleep((i % 1000) * 0.003)
    seqs, exp = [], -1
    try:
        if beh in ("normal", "late"):
            seqs, exp, _ = await conn(http, base, i, True)
        elif beh == "reload":
            k = rng.randint(int(0.1 * sc.tokens), int(0.9 * sc.tokens))
            shown, _, ids = await conn(http, base, i, True, until=lambda sq, _: len(sq) >= k)
            await asyncio.sleep(rng.uniform(0.05, 1.0))
            after, exp, _ = await conn(http, base, i, False, last_id=ids[-1] if ids else None)
            seqs = shown + after
        else:  # overlap
            k = rng.randint(int(0.1 * sc.tokens), int(0.9 * sc.tokens))
            reached = asyncio.Event()
            shown, shown_ids = [], []

            def mark(sq, ids):  # the page reloads after k tokens; the old connection stays open for now
                if len(sq) >= k and not reached.is_set():
                    shown.extend(sq[:k])
                    shown_ids.extend(ids[:k])
                    reached.set()
                return False

            old = asyncio.create_task(conn(http, base, i, True, until=mark))
            waiter = asyncio.create_task(reached.wait())
            await asyncio.wait({old, waiter}, return_when=asyncio.FIRST_COMPLETED)
            waiter.cancel()
            if old.done():
                old.result()  # the old connection failed before k tokens: surface its error
            new = asyncio.create_task(conn(http, base, i, False, last_id=shown_ids[-1]))
            await asyncio.sleep(rng.uniform(0.1, 0.5))
            old.cancel()
            after, exp, _ = await new
            seqs = shown + after
    except Exception as e:
        errors.append(f"{beh} {i}: {e!r}"[:200])
    uniq = set(seqs)
    miss = len(set(range(sc.tokens)) - uniq)
    ndup = len(seqs) - len(uniq)
    ooo = sum(1 for a, b in zip(seqs, seqs[1:]) if b != a + 1)
    received.append(len(uniq))
    expected.append(exp)
    missing.append(miss)
    dups.extend([1] * ndup)
    v_beh.append(BEHAVIORS.index(beh))
    v_missing.append(miss)
    v_dups.append(ndup)
    v_ooo.append(ooo)
    v_done.append(1 if exp == sc.tokens else 0)


async def main(cfg, lo, hi, out, cfg_dir):
    global sample_sid
    sc = Scenario(**cfg["scenario"])
    sample_sid = lo
    asyncio.create_task(lag_monitor())
    conn = aiohttp.TCPConnector(limit=0, force_close=True)
    async with aiohttp.ClientSession(connector=conn) as http:
        await asyncio.gather(*(one(http, cfg["server_url"], cfg, sc, i, cfg_dir) for i in range(lo, hi)))
    f = lambda x: np.asarray(x, dtype=np.float32)
    np.savez(out, lat=f(lat), srv_lat=f(srv_lat), deliver=f(deliver), gap_extra=f(gap_extra),
             client_gap=f(client_gap), ttft_extra=f(ttft_extra), received=np.asarray(received),
             expected=np.asarray(expected), missing=np.asarray(missing), dups=np.asarray([len(dups)]),
             loop_lag=f(loop_lag), sample=np.asarray(sample or [(0, 0)], dtype=np.int64), errors=np.asarray(errors[:20] or [""]), nerrors=np.asarray([len(errors)]),
             v_beh=np.asarray(v_beh), v_missing=np.asarray(v_missing), v_dups=np.asarray(v_dups), v_ooo=np.asarray(v_ooo),
             v_done=np.asarray(v_done))


if __name__ == "__main__":
    uvloop.install()
    asyncio.run(main(json.load(open(sys.argv[1])), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], Path(sys.argv[1]).parent))
