"""Simulated frontends: one SSE connection per session, records per-token timing.

usage: loadclient.py <scenario.json> <lo> <hi> <out.npz>
Each SSE data line is "seq|pub_ns|srv_ns"; recv_ns is stamped when the line is read.
"""
import asyncio
import json
import sys
import time

import aiohttp
import numpy as np
import uvloop

from schedule import Scenario

lat, srv_lat, deliver, gap_extra, client_gap = [], [], [], [], []
ttft_extra, received, expected, missing, dups, errors = [], [], [], [], [], []
loop_lag = []
sample_sid = -1
sample = []  # (pub_ns, recv_ns) of one session, for the arrival-strip chart


async def lag_monitor():
    while True:
        t = time.perf_counter()
        await asyncio.sleep(0.01)
        loop_lag.append((time.perf_counter() - t - 0.01) * 1e3)


async def one(http, base, sc: Scenario, i: int, deadline: float):
    ca = sc.connect_at(i)
    if ca:
        await asyncio.sleep(max(0.0, ca - time.time()))
    else:  # steady: spread connects over ~3s so the accept backlog (macOS somaxconn=128) isn't flooded
        await asyncio.sleep((i % 1000) * 0.003)
    seen = set()
    prev_recv = prev_pub = None
    first = True
    exp = -1
    try:
        async with http.get(f"{base}/stream/{i}", timeout=aiohttp.ClientTimeout(total=None, sock_read=60)) as resp:
            event = None
            async for raw in resp.content:
                now = time.time_ns()
                line = raw.rstrip(b"\r\n")
                if line.startswith(b"event: "):
                    event = line[7:]
                    continue
                if not line.startswith(b"data: "):
                    continue
                if event == b"done":
                    exp = int(line[6:])
                    break
                parts = line[6:].split(b"|")
                seq, pub, srv = int(parts[0]), int(parts[1]), int(parts[2])
                if i == sample_sid:
                    sample.append((pub, now))
                if seq in seen:
                    dups.append(1)
                    continue
                seen.add(seq)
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
    except Exception as e:
        errors.append(repr(e)[:200])
    received.append(len(seen))
    expected.append(exp)
    missing.append(max(0, exp - len(seen)) if exp >= 0 else sc.tokens - len(seen))


async def main(cfg, lo, hi, out):
    global sample_sid
    sc = Scenario(**cfg["scenario"])
    sample_sid = lo
    asyncio.create_task(lag_monitor())
    conn = aiohttp.TCPConnector(limit=0, force_close=True)
    async with aiohttp.ClientSession(connector=conn) as http:
        await asyncio.gather(*(one(http, cfg["server_url"], sc, i, 0) for i in range(lo, hi)))
    f = lambda x: np.asarray(x, dtype=np.float32)
    np.savez(out, lat=f(lat), srv_lat=f(srv_lat), deliver=f(deliver), gap_extra=f(gap_extra),
             client_gap=f(client_gap), ttft_extra=f(ttft_extra), received=np.asarray(received),
             expected=np.asarray(expected), missing=np.asarray(missing), dups=np.asarray([len(dups)]),
             loop_lag=f(loop_lag), sample=np.asarray(sample or [(0, 0)], dtype=np.int64), errors=np.asarray(errors[:20] or [""]), nerrors=np.asarray([len(errors)]))


if __name__ == "__main__":
    uvloop.install()
    asyncio.run(main(json.load(open(sys.argv[1])), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]))
