"""FastAPI SSE server for two token-delivery designs (DESIGN=pool | pubsub).

Design A, DESIGN=pool (the spec's Decoupled Consumer Pool):

- NUM_WORKERS asyncio workers, each owning ONE dedicated Valkey/Redis connection.
- Each worker watches up to STREAMS_PER_WORKER stream keys with
  XREAD BLOCK 5000 STREAMS k1..kn id1..idn   (per-stream cursor map, never "$").
- Tokens are routed to the SSE connection through an in-memory asyncio.Queue.

Knobs (env):
  REDIS_URL            redis://127.0.0.1:6391   (native valkey-server from bin/)
  NUM_WORKERS          50
  STREAMS_PER_WORKER   100
  BLOCK_MS             5000
  WAKEUP=1             add a per-worker control stream so a newly registered key
                       interrupts the blocked XREAD (NOT in the spec; mitigation)
  COALESCE=1           flush all queued tokens in one SSE write (NOT in the spec)

Design B, DESIGN=pubsub: see NotifyHub. READ_CONNS (49) read connections + 1 subscriber.
Design C, DESIGN=nats: see NatsHub. One NATS connection, one ordered consumer per client.
  KEY_PREFIX           tok:
"""
import asyncio
import os
import time

import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6391")
NUM_WORKERS = int(os.getenv("NUM_WORKERS", "50"))
STREAMS_PER_WORKER = int(os.getenv("STREAMS_PER_WORKER", "100"))
BLOCK_MS = int(os.getenv("BLOCK_MS", "5000"))
WAKEUP = os.getenv("WAKEUP", "0") == "1"
COALESCE = os.getenv("COALESCE", "0") == "1"
KEY_PREFIX = os.getenv("KEY_PREFIX", "tok:")
DESIGN = os.getenv("DESIGN", "pool")  # pool = consumer pool | pubsub = notify + single-key XREAD | nats = JetStream
NATS_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4224")
NATS_STREAM = os.getenv("NATS_STREAM", "grouped")  # grouped (default) = TOK_G<g> per 100 | per_key = TOK_<sid> | single = TOK
NATS_GROUP = 100  # grouped: sessions per stream TOK_G<g> and per consumer, like design A's 100 keys per worker
NOTIFY_PREFIX = os.getenv("NOTIFY_PREFIX", "n:")
READ_CONNS = int(os.getenv("READ_CONNS", "49"))  # pubsub design: read pool size (+1 subscriber = 50)
NOTIFY_BATCH = os.getenv("NOTIFY_BATCH", "1") == "1"  # pubsub design: group-commit pipelined reads
BATCH_MAX = int(os.getenv("BATCH_MAX", "300"))        # sessions per pipeline
MAX_INFLIGHT = int(os.getenv("MAX_INFLIGHT", "4"))    # pipelines in flight at once
DONE = b"__done__"


class Worker:
    def __init__(self, idx: int, ctl_redis):
        self.idx = idx
        # redis-py 8 defaults socket_timeout=5s == BLOCK 5000 -> spurious TimeoutError + reconnect.
        # The socket timeout must exceed the BLOCK timeout.
        self.redis = aioredis.Redis.from_url(REDIS_URL, single_connection_client=True,
                                             socket_timeout=BLOCK_MS / 1000 + 5)
        self.ctl_redis = ctl_redis
        self.ctl_key = f"ctl:{idx}".encode()
        self.ctl_cursor = b"0-0"
        self.cursors: dict[bytes, bytes] = {}
        self.queues: dict[bytes, list[asyncio.Queue]] = {}  # >1 when the dashboard watches a session
        self.has_streams = asyncio.Event()
        # stats (reset each /stats poll)
        self.xreads = 0
        self.msgs = 0
        self.timeouts = 0
        self.max_batch = 0
        self.wakeups = 0

    def add(self, key: bytes, q: asyncio.Queue):
        self.cursors.setdefault(key, b"0-0")  # read from the beginning: no loss even if XADD raced ahead
        self.queues.setdefault(key, []).append(q)
        self.has_streams.set()
        if WAKEUP:
            asyncio.get_running_loop().create_task(
                self.ctl_redis.xadd(self.ctl_key, {b"k": key}, maxlen=100, approximate=True)
            )

    def remove(self, key: bytes, q: asyncio.Queue):
        qs = self.queues.get(key, [])
        if q in qs:
            qs.remove(q)
        if not qs:
            self.cursors.pop(key, None)
            self.queues.pop(key, None)

    async def run(self):
        while True:
            if not self.cursors:
                self.has_streams.clear()
                await self.has_streams.wait()
                continue
            streams = dict(self.cursors)
            if WAKEUP:
                streams[self.ctl_key] = self.ctl_cursor
            try:
                resp = await self.redis.xread(streams, block=BLOCK_MS)
            except Exception as e:  # keep the pool alive; surface the error
                print(f"[worker {self.idx}] xread error: {e!r}", flush=True)
                await asyncio.sleep(0.5)
                continue
            self.xreads += 1
            if not resp:
                self.timeouts += 1
                continue
            now_ns = time.time_ns()
            batch = 0
            for key, entries in resp:
                if key == self.ctl_key:
                    self.ctl_cursor = entries[-1][0]
                    self.wakeups += 1
                    continue
                qs = self.queues.get(key)
                if key in self.cursors:
                    self.cursors[key] = entries[-1][0]
                if not qs:
                    continue
                for _eid, fields in entries:
                    for q in qs:
                        q.put_nowait((fields, now_ns))
                batch += len(entries)
            self.msgs += batch
            self.max_batch = max(self.max_batch, batch)


class Pool:
    def __init__(self):
        self.ctl_redis = aioredis.Redis.from_url(REDIS_URL, max_connections=1) if WAKEUP else None
        self.workers = [Worker(i, self.ctl_redis) for i in range(NUM_WORKERS)]
        self.tasks: list[asyncio.Task] = []
        self.overflow = 0

    def start(self):
        self.tasks = [asyncio.create_task(w.run()) for w in self.workers]

    def assign(self, key: bytes, q: asyncio.Queue) -> Worker:
        w = min(self.workers, key=lambda w: len(w.cursors))
        if len(w.cursors) >= STREAMS_PER_WORKER:
            self.overflow += 1
        w.add(key, q)
        return w


class Session:
    __slots__ = ("key", "channel", "queues", "last_id", "fetching", "dirty", "ready")

    def __init__(self, key: bytes, channel: bytes):
        self.key, self.channel = key, channel
        self.queues: list[asyncio.Queue] = []
        self.last_id = b"0-0"   # last delivered stream entry id: the next read resumes after it
        self.fetching = False   # single-flight: at most one XREAD in flight per session
        self.dirty = False      # a notification arrived while a read was in flight -> read again
        self.ready = False      # SUBSCRIBE confirmed by Valkey


class NotifyHub:
    """Design B: Pub/Sub notification + single-key XREAD from the last delivered id.

    * ONE subscriber connection; each session is one channel (n:<sid>).
    * Registry: stream key -> Session(queues, last_id, fetching, ...).
    * After Valkey confirms SUBSCRIBE, a catch-up read picks up anything published before the
      subscription existed, so nothing is lost even though Pub/Sub itself is fire-and-forget.

    NOTIFY_BATCH=1 (default) - group commit:
      notifications only mark a session "pending". A flusher takes every pending session that has no
      read in flight (up to BATCH_MAX) and sends one single-key XREAD per session in ONE pipeline.
      Whatever gets notified while batches are in flight becomes the next batch, so batches grow with
      load on their own and there's no timer. Up to MAX_INFLIGHT pipelines run at once.
    NOTIFY_BATCH=0 - one XREAD round trip per notification (single-flight per session).
    """

    def __init__(self):
        self.reader = aioredis.Redis(connection_pool=aioredis.BlockingConnectionPool.from_url(
            REDIS_URL, max_connections=READ_CONNS, timeout=None))
        self.sub_client = aioredis.Redis.from_url(REDIS_URL)
        self.ps = self.sub_client.pubsub()
        self.registry: dict[bytes, Session] = {}       # stream key -> session
        self.by_channel: dict[bytes, Session] = {}     # channel -> session
        self.pending: dict[bytes, Session] = {}        # batched mode: nudged, not yet read (insertion-ordered)
        self.wake = asyncio.Event()
        self.slots = asyncio.Semaphore(MAX_INFLIGHT)
        self.c = dict(xreads=0, msgs=0, notifies=0, coalesced=0, max_batch=0, batches=0)

    async def start(self):
        await self.ps.subscribe("hub:init")  # listen() needs at least one subscription
        asyncio.create_task(self._listen())
        if NOTIFY_BATCH:
            asyncio.create_task(self._flusher())

    def assign(self, key: bytes, q: asyncio.Queue):
        s = self.registry.get(key)
        if s is None:
            ch = NOTIFY_PREFIX.encode() + key[len(KEY_PREFIX):]
            s = Session(key, ch)
            self.registry[key] = s
            self.by_channel[ch] = s
            asyncio.get_running_loop().create_task(self.ps.subscribe(ch))
        s.queues.append(q)
        if s.ready:
            self._kick(s)  # second watcher on a live session: catch up now
        return self

    def remove(self, key: bytes, q: asyncio.Queue):
        s = self.registry.get(key)
        if not s:
            return
        if q in s.queues:
            s.queues.remove(q)
        if not s.queues:
            self.registry.pop(key, None)
            self.by_channel.pop(s.channel, None)
            self.pending.pop(key, None)
            asyncio.get_running_loop().create_task(self.ps.unsubscribe(s.channel))

    async def _listen(self):
        while True:
            try:
                async for m in self.ps.listen():
                    t = m["type"]
                    s = self.by_channel.get(m["channel"])
                    if s is None:
                        continue
                    if t == "message":
                        self.c["notifies"] += 1
                        self._kick(s)
                    elif t == "subscribe":
                        s.ready = True
                        self._kick(s)  # catch-up read: anything XADDed before SUBSCRIBE took effect
            except Exception as e:
                print(f"[hub] listen error: {e!r}", flush=True)
                await asyncio.sleep(0.5)

    def _kick(self, s: Session):
        if NOTIFY_BATCH:
            if s.key in self.pending:
                self.c["coalesced"] += 1
            else:
                self.pending[s.key] = s
            self.wake.set()
            return
        if s.fetching:
            s.dirty = True
            self.c["coalesced"] += 1
            return
        s.fetching = True
        asyncio.get_running_loop().create_task(self._fetch(s))

    # ---- batched mode -------------------------------------------------------------------------
    async def _flusher(self):
        while True:
            await self.wake.wait()
            self.wake.clear()
            await asyncio.sleep(0)  # let the listener finish draining already-buffered notifications
            while self.pending:
                await self.slots.acquire()
                batch = []
                for key, s in list(self.pending.items()):
                    if s.fetching:
                        continue  # a read is in flight for it; it stays pending for the next batch
                    del self.pending[key]
                    s.fetching = True
                    batch.append(s)
                    if len(batch) >= BATCH_MAX:
                        break
                if not batch:
                    self.slots.release()
                    break  # everything pending is in flight; a finishing batch will wake us
                asyncio.create_task(self._run_batch(batch))

    async def _run_batch(self, batch: list[Session]):
        try:
            pipe = self.reader.pipeline(transaction=False)
            for s in batch:
                pipe.xread({s.key: s.last_id}, count=500)
            results = await pipe.execute()
            now_ns = time.time_ns()
            self.c["xreads"] += len(batch)
            self.c["batches"] += 1
            self.c["max_batch"] = max(self.c["max_batch"], len(batch))
            for s, resp in zip(batch, results):
                n = 0
                for _k, entries in resp or []:
                    for _eid, fields in entries:
                        for q in s.queues:
                            q.put_nowait((fields, now_ns))
                    s.last_id = entries[-1][0]
                    n += len(entries)
                self.c["msgs"] += n
                if n >= 500 and s.key in self.registry:
                    self.pending[s.key] = s  # more waiting behind the COUNT limit
        except Exception as e:
            print(f"[hub] batch error: {e!r}", flush=True)
            for s in batch:  # retry them in a later batch
                if s.key in self.registry:
                    self.pending[s.key] = s
        finally:
            for s in batch:
                s.fetching = False
            self.slots.release()
            if self.pending:
                self.wake.set()

    # ---- unbatched mode -----------------------------------------------------------------------
    async def _fetch(self, s: Session):
        try:
            while True:
                s.dirty = False
                resp = await self.reader.xread({s.key: s.last_id}, count=500)
                self.c["xreads"] += 1
                now_ns = time.time_ns()
                n = 0
                for _k, entries in resp or []:
                    for eid, fields in entries:
                        for q in s.queues:
                            q.put_nowait((fields, now_ns))
                    s.last_id = entries[-1][0]
                    n += len(entries)
                self.c["msgs"] += n
                self.c["max_batch"] = max(self.c["max_batch"], n)
                if not s.dirty and n < 500:
                    return
        except Exception as e:
            print(f"[hub] xread error {s.key!r}: {e!r}", flush=True)
        finally:
            s.fetching = False

    def stats(self) -> dict:
        out = dict(self.c, timeouts=0, wakeups=0, overflow=0, streams_per_worker_max=len(self.registry))
        for k in self.c:
            self.c[k] = 0
        return out


class NatsHub:
    """Design C: NATS JetStream. NATS_STREAM=per_key: one stream per session (TOK_<sid> captures
    tok.<sid>). NATS_STREAM=single: one stream TOK capturing tok.>, each client's consumer filtered to tok.<sid>.

    * ONE NATS connection per app instance; every SSE client gets its own ORDERED push consumer on its
      session's stream (ephemeral, ack none, memory, R1, flow control + idle heartbeat). The server pushes
      messages; it also tracks each consumer's delivered stream sequence, so the app keeps no cursor.
    * nats-py's ordered consumer detects sequence gaps / missed heartbeats and recreates the consumer
      from the next expected sequence, so nothing is lost.
    * Registry: subject -> (subscription, queues). deliver_policy ALL replays from the stream's start,
      like reading from 0-0 in the Valkey designs.
    """

    def __init__(self):
        self.nc = None
        self.js = None
        self.registry: dict[str, dict] = {}
        self.c = dict(xreads=0, msgs=0, max_batch=0)

    async def start(self):
        import nats
        self.nc = await nats.connect(NATS_URL, max_reconnect_attempts=-1)
        self.js = self.nc.jetstream()

    def assign(self, key: bytes, q: asyncio.Queue):
        sid = key[len(KEY_PREFIX):].decode()
        ent = self.registry.get(sid)
        if ent is None:
            ent = self.registry[sid] = {"queues": [], "sub": None}
            asyncio.get_running_loop().create_task(self._subscribe(sid, ent))
        ent["queues"].append(q)
        return self

    async def _subscribe(self, sid: str, ent: dict):
        from nats.js.api import DeliverPolicy

        async def on_msg(msg):
            seq, pub, tok = msg.data.split(b"|", 2)
            fields = {b"s": seq, b"p": pub, b"t": tok}
            now_ns = time.time_ns()
            for q in ent["queues"]:
                q.put_nowait((fields, now_ns))
            self.c["msgs"] += 1

        try:
            stream = "TOK" if NATS_STREAM == "single" else f"TOK_{sid}"
            # with the shared stream the consumer is filtered to this session's subject tok.<sid>
            ent["sub"] = await self.js.subscribe(f"tok.{sid}", stream=stream, ordered_consumer=True,
                                                 deliver_policy=DeliverPolicy.ALL, cb=on_msg)
            self.c["xreads"] += 1  # consumer creations
            if not ent["queues"]:  # client left while we were subscribing
                await ent["sub"].unsubscribe()
        except Exception as e:
            print(f"[nats] subscribe error {sid}: {e!r}", flush=True)

    def remove(self, key: bytes, q: asyncio.Queue):
        sid = key[len(KEY_PREFIX):].decode()
        ent = self.registry.get(sid)
        if not ent:
            return
        if q in ent["queues"]:
            ent["queues"].remove(q)
        if not ent["queues"]:
            self.registry.pop(sid, None)
            if ent["sub"] is not None:
                asyncio.get_running_loop().create_task(ent["sub"].unsubscribe())

    def stats(self) -> dict:
        out = dict(self.c, timeouts=0, wakeups=0, overflow=0, streams_per_worker_max=len(self.registry))
        for k in self.c:
            self.c[k] = 0
        return out


class NatsGroupHub:
    """Design C, NATS_STREAM=grouped: stream TOK_G<g> captures tok.<g*100> ... tok.<g*100+99>. ONE ordered consumer
    per group (created with the group's first client, deliver ALL), routed to sessions by subject. Each session keeps
    its delivered tokens so a client that joins after the group consumer passed its tokens still receives them."""

    def __init__(self):
        self.nc = None
        self.js = None
        self.groups: dict[int, dict] = {}
        self.c = dict(xreads=0, msgs=0, max_batch=0)

    async def start(self):
        import nats
        self.nc = await nats.connect(NATS_URL, max_reconnect_attempts=-1)
        self.js = self.nc.jetstream()

    @staticmethod
    def _sess(grp: dict, sid: str) -> dict:
        s = grp["sessions"].get(sid)
        if s is None:
            s = grp["sessions"][sid] = {"queues": [], "hist": []}
        return s

    def assign(self, key: bytes, q: asyncio.Queue):
        sid = key[len(KEY_PREFIX):].decode()
        g = int(sid) // NATS_GROUP
        grp = self.groups.get(g)
        if grp is None:
            grp = self.groups[g] = {"sessions": {}, "sub": None, "live": 0}
            asyncio.get_running_loop().create_task(self._subscribe(g, grp))
        s = self._sess(grp, sid)
        for item in s["hist"]:
            q.put_nowait(item)
        s["queues"].append(q)
        grp["live"] += 1
        return self

    async def _subscribe(self, g: int, grp: dict):
        from nats.js.api import DeliverPolicy

        async def on_msg(msg):
            s = self._sess(grp, msg.subject[4:])  # "tok.<sid>"
            seq, pub, tok = msg.data.split(b"|", 2)
            item = ({b"s": seq, b"p": pub, b"t": tok}, time.time_ns())
            s["hist"].append(item)
            for q in s["queues"]:
                q.put_nowait(item)
            self.c["msgs"] += 1

        try:
            grp["sub"] = await self.js.subscribe("tok.>", stream=f"TOK_G{g}", ordered_consumer=True,
                                                 deliver_policy=DeliverPolicy.ALL, cb=on_msg)
            self.c["xreads"] += 1
            if not grp["live"]:
                await grp["sub"].unsubscribe()
        except Exception as e:
            print(f"[nats] subscribe error group {g}: {e!r}", flush=True)

    def remove(self, key: bytes, q: asyncio.Queue):
        sid = key[len(KEY_PREFIX):].decode()
        g = int(sid) // NATS_GROUP
        grp = self.groups.get(g)
        s = grp and grp["sessions"].get(sid)
        if not s or q not in s["queues"]:
            return
        s["queues"].remove(q)
        grp["live"] -= 1
        if grp["live"] == 0:  # last client of the group: drop the consumer; a new one replays from the start
            self.groups.pop(g, None)
            if grp["sub"] is not None:
                asyncio.get_running_loop().create_task(grp["sub"].unsubscribe())

    def stats(self) -> dict:
        out = dict(self.c, timeouts=0, wakeups=0, overflow=0, streams_per_worker_max=NATS_GROUP)
        for k in self.c:
            self.c[k] = 0
        return out


pool: "Pool | NotifyHub | NatsHub | NatsGroupHub | None" = None
loop_lag = {"max_ms": 0.0, "samples": []}
sessions = {"active": 0, "opened": 0, "closed": 0, "max_qdepth": 0}


async def lag_monitor():
    interval = 0.01
    while True:
        t = time.perf_counter()
        await asyncio.sleep(interval)
        lag = (time.perf_counter() - t - interval) * 1000
        loop_lag["samples"].append(lag)
        loop_lag["max_ms"] = max(loop_lag["max_ms"], lag)


app = FastAPI()
# the dashboard (another port) opens a watch stream straight from the browser
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"])


_profiler = None


@app.on_event("shutdown")
async def _shutdown():
    if _profiler:
        _profiler.disable()
        _profiler.dump_stats(os.environ["PROFILE_OUT"])


@app.on_event("startup")
async def _startup():
    global _profiler
    if os.getenv("PROFILE_OUT"):  # opt-in: cProfile the whole server run, dumped on shutdown
        import cProfile
        _profiler = cProfile.Profile()
        _profiler.enable()
    global pool
    if DESIGN == "pubsub":
        pool = NotifyHub()
        await pool.start()
    elif DESIGN == "nats":
        pool = NatsGroupHub() if NATS_STREAM == "grouped" else NatsHub()
        await pool.start()
    else:
        pool = Pool()
        pool.start()
    asyncio.create_task(lag_monitor())


@app.get("/stream/{sid}")
async def stream(sid: str, request: Request):
    key = f"{KEY_PREFIX}{sid}".encode()
    q: asyncio.Queue = asyncio.Queue()
    worker = pool.assign(key, q)
    sessions["active"] += 1
    sessions["opened"] += 1

    def fmt(fields, srv_ns) -> bytes:
        if fields[b"t"] == DONE:
            return b"event: done\ndata: " + fields[b"s"] + b"\n\n"
        return (b"data: " + fields[b"s"] + b"|" + fields[b"p"] + b"|" + str(srv_ns).encode() + b"|"
                + fields[b"t"] + b"\n\n")

    async def gen():
        try:
            yield b": connected\n\n"
            while True:
                fields, srv_ns = await q.get()
                if COALESCE and not q.empty():
                    sessions["max_qdepth"] = max(sessions["max_qdepth"], q.qsize() + 1)
                    items = [(fields, srv_ns)]
                    while not q.empty():
                        items.append(q.get_nowait())
                    yield b"".join(fmt(f, s) for f, s in items)
                    if any(f[b"t"] == DONE for f, _ in items):
                        return
                    continue
                qs = q.qsize()
                if qs > sessions["max_qdepth"]:
                    sessions["max_qdepth"] = qs
                yield fmt(fields, srv_ns)
                if fields[b"t"] == DONE:
                    return
        finally:
            worker.remove(key, q)
            sessions["active"] -= 1
            sessions["closed"] += 1

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache"})


def pool_stats() -> dict:
    if isinstance(pool, (NotifyHub, NatsHub, NatsGroupHub)):
        return pool.stats()
    ws = pool.workers
    out = {
        "overflow": pool.overflow,
        "streams_per_worker_max": max(len(w.cursors) for w in ws),
        "xreads": sum(w.xreads for w in ws),
        "msgs": sum(w.msgs for w in ws),
        "timeouts": sum(w.timeouts for w in ws),
        "wakeups": sum(w.wakeups for w in ws),
        "max_batch": max(w.max_batch for w in ws),
    }
    for w in ws:
        w.xreads = w.msgs = w.timeouts = w.max_batch = w.wakeups = 0
    return out


@app.get("/stats")
async def stats():
    s = sorted(loop_lag["samples"]) or [0.0]
    out = {
        "ts": time.time(),
        "design": DESIGN,
        "sessions": dict(sessions),
        **pool_stats(),
        "loop_lag_ms": {"p50": s[len(s) // 2], "p99": s[int(len(s) * 0.99)], "max": loop_lag["max_ms"]},
        "config": {"design": DESIGN, "workers": NUM_WORKERS, "per_worker": STREAMS_PER_WORKER,
                   "block_ms": BLOCK_MS, "wakeup": WAKEUP, "coalesce": COALESCE, "read_conns": READ_CONNS,
                   "notify_batch": NOTIFY_BATCH, "batch_max": BATCH_MAX, "max_inflight": MAX_INFLIGHT},
    }
    loop_lag["samples"].clear()
    loop_lag["max_ms"] = 0.0
    sessions["max_qdepth"] = 0
    return JSONResponse(out)
