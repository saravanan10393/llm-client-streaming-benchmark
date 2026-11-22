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
Design C, DESIGN=nats: see NatsGroupHub / NatsHub.

Every design: the SSE id of each token is its position in the broker (Valkey entry id, JetStream stream sequence).
A reconnecting page sends the last id it shows (Last-Event-ID or ?last_id=) and reads from the broker after it; a page
without one reads from the start. Every connection keeps its own position, and the app stores no tokens, so a reload
can land on any app instance.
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


def vid(eid: bytes) -> tuple[int, int]:
    """Valkey stream entry id b"<ms>-<seq>" -> comparable tuple."""
    ms, _, sq = eid.partition(b"-")
    return int(ms), int(sq or 0)


class Conn:
    """One SSE connection. `cur` is its position in the broker: the last entry id (Valkey, b"<ms>-<seq>") or stream
    sequence (JetStream, int) it has been given. It starts at the page's Last-Event-ID, or at the start of the stream
    when the page has none. The app keeps no tokens: a connection behind the others is caught up from the broker."""
    __slots__ = ("q", "cur", "sub", "own")

    def __init__(self, q: asyncio.Queue, cur):
        self.q, self.cur, self.sub, self.own = q, cur, None, False  # own: design C grouped, its own consumer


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
        # key -> connections reading it (>1: a reload the server hasn't noticed yet, a second tab). Valkey takes each
        # key once per XREAD, so the key is read from its connections' oldest position and each connection takes
        # only the entries after its own.
        self.conns: dict[bytes, list[Conn]] = {}
        self.has_streams = asyncio.Event()
        # stats (reset each /stats poll)
        self.xreads = 0
        self.msgs = 0
        self.timeouts = 0
        self.max_batch = 0
        self.wakeups = 0

    def add(self, key: bytes, c: Conn):
        self.conns.setdefault(key, []).append(c)
        self.has_streams.set()
        if WAKEUP:
            asyncio.get_running_loop().create_task(
                self.ctl_redis.xadd(self.ctl_key, {b"k": key}, maxlen=100, approximate=True)
            )

    def remove(self, key: bytes, c: Conn):
        cs = self.conns.get(key, [])
        if c in cs:
            cs.remove(c)
        if not cs:
            self.conns.pop(key, None)

    async def run(self):
        while True:
            if not self.conns:
                self.has_streams.clear()
                await self.has_streams.wait()
                continue
            streams = {k: min((c.cur for c in cs), key=vid) for k, cs in self.conns.items()}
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
                start = vid(streams[key])
                # only connections at or after this read's start get these entries; one that joined meanwhile with an
                # older position is caught up by the next read, which starts from it
                for c in self.conns.get(key, ()):
                    if vid(c.cur) < start:
                        continue
                    for eid, fields in entries:
                        if vid(eid) > vid(c.cur):
                            c.q.put_nowait((fields, now_ns, eid))
                            c.cur = eid
                batch += len(entries)
            self.msgs += batch
            self.max_batch = max(self.max_batch, batch)


class Pool:
    def __init__(self):
        self.ctl_redis = aioredis.Redis.from_url(REDIS_URL, max_connections=1) if WAKEUP else None
        self.workers = [Worker(i, self.ctl_redis) for i in range(NUM_WORKERS)]
        self.tasks: list[asyncio.Task] = []
        self.overflow = 0
        self.owner: dict[Conn, Worker] = {}

    def start(self):
        self.tasks = [asyncio.create_task(w.run()) for w in self.workers]

    def assign(self, key: bytes, c: Conn):
        w = min(self.workers, key=lambda w: len(w.conns))
        if len(w.conns) >= STREAMS_PER_WORKER:
            self.overflow += 1
        w.add(key, c)
        self.owner[c] = w

    def remove(self, key: bytes, c: Conn):
        w = self.owner.pop(c, None)
        if w:
            w.remove(key, c)


class Session:
    __slots__ = ("key", "channel", "conns", "fetching", "dirty", "ready")

    def __init__(self, key: bytes, channel: bytes):
        self.key, self.channel = key, channel
        self.conns: list[Conn] = []  # each with its own position; >1 for a reload not yet noticed, a second tab
        self.fetching = False   # single-flight: at most one XREAD in flight per session
        self.dirty = False      # a notification arrived while a read was in flight -> read again
        self.ready = False      # SUBSCRIBE confirmed by Valkey

    def start(self) -> bytes:
        return min((c.cur for c in self.conns), key=vid) if self.conns else b"0-0"

    def deliver(self, start: bytes, entries, now_ns: int):
        """Entries read after `start`: each connection at or after `start` takes the ones after its own position.
        A connection behind `start` (joined during the read) is caught up by the next read, which starts from it."""
        s0 = vid(start)
        for c in self.conns:
            if vid(c.cur) < s0:
                continue
            for eid, fields in entries:
                if vid(eid) > vid(c.cur):
                    c.q.put_nowait((fields, now_ns, eid))
                    c.cur = eid

    def behind(self, start: bytes) -> bool:
        return any(vid(c.cur) < vid(start) for c in self.conns)


class NotifyHub:
    """Design B: Pub/Sub notification + single-key XREAD from the connections' position.

    * ONE subscriber connection; each session is one channel (n:<sid>).
    * Registry: stream key -> Session(conns, fetching, ...). Each connection keeps its own position (last entry id); a
      read starts at the session's oldest position and each connection takes only what is new to it.
    * After Valkey confirms SUBSCRIBE, a catch-up read picks up anything published before the subscription existed,
      so nothing is lost even though Pub/Sub itself is fire-and-forget. A connection joining a live session (a reload
      with Last-Event-ID, a second tab) triggers a read from its position.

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

    def assign(self, key: bytes, c: Conn):
        s = self.registry.get(key)
        if s is None:
            ch = NOTIFY_PREFIX.encode() + key[len(KEY_PREFIX):]
            s = Session(key, ch)
            self.registry[key] = s
            self.by_channel[ch] = s
            asyncio.get_running_loop().create_task(self.ps.subscribe(ch))
        s.conns.append(c)
        if s.ready:
            self._kick(s)  # joined a live session: read from its position now

    def remove(self, key: bytes, c: Conn):
        s = self.registry.get(key)
        if not s:
            return
        if c in s.conns:
            s.conns.remove(c)
        if not s.conns:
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
            starts = [s.start() for s in batch]
            pipe = self.reader.pipeline(transaction=False)
            for s, st in zip(batch, starts):
                pipe.xread({s.key: st}, count=500)
            results = await pipe.execute()
            now_ns = time.time_ns()
            self.c["xreads"] += len(batch)
            self.c["batches"] += 1
            self.c["max_batch"] = max(self.c["max_batch"], len(batch))
            for s, st, resp in zip(batch, starts, results):
                n = 0
                for _k, entries in resp or []:
                    s.deliver(st, entries, now_ns)
                    n += len(entries)
                self.c["msgs"] += n
                if (n >= 500 or s.behind(st)) and s.key in self.registry:
                    self.pending[s.key] = s  # more behind COUNT, or a connection joined behind this read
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
                st = s.start()
                resp = await self.reader.xread({s.key: st}, count=500)
                self.c["xreads"] += 1
                now_ns = time.time_ns()
                n = 0
                for _k, entries in resp or []:
                    s.deliver(st, entries, now_ns)
                    n += len(entries)
                self.c["msgs"] += n
                self.c["max_batch"] = max(self.c["max_batch"], n)
                if not s.dirty and n < 500 and not s.behind(st):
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


def nats_item(msg) -> tuple:
    seq, pub, tok = msg.data.split(b"|", 2)
    return {b"s": seq, b"p": pub, b"t": tok}, time.time_ns(), msg.metadata.sequence.stream


async def nats_conn_sub(js, stream: str, subject: str, c: Conn, on_item):
    """An ordered push consumer for one connection: `subject` on `stream`, starting right after the connection's
    position (its Last-Event-ID), or at the start of the stream. Delivers each message after c.cur to on_item."""
    from nats.js.api import ConsumerConfig, DeliverPolicy
    if c.cur:
        cfg = ConsumerConfig(deliver_policy=DeliverPolicy.BY_START_SEQUENCE, opt_start_seq=c.cur + 1)
    else:
        cfg = ConsumerConfig(deliver_policy=DeliverPolicy.ALL)

    async def cb(msg):
        on_item(nats_item(msg))

    return await js.subscribe(subject, stream=stream, ordered_consumer=True, config=cfg, cb=cb)


class NatsHub:
    """Design C, NATS_STREAM=per_key (stream TOK_<sid> captures tok.<sid>) or single (one stream TOK for tok.>).

    * ONE NATS connection per app instance; every SSE connection gets its own ORDERED push consumer on its session's
      subject (ephemeral, ack none, memory, R1, flow control + idle heartbeat), starting after the page's
      Last-Event-ID (a stream sequence) or at the start. The server pushes and tracks the delivered sequence; nats-py
      recreates the consumer from the next expected sequence on a gap, so nothing is lost and the app stores nothing.
    """

    def __init__(self):
        self.nc = None
        self.js = None
        self.c = dict(xreads=0, msgs=0, max_batch=0)
        self.live = 0

    async def start(self):
        import nats
        self.nc = await nats.connect(NATS_URL, max_reconnect_attempts=-1)
        self.js = self.nc.jetstream()

    def assign(self, key: bytes, c: Conn):
        sid = key[len(KEY_PREFIX):].decode()
        self.live += 1
        asyncio.get_running_loop().create_task(self._subscribe(sid, c))

    async def _subscribe(self, sid: str, c: Conn):
        def on_item(item):
            if c.q is not None and item[2] > (c.cur or 0):
                c.cur = item[2]
                c.q.put_nowait(item)
                self.c["msgs"] += 1

        try:
            stream = "TOK" if NATS_STREAM == "single" else f"TOK_{sid}"
            c.sub = await nats_conn_sub(self.js, stream, f"tok.{sid}", c, on_item)
            self.c["xreads"] += 1  # consumer creations
            if c.q is None:  # connection closed while we were subscribing
                await c.sub.unsubscribe()
        except Exception as e:
            print(f"[nats] subscribe error {sid}: {e!r}", flush=True)

    def remove(self, key: bytes, c: Conn):
        self.live -= 1
        c.q = None
        if c.sub is not None:
            asyncio.get_running_loop().create_task(c.sub.unsubscribe())

    def stats(self) -> dict:
        out = dict(self.c, timeouts=0, wakeups=0, overflow=0, streams_per_worker_max=self.live)
        for k in self.c:
            self.c[k] = 0
        return out


class NatsGroupHub:
    """Design C, NATS_STREAM=grouped: stream TOK_G<g> captures tok.<g*100> ... tok.<g*100+99>. ONE ordered consumer
    per group (created with the group's first connection, deliver ALL) feeds every connection that was there before
    the group delivered anything, routed by subject. A connection that arrives later (a late joiner, a reload with
    Last-Event-ID) would have missed its session's earlier messages, so it gets its own ordered consumer filtered to
    tok.<sid>, starting after its position. Positions are JetStream stream sequences; the app stores no tokens."""

    def __init__(self):
        self.nc = None
        self.js = None
        self.groups: dict[int, dict] = {}
        self.c = dict(xreads=0, msgs=0, max_batch=0)
        self.own = 0  # connections with their own consumer

    async def start(self):
        import nats
        self.nc = await nats.connect(NATS_URL, max_reconnect_attempts=-1)
        self.js = self.nc.jetstream()

    def assign(self, key: bytes, c: Conn):
        sid = key[len(KEY_PREFIX):].decode()
        g = int(sid) // NATS_GROUP
        grp = self.groups.get(g)
        if grp is None:
            grp = self.groups[g] = {"conns": {}, "sub": None, "delivered": 0}
            asyncio.get_running_loop().create_task(self._subscribe(g, grp))
        if grp["delivered"] or c.cur:  # the group consumer is past the start: catch up on its own consumer
            self.own += 1
            c.own = True
            asyncio.get_running_loop().create_task(self._own(g, sid, c))
        else:
            grp["conns"].setdefault(sid, []).append(c)

    @staticmethod
    def _push(c: Conn, item):
        if c.q is not None and item[2] > (c.cur or 0):
            c.cur = item[2]
            c.q.put_nowait(item)

    async def _own(self, g: int, sid: str, c: Conn):
        try:
            c.sub = await nats_conn_sub(self.js, f"TOK_G{g}", f"tok.{sid}", c, lambda item: self._push(c, item))
            self.c["xreads"] += 1
            if c.q is None:
                await c.sub.unsubscribe()
        except Exception as e:
            print(f"[nats] subscribe error {sid}: {e!r}", flush=True)

    async def _subscribe(self, g: int, grp: dict):
        from nats.js.api import DeliverPolicy

        async def on_msg(msg):
            item = nats_item(msg)
            grp["delivered"] = item[2]
            for c in grp["conns"].get(msg.subject[4:], ()):  # "tok.<sid>"
                self._push(c, item)
            self.c["msgs"] += 1

        try:
            grp["sub"] = await self.js.subscribe("tok.>", stream=f"TOK_G{g}", ordered_consumer=True,
                                                 deliver_policy=DeliverPolicy.ALL, cb=on_msg)
            self.c["xreads"] += 1
            if self.groups.get(g) is not grp:  # its last connection left while we were subscribing
                await grp["sub"].unsubscribe()
        except Exception as e:
            print(f"[nats] subscribe error group {g}: {e!r}", flush=True)

    def remove(self, key: bytes, c: Conn):
        sid = key[len(KEY_PREFIX):].decode()
        g = int(sid) // NATS_GROUP
        c.q = None
        if c.own:  # its own consumer (still subscribing: _own unsubscribes once it resolves)
            self.own -= 1
            if c.sub is not None:
                asyncio.get_running_loop().create_task(c.sub.unsubscribe())
            return
        grp = self.groups.get(g)
        cs = grp and grp["conns"].get(sid)
        if not cs or c not in cs:
            return
        cs.remove(c)
        if not cs:
            del grp["conns"][sid]
        if not grp["conns"]:  # last shared connection of the group: drop the consumer; the next one starts over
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


def resume_from(request: Request):
    """The page's position in the broker: the SSE id of the last token it shows. EventSource sends it as Last-Event-ID
    on its own reconnects; a reloaded page passes it as ?last_id=. A page without one (a late joiner) starts at the
    beginning. Valkey designs: an entry id b"<ms>-<seq>" (start b"0-0"); JetStream: a stream sequence (start 0)."""
    v = request.headers.get("last-event-id") or request.query_params.get("last_id") or ""
    if DESIGN == "nats":
        return int(v) if v.isdigit() else 0
    ms, dash, sq = v.partition("-")
    return v.encode() if ms.isdigit() and dash and sq.isdigit() else b"0-0"


@app.get("/stream/{sid}")
async def stream(sid: str, request: Request):
    key = f"{KEY_PREFIX}{sid}".encode()
    q: asyncio.Queue = asyncio.Queue()
    conn = Conn(q, resume_from(request))
    pool.assign(key, conn)
    sessions["active"] += 1
    sessions["opened"] += 1

    def fmt(fields, srv_ns, eid) -> bytes:
        if fields[b"t"] == DONE:
            return b"event: done\ndata: " + fields[b"s"] + b"\n\n"
        eid = eid if isinstance(eid, bytes) else str(eid).encode()  # the broker position is the SSE id
        return (b"id: " + eid + b"\ndata: " + fields[b"s"] + b"|" + fields[b"p"] + b"|" + str(srv_ns).encode()
                + b"|" + fields[b"t"] + b"\n\n")

    async def gen():
        try:
            yield b": connected\n\n"
            while True:
                item = await q.get()
                if COALESCE and not q.empty():
                    sessions["max_qdepth"] = max(sessions["max_qdepth"], q.qsize() + 1)
                    items = [item]
                    while not q.empty():
                        items.append(q.get_nowait())
                    yield b"".join(fmt(*x) for x in items)
                    if any(x[0][b"t"] == DONE for x in items):
                        return
                    continue
                qs = q.qsize()
                if qs > sessions["max_qdepth"]:
                    sessions["max_qdepth"] = qs
                yield fmt(*item)
                if item[0][b"t"] == DONE:
                    return
        finally:
            pool.remove(key, conn)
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
        "streams_per_worker_max": max(len(w.conns) for w in ws),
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
