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
import re
from secrets import token_hex
from collections import OrderedDict, deque
from hmac import compare_digest

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6391")
VALKEY_CLUSTER = os.getenv("VALKEY_CLUSTER", "0") == "1"
PRODUCTION = os.getenv("SSE_PRODUCTION", "0") == "1"
INTERNAL_KEY = os.getenv("SSE_INTERNAL_KEY", "").encode()
if PRODUCTION and len(INTERNAL_KEY) < 32:
    raise ValueError("SSE_PRODUCTION requires SSE_INTERNAL_KEY with at least 32 UTF-8 bytes")
NUM_WORKERS = int(os.getenv("NUM_WORKERS", "50"))
STREAMS_PER_WORKER = int(os.getenv("STREAMS_PER_WORKER", "100"))
BLOCK_MS = int(os.getenv("BLOCK_MS", "5000"))
WAKEUP = os.getenv("WAKEUP", "0") == "1"
COALESCE = os.getenv("COALESCE", "0") == "1"
KEY_PREFIX = os.getenv("KEY_PREFIX", "tok:")
DESIGN = os.getenv("DESIGN", "pool")  # pool = consumer pool | pubsub = notify + single-key XREAD | nats = JetStream
NATS_URL = os.getenv("NATS_URL", "nats://127.0.0.1:4224")
NATS_SERVERS = [url.strip() for url in (os.getenv("NATS_SERVERS") or NATS_URL).split(",") if url.strip()]
NATS_STREAM = os.getenv("NATS_STREAM", "grouped")  # grouped (default) = TOK_G<g> per 100 | per_key = TOK_<sid> | single = TOK
NATS_GROUP = 100  # grouped: sessions per stream TOK_G<g> and per consumer, like design A's 100 keys per worker
NOTIFY_PREFIX = os.getenv("NOTIFY_PREFIX", "n:")
READ_CONNS = int(os.getenv("READ_CONNS", "49"))  # pubsub design: read pool size (+1 subscriber = 50)
NOTIFY_BATCH = os.getenv("NOTIFY_BATCH", "1") == "1"  # pubsub design: group-commit pipelined reads
BATCH_MAX = int(os.getenv("BATCH_MAX", "300"))        # sessions per pipeline
MAX_INFLIGHT = int(os.getenv("MAX_INFLIGHT", "4"))    # pipelines in flight at once
DONE = b"__done__"
QUEUE_MAX = int(os.getenv("SSE_QUEUE_MAX", "512"))
ACTIVE_MAX = int(os.getenv("SSE_ACTIVE_MAX", "10000"))
HEARTBEAT_S = float(os.getenv("SSE_HEARTBEAT_S", "15"))
WRITE_TIMEOUT_S = float(os.getenv("SSE_WRITE_TIMEOUT_S", "10"))
COALESCE_MAX = int(os.getenv("SSE_COALESCE_MAX", "32"))
RECONCILE_S = float(os.getenv("NOTIFY_RECONCILE_S", "5"))
RECONCILE_SLOTS = 10
NOTIFY_DIAGNOSTICS = os.getenv("NOTIFY_DIAGNOSTICS", "0") == "1"
READ_COUNT = int(os.getenv("BROKER_READ_COUNT", "128"))
INSTANCE = token_hex(8)
NATS_OWN_MAX = int(os.getenv("NATS_OWN_MAX", "1024"))
if (min(QUEUE_MAX, ACTIVE_MAX, COALESCE_MAX, READ_COUNT, NATS_OWN_MAX, NUM_WORKERS, STREAMS_PER_WORKER,
        BLOCK_MS, READ_CONNS, BATCH_MAX, MAX_INFLIGHT) <= 0 or not 0 < HEARTBEAT_S <= 120
        or not 0 < RECONCILE_S <= 300 or not 0 < WRITE_TIMEOUT_S <= 120):
    raise ValueError("invalid broker or SSE limits")
if DESIGN not in {"pool", "pubsub", "nats"} or NATS_STREAM not in {"grouped", "per_key", "single"}:
    raise ValueError("unknown design or JetStream layout")
if DESIGN == "nats" and not NATS_SERVERS:
    raise ValueError("at least one NATS seed required")
if VALKEY_CLUSTER and DESIGN != "pubsub":
    raise ValueError("VALKEY_CLUSTER is supported for Design B only; A requires same-slot XREAD ownership")


def cluster_client(connection_limit: int):
    from redis.asyncio.cluster import RedisCluster

    return RedisCluster.from_url(
        REDIS_URL, max_connections=connection_limit, socket_timeout=2, socket_connect_timeout=2,
    )


def require_ingress(request: Request):
    if INTERNAL_KEY and not compare_digest(
        request.headers.get("x-sse-internal-key", "").encode(), INTERNAL_KEY
    ):
        raise HTTPException(401, "trusted ingress required")


class CapacityError(Exception):
    pass


def spawn(coro):
    task = asyncio.create_task(coro)
    def finished(t):
        if not t.cancelled() and t.exception() is not None:
            print(f"[background] {t.exception()!r}", flush=True)
    task.add_done_callback(finished)
    return task


def vid(eid: bytes) -> tuple[int, int]:
    """Valkey stream entry id b"<ms>-<seq>" -> comparable tuple."""
    ms, _, sq = eid.partition(b"-")
    return int(ms), int(sq or 0)


class Conn:
    """One SSE connection. `cur` is its position in the broker: the last entry id (Valkey, b"<ms>-<seq>") or stream
    sequence (JetStream, int) it has been given. It starts at the page's Last-Event-ID, or at the start of the stream
    when the page has none. The app keeps no tokens: a connection behind the others is caught up from the broker."""
    __slots__ = ("q", "cur", "cur_order", "sub", "own", "failed", "expected")

    def __init__(self, q: asyncio.Queue, cur, expected):
        self.q, self.cur, self.sub, self.own = q, cur, None, False  # own: design C grouped, its own consumer
        self.cur_order = vid(cur) if isinstance(cur, bytes) else None
        self.failed = None
        self.expected = expected

    def fail(self, reason):
        if self.failed or self.q is None:
            return
        self.failed = reason
        sessions[reason] += 1
        while not self.q.empty():
            self.q.get_nowait()
        self.q.put_nowait(None)

    def push(self, item, redis_order=None):
        if self.failed or self.q is None:
            return False
        if item[0].get(b"s") != str(self.expected).encode():
            self.fail("history_gaps")
            return False
        try:
            self.q.put_nowait(item)
        except asyncio.QueueFull:
            self.fail("slow_disconnects")
            return False
        self.cur = item[2]
        self.cur_order = redis_order
        self.expected += 1
        return True


def valkey_start(conns):
    return min(conns, key=lambda c: c.cur_order).cur


def deliver_valkey(conns, start, entries, now_ns):
    """Parse the broker cursor once per entry, independently of the number of open SSE tabs."""
    if not conns:
        return
    start_order = vid(start)
    if len(conns) == 1:
        c = conns[0]
        if c.failed or c.cur_order < start_order:
            return
        for eid, fields in entries:
            order = vid(eid)
            if order > c.cur_order and not c.push((fields, now_ns, eid), order):
                break
        return
    eligible = [c for c in conns if not c.failed and c.cur_order >= start_order]
    for eid, fields in entries:
        order = vid(eid)
        item = (fields, now_ns, eid)
        for c in eligible:
            if not c.failed and order > c.cur_order:
                c.push(item, order)


class Worker:
    def __init__(self, idx: int, ctl_redis):
        self.idx = idx
        # redis-py 8 defaults socket_timeout=5s == BLOCK 5000 -> spurious TimeoutError + reconnect.
        # The socket timeout must exceed the BLOCK timeout.
        self.redis = aioredis.Redis.from_url(REDIS_URL, single_connection_client=True,
                                             socket_timeout=BLOCK_MS / 1000 + 5)
        self.ctl_redis = ctl_redis
        self.ctl_key = f"ctl:{INSTANCE}:{idx}".encode()
        self.control_task = None
        self.wake_generation = 0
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
            self.wake_generation += 1
            if self.control_task is None or self.control_task.done():
                self.control_task = spawn(self._signal(key))

    async def _signal(self, key):
        while True:
            generation = self.wake_generation
            async with self.ctl_redis.pipeline(transaction=False) as pipe:
                pipe.xadd(self.ctl_key, {b"k": key}, maxlen=100, approximate=True)
                pipe.expire(self.ctl_key, 300)
                await pipe.execute()
            if self.wake_generation == generation:
                return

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
            streams = {k: valkey_start(cs) for k, cs in self.conns.items()}
            if WAKEUP:
                streams[self.ctl_key] = self.ctl_cursor
            try:
                resp = await self.redis.xread(streams, block=BLOCK_MS, count=READ_COUNT)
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
                deliver_valkey(self.conns.get(key), streams[key], entries, now_ns)
                batch += len(entries)
            self.msgs += batch
            self.max_batch = max(self.max_batch, batch)


class Pool:
    def __init__(self):
        self.ctl_redis = aioredis.Redis(connection_pool=aioredis.BlockingConnectionPool.from_url(
            REDIS_URL, max_connections=min(NUM_WORKERS, 8), timeout=2, socket_timeout=2,
            socket_connect_timeout=2)) if WAKEUP else None
        self.workers = [Worker(i, self.ctl_redis) for i in range(NUM_WORKERS)]
        self.tasks: list[asyncio.Task] = []
        self.overflow = 0
        self.owner: dict[bytes, Worker] = {}

    async def start(self):
        async with asyncio.timeout(5):
            await asyncio.gather(*(w.redis.ping() for w in self.workers))
            if self.ctl_redis:
                await self.ctl_redis.ping()
        self.tasks = [spawn(w.run()) for w in self.workers]

    def assign(self, key: bytes, c: Conn):
        w = self.owner.get(key)
        if w is None:
            w = min(self.workers, key=lambda w: len(w.conns))
            if len(w.conns) >= STREAMS_PER_WORKER:
                self.overflow += 1
                raise CapacityError("pool session capacity reached")
            self.owner[key] = w
        w.add(key, c)

    def remove(self, key: bytes, c: Conn):
        w = self.owner.get(key)
        if w:
            w.remove(key, c)
            if key not in w.conns:
                self.owner.pop(key, None)

    async def close(self):
        tasks = self.tasks + [w.control_task for w in self.workers if w.control_task]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(w.redis.aclose() for w in self.workers))
        if self.ctl_redis:
            await self.ctl_redis.aclose(close_connection_pool=True)


class Session:
    __slots__ = ("key", "channel", "conns", "fetching", "dirty", "ready", "slot", "pending_ns")

    def __init__(self, key: bytes, channel: bytes, slot: int):
        self.key, self.channel = key, channel
        self.conns: list[Conn] = []  # each with its own position; >1 for a reload not yet noticed, a second tab
        self.fetching = False   # single-flight: at most one XREAD in flight per session
        self.dirty = False      # a notification arrived while a read was in flight -> read again
        self.ready = False      # SUBSCRIBE confirmed by Valkey
        self.slot, self.pending_ns = slot, 0

    def start(self) -> bytes:
        return valkey_start(self.conns) if self.conns else b"0-0"

    def deliver(self, start: bytes, entries, now_ns: int):
        """Entries read after `start`: each connection at or after `start` takes the ones after its own position.
        A connection behind `start` (joined during the read) is caught up by the next read, which starts from it."""
        deliver_valkey(self.conns, start, entries, now_ns)

    def behind(self, start: bytes) -> bool:
        start_order = vid(start)
        return any(c.cur_order < start_order for c in self.conns if not c.failed)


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
        self.reader = cluster_client(READ_CONNS) if VALKEY_CLUSTER else aioredis.Redis(
            connection_pool=aioredis.BlockingConnectionPool.from_url(
                REDIS_URL, max_connections=READ_CONNS, timeout=2, socket_timeout=2, socket_connect_timeout=2,
            ),
        )
        self.sub_client = self.reader if VALKEY_CLUSTER else aioredis.Redis.from_url(REDIS_URL)
        self.ps = self.sub_client.pubsub()
        self.registry: dict[bytes, Session] = {}       # stream key -> session
        self.by_channel: dict[bytes, Session] = {}     # channel -> session
        self.pending: OrderedDict[bytes, Session] = OrderedDict()  # batched mode: nudged, not yet read (insertion-ordered)
        self.wake = asyncio.Event()
        self.slots = asyncio.Semaphore(MAX_INFLIGHT)
        self.tasks = set()
        self.reconcile_buckets = [set() for _ in range(RECONCILE_SLOTS)]
        self.pending_wait_ms = deque(maxlen=2048)
        self.batch_rtt_ms = deque(maxlen=2048)
        self.c = dict(xreads=0, msgs=0, notifies=0, coalesced=0, max_batch=0, batches=0,
                      reconciliations=0, broker_errors=0)

    def _spawn(self, coro):
        task = spawn(coro)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def close(self):
        tasks = tuple(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.ps.aclose()
        if self.sub_client is not self.reader:
            await self.sub_client.aclose()
            await self.reader.aclose(close_connection_pool=True)
        else:
            await self.reader.aclose()

    async def start(self):
        async with asyncio.timeout(5):
            await self.reader.ping()
            await self.ps.subscribe("hub:init")  # listen() needs at least one subscription
        self._spawn(self._listen())
        self._spawn(self._reconcile())
        if NOTIFY_BATCH:
            self._spawn(self._flusher())

    async def _reconcile(self):
        # Notifications are only hints. A committed append may never have a matching notification.
        slot = 0
        while True:
            await asyncio.sleep(RECONCILE_S / RECONCILE_SLOTS)
            self.c["reconciliations"] += 1
            for s in self.reconcile_buckets[slot]:
                self._kick(s)
            slot = (slot + 1) % RECONCILE_SLOTS

    def assign(self, key: bytes, c: Conn):
        s = self.registry.get(key)
        if s is None:
            ch = NOTIFY_PREFIX.encode() + key[len(KEY_PREFIX):]
            s = Session(key, ch, int(key[len(KEY_PREFIX):]) % RECONCILE_SLOTS)
            self.reconcile_buckets[s.slot].add(s)
            self.registry[key] = s
            self.by_channel[ch] = s
            self._spawn(self.ps.subscribe(ch))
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
            self.reconcile_buckets[s.slot].discard(s)
            self._spawn(self.ps.unsubscribe(s.channel))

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
                self.c["broker_errors"] += 1
                print(f"[hub] listen error: {e!r}", flush=True)
                await asyncio.sleep(0.5)
                # Reassert current subscriptions after a failed read. The periodic read also covers ack loss.
                channels = tuple(self.by_channel)
                for i in range(0, len(channels), BATCH_MAX):
                    group = [ch for ch in channels[i:i + BATCH_MAX] if ch in self.by_channel]
                    if group:
                        try:
                            await self.ps.subscribe(*group)
                        except Exception:
                            break

    def _kick(self, s: Session):
        if self.registry.get(s.key) is not s:
            return
        if s.fetching:
            s.dirty = True
            self.c["coalesced"] += 1
            return
        if NOTIFY_BATCH:
            if s.key in self.pending:
                self.c["coalesced"] += 1
            else:
                self.pending[s.key] = s
                if NOTIFY_DIAGNOSTICS:
                    s.pending_ns = time.perf_counter_ns()
            self.wake.set()
            return
        s.fetching = True
        self._spawn(self._fetch(s))

    # ---- batched mode -------------------------------------------------------------------------
    async def _flusher(self):
        while True:
            await self.wake.wait()
            self.wake.clear()
            await asyncio.sleep(0)  # let the listener finish draining already-buffered notifications
            while self.pending:
                await self.slots.acquire()
                batch = []
                while self.pending and len(batch) < BATCH_MAX:
                    _, s = self.pending.popitem(last=False)
                    if NOTIFY_DIAGNOSTICS and s.pending_ns:
                        self.pending_wait_ms.append((time.perf_counter_ns() - s.pending_ns) / 1e6)
                        s.pending_ns = 0
                    s.fetching = True
                    s.dirty = False
                    batch.append(s)
                if not batch:
                    self.slots.release()
                    break  # everything pending is in flight; a finishing batch will wake us
                self._spawn(self._run_batch(batch))

    async def _run_batch(self, batch: list[Session]):
        try:
            starts = [s.start() for s in batch]
            pipe = self.reader.pipeline(transaction=False)
            for s, st in zip(batch, starts):
                pipe.xread({s.key: st}, count=READ_COUNT)
            t = time.perf_counter_ns() if NOTIFY_DIAGNOSTICS else 0
            results = await pipe.execute()
            if t:
                self.batch_rtt_ms.append((time.perf_counter_ns() - t) / 1e6)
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
                if n >= READ_COUNT or s.behind(st):
                    s.dirty = True  # more behind COUNT, or a connection joined behind this read
        except Exception as e:
            self.c["broker_errors"] += 1
            print(f"[hub] batch error: {e!r}", flush=True)
            await asyncio.sleep(0.25)
            for s in batch:  # retry them in a later batch
                s.dirty = True
        finally:
            for s in batch:
                s.fetching = False
                if s.dirty:
                    self._kick(s)
            self.slots.release()
            if self.pending:
                self.wake.set()

    # ---- unbatched mode -----------------------------------------------------------------------
    async def _fetch(self, s: Session):
        try:
            while self.registry.get(s.key) is s:
                s.dirty = False
                st = s.start()
                resp = await self.reader.xread({s.key: st}, count=READ_COUNT)
                self.c["xreads"] += 1
                now_ns = time.time_ns()
                n = 0
                for _k, entries in resp or []:
                    s.deliver(st, entries, now_ns)
                    n += len(entries)
                self.c["msgs"] += n
                self.c["max_batch"] = max(self.c["max_batch"], n)
                if not s.dirty and n < READ_COUNT and not s.behind(st):
                    return
        except Exception as e:
            self.c["broker_errors"] += 1
            print(f"[hub] xread error {s.key!r}: {e!r}", flush=True)
        finally:
            s.fetching = False

    def stats(self) -> dict:
        out = dict(self.c, timeouts=0, wakeups=0, overflow=0, streams_per_worker_max=len(self.registry),
                   pending_keys=len(self.pending))
        if NOTIFY_DIAGNOSTICS:
            for k, samples in (("pending_wait_p99_ms", self.pending_wait_ms), ("batch_rtt_p99_ms", self.batch_rtt_ms)):
                ordered = sorted(samples)
                out[k] = ordered[int(len(ordered) * 0.99)] if ordered else None
                samples.clear()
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
        self.nc = await nats.connect(NATS_SERVERS, max_reconnect_attempts=-1)
        self.js = self.nc.jetstream()

    async def close(self):
        if self.nc:
            await self.nc.close()

    def assign(self, key: bytes, c: Conn):
        sid = key[len(KEY_PREFIX):].decode()
        self.live += 1
        spawn(self._subscribe(sid, c))

    async def _subscribe(self, sid: str, c: Conn):
        def on_item(item):
            if item[2] > (c.cur or 0) and c.push(item):
                self.c["msgs"] += 1

        try:
            stream = "TOK" if NATS_STREAM == "single" else f"TOK_{sid}"
            c.sub = await nats_conn_sub(self.js, stream, f"tok.{sid}", c, on_item)
            self.c["xreads"] += 1  # consumer creations
            if c.q is None:  # connection closed while we were subscribing
                await c.sub.unsubscribe()
        except Exception as e:
            print(f"[nats] subscribe error {sid}: {e!r}", flush=True)
            c.fail("broker_disconnects")

    def remove(self, key: bytes, c: Conn):
        self.live -= 1
        c.q = None
        if c.sub is not None:
            spawn(c.sub.unsubscribe())

    def stats(self) -> dict:
        out = dict(self.c, timeouts=0, wakeups=0, overflow=0, streams_per_worker_max=self.live)
        for k in self.c:
            self.c[k] = 0
        return out


class NatsGroupHub:
    """Design C, NATS_STREAM=grouped: stream TOK_G<g> captures tok.<g*100> ... tok.<g*100+99>. ONE ordered consumer
    per group (created with the group's first connection, deliver ALL) feeds every connection that was there before
    the group passes their subject cursor, routed by subject. A lagging connection gets a temporary ordered
    consumer filtered to tok.<sid> and rejoins shared delivery once caught up. The app stores no tokens."""

    def __init__(self):
        self.nc = None
        self.js = None
        self.groups: dict[int, dict] = {}
        self.c = dict(xreads=0, msgs=0, max_batch=0)
        self.own = 0  # connections with their own consumer

    async def start(self):
        import nats
        self.nc = await nats.connect(NATS_SERVERS, max_reconnect_attempts=-1)
        self.js = self.nc.jetstream()

    async def close(self):
        if self.nc:
            await self.nc.close()

    def assign(self, key: bytes, c: Conn):
        sid = key[len(KEY_PREFIX):].decode()
        g = int(sid) // NATS_GROUP
        grp = self.groups.get(g)
        if grp is None:
            grp = self.groups[g] = {"conns": {}, "sub": None, "last_by_sid": {}}
            spawn(self._subscribe(g, grp))
        # ALL replays the retained stream. The group is safe if it has not passed this connection's
        # cursor on *this subject*. Activity on a different subject need not create a consumer.
        if grp["last_by_sid"].get(sid, 0) > c.cur:
            if self.own >= NATS_OWN_MAX:
                raise CapacityError("JetStream replay capacity reached")
            self.own += 1
            c.own = True
            spawn(self._own(g, sid, grp, c))
        else:
            grp["conns"].setdefault(sid, []).append(c)

    @staticmethod
    def _push(c: Conn, item):
        if item[2] > (c.cur or 0):
            c.push(item)

    async def _own(self, g: int, sid: str, grp: dict, c: Conn):
        def on_item(item):
            if not c.own or c.q is None or c.failed:
                return
            self._push(c, item)
            # Both consumers are ordered. If replay has covered the group's delivered prefix
            # for this subject, future group deliveries cannot skip any unseen sequence.
            if (not c.failed and self.groups.get(g) is grp
                    and c.cur >= grp["last_by_sid"].get(sid, 0)):
                grp["conns"].setdefault(sid, []).append(c)
                c.own = False
                self.own -= 1
                if c.sub is not None:
                    sub, c.sub = c.sub, None
                    spawn(sub.unsubscribe())

        try:
            sub = await nats_conn_sub(self.js, f"TOK_G{g}", f"tok.{sid}", c, on_item)
            self.c["xreads"] += 1
            if c.q is None or not c.own:
                await sub.unsubscribe()
            else:
                c.sub = sub
        except Exception as e:
            print(f"[nats] subscribe error {sid}: {e!r}", flush=True)
            if c.own:
                c.fail("broker_disconnects")

    async def _subscribe(self, g: int, grp: dict):
        from nats.js.api import DeliverPolicy

        async def on_msg(msg):
            item = nats_item(msg)
            sid = msg.subject[4:]  # "tok.<sid>"
            grp["last_by_sid"][sid] = max(item[2], grp["last_by_sid"].get(sid, 0))
            for c in grp["conns"].get(sid, ()):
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
            if self.groups.get(g) is grp:
                self.groups.pop(g)
            for cs in grp["conns"].values():
                for c in cs:
                    c.fail("broker_disconnects")

    def remove(self, key: bytes, c: Conn):
        sid = key[len(KEY_PREFIX):].decode()
        g = int(sid) // NATS_GROUP
        c.q = None
        if c.own:  # its own consumer (still subscribing: _own unsubscribes once it resolves)
            self.own -= 1
            if c.sub is not None:
                spawn(c.sub.unsubscribe())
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
                spawn(grp["sub"].unsubscribe())

    def stats(self) -> dict:
        out = dict(self.c, timeouts=0, wakeups=0, overflow=0, streams_per_worker_max=NATS_GROUP,
                   nats_shared=len(self.groups), nats_replay=self.own)
        for k in self.c:
            self.c[k] = 0
        return out


pool: "Pool | NotifyHub | NatsHub | NatsGroupHub | None" = None
loop_lag = {"max_ms": 0.0, "samples": deque(maxlen=6000)}
sessions = {"active": 0, "opened": 0, "closed": 0, "max_qdepth": 0,
            "slow_disconnects": 0, "broker_disconnects": 0, "rejected": 0, "write_timeouts": 0, "history_gaps": 0}
DEMO_KEY = os.getenv("SSE_DEMO_KEY") if not (PRODUCTION or INTERNAL_KEY) else None
DEMO_SID = os.getenv("SSE_DEMO_SID")
browser_demo = {"active": 0, "opened": 0}
lag_task = None
cursor_redis = None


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
if not INTERNAL_KEY:
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"])


@app.get("/healthz")
async def health():
    return {"ok": True}


_profiler = None


@app.on_event("shutdown")
async def _shutdown():
    if lag_task:
        lag_task.cancel()
        await asyncio.gather(lag_task, return_exceptions=True)
    if pool:
        await pool.close()
    if cursor_redis:
        await cursor_redis.aclose()
    if _profiler:
        _profiler.disable()
        _profiler.dump_stats(os.environ["PROFILE_OUT"])


@app.on_event("startup")
async def _startup():
    global _profiler, lag_task
    if os.getenv("PROFILE_OUT"):  # opt-in: cProfile the whole server run, dumped on shutdown
        import cProfile
        _profiler = cProfile.Profile()
        _profiler.enable()
    global pool, cursor_redis
    if DESIGN != "nats":
        # Valkey cursor checks must not share a connection with a blocking XREAD.
        cursor_redis = cluster_client(8) if VALKEY_CLUSTER else aioredis.Redis.from_url(
            REDIS_URL, max_connections=8, socket_timeout=2, socket_connect_timeout=2,
        )
    if DESIGN == "pubsub":
        pool = NotifyHub()
        await pool.start()
    elif DESIGN == "nats":
        pool = NatsGroupHub() if NATS_STREAM == "grouped" else NatsHub()
        await pool.start()
    else:
        pool = Pool()
        await pool.start()
    lag_task = spawn(lag_monitor())


def resume_from(request: Request):
    """The page's position in the broker: the SSE id of the last token it shows. EventSource sends it as Last-Event-ID
    on its own reconnects; a reloaded page passes it as ?last_id=. A page without one (a late joiner) starts at the
    beginning. Valkey designs: an entry id b"<ms>-<seq>" (start b"0-0"); JetStream: a stream sequence (start 0)."""
    v = request.headers.get("last-event-id") or request.query_params.get("last_id") or ""
    if not v:
        return 0 if DESIGN == "nats" else b"0-0"
    if DESIGN == "nats":
        if re.fullmatch(r"[0-9]{1,16}", v) and int(v) < 2**53 - 1:
            return int(v)
    elif re.fullmatch(r"[0-9]{1,20}-[0-9]{1,20}", v) and all(int(x) < 2**64 for x in v.split("-")):
        return "-".join(str(int(x)) for x in v.split("-")).encode()
    raise HTTPException(400, "invalid resume cursor")


async def expected_after(sid, key, cursor):
    if cursor in (0, b"0-0"):
        return 0
    try:
        if DESIGN == "nats":
            from nats.js.errors import NotFoundError
            name = {"single": "TOK", "grouped": f"TOK_G{int(sid) // NATS_GROUP}", "per_key": f"TOK_{sid}"}[NATS_STREAM]
            try:
                retained = await pool.js.get_msg(name, seq=cursor)
            except NotFoundError:
                retained = None
            prev = retained.data.split(b"|", 1)[0] if retained and retained.subject == f"tok.{sid}" else None
        else:
            entries = await cursor_redis.xrange(key, min=cursor, max=cursor, count=1)
            prev = entries[0][1].get(b"s") if entries else None
    except Exception as e:
        raise HTTPException(503, "resume check unavailable", headers={"Retry-After": "1"}) from e
    if not prev or not prev.isdigit() or len(prev) > 15:
        raise HTTPException(409, "resume cursor is not retained for this session")
    return int(prev) + 1


class BoundedStreamingResponse(StreamingResponse):
    def __init__(self, *args, on_close, **kwargs):
        super().__init__(*args, **kwargs)
        self.on_close = on_close

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            self.on_close()

    async def stream_response(self, send):
        async def bounded_send(message):
            try:
                async with asyncio.timeout(WRITE_TIMEOUT_S):
                    await send(message)
            except TimeoutError:
                sessions["write_timeouts"] += 1
                raise OSError("SSE write timed out") from None
        try:
            await super().stream_response(bounded_send)
        finally:
            await self.body_iterator.aclose()


@app.get("/stream/{sid}")
async def stream(sid: str, request: Request):
    require_ingress(request)
    if not re.fullmatch(r"(?:0|[1-9][0-9]{0,14})", sid):
        raise HTTPException(400, "invalid session id")
    demo = request.query_params.get("demo")
    if demo is not None:
        if not (DEMO_KEY and demo == DEMO_KEY and sid == DEMO_SID):
            raise HTTPException(404)
        if browser_demo["opened"]:
            raise HTTPException(409, "the browser demo slot is already used")
    if sessions["active"] >= ACTIVE_MAX:
        sessions["rejected"] += 1
        raise HTTPException(503, "SSE capacity reached", headers={"Retry-After": "1"})
    key = f"{KEY_PREFIX}{sid}".encode()
    cursor = resume_from(request)
    expected = await expected_after(sid, key, cursor)
    if demo is not None and browser_demo["opened"]:
        raise HTTPException(409, "the browser demo slot is already used")
    if sessions["active"] >= ACTIVE_MAX:
        sessions["rejected"] += 1
        raise HTTPException(503, "SSE capacity reached", headers={"Retry-After": "1"})
    q: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_MAX)
    conn = Conn(q, cursor, expected)
    try:
        pool.assign(key, conn)
    except CapacityError as e:
        sessions["rejected"] += 1
        raise HTTPException(503, str(e), headers={"Retry-After": "1"}) from e
    sessions["active"] += 1
    sessions["opened"] += 1
    if demo is not None:
        browser_demo["active"] = browser_demo["opened"] = 1

    def fmt(fields, srv_ns, eid) -> bytes:
        if fields[b"t"] == DONE:
            return b"event: done\ndata: " + fields[b"s"] + b"\n\n"
        eid = eid if isinstance(eid, bytes) else str(eid).encode()  # the broker position is the SSE id
        return (b"id: " + eid + b"\ndata: " + fields[b"s"] + b"|" + fields[b"p"] + b"|" + str(srv_ns).encode()
                + b"|" + fields[b"t"] + b"\n\n")

    closed = False

    def close():
        nonlocal closed
        if not closed:
            closed = True
            pool.remove(key, conn)
            conn.q = None
            sessions["active"] -= 1
            sessions["closed"] += 1
            if demo is not None:
                browser_demo["active"] = 0

    async def gen():
        try:
            yield b": connected\n\n"
            while True:
                try:
                    async with asyncio.timeout(HEARTBEAT_S):
                        item = await q.get()
                except TimeoutError:
                    yield b": heartbeat\n\n"
                    continue
                if item is None or conn.failed:
                    if conn.failed == "history_gaps":
                        yield b"event: reset\ndata: history_gap\n\n"
                    return  # browser reconnects from last event it actually received
                if COALESCE and not q.empty():
                    sessions["max_qdepth"] = max(sessions["max_qdepth"], q.qsize() + 1)
                    items = [item]
                    while len(items) < COALESCE_MAX and items[-1][0][b"t"] != DONE and not q.empty():
                        items.append(q.get_nowait())
                    yield b"".join(fmt(*x) for x in items)
                    if items[-1][0][b"t"] == DONE:
                        return
                    continue
                qs = q.qsize()
                if qs > sessions["max_qdepth"]:
                    sessions["max_qdepth"] = qs
                yield fmt(*item)
                if item[0][b"t"] == DONE:
                    return
        finally:
            close()

    return BoundedStreamingResponse(gen(), on_close=close, media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"})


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
async def stats(request: Request):
    require_ingress(request)
    s = sorted(loop_lag["samples"]) or [0.0]
    out = {
        "ts": time.time(),
        "design": DESIGN,
        "sessions": dict(sessions),
        "browser_demo": dict(browser_demo),
        **pool_stats(),
        "loop_lag_ms": {"p50": s[len(s) // 2], "p99": s[int(len(s) * 0.99)], "max": loop_lag["max_ms"]},
        "config": {"design": DESIGN, "workers": NUM_WORKERS, "per_worker": STREAMS_PER_WORKER,
                   "block_ms": BLOCK_MS, "wakeup": WAKEUP, "coalesce": COALESCE, "read_conns": READ_CONNS,
                   "notify_batch": NOTIFY_BATCH, "batch_max": BATCH_MAX, "max_inflight": MAX_INFLIGHT,
                   "queue_max": QUEUE_MAX, "active_max": ACTIVE_MAX, "heartbeat_s": HEARTBEAT_S,
                   "coalesce_max": COALESCE_MAX, "write_timeout_s": WRITE_TIMEOUT_S,
                   "reconcile_s": RECONCILE_S, "read_count": READ_COUNT, "notify_diagnostics": NOTIFY_DIAGNOSTICS,
                   "nats_layout": NATS_STREAM, "nats_own_max": NATS_OWN_MAX, "valkey_cluster": VALKEY_CLUSTER},
    }
    loop_lag["samples"].clear()
    loop_lag["max_ms"] = 0.0
    sessions["max_qdepth"] = 0
    return JSONResponse(out)
