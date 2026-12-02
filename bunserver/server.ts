/**
 * Bun port of server.py: the same three token-delivery designs behind the same HTTP contract,
 * so run.py, loadclient.py and publisher.py are unchanged. Only the app runtime differs.
 *
 *   GET /stream/:sid  SSE: "data: seq|pub_ns|srv_ns|word\n\n", last event "event: done\ndata: <n>\n\n"
 *   GET /stats        same JSON shape as server.py (counters reset on each poll)
 *
 * DESIGN=pool    A: NUM_WORKERS connections, each XREAD BLOCK over up to STREAMS_PER_WORKER keys
 * DESIGN=pubsub  B: one SUBSCRIBE connection (channel per session) + single-key XREAD from last id,
 *                   batched into pipelines (NOTIFY_BATCH=1) or one read per notification (0)
 * DESIGN=nats    C: one NATS connection; one JetStream ordered push consumer per 100 sessions (grouped) or per session
 *
 * Every design: a token's SSE id is its broker position (Valkey entry id, JetStream stream sequence). A reconnecting
 * page sends the last id it shows (Last-Event-ID or ?last_id=) and reads from the broker after it; without one it reads
 * from the start. Every connection keeps its own position and the app stores no tokens, so any instance can serve it.
 *
 * Env vars and defaults match server.py; PORT (default 8077) is the listen port.
 */
import Redis, { Cluster, type RedisOptions } from "ioredis";
import { timingSafeEqual } from "node:crypto";
import { connect, consumerOpts, type JetStreamSubscription, type JsMsg, type NatsConnection } from "nats";

const env = (k: string, d: string) => process.env[k] ?? d;
const REDIS_URL = env("REDIS_URL", "redis://127.0.0.1:6391");
const VALKEY_CLUSTER = env("VALKEY_CLUSTER", "0") === "1";
const PRODUCTION = env("SSE_PRODUCTION", "0") === "1";
const INTERNAL_KEY = Buffer.from(env("SSE_INTERNAL_KEY", ""));
if (PRODUCTION && INTERNAL_KEY.length < 32)
  throw new Error("SSE_PRODUCTION requires SSE_INTERNAL_KEY with at least 32 UTF-8 bytes");
function authorized(req: Request): boolean {
  if (!INTERNAL_KEY.length) return true;
  const supplied = Buffer.from(req.headers.get("x-sse-internal-key") ?? "");
  return supplied.length === INTERNAL_KEY.length && timingSafeEqual(INTERNAL_KEY, supplied);
}
const NUM_WORKERS = +env("NUM_WORKERS", "50");
const STREAMS_PER_WORKER = +env("STREAMS_PER_WORKER", "100");
const BLOCK_MS = +env("BLOCK_MS", "5000");
const WAKEUP = env("WAKEUP", "0") === "1";
const COALESCE = env("COALESCE", "0") === "1";
const KEY_PREFIX = env("KEY_PREFIX", "tok:");
const DESIGN = env("DESIGN", "pool");
if (VALKEY_CLUSTER && DESIGN !== "pubsub")
  throw new Error("VALKEY_CLUSTER is supported for Design B only; A requires same-slot XREAD ownership");
const NATS_URL = env("NATS_URL", "nats://127.0.0.1:4224");
const NATS_SERVERS = (process.env.NATS_SERVERS || NATS_URL).split(",").map((x) => x.trim()).filter(Boolean);
if (DESIGN === "nats" && !NATS_SERVERS.length) throw new Error("at least one NATS seed required");
const NATS_STREAM = env("NATS_STREAM", "grouped"); // grouped (default) = TOK_G<g> per 100 | per_key = TOK_<sid> | single = TOK for tok.>
const NATS_GROUP = 100; // grouped: sessions per stream (and per consumer), like design A's 100 keys per worker
const NOTIFY_PREFIX = env("NOTIFY_PREFIX", "n:");
const READ_CONNS = +env("READ_CONNS", "49");
const NOTIFY_BATCH = env("NOTIFY_BATCH", "1") === "1";
const BATCH_MAX = +env("BATCH_MAX", "300");
const MAX_INFLIGHT = +env("MAX_INFLIGHT", "4");
const PORT = +env("PORT", "8077");
const DONE = "__done__";
const QUEUE_MAX = +env("SSE_QUEUE_MAX", "512");
const ACTIVE_MAX = +env("SSE_ACTIVE_MAX", "10000");
const HEARTBEAT_S = +env("SSE_HEARTBEAT_S", "15");
const COALESCE_MAX = +env("SSE_COALESCE_MAX", "32");
const RECONCILE_S = +env("NOTIFY_RECONCILE_S", "5");
const RECONCILE_SLOTS = 10;
const NOTIFY_DIAGNOSTICS = env("NOTIFY_DIAGNOSTICS", "0") === "1";
const READ_COUNT = +env("BROKER_READ_COUNT", "128");
const INSTANCE = crypto.randomUUID();
const NATS_OWN_MAX = +env("NATS_OWN_MAX", "1024");
if (![QUEUE_MAX, ACTIVE_MAX, COALESCE_MAX, READ_COUNT, NATS_OWN_MAX, NUM_WORKERS, STREAMS_PER_WORKER,
      BLOCK_MS, READ_CONNS, BATCH_MAX, MAX_INFLIGHT].every((n) => Number.isSafeInteger(n) && n > 0)
    || !(HEARTBEAT_S > 0 && HEARTBEAT_S <= 120) || !(RECONCILE_S > 0 && RECONCILE_S <= 300))
  throw new Error("invalid broker or SSE limits");
if (!["pool", "pubsub", "nats"].includes(DESIGN) || !["grouped", "per_key", "single"].includes(NATS_STREAM))
  throw new Error("unknown design or JetStream layout");

class CapacityError extends Error {}

// wall-clock ns as a decimal string, same clock as Python's time.time_ns() (µs resolution)
const nowNs = () => String(BigInt(Math.round((performance.timeOrigin + performance.now()) * 1000)) * 1000n);

type Tok = { s: string; p: string; t: string; srv: string; id: string }; // id: broker position = SSE id

/** One bounded queue per connection. Closing discards queued data and wakes a waiting pull. */
const HEARTBEAT = Symbol("heartbeat");
type QueueItem = Tok | null | typeof HEARTBEAT;
class Queue {
  private items: Tok[] = [];
  private head = 0;
  private ended = false;
  private waiter: ((t: QueueItem) => void) | null = null;
  push(t: Tok): boolean {
    if (this.ended || this.size >= QUEUE_MAX) return false;
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w(t);
    } else this.items.push(t);
    return true;
  }
  get size() { return this.items.length - this.head; }
  shift(): Tok {
    const t = this.items[this.head++];
    if (this.head === this.items.length) {
      this.items = []; this.head = 0;
    } else if (this.head > 256 && this.head * 2 > this.items.length) {
      this.items = this.items.slice(this.head); this.head = 0;
    }
    return t;
  }
  get(): Promise<QueueItem> | QueueItem {
    if (this.ended) return null;
    if (this.size) return this.shift();
    return new Promise((resolve) => {
      const timer = setTimeout(() => { this.waiter = null; resolve(HEARTBEAT); }, HEARTBEAT_S * 1000);
      this.waiter = (t) => { clearTimeout(timer); resolve(t); };
    });
  }
  close() {
    this.ended = true;
    this.items = []; this.head = 0;
    this.waiter?.(null);
    this.waiter = null;
  }
}

const redisConn = (commandTimeout = 2000) => {
  const r = new Redis(REDIS_URL, { maxRetriesPerRequest: 1, connectTimeout: 2000, commandTimeout,
    enableOfflineQueue: false, lazyConnect: false, autoResendUnfulfilledCommands: false });
  r.on("error", () => {}); // operations report errors and retry from their own cursor
  return r;
};

type ReadRedis = Redis | Cluster;

function readRedis(): ReadRedis {
  if (!VALKEY_CLUSTER) return redisConn();
  const url = new URL(REDIS_URL);
  if (!["redis:", "rediss:"].includes(url.protocol) || !["", "/", "/0"].includes(url.pathname) || url.search || url.hash)
    throw new Error("cluster REDIS_URL must be a redis/rediss seed URL using database 0");
  const redisOptions: RedisOptions = {
    username: url.username ? decodeURIComponent(url.username) : undefined,
    password: url.password ? decodeURIComponent(url.password) : undefined,
    tls: url.protocol === "rediss:" ? {} : undefined,
    maxRetriesPerRequest: 1, connectTimeout: 2000, commandTimeout: 2000,
    enableOfflineQueue: false, autoResendUnfulfilledCommands: false,
  };
  const r = new Cluster([{ host: url.hostname.replace(/^\[|\]$/g, ""), port: +(url.port || "6379") }], {
    enableAutoPipelining: NOTIFY_BATCH,
    enableOfflineQueue: false,
    maxRedirections: 4,
    redisOptions,
  });
  r.on("error", () => {}); // commands report errors and catch up from their own cursors
  return r;
}

async function waitRedis(r: ReadRedis) {
  if (r.status !== "ready") await new Promise<void>((resolve, reject) => {
    const done = () => { clearTimeout(timer); r.off("ready", ready); r.off("end", end); };
    const ready = () => { done(); resolve(); };
    const end = () => { done(); reject(new Error("Valkey connection closed")); };
    const timer = setTimeout(() => { done(); reject(new Error("Valkey readiness timeout")); }, 5000);
    r.once("ready", ready);
    r.once("end", end);
  });
}

/** fields of an XREAD entry: [f1, v1, f2, v2, ...] -> Tok */
function entryTok(fields: string[], srv: string, id: string): Tok {
  const t: Tok = { s: "", p: "", t: "", srv, id };
  for (let i = 0; i < fields.length; i += 2) {
    const k = fields[i];
    if (k === "s") t.s = fields[i + 1];
    else if (k === "p") t.p = fields[i + 1];
    else if (k === "t") t.t = fields[i + 1];
  }
  return t;
}

// ---------------------------------------------------------------- positions: every connection has its own
/** Valkey entry id "<ms>-<seq>" compared numerically. */
function cmpId(a: string, b: string): number {
  const i = a.indexOf("-"), j = b.indexOf("-");
  // Redis stream IDs are uint64 pairs, not JavaScript safe integers.
  const cmp = (x: string, y: string) => {
    if (x.length <= 15 && y.length <= 15) return +x - +y;
    if (x[0] === "0") x = x.replace(/^0+(?=\d)/, "");
    if (y[0] === "0") y = y.replace(/^0+(?=\d)/, "");
    return x.length !== y.length ? x.length - y.length : x === y ? 0 : x < y ? -1 : 1;
  };
  return cmp(a.slice(0, i), b.slice(0, j)) || cmp(a.slice(i + 1), b.slice(j + 1));
}
const minId = (ids: string[]) => ids.reduce((m, x) => (cmpId(x, m) < 0 ? x : m));

/** One SSE connection. `cur` is its position in the broker: the last Valkey entry id or JetStream stream sequence it
 * has been given, starting at the page's Last-Event-ID or at the start of the stream. The app keeps no tokens: a
 * connection behind the others is caught up from the broker. */
class Conn {
  sub: JetStreamSubscription | null = null;
  own = false; // design C grouped: reads through its own consumer instead of the group's
  failed: "slow_disconnects" | "broker_disconnects" | "history_gaps" | null = null;
  constructor(public q: Queue | null, public cur: string | number, public expected: number) {}
  fail(reason: NonNullable<Conn["failed"]>) {
    if (!this.q || this.failed) return;
    this.failed = reason;
    sessions[reason]++;
    this.q.close();
  }
  push(t: Tok, cursor: string | number) {
    if (!this.q || this.failed) return false;
    if (t.s !== String(this.expected)) { this.fail("history_gaps"); return false; }
    if (!this.q.push(t)) { this.fail("slow_disconnects"); return false; }
    this.cur = cursor;
    this.expected++;
    return true;
  }
}

interface Hub {
  assign(key: string, c: Conn): void;
  remove(key: string, c: Conn): void;
  stats(): Record<string, number>;
  close(): void | Promise<void>;
}

/** Entries read for one key starting after `start`: each connection at or after `start` takes the ones after its own
 * position. One that joined during the read with an older position is caught up by the next read, which starts at it. */
function deliverEntries(conns: Conn[], start: string, entries: [string, string[]][], srv: string) {
  if (conns.length <= 1) {
    const c = conns[0];
    if (!c || cmpId(c.cur as string, start) < 0) return;
    for (const [eid, fields] of entries)
      if (cmpId(eid, c.cur as string) > 0 && !c.push(entryTok(fields, srv, eid), eid)) break;
    return;
  }
  // The same decoded token feeds each tab whose independent cursor accepts it.
  const eligible = conns.filter((c) => !c.failed && cmpId(c.cur as string, start) >= 0);
  for (const [eid, fields] of entries) {
    let tok: Tok | undefined;
    for (const c of eligible)
      if (!c.failed && cmpId(eid, c.cur as string) > 0) c.push(tok ??= entryTok(fields, srv, eid), eid);
  }
}

// ---------------------------------------------------------------- Design A: consumer pool
class Worker {
  redis = redisConn(BLOCK_MS + 2000);
  ctlKey: string;
  ctlCursor = "0-0";
  private wakeGeneration = 0;
  private signaling = false;
  // key -> connections reading it (>1: a reload not yet noticed, a second tab). Valkey takes each key once per XREAD,
  // so the key is read from its connections' oldest position and each connection takes what is new to it.
  conns = new Map<string, Conn[]>();
  private wakeIdle: (() => void) | null = null;
  xreads = 0; msgs = 0; timeouts = 0; maxBatch = 0; wakeups = 0;

  constructor(public idx: number, private ctl: Redis | null) {
    this.ctlKey = `ctl:${INSTANCE}:${idx}`;
  }

  add(key: string, c: Conn) {
    const cs = this.conns.get(key);
    cs ? cs.push(c) : this.conns.set(key, [c]);
    if (this.wakeIdle) { const w = this.wakeIdle; this.wakeIdle = null; w(); }
    if (WAKEUP && this.ctl) {
      this.wakeGeneration++;
      if (!this.signaling) void this.signal(key);
    }
  }

  private async signal(key: string) {
    this.signaling = true;
    try {
      while (true) {
        const generation = this.wakeGeneration;
        const results = await this.ctl!.pipeline()
          .xadd(this.ctlKey, "MAXLEN", "~", 100, "*", "k", key)
          .expire(this.ctlKey, 300).exec();
        if (!results || results.some(([err]) => err)) throw new Error("wake pipeline failed");
        if (generation === this.wakeGeneration) return;
      }
    } catch (err) {
      console.log(`[worker ${this.idx}] wake error: ${err}`);
      // BLOCK_MS bounds the delay if signalling is unavailable.
    } finally { this.signaling = false; }
  }

  remove(key: string, c: Conn) {
    const cs = this.conns.get(key) ?? [];
    const i = cs.indexOf(c);
    if (i >= 0) cs.splice(i, 1);
    if (!cs.length) this.conns.delete(key);
  }

  stopped = false;
  close() {
    this.stopped = true;
    this.redis.disconnect();
    this.wakeIdle?.();
  }

  async run() {
    while (!this.stopped) {
      if (!this.conns.size) { await new Promise<void>((r) => (this.wakeIdle = r)); continue; }
      const keys = [...this.conns.keys()];
      const starts = new Map(keys.map((k) => [k, minId(this.conns.get(k)!.map((c) => c.cur as string))]));
      const ids = keys.map((k) => starts.get(k)!);
      if (WAKEUP) { keys.push(this.ctlKey); ids.push(this.ctlCursor); }
      let resp: [string, [string, string[]][]][] | null;
      try {
        resp = (await this.redis.xread("COUNT", READ_COUNT, "BLOCK", BLOCK_MS, "STREAMS", ...keys, ...ids)) as any;
      } catch (e) {
        console.log(`[worker ${this.idx}] xread error: ${e}`);
        await Bun.sleep(500);
        continue;
      }
      this.xreads++;
      if (!resp) { this.timeouts++; continue; }
      const srv = nowNs();
      let batch = 0;
      for (const [key, entries] of resp) {
        if (key === this.ctlKey) { this.ctlCursor = entries[entries.length - 1][0]; this.wakeups++; continue; }
        const cs = this.conns.get(key);
        if (cs) deliverEntries(cs, starts.get(key)!, entries, srv);
        batch += entries.length;
      }
      this.msgs += batch;
      if (batch > this.maxBatch) this.maxBatch = batch;
    }
  }
}

class Pool implements Hub {
  ctl = WAKEUP ? redisConn() : null;
  workers = Array.from({ length: NUM_WORKERS }, (_, i) => new Worker(i, this.ctl));
  overflow = 0;
  owner = new Map<string, Worker>();

  async start() {
    await Promise.all(this.workers.map((w) => waitRedis(w.redis)).concat(this.ctl ? [waitRedis(this.ctl)] : []));
    for (const w of this.workers) void w.run();
  }

  close() {
    for (const w of this.workers) w.close();
    this.ctl?.disconnect();
  }

  assign(key: string, c: Conn) {
    let w = this.owner.get(key);
    if (!w) {
      w = this.workers[0];
      for (const x of this.workers) if (x.conns.size < w.conns.size) w = x;
      if (w.conns.size >= STREAMS_PER_WORKER) { this.overflow++; throw new CapacityError("pool session capacity reached"); }
      this.owner.set(key, w);
    }
    w.add(key, c);
  }

  remove(key: string, c: Conn) {
    const w = this.owner.get(key);
    w?.remove(key, c);
    if (!w?.conns.has(key)) this.owner.delete(key);
  }

  stats() {
    const ws = this.workers;
    const out = {
      overflow: this.overflow,
      streams_per_worker_max: Math.max(...ws.map((w) => w.conns.size)),
      xreads: ws.reduce((a, w) => a + w.xreads, 0),
      msgs: ws.reduce((a, w) => a + w.msgs, 0),
      timeouts: ws.reduce((a, w) => a + w.timeouts, 0),
      wakeups: ws.reduce((a, w) => a + w.wakeups, 0),
      max_batch: Math.max(...ws.map((w) => w.maxBatch)),
    };
    for (const w of ws) w.xreads = w.msgs = w.timeouts = w.maxBatch = w.wakeups = 0;
    return out;
  }
}

// ---------------------------------------------------------------- Design B: notify + single-key XREAD
class Session {
  conns: Conn[] = [];  // each with its own position; >1 for a reload not yet noticed, a second tab
  fetching = false;    // single-flight: at most one read in flight
  dirty = false;       // notified while a read was in flight
  ready = false;       // SUBSCRIBE confirmed
  subscribing = false;
  pendingAt = 0;
  constructor(public key: string, public channel: string, public slot: number) {}
  start() { return this.conns.length ? minId(this.conns.map((c) => c.cur as string)) : "0-0"; }
  behind(start: string) { return this.conns.some((c) => cmpId(c.cur as string, start) < 0); }
}

class NotifyHub implements Hub {
  sub = readRedis();
  // batched: MAX_INFLIGHT pipelines at once, one connection each; unbatched: READ_CONNS connections
  // One cluster router already pools per node and auto-pipelines independent single-key reads.
  readers = VALKEY_CLUSTER ? [readRedis()] : Array.from(
    { length: NOTIFY_BATCH ? MAX_INFLIGHT : READ_CONNS }, () => redisConn(),
  );
  rr = 0;
  registry = new Map<string, Session>();
  byChannel = new Map<string, Session>();
  pending = new Map<string, Session>();
  inflight = 0;
  flushScheduled = false;
  c = { xreads: 0, msgs: 0, notifies: 0, coalesced: 0, max_batch: 0, batches: 0,
        reconciliations: 0, broker_errors: 0 };
  private timer?: ReturnType<typeof setInterval>;
  private stopped = false;
  private buckets = Array.from({ length: RECONCILE_SLOTS }, () => new Set<Session>());
  private slot = 0;
  private waits: number[] = [];
  private rtts: number[] = [];

  async start() {
    await Promise.all([waitRedis(this.sub), ...this.readers.map(waitRedis)]);
    this.sub.on("ready", () => this.reconcile(true));
    this.timer = setInterval(() => this.reconcile(false), RECONCILE_S * 1000 / RECONCILE_SLOTS);
    this.sub.on("message", (ch: string) => {
      const s = this.byChannel.get(ch);
      if (!s) return;
      this.c.notifies++;
      this.kick(s);
    });
  }

  reconcile(resubscribe: boolean) {
    if (this.stopped) return;
    this.c.reconciliations++;
    const candidates = resubscribe ? this.registry.values() : this.buckets[this.slot];
    if (!resubscribe) this.slot = (this.slot + 1) % RECONCILE_SLOTS;
    for (const s of candidates) {
      if (resubscribe) s.ready = false;
      if (!s.ready && this.sub.status === "ready") this.subscribe(s);
      this.kick(s);
    }
  }

  async subscribe(s: Session) {
    if (s.subscribing) return;
    s.subscribing = true;
    try {
      await this.sub.subscribe(s.channel);
      if (this.registry.get(s.key) === s) { s.ready = true; this.kick(s); }
    } catch {
      this.c.broker_errors++;
    } finally { s.subscribing = false; }
  }

  close() {
    this.stopped = true;
    clearInterval(this.timer);
    this.pending.clear();
    this.sub.disconnect();
    this.readers.forEach((r) => r.disconnect());
  }

  assign(key: string, c: Conn) {
    let s = this.registry.get(key);
    if (!s) {
      const ch = NOTIFY_PREFIX + key.slice(KEY_PREFIX.length);
      s = new Session(key, ch, +key.slice(KEY_PREFIX.length) % RECONCILE_SLOTS);
      this.buckets[s.slot].add(s);
      this.registry.set(key, s);
      this.byChannel.set(ch, s);
      void this.subscribe(s); // catch up again after the subscription is confirmed
    }
    s.conns.push(c);
    if (s.ready) this.kick(s); // joined a live session: read from its position now
  }

  remove(key: string, c: Conn) {
    const s = this.registry.get(key);
    if (!s) return;
    const i = s.conns.indexOf(c);
    if (i >= 0) s.conns.splice(i, 1);
    if (!s.conns.length) {
      this.registry.delete(key);
      this.byChannel.delete(s.channel);
      this.pending.delete(key);
      this.buckets[s.slot].delete(s);
      this.sub.unsubscribe(s.channel).catch(() => {});
    }
  }

  kick(s: Session) {
    if (this.stopped || this.registry.get(s.key) !== s) return;
    if (s.fetching) { s.dirty = true; this.c.coalesced++; return; }
    if (NOTIFY_BATCH) {
      if (this.pending.has(s.key)) this.c.coalesced++;
      else {
        this.pending.set(s.key, s);
        if (NOTIFY_DIAGNOSTICS) s.pendingAt = performance.now();
      }
      this.scheduleFlush();
      return;
    }
    s.fetching = true;
    this.fetch(s);
  }

  // batched: let already-buffered notifications land, then cut batches (same as the asyncio sleep(0))
  scheduleFlush() {
    if (this.flushScheduled) return;
    this.flushScheduled = true;
    setImmediate(() => { this.flushScheduled = false; this.flush(); });
  }

  flush() {
    while (!this.stopped && this.pending.size && this.inflight < MAX_INFLIGHT) {
      const batch: Session[] = [];
      for (const [key, s] of this.pending) {
        this.pending.delete(key);
        if (NOTIFY_DIAGNOSTICS && s.pendingAt) {
          if (this.waits.length >= 2048) this.waits = this.waits.slice(-1024);
          this.waits.push(performance.now() - s.pendingAt);
          s.pendingAt = 0;
        }
        s.fetching = true;
        s.dirty = false;
        batch.push(s);
        if (batch.length >= BATCH_MAX) break;
      }
      if (!batch.length) return; // a finishing batch will flush again
      this.inflight++;
      this.runBatch(batch, this.readers[this.rr++ % this.readers.length]);
    }
  }

  async runBatch(batch: Session[], r: ReadRedis) {
    try {
      const starts = batch.map((s) => s.start());
      const t = NOTIFY_DIAGNOSTICS ? performance.now() : 0;
      // Explicit ioredis cluster pipelines cannot span nodes; auto-pipelining can group routed reads by node.
      const results = r instanceof Cluster
        ? (await Promise.allSettled(batch.map((s, i) => r.xread("COUNT", READ_COUNT, "STREAMS", s.key, starts[i]))))
            .map((x) => x.status === "fulfilled" ? [null, x.value] : [x.reason, null])
        : await (async () => {
            const pipe = r.pipeline();
            batch.forEach((s, i) => pipe.xread("COUNT", READ_COUNT, "STREAMS", s.key, starts[i]));
            return (await pipe.exec())!;
          })();
      if (t) {
        if (this.rtts.length >= 2048) this.rtts = this.rtts.slice(-1024);
        this.rtts.push(performance.now() - t);
      }
      const srv = nowNs();
      this.c.xreads += batch.length;
      this.c.batches++;
      if (batch.length > this.c.max_batch) this.c.max_batch = batch.length;
      batch.forEach((s, i) => {
        const [err, resp] = results[i] as [Error | null, any];
        if (err) throw err;
        let n = 0;
        for (const [, entries] of (resp ?? []) as [string, [string, string[]][]][]) {
          deliverEntries(s.conns, starts[i], entries, srv);
          n += entries.length;
        }
        this.c.msgs += n;
        // more behind the COUNT limit, or a connection joined behind this read
        if (n >= READ_COUNT || s.behind(starts[i])) s.dirty = true;
      });
    } catch (e) {
      this.c.broker_errors++;
      console.log(`[hub] batch error: ${e}`);
      await Bun.sleep(250);
      for (const s of batch) s.dirty = true;
    } finally {
      for (const s of batch) {
        s.fetching = false;
        if (s.dirty) this.kick(s);
      }
      this.inflight--;
      if (this.pending.size) this.scheduleFlush();
    }
  }

  async fetch(s: Session) {
    try {
      while (!this.stopped && this.registry.get(s.key) === s) {
        s.dirty = false;
        const start = s.start();
        const r = this.readers[this.rr++ % this.readers.length];
        const resp = (await r.xread("COUNT", READ_COUNT, "STREAMS", s.key, start)) as any;
        this.c.xreads++;
        const srv = nowNs();
        let n = 0;
        for (const [, entries] of (resp ?? []) as [string, [string, string[]][]][]) {
          deliverEntries(s.conns, start, entries, srv);
          n += entries.length;
        }
        this.c.msgs += n;
        if (n > this.c.max_batch) this.c.max_batch = n;
        if (!s.dirty && n < READ_COUNT && !s.behind(start)) return;
      }
    } catch (e) {
      this.c.broker_errors++;
      console.log(`[hub] xread error ${s.key}: ${e}`);
    } finally {
      s.fetching = false;
    }
  }

  stats() {
    const p99 = (s: number[]) => s.sort((a, b) => a - b)[Math.floor(s.length * 0.99)];
    const out = { ...this.c, timeouts: 0, wakeups: 0, overflow: 0, streams_per_worker_max: this.registry.size,
                  pending_keys: this.pending.size, pending_wait_p99_ms: p99(this.waits), batch_rtt_p99_ms: p99(this.rtts) };
    this.waits = []; this.rtts = [];
    for (const k in this.c) (this.c as any)[k] = 0;
    return out;
  }
}

// ---------------------------------------------------------------- Design C: NATS JetStream
const dec = new TextDecoder();
function natsTok(m: JsMsg): Tok {
  const d = dec.decode(m.data);
  const a = d.indexOf("|"), b = d.indexOf("|", a + 1);
  return { s: d.slice(0, a), p: d.slice(a + 1, b), t: d.slice(b + 1), srv: nowNs(), id: String(m.info.streamSequence) };
}

/** Hand a JetStream message to a connection if it is past the connection's position. */
function pushNats(c: Conn, m: JsMsg): boolean {
  const seq = m.info.streamSequence;
  if (!c.q || seq <= (c.cur as number)) return false;
  return c.push(natsTok(m), seq);
}

/** An ordered push consumer for one connection: `subject` on `stream`, starting right after the connection's
 * position (its Last-Event-ID), or at the start of the stream. */
async function connSub(nc: NatsConnection, stream: string, subject: string, c: Conn, onMsg: (m: JsMsg) => void, onError = () => c.fail("broker_disconnects")) {
  const opts = consumerOpts();
  opts.orderedConsumer();                 // ack none, flow control, 5 s heartbeat, memory, R1
  if (c.cur) opts.startSequence((c.cur as number) + 1);
  else opts.deliverAll();
  opts.bindStream(stream);
  opts.callback((err, m) => {
    if (err) onError();
    else if (m) onMsg(m);
  });
  return nc.jetstream().subscribe(subject, opts);
}

/** NATS_STREAM=per_key (stream TOK_<sid>) or single (one stream TOK for tok.>): every SSE connection gets its own
 * ordered consumer on its session's subject, starting after its position. The app stores no tokens. */
class NatsHub implements Hub {
  nc!: NatsConnection;
  live = 0;
  c = { xreads: 0, msgs: 0, max_batch: 0 };

  async start() {
    this.nc = await connect({ servers: NATS_SERVERS, maxReconnectAttempts: -1 });
  }

  close() { return this.nc.close(); }

  assign(key: string, c: Conn) {
    const sid = key.slice(KEY_PREFIX.length);
    this.live++;
    connSub(this.nc, NATS_STREAM === "single" ? "TOK" : `TOK_${sid}`, `tok.${sid}`, c, (m) => { if (pushNats(c, m)) this.c.msgs++; })
      .then((sub) => { c.sub = sub; this.c.xreads++; if (!c.q) sub.unsubscribe(); })
      .catch((e) => { console.log(`[nats] subscribe error ${sid}: ${e}`); c.fail("broker_disconnects"); });
  }

  remove(_key: string, c: Conn) {
    this.live--;
    c.q = null;
    c.sub?.unsubscribe();
  }

  stats() {
    const out = { ...this.c, timeouts: 0, wakeups: 0, overflow: 0, streams_per_worker_max: this.live };
    for (const k in this.c) (this.c as any)[k] = 0;
    return out;
  }
}

// ---------------------------------------------------------------- Design C, grouped: one stream + one consumer per 100 sessions
// Stream TOK_G<g> captures tok.<g*100> ... tok.<g*100+99>. ONE ordered consumer per group (created with the group's
// first connection, deliver ALL) feeds every connection that was there before the group delivered anything, routed by
// subject. A connection that arrives later (late joiner, reload with Last-Event-ID) would have missed its session's
// earlier messages, so it gets its own ordered consumer filtered to tok.<sid>, starting after its position.
type Group = { conns: Map<string, Conn[]>; sub: JetStreamSubscription | null; lastBySid: Map<string, number> };

class NatsGroupHub implements Hub {
  nc!: NatsConnection;
  groups = new Map<number, Group>();
  own = 0;
  c = { xreads: 0, msgs: 0, max_batch: 0 };

  async start() {
    this.nc = await connect({ servers: NATS_SERVERS, maxReconnectAttempts: -1 });
  }

  close() { return this.nc.close(); }

  assign(key: string, c: Conn) {
    const sid = key.slice(KEY_PREFIX.length);
    const g = Math.floor(+sid / NATS_GROUP);
    let grp = this.groups.get(g);
    if (!grp) {
      grp = { conns: new Map(), sub: null, lastBySid: new Map() };
      this.groups.set(g, grp);
      void this.subscribe(g, grp);
    }
    if ((grp.lastBySid.get(sid) ?? 0) > (c.cur as number)) {
      if (this.own >= NATS_OWN_MAX) throw new CapacityError("JetStream replay capacity reached");
      this.own++;
      c.own = true;
      void this.replay(g, sid, grp, c);
    } else this.join(sid, grp, c);
  }

  join(sid: string, grp: Group, c: Conn) {
    const cs = grp.conns.get(sid);
    cs ? cs.push(c) : grp.conns.set(sid, [c]);
  }

  async replay(g: number, sid: string, grp: Group, c: Conn) {
    const fail = () => { if (c.own) c.fail("broker_disconnects"); };
    try {
      const sub = await connSub(this.nc, `TOK_G${g}`, `tok.${sid}`, c, (m) => {
        if (!c.own || !c.q || c.failed) return;
        pushNats(c, m);
        if (!c.failed && this.groups.get(g) === grp && (c.cur as number) >= (grp.lastBySid.get(sid) ?? 0)) {
          this.join(sid, grp, c);
          c.own = false;
          this.own--;
          c.sub?.unsubscribe();
          c.sub = null;
        }
      }, fail);
      this.c.xreads++;
      if (!c.q || !c.own) sub.unsubscribe();
      else c.sub = sub;
    } catch (e) {
      console.log(`[nats] subscribe error ${sid}: ${e}`);
      fail();
    }
  }

  async subscribe(g: number, grp: Group) {
    const opts = consumerOpts();
    opts.orderedConsumer();
    opts.deliverAll();
    opts.bindStream(`TOK_G${g}`);
    opts.callback((err, m) => {
      if (err) { this.failGroup(g, grp); return; }
      if (!m) return;
      const sid = m.subject.slice(4);
      const seq = m.info.streamSequence;
      grp.lastBySid.set(sid, Math.max(seq, grp.lastBySid.get(sid) ?? 0));
      const conns = grp.conns.get(sid);
      if (conns) {
        let token: Tok | undefined;
        for (const c of conns) if (seq > (c.cur as number))
          c.push(token ??= natsTok(m), seq);
      }
      this.c.msgs++;
    });
    try {
      grp.sub = await this.nc.jetstream().subscribe("tok.>", opts); // all of the stream's subjects
      this.c.xreads++; // consumer creations
      if (this.groups.get(g) !== grp) grp.sub.unsubscribe(); // its last connection left while we subscribed
    } catch (e) {
      console.log(`[nats] subscribe error group ${g}: ${e}`);
      this.failGroup(g, grp);
    }
  }

  failGroup(g: number, grp: Group) {
    if (this.groups.get(g) === grp) this.groups.delete(g);
    grp.sub?.unsubscribe();
    for (const cs of grp.conns.values()) for (const c of cs) c.fail("broker_disconnects");
  }

  remove(key: string, c: Conn) {
    c.q = null;
    if (c.own) { this.own--; c.sub?.unsubscribe(); return; } // still subscribing: unsubscribed once it resolves
    const sid = key.slice(KEY_PREFIX.length);
    const g = Math.floor(+sid / NATS_GROUP);
    const grp = this.groups.get(g);
    const cs = grp?.conns.get(sid);
    if (!grp || !cs) return;
    const i = cs.indexOf(c);
    if (i < 0) return;
    cs.splice(i, 1);
    if (!cs.length) grp.conns.delete(sid);
    if (!grp.conns.size) { // last shared connection of the group: drop the consumer; the next one starts over
      this.groups.delete(g);
      grp.sub?.unsubscribe();
    }
  }

  stats() {
    const out = { ...this.c, timeouts: 0, wakeups: 0, overflow: 0, streams_per_worker_max: NATS_GROUP,
                  nats_shared: this.groups.size, nats_replay: this.own };
    for (const k in this.c) (this.c as any)[k] = 0;
    return out;
  }
}

// ---------------------------------------------------------------- server
let hub: Hub;
const cursorRedis = DESIGN !== "nats" ? readRedis() : null;
if (DESIGN === "pubsub") { const h = new NotifyHub(); await h.start(); hub = h; }
else if (DESIGN === "nats") { const h = NATS_STREAM === "grouped" ? new NatsGroupHub() : new NatsHub(); await h.start(); hub = h; }
else { const p = new Pool(); await p.start(); hub = p; }

const sessions = { active: 0, opened: 0, closed: 0, max_qdepth: 0,
  slow_disconnects: 0, broker_disconnects: 0, rejected: 0, history_gaps: 0 };
const DEMO_KEY = PRODUCTION || INTERNAL_KEY.length ? "" : env("SSE_DEMO_KEY", "");
const DEMO_SID = env("SSE_DEMO_SID", "");
const browserDemo = { active: 0, opened: 0 };
let lagSamples: number[] = [];
let lagMax = 0;
(function lagMonitor() { // same 10 ms probe as server.py's lag_monitor
  const t = performance.now();
  setTimeout(() => {
    const lag = performance.now() - t - 10;
    lagSamples.push(lag);
    if (lagSamples.length >= 6000) lagSamples = lagSamples.slice(-3000);
    if (lag > lagMax) lagMax = lag;
    lagMonitor();
  }, 10);
})();

// the SSE id is the token's broker position, so a reconnecting page resumes from the broker after it
const fmt = (t: Tok) =>
  t.t === DONE ? `event: done\ndata: ${t.s}\n\n` : `id: ${t.id}\ndata: ${t.s}|${t.p}|${t.srv}|${t.t}\n\n`;

/** The page's position in the broker: Last-Event-ID (EventSource's own reconnects) or ?last_id= (a reloaded page).
 * A page without one (a late joiner) starts at the beginning. */
function resumeFrom(req: Request, url: URL): string | number | null {
  const v = req.headers.get("last-event-id") || url.searchParams.get("last_id") || "";
  if (!v) return DESIGN === "nats" ? 0 : "0-0";
  if (DESIGN === "nats") return /^\d{1,16}$/.test(v) && +v < Number.MAX_SAFE_INTEGER ? +v : null;
  if (!/^\d{1,20}-\d{1,20}$/.test(v)) return null;
  const parts = v.split("-").map(BigInt);
  return parts.every((x) => x < 2n ** 64n) ? parts.join("-") : null;
}

const encoder = new TextEncoder();
const HEARTBEAT_BYTES = encoder.encode(": heartbeat\n\n");
const CONNECTED_BYTES = encoder.encode(": connected\n\n");
const RESET_BYTES = encoder.encode("event: reset\ndata: history_gap\n\n");
async function expectedAfter(sid: string, key: string, cursor: number | string): Promise<number | null> {
  if (cursor === 0 || cursor === "0-0") return 0;
  let previous: string | undefined;
  if (cursorRedis) {
    const entries = await cursorRedis.xrange(key, cursor as string, cursor as string, "COUNT", 1);
    const fields = entries[0]?.[1] ?? [];
    for (let i = 0; i < fields.length; i += 2) if (fields[i] === "s") previous = fields[i + 1];
  } else {
    const name = NATS_STREAM === "single" ? "TOK" : NATS_STREAM === "grouped"
      ? `TOK_G${Math.floor(+sid / NATS_GROUP)}` : `TOK_${sid}`;
    try {
      const mgr = await (hub as NatsHub | NatsGroupHub).nc.jetstreamManager({ checkAPI: false });
      const msg = await mgr.streams.getMessage(name, { seq: cursor as number });
      if (msg.subject === `tok.${sid}`) previous = dec.decode(msg.data).split("|", 1)[0];
    } catch (e) {
      if ((e as { code?: string }).code !== "404") throw e;
    }
  }
  return previous && /^\d{1,15}$/.test(previous) ? +previous + 1 : null;
}
async function stream(sid: string, req: Request, url: URL): Promise<Response> {
  if (!/^(?:0|[1-9][0-9]{0,14})$/.test(sid)) return new Response("invalid session id", { status: 400 });
  const demo = url.searchParams.get("demo");
  const demoUsed = () => new Response("the browser demo slot is already used", { status: 409 });
  if (demo !== null) {
    if (!DEMO_KEY || demo !== DEMO_KEY || sid !== DEMO_SID) return new Response(null, { status: 404 });
    if (browserDemo.opened) return demoUsed();
  }
  const cursor = resumeFrom(req, url);
  if (cursor === null) return new Response("invalid resume cursor", { status: 400 });
  const reject = (message: string) => {
    sessions.rejected++;
    return new Response(message, { status: 503, headers: { "Retry-After": "1" } });
  };
  if (sessions.active >= ACTIVE_MAX) return reject("SSE capacity reached");
  const key = KEY_PREFIX + sid;
  let expected: number | null;
  try { expected = await expectedAfter(sid, key, cursor); }
  catch { return reject("resume check unavailable"); }
  if (demo !== null && browserDemo.opened) return demoUsed();
  if (expected === null) return new Response("resume cursor is not retained for this session", { status: 409 });
  if (sessions.active >= ACTIVE_MAX) return reject("SSE capacity reached");
  const q = new Queue();
  const conn = new Conn(q, cursor, expected);
  try { hub.assign(key, conn); }
  catch (e) { if (e instanceof CapacityError) return reject(e.message); throw e; }
  sessions.active++;
  sessions.opened++;
  if (demo !== null) browserDemo.active = browserDemo.opened = 1;
  let closed = false;
  let sentHeaders = false;
  const close = () => {
    if (closed) return;
    closed = true;
    q.close();
    req.signal.removeEventListener("abort", close);
    hub.remove(key, conn);
    sessions.active--;
    sessions.closed++;
    if (demo !== null) browserDemo.active = 0;
  };
  req.signal.addEventListener("abort", close, { once: true });
  if (req.signal.aborted) close();

  // Pull only on downstream demand; do not keep writing into an unbounded direct-stream sink.
  const body = new ReadableStream<Uint8Array>({
    async pull(ctrl) {
      if (!sentHeaders && !closed) { sentHeaders = true; ctrl.enqueue(CONNECTED_BYTES); return; }
      try {
        const next = q.get();
        const first = next instanceof Promise ? await next : next;
        if (closed) return;
        if (conn.failed || first === null) {
          if (conn.failed === "history_gaps") ctrl.enqueue(RESET_BYTES);
          ctrl.close(); close(); return;
        }
        if (first === HEARTBEAT) { ctrl.enqueue(HEARTBEAT_BYTES); return; }
        sessions.max_qdepth = Math.max(sessions.max_qdepth, q.size);
        let chunk = fmt(first);
        let done = first.t === DONE;
        if (COALESCE) for (let n = 1; n < COALESCE_MAX && !done && q.size; n++) {
          const item = q.shift();
          chunk += fmt(item);
          done = item.t === DONE;
        }
        ctrl.enqueue(encoder.encode(chunk));
        if (done) { ctrl.close(); close(); }
      } catch (e) { close(); throw e; }
    },
    cancel() { close(); },
  }, { highWaterMark: 0 });
  return new Response(body, {
    headers: { "Content-Type": "text/event-stream", "Cache-Control": "no-cache, no-transform",
               "X-Accel-Buffering": "no", ...(!INTERNAL_KEY.length && { "Access-Control-Allow-Origin": "*" }) },
  });
}

function stats(): Response {
  const s = lagSamples.length ? [...lagSamples].sort((a, b) => a - b) : [0];
  const out = {
    ts: Date.now() / 1000,
    design: DESIGN,
    runtime: "bun",
    sessions: { ...sessions },
    browser_demo: { ...browserDemo },
    ...hub.stats(),
    loop_lag_ms: { p50: s[Math.floor(s.length / 2)], p99: s[Math.floor(s.length * 0.99)], max: lagMax },
    config: { design: DESIGN, workers: NUM_WORKERS, per_worker: STREAMS_PER_WORKER, block_ms: BLOCK_MS,
              wakeup: WAKEUP, coalesce: COALESCE, read_conns: READ_CONNS, notify_batch: NOTIFY_BATCH,
              batch_max: BATCH_MAX, max_inflight: MAX_INFLIGHT, queue_max: QUEUE_MAX, active_max: ACTIVE_MAX,
              heartbeat_s: HEARTBEAT_S, coalesce_max: COALESCE_MAX, reconcile_s: RECONCILE_S,
              read_count: READ_COUNT, notify_diagnostics: NOTIFY_DIAGNOSTICS, nats_layout: NATS_STREAM, nats_own_max: NATS_OWN_MAX, valkey_cluster: VALKEY_CLUSTER },
  };
  lagSamples = [];
  lagMax = 0;
  sessions.max_qdepth = 0;
  return Response.json(out, { headers: !INTERNAL_KEY.length ? { "Access-Control-Allow-Origin": "*" } : {} });
}

const server = Bun.serve({
  port: PORT,
  hostname: env("SSE_HOST", env("HOST", "127.0.0.1")),
  idleTimeout: 0, // SSE: a session may wait longer than the 10 s default before its first token
  fetch(req) {
    const url = new URL(req.url);
    const path = url.pathname;
    if (path === "/healthz") return Response.json({ ok: true });
    if ((path.startsWith("/stream/") || path === "/stats") && !authorized(req))
      return new Response("trusted ingress required", { status: 401 });
    if (path.startsWith("/stream/")) return stream(path.slice(8), req, url);
    if (path === "/stats") return stats();
    return new Response("not found", { status: 404 });
  },
});
console.log(`bun server design=${DESIGN} port=${PORT}`);

let stopping = false;
for (const signal of ["SIGINT", "SIGTERM"] as const) process.on(signal, async () => {
  if (stopping) return;
  stopping = true;
  server.stop(true);
  cursorRedis?.disconnect();
  try { await hub.close(); }
  finally { process.exit(0); }
});
