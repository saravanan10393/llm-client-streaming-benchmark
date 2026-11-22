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
 * DESIGN=nats    C: one NATS connection, one JetStream ordered push consumer per session
 *
 * Env vars and defaults match server.py; PORT (default 8077) is the listen port.
 */
import Redis from "ioredis";
import { connect, consumerOpts, type JetStreamSubscription, type NatsConnection } from "nats";

const env = (k: string, d: string) => process.env[k] ?? d;
const REDIS_URL = env("REDIS_URL", "redis://127.0.0.1:6391");
const NUM_WORKERS = +env("NUM_WORKERS", "50");
const STREAMS_PER_WORKER = +env("STREAMS_PER_WORKER", "100");
const BLOCK_MS = +env("BLOCK_MS", "5000");
const WAKEUP = env("WAKEUP", "0") === "1";
const COALESCE = env("COALESCE", "0") === "1";
const KEY_PREFIX = env("KEY_PREFIX", "tok:");
const DESIGN = env("DESIGN", "pool");
const NATS_URL = env("NATS_URL", "nats://127.0.0.1:4224");
const NATS_STREAM = env("NATS_STREAM", "grouped"); // grouped (default) = TOK_G<g> per 100 | per_key = TOK_<sid> | single = TOK for tok.>
const NATS_GROUP = 100; // grouped: sessions per stream (and per consumer), like design A's 100 keys per worker
const NOTIFY_PREFIX = env("NOTIFY_PREFIX", "n:");
const READ_CONNS = +env("READ_CONNS", "49");
const NOTIFY_BATCH = env("NOTIFY_BATCH", "1") === "1";
const BATCH_MAX = +env("BATCH_MAX", "300");
const MAX_INFLIGHT = +env("MAX_INFLIGHT", "4");
const PORT = +env("PORT", "8077");
const DONE = "__done__";

// wall-clock ns as a decimal string, same clock as Python's time.time_ns() (µs resolution)
const nowNs = () => String(BigInt(Math.round((performance.timeOrigin + performance.now()) * 1000)) * 1000n);

type Tok = { s: string; p: string; t: string; srv: string };

/** Unbounded single-consumer queue: the SSE writer awaits get(), producers push(). */
class Queue {
  items: Tok[] = [];
  private head = 0;
  private waiter: ((t: Tok) => void) | null = null;
  push(t: Tok) {
    if (this.waiter) {
      const w = this.waiter;
      this.waiter = null;
      w(t);
    } else this.items.push(t);
  }
  get size() {
    return this.items.length - this.head;
  }
  shift(): Tok {
    const t = this.items[this.head++];
    if (this.head > 1024 && this.head * 2 > this.items.length) {
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
    return t;
  }
  get(): Promise<Tok> | Tok {
    if (this.size) return this.shift();
    return new Promise((r) => (this.waiter = r));
  }
}

const redisConn = () =>
  new Redis(REDIS_URL, { maxRetriesPerRequest: null, enableOfflineQueue: true, lazyConnect: false });

/** fields of an XREAD entry: [f1, v1, f2, v2, ...] -> Tok */
function entryTok(fields: string[], srv: string): Tok {
  const t: Tok = { s: "", p: "", t: "", srv };
  for (let i = 0; i < fields.length; i += 2) {
    const k = fields[i];
    if (k === "s") t.s = fields[i + 1];
    else if (k === "p") t.p = fields[i + 1];
    else if (k === "t") t.t = fields[i + 1];
  }
  return t;
}

interface Hub {
  assign(key: string, q: Queue): void;
  remove(key: string, q: Queue): void;
  stats(): Record<string, number>;
}

// ---------------------------------------------------------------- Design A: consumer pool
class Worker {
  redis = redisConn();
  ctlKey: string;
  ctlCursor = "0-0";
  cursors = new Map<string, string>();
  queues = new Map<string, Queue[]>();
  private wakeIdle: (() => void) | null = null;
  xreads = 0; msgs = 0; timeouts = 0; maxBatch = 0; wakeups = 0;

  constructor(public idx: number, private ctl: Redis | null) {
    this.ctlKey = `ctl:${idx}`;
  }

  add(key: string, q: Queue) {
    if (!this.cursors.has(key)) this.cursors.set(key, "0-0"); // read from the start: no loss
    const qs = this.queues.get(key);
    qs ? qs.push(q) : this.queues.set(key, [q]);
    if (this.wakeIdle) { const w = this.wakeIdle; this.wakeIdle = null; w(); }
    if (WAKEUP && this.ctl) this.ctl.xadd(this.ctlKey, "MAXLEN", "~", 100, "*", "k", key).catch(() => {});
  }

  remove(key: string, q: Queue) {
    const qs = this.queues.get(key) ?? [];
    const i = qs.indexOf(q);
    if (i >= 0) qs.splice(i, 1);
    if (!qs.length) { this.cursors.delete(key); this.queues.delete(key); }
  }

  async run() {
    for (;;) {
      if (!this.cursors.size) { await new Promise<void>((r) => (this.wakeIdle = r)); continue; }
      const keys = [...this.cursors.keys()];
      const ids = keys.map((k) => this.cursors.get(k)!);
      if (WAKEUP) { keys.push(this.ctlKey); ids.push(this.ctlCursor); }
      let resp: [string, [string, string[]][]][] | null;
      try {
        resp = (await this.redis.xread("BLOCK", BLOCK_MS, "STREAMS", ...keys, ...ids)) as any;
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
        if (this.cursors.has(key)) this.cursors.set(key, entries[entries.length - 1][0]);
        const qs = this.queues.get(key);
        if (!qs?.length) continue;
        for (const [, fields] of entries) {
          const t = entryTok(fields, srv);
          for (const q of qs) q.push(t);
        }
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
  owner = new Map<Queue, Worker>();

  start() { for (const w of this.workers) w.run(); }

  assign(key: string, q: Queue) {
    let w = this.workers[0];
    for (const x of this.workers) if (x.cursors.size < w.cursors.size) w = x;
    if (w.cursors.size >= STREAMS_PER_WORKER) this.overflow++;
    w.add(key, q);
    this.owner.set(q, w);
  }

  remove(key: string, q: Queue) {
    this.owner.get(q)?.remove(key, q);
    this.owner.delete(q);
  }

  stats() {
    const ws = this.workers;
    const out = {
      overflow: this.overflow,
      streams_per_worker_max: Math.max(...ws.map((w) => w.cursors.size)),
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
  queues: Queue[] = [];
  lastId = "0-0";     // last delivered entry id; the next read resumes after it
  fetching = false;   // single-flight: at most one read in flight
  dirty = false;      // notified while a read was in flight
  ready = false;      // SUBSCRIBE confirmed
  constructor(public key: string, public channel: string) {}
}

class NotifyHub implements Hub {
  sub = redisConn();
  // batched: MAX_INFLIGHT pipelines at once, one connection each; unbatched: READ_CONNS connections
  readers = Array.from({ length: NOTIFY_BATCH ? MAX_INFLIGHT : READ_CONNS }, () => redisConn());
  rr = 0;
  registry = new Map<string, Session>();
  byChannel = new Map<string, Session>();
  pending = new Map<string, Session>();
  inflight = 0;
  flushScheduled = false;
  c = { xreads: 0, msgs: 0, notifies: 0, coalesced: 0, max_batch: 0, batches: 0 };

  async start() {
    this.sub.on("message", (ch: string) => {
      const s = this.byChannel.get(ch);
      if (!s) return;
      this.c.notifies++;
      this.kick(s);
    });
  }

  assign(key: string, q: Queue) {
    let s = this.registry.get(key);
    if (!s) {
      const ch = NOTIFY_PREFIX + key.slice(KEY_PREFIX.length);
      s = new Session(key, ch);
      this.registry.set(key, s);
      this.byChannel.set(ch, s);
      const sess = s;
      // resolves once Valkey confirms SUBSCRIBE -> catch-up read for anything XADDed before it
      this.sub.subscribe(ch).then(() => { sess.ready = true; if (this.registry.get(key) === sess) this.kick(sess); })
        .catch((e) => console.log(`[hub] subscribe error ${ch}: ${e}`));
    }
    s.queues.push(q);
    if (s.ready) this.kick(s);
  }

  remove(key: string, q: Queue) {
    const s = this.registry.get(key);
    if (!s) return;
    const i = s.queues.indexOf(q);
    if (i >= 0) s.queues.splice(i, 1);
    if (!s.queues.length) {
      this.registry.delete(key);
      this.byChannel.delete(s.channel);
      this.pending.delete(key);
      this.sub.unsubscribe(s.channel).catch(() => {});
    }
  }

  kick(s: Session) {
    if (NOTIFY_BATCH) {
      if (this.pending.has(s.key)) this.c.coalesced++;
      else this.pending.set(s.key, s);
      this.scheduleFlush();
      return;
    }
    if (s.fetching) { s.dirty = true; this.c.coalesced++; return; }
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
    while (this.pending.size && this.inflight < MAX_INFLIGHT) {
      const batch: Session[] = [];
      for (const [key, s] of this.pending) {
        if (s.fetching) continue; // read in flight: stays pending for the next batch
        this.pending.delete(key);
        s.fetching = true;
        batch.push(s);
        if (batch.length >= BATCH_MAX) break;
      }
      if (!batch.length) return; // a finishing batch will flush again
      this.inflight++;
      this.runBatch(batch, this.readers[this.rr++ % this.readers.length]);
    }
  }

  async runBatch(batch: Session[], r: Redis) {
    try {
      const pipe = r.pipeline();
      for (const s of batch) pipe.xread("COUNT", 500, "STREAMS", s.key, s.lastId);
      const results = (await pipe.exec())!;
      const srv = nowNs();
      this.c.xreads += batch.length;
      this.c.batches++;
      if (batch.length > this.c.max_batch) this.c.max_batch = batch.length;
      batch.forEach((s, i) => {
        const [err, resp] = results[i] as [Error | null, any];
        if (err) throw err;
        let n = 0;
        for (const [, entries] of (resp ?? []) as [string, [string, string[]][]][]) {
          for (const [, fields] of entries) {
            const t = entryTok(fields, srv);
            for (const q of s.queues) q.push(t);
          }
          s.lastId = entries[entries.length - 1][0];
          n += entries.length;
        }
        this.c.msgs += n;
        if (n >= 500 && this.registry.has(s.key)) this.pending.set(s.key, s);
      });
    } catch (e) {
      console.log(`[hub] batch error: ${e}`);
      for (const s of batch) if (this.registry.has(s.key)) this.pending.set(s.key, s);
    } finally {
      for (const s of batch) s.fetching = false;
      this.inflight--;
      if (this.pending.size) this.scheduleFlush();
    }
  }

  async fetch(s: Session) {
    try {
      for (;;) {
        s.dirty = false;
        const r = this.readers[this.rr++ % this.readers.length];
        const resp = (await r.xread("COUNT", 500, "STREAMS", s.key, s.lastId)) as any;
        this.c.xreads++;
        const srv = nowNs();
        let n = 0;
        for (const [, entries] of (resp ?? []) as [string, [string, string[]][]][]) {
          for (const [, fields] of entries) {
            const t = entryTok(fields, srv);
            for (const q of s.queues) q.push(t);
          }
          s.lastId = entries[entries.length - 1][0];
          n += entries.length;
        }
        this.c.msgs += n;
        if (n > this.c.max_batch) this.c.max_batch = n;
        if (!s.dirty && n < 500) return;
      }
    } catch (e) {
      console.log(`[hub] xread error ${s.key}: ${e}`);
    } finally {
      s.fetching = false;
    }
  }

  stats() {
    const out = { ...this.c, timeouts: 0, wakeups: 0, overflow: 0, streams_per_worker_max: this.registry.size };
    for (const k in this.c) (this.c as any)[k] = 0;
    return out;
  }
}

// ---------------------------------------------------------------- Design C: NATS JetStream
class NatsHub implements Hub {
  nc!: NatsConnection;
  registry = new Map<string, { queues: Queue[]; sub: JetStreamSubscription | null }>();
  c = { xreads: 0, msgs: 0, max_batch: 0 };
  dec = new TextDecoder();

  async start() {
    this.nc = await connect({ servers: NATS_URL, maxReconnectAttempts: -1 });
  }

  assign(key: string, q: Queue) {
    const sid = key.slice(KEY_PREFIX.length);
    let ent = this.registry.get(sid);
    if (!ent) {
      ent = { queues: [], sub: null };
      this.registry.set(sid, ent);
      this.subscribe(sid, ent);
    }
    ent.queues.push(q);
  }

  async subscribe(sid: string, ent: { queues: Queue[]; sub: JetStreamSubscription | null }) {
    const opts = consumerOpts();
    opts.orderedConsumer();                 // ack none, flow control, 5 s heartbeat, memory, R1
    opts.deliverAll();
    opts.bindStream(NATS_STREAM === "single" ? "TOK" : `TOK_${sid}`); // skip the stream lookup, like stream= in nats-py
    opts.callback((err, m) => {
      if (err || !m) return;
      const d = this.dec.decode(m.data);
      const a = d.indexOf("|"), b = d.indexOf("|", a + 1);
      const t: Tok = { s: d.slice(0, a), p: d.slice(a + 1, b), t: d.slice(b + 1), srv: nowNs() };
      for (const q of ent.queues) q.push(t);
      this.c.msgs++;
    });
    try {
      ent.sub = await this.nc.jetstream().subscribe(`tok.${sid}`, opts);
      this.c.xreads++; // consumer creations
      if (!ent.queues.length) ent.sub.unsubscribe();
    } catch (e) {
      console.log(`[nats] subscribe error ${sid}: ${e}`);
    }
  }

  remove(key: string, q: Queue) {
    const sid = key.slice(KEY_PREFIX.length);
    const ent = this.registry.get(sid);
    if (!ent) return;
    const i = ent.queues.indexOf(q);
    if (i >= 0) ent.queues.splice(i, 1);
    if (!ent.queues.length) {
      this.registry.delete(sid);
      ent.sub?.unsubscribe();
    }
  }

  stats() {
    const out = { ...this.c, timeouts: 0, wakeups: 0, overflow: 0, streams_per_worker_max: this.registry.size };
    for (const k in this.c) (this.c as any)[k] = 0;
    return out;
  }
}

// ---------------------------------------------------------------- Design C, grouped: one stream + one consumer per 100 sessions
// Stream TOK_G<g> captures tok.<g*100> ... tok.<g*100+99>. The app holds ONE ordered consumer per group (created when
// the group's first client arrives, deliver ALL) and routes each message to its session by subject. Each session keeps
// its delivered tokens so a client that joins after its group's consumer already passed its tokens still gets them.
type GSess = { queues: Queue[]; hist: Tok[] };
type Group = { sessions: Map<string, GSess>; sub: JetStreamSubscription | null; live: number };

class NatsGroupHub implements Hub {
  nc!: NatsConnection;
  groups = new Map<number, Group>();
  c = { xreads: 0, msgs: 0, max_batch: 0 };
  dec = new TextDecoder();

  async start() {
    this.nc = await connect({ servers: NATS_URL, maxReconnectAttempts: -1 });
  }

  sess(grp: Group, sid: string): GSess {
    let s = grp.sessions.get(sid);
    if (!s) grp.sessions.set(sid, (s = { queues: [], hist: [] }));
    return s;
  }

  assign(key: string, q: Queue) {
    const sid = key.slice(KEY_PREFIX.length);
    const g = Math.floor(+sid / NATS_GROUP);
    let grp = this.groups.get(g);
    if (!grp) {
      grp = { sessions: new Map(), sub: null, live: 0 };
      this.groups.set(g, grp);
      this.subscribe(g, grp);
    }
    const s = this.sess(grp, sid);
    for (const t of s.hist) q.push(t); // catch up on what the group consumer already delivered
    s.queues.push(q);
    grp.live++;
  }

  async subscribe(g: number, grp: Group) {
    const opts = consumerOpts();
    opts.orderedConsumer();
    opts.deliverAll();
    opts.bindStream(`TOK_G${g}`);
    opts.callback((err, m) => {
      if (err || !m) return;
      const s = this.sess(grp, m.subject.slice(4)); // "tok.<sid>"
      const d = this.dec.decode(m.data);
      const a = d.indexOf("|"), b = d.indexOf("|", a + 1);
      const t: Tok = { s: d.slice(0, a), p: d.slice(a + 1, b), t: d.slice(b + 1), srv: nowNs() };
      s.hist.push(t);
      for (const q of s.queues) q.push(t);
      this.c.msgs++;
    });
    try {
      grp.sub = await this.nc.jetstream().subscribe("tok.>", opts); // all of the stream's subjects
      this.c.xreads++; // consumer creations
      if (!grp.live) grp.sub.unsubscribe();
    } catch (e) {
      console.log(`[nats] subscribe error group ${g}: ${e}`);
    }
  }

  remove(key: string, q: Queue) {
    const sid = key.slice(KEY_PREFIX.length);
    const g = Math.floor(+sid / NATS_GROUP);
    const grp = this.groups.get(g);
    const s = grp?.sessions.get(sid);
    if (!grp || !s) return;
    const i = s.queues.indexOf(q);
    if (i < 0) return;
    s.queues.splice(i, 1);
    if (--grp.live === 0) { // last client of the group: drop the consumer; a new one replays from the start
      this.groups.delete(g);
      grp.sub?.unsubscribe();
    }
  }

  stats() {
    const out = { ...this.c, timeouts: 0, wakeups: 0, overflow: 0, streams_per_worker_max: NATS_GROUP };
    for (const k in this.c) (this.c as any)[k] = 0;
    return out;
  }
}

// ---------------------------------------------------------------- server
let hub: Hub;
if (DESIGN === "pubsub") { const h = new NotifyHub(); await h.start(); hub = h; }
else if (DESIGN === "nats") { const h = NATS_STREAM === "grouped" ? new NatsGroupHub() : new NatsHub(); await h.start(); hub = h; }
else { const p = new Pool(); p.start(); hub = p; }

const sessions = { active: 0, opened: 0, closed: 0, max_qdepth: 0 };
let lagSamples: number[] = [];
let lagMax = 0;
(function lagMonitor() { // same 10 ms probe as server.py's lag_monitor
  const t = performance.now();
  setTimeout(() => {
    const lag = performance.now() - t - 10;
    lagSamples.push(lag);
    if (lag > lagMax) lagMax = lag;
    lagMonitor();
  }, 10);
})();

const enc = new TextEncoder();
const fmt = (t: Tok) =>
  t.t === DONE ? `event: done\ndata: ${t.s}\n\n` : `data: ${t.s}|${t.p}|${t.srv}|${t.t}\n\n`;

function stream(sid: string, req: Request): Response {
  const key = KEY_PREFIX + sid;
  const q = new Queue();
  hub.assign(key, q);
  sessions.active++;
  sessions.opened++;
  let closed = false;
  const close = () => {
    if (closed) return;
    closed = true;
    hub.remove(key, q);
    sessions.active--;
    sessions.closed++;
  };
  req.signal.addEventListener("abort", close);

  const body = new ReadableStream({
    type: "direct",
    async pull(ctrl: any) {
      try {
        ctrl.write(": connected\n\n");
        ctrl.flush();
        for (;;) {
          const first = await q.get();
          if (closed) return;
          if (COALESCE && q.size) {
            if (q.size + 1 > sessions.max_qdepth) sessions.max_qdepth = q.size + 1;
            const items = [first];
            while (q.size) items.push(q.shift());
            ctrl.write(items.map(fmt).join(""));
            ctrl.flush();
            if (items.some((x) => x.t === DONE)) break;
            continue;
          }
          if (q.size > sessions.max_qdepth) sessions.max_qdepth = q.size;
          ctrl.write(fmt(first));
          ctrl.flush();
          if (first.t === DONE) break;
        }
      } finally {
        close();
        ctrl.close();
      }
    },
  } as any);
  return new Response(body, {
    headers: { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", "Access-Control-Allow-Origin": "*" },
  });
}

function stats(): Response {
  const s = lagSamples.length ? [...lagSamples].sort((a, b) => a - b) : [0];
  const out = {
    ts: Date.now() / 1000,
    design: DESIGN,
    runtime: "bun",
    sessions: { ...sessions },
    ...hub.stats(),
    loop_lag_ms: { p50: s[Math.floor(s.length / 2)], p99: s[Math.floor(s.length * 0.99)], max: lagMax },
    config: { design: DESIGN, workers: NUM_WORKERS, per_worker: STREAMS_PER_WORKER, block_ms: BLOCK_MS,
              wakeup: WAKEUP, coalesce: COALESCE, read_conns: READ_CONNS, notify_batch: NOTIFY_BATCH,
              batch_max: BATCH_MAX, max_inflight: MAX_INFLIGHT },
  };
  lagSamples = [];
  lagMax = 0;
  sessions.max_qdepth = 0;
  return Response.json(out, { headers: { "Access-Control-Allow-Origin": "*" } });
}

Bun.serve({
  port: PORT,
  hostname: "127.0.0.1",
  idleTimeout: 0, // SSE: a session may wait longer than the 10 s default before its first token
  fetch(req) {
    const path = new URL(req.url).pathname;
    if (path.startsWith("/stream/")) return stream(path.slice(8), req);
    if (path === "/stats") return stats();
    return new Response("not found", { status: 404 });
  },
});
console.log(`bun server design=${DESIGN} port=${PORT}`);
