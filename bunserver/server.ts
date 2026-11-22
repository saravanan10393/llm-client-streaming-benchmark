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
import Redis from "ioredis";
import { connect, consumerOpts, type JetStreamSubscription, type JsMsg, type NatsConnection } from "nats";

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

type Tok = { s: string; p: string; t: string; srv: string; id: string }; // id: broker position = SSE id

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
  const am = +a.slice(0, i), bm = +b.slice(0, j);
  return am !== bm ? am - bm : +a.slice(i + 1) - +b.slice(j + 1);
}
const minId = (ids: string[]) => ids.reduce((m, x) => (cmpId(x, m) < 0 ? x : m));

/** One SSE connection. `cur` is its position in the broker: the last Valkey entry id or JetStream stream sequence it
 * has been given, starting at the page's Last-Event-ID or at the start of the stream. The app keeps no tokens: a
 * connection behind the others is caught up from the broker. */
class Conn {
  sub: JetStreamSubscription | null = null;
  own = false; // design C grouped: reads through its own consumer instead of the group's
  constructor(public q: Queue | null, public cur: string | number) {}
}

interface Hub {
  assign(key: string, c: Conn): void;
  remove(key: string, c: Conn): void;
  stats(): Record<string, number>;
}

/** Entries read for one key starting after `start`: each connection at or after `start` takes the ones after its own
 * position. One that joined during the read with an older position is caught up by the next read, which starts at it. */
function deliverEntries(conns: Conn[], start: string, entries: [string, string[]][], srv: string) {
  for (const c of conns) {
    if (cmpId(c.cur as string, start) < 0) continue;
    for (const [eid, fields] of entries) {
      if (cmpId(eid, c.cur as string) > 0) {
        c.q?.push(entryTok(fields, srv, eid));
        c.cur = eid;
      }
    }
  }
}

// ---------------------------------------------------------------- Design A: consumer pool
class Worker {
  redis = redisConn();
  ctlKey: string;
  ctlCursor = "0-0";
  // key -> connections reading it (>1: a reload not yet noticed, a second tab). Valkey takes each key once per XREAD,
  // so the key is read from its connections' oldest position and each connection takes what is new to it.
  conns = new Map<string, Conn[]>();
  private wakeIdle: (() => void) | null = null;
  xreads = 0; msgs = 0; timeouts = 0; maxBatch = 0; wakeups = 0;

  constructor(public idx: number, private ctl: Redis | null) {
    this.ctlKey = `ctl:${idx}`;
  }

  add(key: string, c: Conn) {
    const cs = this.conns.get(key);
    cs ? cs.push(c) : this.conns.set(key, [c]);
    if (this.wakeIdle) { const w = this.wakeIdle; this.wakeIdle = null; w(); }
    if (WAKEUP && this.ctl) this.ctl.xadd(this.ctlKey, "MAXLEN", "~", 100, "*", "k", key).catch(() => {});
  }

  remove(key: string, c: Conn) {
    const cs = this.conns.get(key) ?? [];
    const i = cs.indexOf(c);
    if (i >= 0) cs.splice(i, 1);
    if (!cs.length) this.conns.delete(key);
  }

  async run() {
    for (;;) {
      if (!this.conns.size) { await new Promise<void>((r) => (this.wakeIdle = r)); continue; }
      const keys = [...this.conns.keys()];
      const starts = new Map(keys.map((k) => [k, minId(this.conns.get(k)!.map((c) => c.cur as string))]));
      const ids = keys.map((k) => starts.get(k)!);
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
  owner = new Map<Conn, Worker>();

  start() { for (const w of this.workers) w.run(); }

  assign(key: string, c: Conn) {
    let w = this.workers[0];
    for (const x of this.workers) if (x.conns.size < w.conns.size) w = x;
    if (w.conns.size >= STREAMS_PER_WORKER) this.overflow++;
    w.add(key, c);
    this.owner.set(c, w);
  }

  remove(key: string, c: Conn) {
    this.owner.get(c)?.remove(key, c);
    this.owner.delete(c);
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
  constructor(public key: string, public channel: string) {}
  start() { return this.conns.length ? minId(this.conns.map((c) => c.cur as string)) : "0-0"; }
  behind(start: string) { return this.conns.some((c) => cmpId(c.cur as string, start) < 0); }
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

  assign(key: string, c: Conn) {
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
      const starts = batch.map((s) => s.start());
      const pipe = r.pipeline();
      batch.forEach((s, i) => pipe.xread("COUNT", 500, "STREAMS", s.key, starts[i]));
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
          deliverEntries(s.conns, starts[i], entries, srv);
          n += entries.length;
        }
        this.c.msgs += n;
        // more behind the COUNT limit, or a connection joined behind this read
        if ((n >= 500 || s.behind(starts[i])) && this.registry.has(s.key)) this.pending.set(s.key, s);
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
        const start = s.start();
        const r = this.readers[this.rr++ % this.readers.length];
        const resp = (await r.xread("COUNT", 500, "STREAMS", s.key, start)) as any;
        this.c.xreads++;
        const srv = nowNs();
        let n = 0;
        for (const [, entries] of (resp ?? []) as [string, [string, string[]][]][]) {
          deliverEntries(s.conns, start, entries, srv);
          n += entries.length;
        }
        this.c.msgs += n;
        if (n > this.c.max_batch) this.c.max_batch = n;
        if (!s.dirty && n < 500 && !s.behind(start)) return;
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
  c.cur = seq;
  c.q.push(natsTok(m));
  return true;
}

/** An ordered push consumer for one connection: `subject` on `stream`, starting right after the connection's
 * position (its Last-Event-ID), or at the start of the stream. */
async function connSub(nc: NatsConnection, stream: string, subject: string, c: Conn, onMsg: (m: JsMsg) => void) {
  const opts = consumerOpts();
  opts.orderedConsumer();                 // ack none, flow control, 5 s heartbeat, memory, R1
  if (c.cur) opts.startSequence((c.cur as number) + 1);
  else opts.deliverAll();
  opts.bindStream(stream);
  opts.callback((err, m) => { if (!err && m) onMsg(m); });
  return nc.jetstream().subscribe(subject, opts);
}

/** NATS_STREAM=per_key (stream TOK_<sid>) or single (one stream TOK for tok.>): every SSE connection gets its own
 * ordered consumer on its session's subject, starting after its position. The app stores no tokens. */
class NatsHub implements Hub {
  nc!: NatsConnection;
  live = 0;
  c = { xreads: 0, msgs: 0, max_batch: 0 };

  async start() {
    this.nc = await connect({ servers: NATS_URL, maxReconnectAttempts: -1 });
  }

  assign(key: string, c: Conn) {
    const sid = key.slice(KEY_PREFIX.length);
    this.live++;
    connSub(this.nc, NATS_STREAM === "single" ? "TOK" : `TOK_${sid}`, `tok.${sid}`, c, (m) => { if (pushNats(c, m)) this.c.msgs++; })
      .then((sub) => { c.sub = sub; this.c.xreads++; if (!c.q) sub.unsubscribe(); })
      .catch((e) => console.log(`[nats] subscribe error ${sid}: ${e}`));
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
type Group = { conns: Map<string, Conn[]>; sub: JetStreamSubscription | null; delivered: number };

class NatsGroupHub implements Hub {
  nc!: NatsConnection;
  groups = new Map<number, Group>();
  own = 0;
  c = { xreads: 0, msgs: 0, max_batch: 0 };

  async start() {
    this.nc = await connect({ servers: NATS_URL, maxReconnectAttempts: -1 });
  }

  assign(key: string, c: Conn) {
    const sid = key.slice(KEY_PREFIX.length);
    const g = Math.floor(+sid / NATS_GROUP);
    let grp = this.groups.get(g);
    if (!grp) {
      grp = { conns: new Map(), sub: null, delivered: 0 };
      this.groups.set(g, grp);
      this.subscribe(g, grp);
    }
    if (grp.delivered || c.cur) { // the group consumer is past the start: catch up on its own consumer
      this.own++;
      c.own = true;
      connSub(this.nc, `TOK_G${g}`, `tok.${sid}`, c, (m) => pushNats(c, m))
        .then((sub) => { c.sub = sub; this.c.xreads++; if (!c.q) sub.unsubscribe(); })
        .catch((e) => console.log(`[nats] subscribe error ${sid}: ${e}`));
    } else {
      const cs = grp.conns.get(sid);
      cs ? cs.push(c) : grp.conns.set(sid, [c]);
    }
  }

  async subscribe(g: number, grp: Group) {
    const opts = consumerOpts();
    opts.orderedConsumer();
    opts.deliverAll();
    opts.bindStream(`TOK_G${g}`);
    opts.callback((err, m) => {
      if (err || !m) return;
      grp.delivered = m.info.streamSequence;
      for (const c of grp.conns.get(m.subject.slice(4)) ?? []) pushNats(c, m); // "tok.<sid>"
      this.c.msgs++;
    });
    try {
      grp.sub = await this.nc.jetstream().subscribe("tok.>", opts); // all of the stream's subjects
      this.c.xreads++; // consumer creations
      if (this.groups.get(g) !== grp) grp.sub.unsubscribe(); // its last connection left while we subscribed
    } catch (e) {
      console.log(`[nats] subscribe error group ${g}: ${e}`);
    }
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

// the SSE id is the token's broker position, so a reconnecting page resumes from the broker after it
const fmt = (t: Tok) =>
  t.t === DONE ? `event: done\ndata: ${t.s}\n\n` : `id: ${t.id}\ndata: ${t.s}|${t.p}|${t.srv}|${t.t}\n\n`;

/** The page's position in the broker: Last-Event-ID (EventSource's own reconnects) or ?last_id= (a reloaded page).
 * A page without one (a late joiner) starts at the beginning. */
function resumeFrom(req: Request, url: URL): string | number {
  const v = req.headers.get("last-event-id") ?? url.searchParams.get("last_id") ?? "";
  if (DESIGN === "nats") return /^\d+$/.test(v) ? +v : 0; // JetStream stream sequence; 0 = from the start
  return /^\d+-\d+$/.test(v) ? v : "0-0";                  // Valkey entry id; 0-0 = from the start
}

function stream(sid: string, req: Request, url: URL): Response {
  const key = KEY_PREFIX + sid;
  const q = new Queue();
  const conn = new Conn(q, resumeFrom(req, url));
  hub.assign(key, conn);
  sessions.active++;
  sessions.opened++;
  let closed = false;
  const close = () => {
    if (closed) return;
    closed = true;
    hub.remove(key, conn);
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
    const url = new URL(req.url);
    const path = url.pathname;
    if (path.startsWith("/stream/")) return stream(path.slice(8), req, url);
    if (path === "/stats") return stats();
    return new Response("not found", { status: 404 });
  },
});
console.log(`bun server design=${DESIGN} port=${PORT}`);
