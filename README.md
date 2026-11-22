# LLM token streaming: load test (Valkey Streams vs NATS JetStream, Python vs Bun)

## Quick start (macOS)
```bash
git clone <this repo> && cd <repo>
./start.sh
```
`start.sh` installs whatever is missing, then opens the dashboard at http://127.0.0.1:8091:

| dependency | how | where |
|---|---|---|
| Xcode Command Line Tools | opens the macOS installer if missing (then re-run) | system |
| uv + Python 3.12 | astral.sh installer; uv fetches Python 3.12 and the packages | `~/.local/bin`, `.venv/` |
| Bun | bun.sh installer, then `bun install` | `~/.bun`, `bunserver/node_modules/` |
| Valkey 9.0.3 | built from the official source release | `bin/valkey-server` |
| NATS server 2.12.15 | official macOS release, SHA-256 verified | `bin/nats-server` |

Nothing is installed with Homebrew or sudo (the uv and Bun installers add their folder to your shell profile). `./start.sh --setup` only installs; `PORT=9000 ./start.sh` picks another
port. In the dashboard pick client counts, designs (A/B/C), runtimes (Python/Bun) and the C layout, then start a
sweep. The dashboard starts the brokers natively on demand (Valkey 127.0.0.1:6391, NATS 127.0.0.1:4224, monitor 8224,
logs in `results/brokers/`); they keep running after you stop it:
```bash
pkill -f "bin/valkey-server"; pkill -f "bin/nats-server"
```
Close heavy apps while running and compare numbers from the same machine: everything (load clients, publisher, app
server, brokers) runs on one Mac, so the numbers include contention between them. The tables below come from a
14-core MacBook; sweep ids refer to that machine's `results/`.

Load test for the "Decoupled Consumer Pool" spec: 50 workers, each running
`XREAD BLOCK 5000` over 100 stream keys with per-stream cursors, serving SSE from FastAPI.

## Layout
| file | role |
|---|---|
| `server.py` | FastAPI SSE server + consumer pool (spec-faithful; `WAKEUP=1` / `COALESCE=1` are opt-in mitigations) |
| `publisher.py` | simulated LLM: `XADD tok:<sid> * t s p` on a per-session timeline, multi-process |
| `loadclient.py` | simulated frontends: one SSE connection per session, stamps receipt time per token |
| `schedule.py` | deterministic session timelines (rate, think time, tool-call pauses, staggered arrivals) |
| `bunserver/server.ts` | Bun port of `server.py`: same three designs, env vars, endpoints and SSE format (`run.py --runtime bun`) |
| `run.py` | orchestrates one scenario, samples Valkey INFO + server stats each second, writes `results/<name>/result.json` |
| `dashboard.py`, `static/index.html` | web UI: starts sweeps, live view, charts, Python vs Bun comparison |
| `nats_setup.py` | creates / deletes the design C JetStream streams for each layout |
| `start.sh` | installs dependencies on macOS and starts the dashboard |
| `tools/` | `sweep_table.py` (markdown table of a sweep), `nats_layout_cost.py` (NATS profile per C layout) |

## Run
Valkey and NATS run **natively** (no container VM): `bin/valkey-server` (9.0.3) on 6391 and `bin/nats-server`
(2.12.15, JetStream, `GOMAXPROCS=4`) on 4224 / monitor 8224. `./start.sh --setup` installs them; the dashboard starts
them if they're down (logs in `results/brokers/`). Runs before 2026-11-22 08:30 used Podman containers on 6390 / 4223,
which put the Podman VM's user-mode network proxy (gvproxy) in every round trip.
```bash
ulimit -n 20000; bin/valkey-server --port 6391 --bind 127.0.0.1 --maxclients 10000 --save "" --appendonly no &
GOMAXPROCS=4 bin/nats-server -a 127.0.0.1 -p 4224 -m 8224 -js -sd results/brokers/natsjs &
uv sync
uv run python run.py --name steady-5k-5tps --sessions 5000 --rate 5 --tokens 60
uv run python run.py --name sparse --mode staggered --sessions 1500 --window 60 --rate 20 --tokens 40 --think 0 0.05 --pause 0.05 2 5 [--wakeup]
(cd bunserver && bun install)   # once, for --runtime bun
uv run python run.py --name bun-c-2500 --runtime bun --design nats --sessions 2500 --rate 10 --tokens 100
```

## Dashboard app
```bash
uv run python dashboard.py        # http://127.0.0.1:8091 (PORT=... to change); ./start.sh does this for you
```
* Starts a sweep over client counts × designs × runtimes (one `run.py` each) and starts the native brokers if they're down.
* **Live view:** session #0 streams into the page through the consumer pool, like any other client.
  Words that arrive >150 ms / >1 s late are tinted, and a rhythm strip shows clumped arrivals.
* Results by client count: latency p50/p75/p90/p95/p99, jank, CPU, per-session arrival strips, and a full table.
* Shows the system design diagram with the four failure points.

## Metrics
* **latency**: XADD time → time the client reads the SSE line (all processes share one clock).
* **extra_gap**: (client inter-token gap) − (publisher inter-token gap). This is jank that the system added.
* **burst**: share of tokens that arrived < 2 ms after the previous token of the same stream (tokens clumped together).
* **ttft_extra**: first token: XADD → client.
* Confounds are recorded too: publisher scheduling lag and client event-loop lag. Both stayed small in every run.

## Results (MacBook, 14 cores; Valkey 9.0.3 in podman VM; 1 uvicorn process)

### 5,000 concurrent clients, all streaming at once
| tok/s per stream | aggregate tok/s | latency p50 / p99 / max | tokens > 50 ms late | bursted | Valkey CPU avg | server CPU | max loop stall |
|---|---|---|---|---|---|---|---|
| 2  | 10k  | 7.7 / 17 / 31 ms | 0% | 0% | **69%** | 85% | 41 ms |
| 5  | 25k  | 45 / 210 / 305 ms | 8.3% | 0% | 32% | 88% | 158 ms |
| 10 | 50k  | **1.4 s / 2.7 s / 3.9 s** | 17% | **83%** | 18% | 84% (pegged) | 1.7 s |
| 20 | 100k | **7.0 s / 18 s / 20 s** | 3%* | **97%** | 12% | 88% (pegged) | 3.9 s |

\*At 20 tok/s nearly every token arrives in a burst (gap ≈ 0), so "late gap" undercounts. The latency column is the real signal.
Token loss was **0** in every run, and the Redis connection count stayed at 50 (+3 for publishers and the sampler).
Coalescing SSE writes (`--coalesce`) did not help: the bottleneck sits before the queue.

### Session churn: new sessions registered while workers are blocked
1,500 sessions arriving over 60 s, 20 tok/s, tool-call pauses of 2–5 s.
| | first-token extra delay p50 / p95 / max | sessions > 250 ms | sessions > 1 s |
|---|---|---|---|
| spec as written | 0.9 ms / **1.8 s** / **4.0 s** | **419 (28%)** | **194 (13%)** |
| + per-worker wake-up stream | 0.7 ms / 1.6 ms / 5.9 ms | 0 | 0 |

## Findings
1. **Jank confirmed, and it starts well below real LLM speeds.** At 5,000 clients, delivery is smooth only up to
   about 2 tok/s per stream. At 10 tok/s (LLMs usually stream 30–100) tokens arrive in clumps up to seconds late.
   The cause is feedback: the single event loop can't re-issue XREAD quickly enough, so XREAD returns batches
   of 1,000+ entries and the backlog grows (pub→worker latency p50 of 6.2 s at 20 tok/s).
2. **Each wake-up costs O(100) on both sides.** Valkey `commandstats`: XREAD **91 µs/call**, XADD **0.87 µs/call**.
   When traffic is sparse each XREAD returns about 1 token, so Valkey CPU *rises as load falls* (69% at 10k tok/s).
   The "< 15% CPU" criterion fails at every load level tested. The Python side pays the same price:
   it builds 200 arguments and parses each reply for every token.
3. **New sessions go unseen while a worker is blocked.** The spec gives no way to add a key to an XREAD
   that's already blocking. A new session waits until another stream on that worker gets a token, or until
   the 5 s timeout. That produced up to 4 s of extra first-token delay. Fix: a per-worker control stream inside
   the XREAD, with an XADD to it on register (+1 connection).
4. **Doesn't run on Redis/Valkey Cluster as specified.** A multi-key XREAD over arbitrary keys returns
   `CROSSSLOT Keys in request don't hash to the same slot`. Keys must share a hash tag per worker
   (`tok:{w07}:<sid>`), so the publisher must know the worker assignment before the first XADD. That also
   puts each worker's load on a single shard.
5. **redis-py 8 trap.** The default `socket_timeout` is 5 s, the same as `BLOCK 5000`. An idle XREAD then
   raises `TimeoutError` and the client reconnects. Set `socket_timeout > BLOCK`. (Fixed in `server.py`.
   The 20 tok/s run came before the fix; the bug only hits idle workers, so it didn't affect that run's numbers.)
6. **The parts of the spec that held:** zero token loss, no duplicates, and a stable connection count of 50 per instance.

## Design B: Pub/Sub notify + single-key XREAD (`--design pubsub`)
* Publisher: `XADD tok:<sid> *` and then `PUBLISH n:<sid> ""`, in the same pipeline (the entry exists before the nudge).
* Server (`NotifyHub` in `server.py`): one subscriber connection plus a 49-connection read pool (50 total).
  The registry maps each session to its queues, `last_id`, and in-flight/dirty flags.
  A notification triggers `XREAD COUNT 500 STREAMS tok:<sid> <last_id>`: one key, no BLOCK.
  At most one read is in flight per session; notifications that arrive during a read merge into one follow-up read.
  After SUBSCRIBE is confirmed, a catch-up read makes sure nothing published before the subscription is lost.
* Known gap: if the subscriber connection drops, every session needs a re-scan (not implemented).
* Batched mode (default, `NOTIFY_BATCH=1`), the group-commit pattern: a notification only marks the session pending.
  A flusher takes every pending session with no read in flight (up to `BATCH_MAX`=300) and sends their
  single-key XREADs in one pipeline, with up to `MAX_INFLIGHT`=4 pipelines at once. Whatever gets notified
  while batches are in flight becomes the next batch, so batch size follows load and there's no timer.
  `--pubsub-unbatched` (`NOTIFY_BATCH=0`) does one XREAD round trip per notification.

### A vs B (10 tok/s per stream, 60 tokens, one uvicorn process)
| clients | design | p50 | p75 | p90 | p99 | clumped | Valkey CPU | app CPU | lost |
|---|---|---|---|---|---|---|---|---|---|
| 1,000 | A pool   | 1.4 ms | 1.8 ms | 2.2 ms | 3.9 ms | 0% | 32% | 59% | 0 |
| 1,000 | B pubsub | 2.2 ms | 2.9 ms | 7.7 ms | 63 ms | 0.1% | 17% | 68% | 0 |
| 2,500 | A pool   | 23 ms | 27 ms | 33 ms | 46 ms | 0% | 30% | 84% | 0 |
| 2,500 | B pubsub | 727 ms | 1.5 s | 2.4 s | 4.5 s | 83% | 17% | 84% | 0 |
| 5,000 | A pool   | 1.1 s | 1.3 s | 1.5 s | 2.0 s | 73% | 14% | 68% | 0 |
| 5,000 | B pubsub | 3.5 s | 5.4 s | 7.1 s | 9.3 s | 96% | 16% | 89% | 0 |

B roughly halves Valkey CPU, because the per-wake 100-key re-registration is gone. But it saturates the Python
process sooner: every token costs one Pub/Sub message to parse, one task, and one separate XREAD round trip
through the pool. A instead batches many tokens into each XREAD reply.

### A vs batched B vs unbatched B (10 tok/s per stream, 60 tokens)
| clients | design | p50 | p75 | p90 | p99 | clumped | Valkey conns | Valkey CPU | app CPU | lost |
|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | A pool        | 1.4 ms | 1.9 ms | 2.6 ms | 5.4 ms | 0% | 51 | 32% | 59% | 0 |
| 1,000 | B batched     | 1.6 ms | 1.8 ms | 2.0 ms | 2.9 ms | 0% | 6 | 11% | 55% | 0 |
| 1,000 | B unbatched   | 2.2 ms | 2.9 ms | 7.7 ms | 63 ms | 0.1% | 51 | 17% | 68% | 0 |
| 2,500 | A pool        | 21 ms | 24 ms | 30 ms | 40 ms | 0% | 51 | 30% | 85% | 0 |
| 2,500 | B batched     | 145 ms | 206 ms | 260 ms | 368 ms | 38% | 6 | 10% | 75% | 0 |
| 2,500 | B unbatched   | 727 ms | 1.5 s | 2.4 s | 4.5 s | 83% | 51 | 17% | 84% | 0 |
| 5,000 | A pool        | 1.1 s | 1.3 s | 1.5 s | 2.1 s | 75% | 53 | 12% | 70% | 0 |
| 5,000 | B batched     | 2.4 s | 3.5 s | 4.2 s | 5.0 s | 95% | 8 | 12% | 78% | 0 |
| 5,000 | B unbatched   | 3.5 s | 5.4 s | 7.1 s | 9.3 s | 96% | 53 | 16% | 89% | 0 |

* Batching makes B **about 9× faster at p90 at 2,500 clients** and lets it **use only 6–8 Valkey connections**,
  because the read pool is almost idle.
* Batched B **wins at 1,000 clients** (better tail latency, a third of the Valkey CPU) but **loses to A from 2,500 up**.
  B still does more Python work per token: one Pub/Sub message to parse per token, plus one XREAD per session per
  batch, and each XREAD returns only about 1.7 tokens. A gets many sessions' tokens back from one XREAD reply.
  Both designs are capped by the single Python event loop, not by Valkey (Valkey CPU stays ≤ 32%).
* Raising the batch cap to 2,000 made things worse (p90 366 ms against 260 ms at 2,500 clients): bigger
  replies block the event loop for longer.

## Design C: NATS JetStream, one stream per session (`--design nats`)
* Originally run in a container (`nats:2.12-alpine -js -m 8222`, client port 4223, monitoring 8223); now native, see Run.
* `nats_setup.py`: the runner creates `TOK_<sid>` (subject `tok.<sid>`, memory storage, R1, limits retention) for
  every session before the run and deletes them afterwards. 5,000 streams: created in 1.8 s, deleted in 0.2 s.
* Publisher: `js.publish_async("tok.<sid>", "seq|pub_ns|word")`, then `publish_async_completed()` once per tick, so all PubAcks
  are back before the next tick.
* Server (`NatsHub`): one NATS connection. Each SSE client gets an **ordered push consumer**
  (`js.subscribe(..., ordered_consumer=True, deliver_policy=ALL)`): ephemeral, ack none, memory, R1, flow control and heartbeat.
  The server tracks each consumer's delivered sequence. The client library spots gaps and recreates the consumer from
  the next expected sequence. The app registry only maps a session to its subscription and queues.
* Broker metrics come from NATS `/varz` (`cpu` is process %, where one core = 100; `connections`).

### A vs batched B vs C (10 tok/s per stream, 60 tokens)
| clients | design | p50 | p75 | p90 | p99 | clumped | >50 ms late | broker conns | broker CPU | app CPU | lost |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | A pool    | 1.4 ms | 1.9 ms | 2.5 ms | 5.7 ms | 0% | 0% | 51 | 32% | 59% | 0 |
| 1,000 | B pubsub  | 1.5 ms | 1.7 ms | 1.9 ms | 3.0 ms | 0% | 0% | 6 | 11% | 54% | 0 |
| 1,000 | C nats    | 0.8 ms | 1.1 ms | 1.5 ms | 9.9 ms | 0% | 0% | 2 | 41% | 25% | 0 |
| 2,500 | A pool    | 24 ms | 33 ms | 53 ms | 110 ms | 0% | 2.2% | 51 | 30% | 84% | 0 |
| 2,500 | B pubsub  | 133 ms | 183 ms | 219 ms | 300 ms | 31% | 25% | 6 | 10% | 77% | 0 |
| 2,500 | C nats    | 5.4 ms | 12 ms | 28 ms | 89 ms | 0% | 1.5% | 2 | 69% | 50% | 0 |
| 5,000 | A pool    | 1.0 s | 1.2 s | 1.4 s | 1.9 s | 73% | 26% | 53 | 14% | 76% | 0 |
| 5,000 | B pubsub  | 2.4 s | 3.4 s | 4.2 s | 4.9 s | 94% | 5.6% | 8 | 13% | 80% | 0 |
| 5,000 | C nats    | 1.4 s | 2.0 s | 2.6 s | 2.8 s | 0% | 34% | 4 | 98% | 85% | 0 |

* **C is the best up to 2,500 clients**: lowest p50–p90, no clumping, half the app CPU of A, and 2 broker connections.
* **At 5,000 clients C falls behind but stays smooth**: words never clump (0%), but the stream steadily runs about 1.4–2.6 s
  behind. A has lower latency at 5,000 but arrives in clumps (73%). C's NATS server sat at about one full core (98%),
  and everything reaches the app over a single connection. That suggests the server-to-app delivery path is the limit
  (not confirmed).
* Every design is still bounded by one Python process; the next lever for all three is more app processes.

### Why C falls behind at 5,000 clients (diagnosis)
| check | result |
|---|---|
| nats-py receive path alone (`probe_nats_consume.py`: 5,000 ordered consumers, flood from a separate process, no SSE) | **110k msg/s, 9 µs/msg**, faster than A's batched XREAD path in the same probe (80k msg/s) |
| Full C run at 5,000 clients | only **~23k tok/s** delivered (50k needed), app at **~95% CPU**, publish → app p50 4.3 s |
| Server cProfile (`PROFILE_OUT=...`) | **654k `asyncio.sleep` calls from `nats/js/client.py: check_flow_control_response`**, plus 630k queue puts for 315k messages |
| Publisher alone (no consumers), 3 procs | keeps up: 6.4 s for 6 s nominal, p99 lag 276 ms. In the full run it lagged 3.8 s |

1. **The extra cost is per subscription, not per byte.** nats-py starts background tasks for every ordered consumer:
   a flow-control checker that wakes every 250 ms, a heartbeat checker, and a message-dispatch task with its own queue.
   5,000 clients means about 15,000 tasks and **about 20,000 wake-ups/s even with no traffic**, and each token goes through
   two queue hand-offs (nats-py's subscription queue, then the SSE queue). A uses 50 tasks.
2. **Flow control turns overload into steady lag.** When the app can't answer flow-control requests in time, NATS
   holds the messages in the streams and releases them at the rate the app can take them. Nothing is lost and nothing
   arrives in clumps (0%), but the lag keeps growing.
3. **The backpressure reaches the producer.** Publish acks slowed down, so the publisher fell 3.8 s behind
   (276 ms on its own). In production that would mean the LLM workers stall on `publish`.
4. NATS itself was not saturated (117–164% CPU out of 400% available in the 4-core podman VM).
5. Measurement fix: the NATS publisher now stamps each message when it is sent, not once per tick. With the old
   per-tick stamp, the time spent awaiting `publish_async` inside a large tick was counted as delivery latency.

### C: one stream per key vs one shared stream (10 tok/s, 60 tokens, corrected per-message timestamps)
| clients | layout | p50 | p90 | p99 | >50 ms late | NATS CPU | app CPU | tokens/s delivered | **producer lag p99** |
|---|---|---|---|---|---|---|---|---|---|
| 1,000 | per key | 0.8 ms | 1.1 ms | 4.0 ms | 0% | 38% | 26% | 10.0k | 2 ms |
| 1,000 | shared  | 0.8 ms | 1.5 ms | 62 ms | 0.9% | 53% | 28% | 10.1k | 31 ms |
| 2,500 | per key | 5.8 ms | 26 ms | 78 ms | 1.1% | 69% | 50% | 25.3k | 44 ms |
| 2,500 | shared  | 138 ms | 233 ms | 340 ms | 21% | 94% | 55% | 21.8k | 412 ms |
| 5,000 | per key | 1.9 s | 3.3 s | 3.6 s | 38% | 91% | 88% | 30.5k | 3.5 s |
| 5,000 | shared  | 508 ms | 762 ms | 881 ms | 39% | 110% | 55% | **14.5k** | **15.7 s** |

* **The shared stream is worse, not better.** At 2,500 clients p90 goes from 26 ms to 233 ms and NATS CPU from 69% to 94%.
  Every token now goes into one stream that 2,500–5,000 filtered consumers all read from. A CPU profile of nats-server
  (see below) confirms where the time goes.
* **The 5,000-client latency looks better only because the producer was throttled.** Delivered throughput halved
  (14.5k tokens/s against 30.5k), and the simulated LLM fell 15.7 s behind schedule. Latency is measured from publish,
  so time spent blocked before publishing is invisible. The table's "producer lag p99" column now shows it.
* The per-key layout's real bottleneck (nats-py's per-consumer tasks in the app) doesn't change with the stream
  layout: there are still 5,000 ordered consumers either way.

### Where nats-server spends CPU: profile at 2,500 clients (nats-server 2.12.15, `--profile`, 15 s mid-stream)
| | shared stream | stream per key |
|---|---|---|
| finding each consumer's next message (`memStore.LoadNextMsg`) | **71%** | 0.7% |
| ↳ scanning messages (`loadNextMsgLocked`: `ms.msgs[seq]` + `subjectsEqual`) | 48% | ~0 |
| ↳ releasing the stream's store lock (`RWMutex.Unlock`) | 21% | ~0 |
| writing to the network (`writeLoop`) | 3% | 55% |

A consumer filtered to `tok.<sid>` asks the store for its next message from its own position. The memory store's
per-subject index only holds each subject's first and last sequence, so it checks every message from that position
until the subject matches ([memstore.go:1859-1922](https://github.com/nats-io/nats-server/blob/v2.12.15/server/memstore.go#L1859-L1922)).
With all sessions interleaved in one stream, each delivery steps past the other sessions' messages while holding the
stream's store lock. In per-key streams the next message is simply the next one. A single consumer on `tok.>` would
match on the first message it checks ([memstore.go:1880](https://github.com/nats-io/nats-server/blob/v2.12.15/server/memstore.go#L1880)).

## Python vs Bun app server (10 tok/s, 100 tokens, sweeps `20261122-071935` and `20261122-072629`)
Same broker, publisher, load clients and schedule; only the app server changes (`run.py --runtime python|bun`).
Bun: `bunserver/server.ts`, Bun 1.4.4, `ioredis` 6, `nats` 2.29 (same ordered-consumer settings as nats-py).

| clients | design | runtime | p50 | p90 | p99 | >100 ms late | clumped | broker CPU | app CPU | loop stall max | producer lag p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | A | Python | 1.6 ms | 2.9 ms | 6.3 ms | 0% | 0% | 39% | 65% | 6 ms | 3 ms |
| 1,000 | A | Bun | 0.8 ms | 1.4 ms | 2.4 ms | 0% | 0% | 33% | 27% | 5 ms | 2 ms |
| 1,000 | B | Python | 1.4 ms | 1.8 ms | 2.8 ms | 0% | 0% | 14% | 65% | 31 ms | 1 ms |
| 1,000 | B | Bun | 0.8 ms | 1.0 ms | 2.6 ms | 0% | 0% | 14% | 17% | 4 ms | 1 ms |
| 2,500 | A | Python | 21 ms | 31 ms | 49 ms | 0% | 0% | 34% | 89% | 56 ms | 4 ms |
| 2,500 | A | Bun | 4.6 ms | 7.8 ms | 17 ms | 0% | 0% | 71% | 50% | 3 ms | 11 ms |
| 2,500 | B | Python | 136 ms | 233 ms | 303 ms | 8.2% | 33% | 12% | 83% | 101 ms | 2 ms |
| 2,500 | B | Bun | 1.2 ms | 1.6 ms | 3.2 ms | 0% | 0% | 16% | 27% | 3 ms | 2 ms |
| 5,000 | A | Python | 1.2 s | 1.8 s | 2.4 s | 19% | 78% | 16% | 84% | 1.6 s | 3 ms |
| 5,000 | A | Bun | 9.0 ms | 12 ms | 17 ms | 0% | 0% | 77% | 60% | 6 ms | 8 ms |
| 5,000 | B | Python | 3.6 s | 6.3 s | 7.5 s | 3.9% | 96% | 15% | 90% | 444 ms | 4 ms |
| 5,000 | B | Bun | 1.8 ms | 2.8 ms | 8.2 ms | 0% | 0% | 31% | 46% | 8 ms | 3 ms |
| 2,500 | C shared | Python | 129 ms | 221 ms | 331 ms | 7.8% | 0.2% | 91% | 58% | 140 ms | 521 ms |
| 2,500 | C shared | Bun | 98 ms | 147 ms | 198 ms | 1.1% | 0% | 97% | 20% | 18 ms | 698 ms |
| 5,000 | C shared | Python | 497 ms | 741 ms | 970 ms | 36% | 0.1% | 115% | 54% | 306 ms | **26.5 s** |
| 5,000 | C shared | Bun | 402 ms | 571 ms | 850 ms | 26% | 0% | 114% | 13% | 34 ms | **26.8 s** |
| 2,500 | C per key | Python | 3.4 ms | 18 ms | 72 ms | 0% | – | 75% | 53% | 92 ms | 51 ms |
| 2,500 | C per key | Bun | 2.3 ms | 6.3 ms | 34 ms | 0% | – | 70% | 24% | 2 ms | 40 ms |
| 5,000 | C per key | Python | 3.5 s | 5.6 s | 6.1 s | 30% | – | 76% | 91% | 390 ms | 4.0 s |
| 5,000 | C per key | Bun | 73 ms | 138 ms | 354 ms | 3.2% | – | 113% | 35% | 8 ms | **5.5 s** |

No tokens were lost or duplicated in any run.

* **The jank in A and B came from the Python app server, not from Valkey.** With Bun, A at 5,000 clients goes from p90 1.8 s
  (78% of words clumped) to 12 ms, and B from 6.3 s to 2.8 ms. Bun's app CPU stays at 46–60% at 5,000 clients.
* **A's cost moves to Valkey.** A faster app re-issues the 100-key `XREAD BLOCK` sooner, so each call returns fewer
  tokens and there are more calls: Valkey CPU goes from 16% to 77% at 5,000 clients. That misses the spec's
  "Redis CPU < 15%" target. B under Bun stays at 31% with 8 broker connections.
* **C on the shared stream is limited by nats-server under both runtimes.** NATS sits at ~114% CPU and the publisher
  falls 26.5–26.8 s behind, so neither runtime can deliver 50k tokens/s (see the profile above).
* **C per key gains the most latency from Bun (p50 3.5 s → 73 ms at 5,000), but NATS is the next limit.** NATS CPU rises
  to 113% and the publisher falls 5.5 s behind its schedule, so the latency figures understate the user-visible delay.

## C with NATS in Podman vs native (5,000 clients, 10 tok/s, 100 tokens)
The same nats-server v2.12.15, built from source and run natively on macOS with `GOMAXPROCS=4` to match the Podman
VM's 4 cores (`--nats-url nats://127.0.0.1:4224 --nats-monitor http://127.0.0.1:8224`). The publisher now records how
long each tick waits for PubAcks (`ack_wait_ms` in `pub_*.json`).

| layout | app | NATS | p50 | p90 | p99 | >100 ms late | NATS CPU | app CPU | peak tok/s | ack wait p50 / p99 per tick | producer lag p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| per key | Bun | Podman | 68 ms | 126 ms | 193 ms | 1.6% | 104% | 37% | 40.0k | 115 ms / 220–300 ms | 4.1 s |
| per key | Bun | **native** | **0.24 ms** | **0.58 ms** | **13 ms** | 0% | 157% | 53% | **51.2k** | 0.2 ms / 1 ms | **13 ms** |
| per key | Python | native | 4.7 s | 7.7 s | 8.2 s | 31% | 86% | 93% | 35.5k | 0.2 ms / – | 12 ms |
| shared | Bun | native | 320 ms | 408 ms | 587 ms | 16% | 111% | 14% | 20.0k | 0.25 ms / 430–515 ms | 21.8 s |
| shared | Python | native | 397 ms | 595 ms | 729 ms | 28% | 112% | 59% | 23.4k | 0.2 ms / – | 21.8 s |

* **Per key with Podman: the publisher's lag came from the Podman VM network path, not from NATS.** With NATS in the VM,
  acks took ~115 ms per tick, but only while 5,000 consumers were receiving (2.7 ms with publishers alone). NATS
  showed no stalls, slow consumers or output backlog. Natively, acks take 0.2 ms and the publisher stays on schedule.
* **Per key, native NATS, Bun app: the full 50k tokens/s are delivered with p99 13 ms.** This is the only C
  configuration that keeps up at 5,000 clients.
* **Per key, native NATS, Python app: the app is the bottleneck.** The publisher is on time (12 ms) but the app sits
  at 93% CPU and p50 is 4.7 s.
* **Shared stream: limited inside nats-server, wherever it runs.** Delivery tops out at 20–23k tokens/s, and the
  ticks that carry most tokens wait ~0.5 s for acks (consistent with the store-lock scan in the profile above).
* Valkey (designs A/B) still runs in Podman, so those numbers include the same VM network path.

## A and B with Valkey in Podman vs native (5,000 clients, 10 tok/s, 100 tokens)
Valkey 9.0.3 built from source and run natively on port 6391 (`--redis-url redis://127.0.0.1:6391`, same
`--maxclients 10000 --save "" --appendonly no`). One difference: the macOS build uses libc malloc, the container jemalloc.

| design | app | Valkey | p50 | p90 | p99 | clumped | Valkey CPU | app CPU | producer lag p99 |
|---|---|---|---|---|---|---|---|---|---|
| A | Python | Podman | 1.2 s | 1.8 s | 2.4 s | 78% | 16% | 84% | 3 ms |
| A | Python | native | 1.1 s | 1.6 s | 2.1 s | 76% | 21% | 76% | 1 ms |
| A | Bun | Podman | 9.0 ms | 12 ms | 17 ms | 0% | 77% | 60% | 8 ms |
| A | Bun | native | 5.4 ms | 7.9 ms | 9.9 ms | 0% | 89% | 67% | 4 ms |
| B | Python | Podman | 3.6 s | 6.3 s | 7.5 s | 96% | 15% | 90% | 4 ms |
| B | Python | native | 3.4 s | 6.1 s | 7.3 s | 96% | 22% | 91% | 2 ms |
| B | Bun | Podman | 1.8 ms | 2.8 ms | 8.2 ms | 0% | 31% | 46% | 3 ms |
| B | Bun | native | 0.26 ms | 0.44 ms | 2.2 ms | 0% | 48% | 60% | 1 ms |

* **Unlike NATS, Valkey in Podman wasn't the bottleneck.** Python results barely move natively (the app is still at
  76–91% CPU). With Bun, native shaves a few milliseconds; the publisher is on schedule either way.
* Valkey CPU reads higher natively; that is measured on a different OS (macOS host vs the Linux VM), so compare it
  within a column, not across.

### Like-for-like at 5,000 clients: everything native, Bun app
| design | p50 | p90 | p99 | broker CPU | broker conns | producer lag p99 |
|---|---|---|---|---|---|---|
| A · consumer pool (Valkey) | 5.4 ms | 7.9 ms | 9.9 ms | 89% | 53 | 4 ms |
| B · pub/sub notify (Valkey) | **0.26 ms** | **0.44 ms** | **2.2 ms** | 48% | 8 | 1 ms |
| C · JetStream, stream per key | 0.24 ms | 0.58 ms | 13 ms | 157% | 4 | 13 ms |
| C · JetStream, shared stream | 320 ms | 408 ms | 587 ms | 111% | 4 | 21.8 s |

## C default is now one stream per key (sweep `20261122-082101`, NATS in Podman, 10 tok/s, 100 tokens)
`--nats-stream`, `NATS_STREAM`, the dashboard and `nats_setup.py` all default to `per_key`; the shared stream is the
"C: one shared stream" option. Sweeps saved before the option existed have no `c_stream` and were per key.

| clients | app | p50 | p90 | p99 | >100 ms late | NATS CPU | app CPU | peak tok/s | ack wait p50 | producer lag p99 |
|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | Python | 0.77 ms | 1.1 ms | 2.5 ms | 0% | 40% | 27% | 10.0k | 0.7 ms | 2 ms |
| 1,000 | Bun | 0.71 ms | 1.1 ms | 6.2 ms | 0% | 43% | 14% | 10.1k | 0.7 ms | 4 ms |
| 2,500 | Python | 6.1 ms | 28 ms | 97 ms | 0.1% | 77% | 53% | 26.9k | 4.5 ms | 64 ms |
| 2,500 | Bun | 4.2 ms | 22 ms | 49 ms | 0% | 74% | 26% | 25.8k | 3.5 ms | 54 ms |
| 5,000 | Python | 3.7 s | 6.3 s | 6.7 s | 30% | 75% | 93% | 33.4k | 110 ms | 3.5 s |
| 5,000 | Bun | 69 ms | 127 ms | 269 ms | 2.1% | 108% | 36% | 39.5k | 121 ms | 4.2 s |

At 5,000 clients the publisher falls behind under both runtimes because of the Podman VM network path (ack wait
~110–120 ms per tick); with NATS native, Bun per key gives p99 13 ms and the producer stays on time (see above).

## Decision run: everything native (sweep `20261122-083150`, repeats `20261122-083809`, `20261122-083912`)
Valkey 9.0.3 and NATS 2.12.15 (JetStream, memory, R1, `GOMAXPROCS=4`) native on the Mac; one app process; 10 tok/s
per stream, 100 tokens, all sessions streaming at once. C = one stream per key. **No tokens lost or duplicated in any
of the 24 runs; the publisher stayed within 8 ms of its schedule in every run**, so latency figures aren't hiding
backpressure.

| clients | design | app | p50 | p90 | p99 | max | clumped | broker CPU | broker conns | app CPU |
|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | A | Python | 0.33 ms | 0.60 ms | 1.1 ms | 12 ms | 0% | 34% | 51 | 64% |
| 1,000 | A | Bun | 0.15 ms | 0.25 ms | 0.48 ms | 4.5 ms | 0% | 32% | 51 | 23% |
| 1,000 | B | Python | 0.62 ms | 0.92 ms | 1.3 ms | 8.6 ms | 0% | 15% | 6 | 72% |
| 1,000 | B | Bun | 0.13 ms | 0.20 ms | 0.47 ms | 8.1 ms | 0% | 15% | 6 | 21% |
| 1,000 | C | Python | 0.19 ms | 0.27 ms | 0.50 ms | 10 ms | 0% | 39% | 2 | 32% |
| 1,000 | C | Bun | 0.13 ms | 0.18 ms | 0.37 ms | 2.5 ms | 0% | 39% | 2 | 15% |
| 2,500 | A | Python | 17 ms | 21 ms | 32 ms | 53 ms | 0% | 33% | 51 | 90% |
| 2,500 | A | Bun | 1.4 ms | 2.4 ms | 4.8 ms | 23 ms | 0% | 82% | 51 | 54% |
| 2,500 | B | Python | 133 ms | 224 ms | 293 ms | 341 ms | 32% | 16% | 6 | 89% |
| 2,500 | B | Bun | 0.22 ms | 0.33 ms | 1.1 ms | 9.6 ms | 0% | 21% | 6 | 30% |
| 2,500 | C | Python | 0.33 ms | 0.59 ms | 46 ms | 115 ms | 0% | 76% | 2 | 60% |
| 2,500 | C | Bun | 0.19 ms | 0.28 ms | 0.82 ms | 9.3 ms | 0% | 75% | 2 | 29% |
| 5,000 | A | Python | 1.1 s | 1.5 s | 2.2 s | 3.0 s | 76% | 21% | 53 | 75% |
| 5,000 | A | Bun | 5.5 ms | 8.0 ms | 10 ms | 16 ms | 0% | 89% | 53 | 69% |
| 5,000 | B | Python | 3.4 s | 6.0 s | 7.2 s | 7.9 s | 96% | 21% | 8 | 85% |
| 5,000 | B | Bun | 0.24 ms | 0.36 ms | 1.6 ms | 11 ms | 0% | 48% | 8 | 59% |
| 5,000 | C | Python | 4.0 s | 6.5 s | 7.1 s | 7.2 s | 0% | 86% | 4 | 93% |
| 5,000 | C | Bun | 0.21 ms | 0.33 ms | 5.1 ms | 33 ms | 0% | 155% | 4 | 53% |

Broker conns include the publisher connections (3 at 5,000 clients, 1 below). Broker CPU is % of one core:
Valkey is single-threaded (100% = its ceiling); NATS here may use up to 400%.

**Repeatability at 5,000 clients, Bun app (3 passes):** A p99 8.0–10.2 ms, Valkey 89%; B p99 1.5–1.7 ms, Valkey 48%;
C p99 4.3–8.0 ms (max 22–41 ms), NATS 155–169%. p50 was identical across passes for B and C.

* **Python app server: the jank is real.** At 5,000 clients every design on Python delivers multi-second delays
  (A 1.5 s p90, B 6.0 s, C 6.5 s) with the app at 75–93% CPU. That's the "jacky" streaming the original suspicion was about.
* **Bun app server: all three designs keep up with 50k tokens/s at 5,000 clients.**
* **B (pub/sub notify + single-key XREAD) has the best tail and the most broker headroom:** p99 ~1.6 ms with Valkey
  at 48% of its single core and 8 connections.
* **C (JetStream, stream per key) matches B at the median but has a longer tail** (p99 4–8 ms, max up to 41 ms) and
  uses ~1.6 cores of NATS.
* **A (the spec's consumer pool) works on Bun but leaves Valkey near its ceiling** (89% of a single-threaded core)
  and needs 50 connections; it also can't run on Valkey cluster without hash tags (CROSSSLOT).

**Not covered by these runs:** a network between app and broker (everything was on one Mac over loopback),
broker clustering/replication (Valkey had no persistence; JetStream was memory storage, one replica), more than
one app process, failure and reconnect behaviour, and bursty or staggered arrivals at this scale.

## Why NATS per key costs more than Valkey B (native, Bun app, 5,000 clients)
Measured during the same 5,000-client load (`results/cost/`), nats-server 2.12.15 and Valkey 9.0.3 both native.

| per token delivered | NATS (C, per key) | Valkey (B) |
|---|---|---|
| broker messages / commands | 1.05 in + 2.06 out (publish; delivery + PubAck) | 3.06 commands (XADD, PUBLISH, XREAD) |
| bytes | 36 in + 77 out | 224 in + 182 out |
| broker CPU | 155–169% (4 cores) | 48% (1 thread) |
| broker threads of work | 20,031 goroutines | 1 event-loop thread |

**NATS CPU profile** (8 s mid-run): 46% `writev` socket writes, 28% Go scheduler parking/waking goroutines (18% in
`kevent`), 8% socket reads, ~10% OS threads sleeping/waking; storing, consumer logic and routing together < 5%.
GC is not the tail: 33 GC cycles, longest stop-the-world pause 0.43 ms.

**Goroutines:** 4 per session, started for every stream and consumer: the stream's `internalLoop`
([stream.go:7020](https://github.com/nats-io/nats-server/blob/v2.12.15/server/stream.go#L7020)) and `signalConsumersLoop`
([stream.go:857](https://github.com/nats-io/nats-server/blob/v2.12.15/server/stream.go#L857)), the consumer's
`loopAndGatherMsgs` and `processInboundAcks` ([consumer.go:1656-1665](https://github.com/nats-io/nats-server/blob/v2.12.15/server/consumer.go#L1656-L1665)),
even though these consumers use ack none.

* Each session's stream and consumer see only 10 messages a second, so every token wakes goroutines that were asleep:
  the stream loop stores it and sends the PubAck (waking the publisher connection's writer), the signal loop wakes the
  consumer, the consumer hands the delivery back through the stream loop, and that wakes the app connection's writer.
  Nothing batches, so the CPU goes to wake-ups and small socket writes rather than to JetStream work.
* Valkey B does more commands and more bytes per token, but in bulk: the publisher pipelines a tick's XADD+PUBLISH
  pairs and the app pipelines up to 300 XREADs per round trip, so one read and one write syscall on Valkey's single
  thread cover hundreds of commands.
* **More cores shorten NATS's tail but don't close the gap:** with `GOMAXPROCS=14`, C's p99 was 4.3 ms, p99.9 10 ms,
  max 17 ms (NATS 192% CPU), against 4.3–8.0 / 14–22 / 22–41 ms on 4 cores. B: p99 1.5–1.7, p99.9 5.5–7.8, max 9–11 ms.
* This is a fit issue with the pattern (thousands of tiny, independent JetStream consumers on one connection), not a
  NATS defect. Fewer, busier consumers (e.g. one consumer per app process on a `tok.>` stream, routing in memory)
  would batch naturally; not yet measured.
* Not measured: Linux (Go's network poller uses epoll there, kqueue on macOS), and NATS clustering/replication.

## C grouped: one stream + one consumer per 100 keys (`--nats-stream grouped`)
**This is now the default C layout** (`run.py`, `server.py`, `bunserver/server.ts`, `nats_setup.py` and the
dashboard). Use `--nats-stream per_key` or `single` for the other layouts. The decision-run table above was measured
with per key.
The NATS analogue of design A's 100 keys per worker. `nats_setup.py` creates stream `TOK_G<g>` capturing the 100
subjects `tok.<g*100>` … `tok.<g*100+99>` (50 streams at 5,000 sessions; the publisher is unchanged). The app holds
ONE ordered push consumer per group (`tok.>` filter, deliver ALL), created when the group's first client connects
and dropped when its last one leaves, and routes each message to its session by subject. Each session keeps the
tokens already delivered so a client that joins after its group consumer has passed them still gets them
(`NatsGroupHub` in `server.py` and `bunserver/server.ts`). Dashboard: "C layout" select.

**Sweep `20261122-100741` (native, 10 tok/s, 100 tokens; B run in the same sweep). No loss in any run.**

| clients | design | app | p50 | p90 | p99 | p99.9 | max | broker CPU | app CPU |
|---|---|---|---|---|---|---|---|---|---|
| 1,000 | C grouped | Bun | 0.12 | 0.17 | 0.34 | 1.5 | 2.9 | 35% | 15% |
| 1,000 | B | Bun | 0.14 | 0.21 | 0.42 | 1.0 | 3.9 | 16% | 21% |
| 2,500 | C grouped | Bun | 0.18 | 0.28 | 0.77 | 2.9 | 11 | 66% | 27% |
| 2,500 | B | Bun | 0.23 | 0.38 | 1.4 | 8.0 | 10 | 21% | 30% |
| 5,000 | C grouped | Bun | 0.23 | 0.50 | 3.8 | 12 | 27 | 141% | 53% |
| 5,000 | B | Bun | 0.29 | 0.68 | 2.3 | 5.1 | 7.8 | 47% | 61% |
| 1,000 | C grouped | Python | 0.18 | 0.27 | 2.1 | 40 | 47 | 35% | 31% |
| 2,500 | C grouped | Python | 0.32 | 2.2 | 93 | 121 | 133 | 69% | 63% |
| 5,000 | C grouped | Python | 1,088 | 2,060 | 2,249 | 2,272 | 2,287 | 104% | 88% |

(ms; broker CPU = % of one core, NATS on `GOMAXPROCS=4`.)

**Back to back with NATS profiled, Bun app, 5,000 clients** (`tools/nats_layout_cost.py grouped per_key grouped`):

| | grouped (run 1) | per key | grouped (run 2) |
|---|---|---|---|
| p99 / p99.9 / max | 1.3 / 5.7 / 9.9 ms | 5.8 / 21 / 28 ms | 1.5 / 5.0 / 9.1 ms |
| NATS CPU avg | 138% | 157% | 140% |
| NATS goroutines | 231 | 20,031 | 231 |
| msgs in / out | 510k / 1,015k | 525k / 1,031k | 510k / 1,015k |
| NATS CPU in `writev` (client writeLoop) | 42% | 45% | – |
| NATS CPU in `kevent` | 23% | 18% | – |

What grouping changes, measured:
- **Goroutines 20,031 → 231**, and the tail at 5,000 clients drops to B's range: p99 1.3–3.8 ms across three runs
  (per key: 4.3–8.0 ms), max 9–27 ms (per key: 22–41 ms).
- **NATS CPU only drops about 12%** (157% → 138–141%). Messages through the server are the same (one publish in,
  one delivery + one PubAck out per token), and the profile is still dominated by socket I/O: `writev` from the
  client write loop and `kevent`. JetStream's own code stays under 5%. So the per-consumer goroutines were the
  source of the *tail*, not most of the *CPU*.
- Python improves (5,000: p90 2.1 s vs 6.5 s per key) but still can't keep up; the app runtime is still the limit there.
- Cost: the app holds each group's delivered tokens in memory while any client of the group is connected, and a
  group consumer delivers tokens for sessions nobody is watching on this app instance. With several app instances,
  each group would need to land on one instance (or every instance pays for whole groups), the same routing problem
  design A has.
