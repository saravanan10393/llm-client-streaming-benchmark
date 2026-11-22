# Design C history: NATS JetStream

> Environment notes: runs before 2026-11-22 08:30 had Valkey and NATS in Podman containers (4-vCPU VM, with the
> VM's user-mode network proxy in every round trip); later runs are native on the Mac. Unless a table says otherwise,
> 10 tokens/s per stream, all sessions streaming at once, one app process, everything on one 14-core MacBook.
> Sections are in the order the experiments were run; the current summary is in the [main README](../../README.md).

Layouts tried, in order: one stream per session (per key), one shared stream, back to per key, then one stream +
one consumer per 100 sessions (grouped, the current default).

## First version: one stream per session (`--design nats`)
* Originally run in a container (`nats:2.12-alpine -js -m 8222`, client port 4223, monitoring 8223); now native, see [methodology](../methodology.md#run).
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
| clients | runtime | design | p50 | p75 | p90 | p99 | clumped | >50 ms late | broker conns | broker CPU | app CPU | lost |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | Python | A pool    | 1.4 ms | 1.9 ms | 2.5 ms | 5.7 ms | 0% | 0% | 51 | 32% | 59% | 0 |
| 1,000 | Python | B pubsub  | 1.5 ms | 1.7 ms | 1.9 ms | 3.0 ms | 0% | 0% | 6 | 11% | 54% | 0 |
| 1,000 | Python | C nats    | 0.8 ms | 1.1 ms | 1.5 ms | 9.9 ms | 0% | 0% | 2 | 41% | 25% | 0 |
| 2,500 | Python | A pool    | 24 ms | 33 ms | 53 ms | 110 ms | 0% | 2.2% | 51 | 30% | 84% | 0 |
| 2,500 | Python | B pubsub  | 133 ms | 183 ms | 219 ms | 300 ms | 31% | 25% | 6 | 10% | 77% | 0 |
| 2,500 | Python | C nats    | 5.4 ms | 12 ms | 28 ms | 89 ms | 0% | 1.5% | 2 | 69% | 50% | 0 |
| 5,000 | Python | A pool    | 1.0 s | 1.2 s | 1.4 s | 1.9 s | 73% | 26% | 53 | 14% | 76% | 0 |
| 5,000 | Python | B pubsub  | 2.4 s | 3.4 s | 4.2 s | 4.9 s | 94% | 5.6% | 8 | 13% | 80% | 0 |
| 5,000 | Python | C nats    | 1.4 s | 2.0 s | 2.6 s | 2.8 s | 0% | 34% | 4 | 98% | 85% | 0 |

* **C is the best up to 2,500 clients**: lowest p50–p90, no clumping, half the app CPU of A, and 2 broker connections.
* **At 5,000 clients C falls behind but stays smooth**: words never clump (0%), but the stream steadily runs about 1.4–2.6 s
  behind. A has lower latency at 5,000 but arrives in clumps (73%). C's NATS server sat at about one full core (98%),
  and everything reaches the app over a single connection. That suggests the server-to-app delivery path is the limit
  (not confirmed).
* Every design is still bounded by one Python process; the next lever for all three is more app processes.

### Why C falls behind at 5,000 clients (diagnosis)
| check | runtime | result |
|---|---|---|
| nats-py receive path alone (`probe_nats_consume.py`: 5,000 ordered consumers, flood from a separate process, no SSE) | Python | **110k msg/s, 9 µs/msg**, faster than A's batched XREAD path in the same probe (80k msg/s) |
| Full C run at 5,000 clients | Python | only **~23k tok/s** delivered (50k needed), app at **~95% CPU**, publish → app p50 4.3 s |
| Server cProfile (`PROFILE_OUT=...`) | Python | **654k `asyncio.sleep` calls from `nats/js/client.py: check_flow_control_response`**, plus 630k queue puts for 315k messages |
| Publisher alone (no consumers), 3 procs | Python | keeps up: 6.4 s for 6 s nominal, p99 lag 276 ms. In the full run it lagged 3.8 s |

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
| clients | runtime | layout | p50 | p90 | p99 | >50 ms late | NATS CPU | app CPU | tokens/s delivered | **producer lag p99** |
|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | Python | per key | 0.8 ms | 1.1 ms | 4.0 ms | 0% | 38% | 26% | 10.0k | 2 ms |
| 1,000 | Python | shared  | 0.8 ms | 1.5 ms | 62 ms | 0.9% | 53% | 28% | 10.1k | 31 ms |
| 2,500 | Python | per key | 5.8 ms | 26 ms | 78 ms | 1.1% | 69% | 50% | 25.3k | 44 ms |
| 2,500 | Python | shared  | 138 ms | 233 ms | 340 ms | 21% | 94% | 55% | 21.8k | 412 ms |
| 5,000 | Python | per key | 1.9 s | 3.3 s | 3.6 s | 38% | 91% | 88% | 30.5k | 3.5 s |
| 5,000 | Python | shared  | 508 ms | 762 ms | 881 ms | 39% | 110% | 55% | **14.5k** | **15.7 s** |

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
| app runtime | Python | Python |

A consumer filtered to `tok.<sid>` asks the store for its next message from its own position. The memory store's
per-subject index only holds each subject's first and last sequence, so it checks every message from that position
until the subject matches ([memstore.go:1859-1922](https://github.com/nats-io/nats-server/blob/v2.12.15/server/memstore.go#L1859-L1922)).
With all sessions interleaved in one stream, each delivery steps past the other sessions' messages while holding the
stream's store lock. In per-key streams the next message is simply the next one. A single consumer on `tok.>` would
match on the first message it checks ([memstore.go:1880](https://github.com/nats-io/nats-server/blob/v2.12.15/server/memstore.go#L1880)).

## C with NATS in Podman vs native (5,000 clients, 10 tok/s, 100 tokens)
The same nats-server v2.12.15, built from source and run natively on macOS with `GOMAXPROCS=4` to match the Podman
VM's 4 cores (`--nats-url nats://127.0.0.1:4224 --nats-monitor http://127.0.0.1:8224`). The publisher now records how
long each tick waits for PubAcks (`ack_wait_ms` in `pub_*.json`).

| layout | runtime | NATS | p50 | p90 | p99 | >100 ms late | NATS CPU | app CPU | peak tok/s | ack wait p50 / p99 per tick | producer lag p99 |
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

## C default is now one stream per key (sweep `20261122-082101`, NATS in Podman, 10 tok/s, 100 tokens)
`--nats-stream`, `NATS_STREAM`, the dashboard and `nats_setup.py` all default to `per_key`; the shared stream is the
"C: one shared stream" option. Sweeps saved before the option existed have no `c_stream` and were per key.

| clients | runtime | p50 | p90 | p99 | >100 ms late | NATS CPU | app CPU | peak tok/s | ack wait p50 | producer lag p99 |
|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | Python | 0.77 ms | 1.1 ms | 2.5 ms | 0% | 40% | 27% | 10.0k | 0.7 ms | 2 ms |
| 1,000 | Bun | 0.71 ms | 1.1 ms | 6.2 ms | 0% | 43% | 14% | 10.1k | 0.7 ms | 4 ms |
| 2,500 | Python | 6.1 ms | 28 ms | 97 ms | 0.1% | 77% | 53% | 26.9k | 4.5 ms | 64 ms |
| 2,500 | Bun | 4.2 ms | 22 ms | 49 ms | 0% | 74% | 26% | 25.8k | 3.5 ms | 54 ms |
| 5,000 | Python | 3.7 s | 6.3 s | 6.7 s | 30% | 75% | 93% | 33.4k | 110 ms | 3.5 s |
| 5,000 | Bun | 69 ms | 127 ms | 269 ms | 2.1% | 108% | 36% | 39.5k | 121 ms | 4.2 s |

At 5,000 clients the publisher falls behind under both runtimes because of the Podman VM network path (ack wait
~110–120 ms per tick); with NATS native, Bun per key gives p99 13 ms and the producer stays on time (see above).

## Why NATS per key costs more than Valkey B (native, Bun app, 5,000 clients)
Measured during the same 5,000-client load (`results/cost/`), nats-server 2.12.15 and Valkey 9.0.3 both native.

| per token delivered | NATS (C, per key) | Valkey (B) |
|---|---|---|
| broker messages / commands | 1.05 in + 2.06 out (publish; delivery + PubAck) | 3.06 commands (XADD, PUBLISH, XREAD) |
| bytes | 36 in + 77 out | 224 in + 182 out |
| broker CPU | 155–169% (4 cores) | 48% (1 thread) |
| broker threads of work | 20,031 goroutines | 1 event-loop thread |
| app runtime | Bun | Bun |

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

| clients | design | runtime | p50 | p90 | p99 | p99.9 | max | broker CPU | app CPU |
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
| app runtime | Bun | Bun | Bun |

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
