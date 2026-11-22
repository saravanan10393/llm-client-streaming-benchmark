# LLM token streaming benchmark

How should an app server fan LLM tokens out to thousands of browser clients over SSE without the text arriving
in jerky clumps? This repo load-tests three designs, each with a Python (FastAPI) and a Bun app server, on one Mac.

A simulated LLM publishes 10 tokens/s for every session; simulated browsers read them over SSE and record when each
token arrives. Latency is publish → browser. No token was lost or duplicated in any run.

## Quick start (macOS)
```bash
git clone https://github.com/saravanan10393/llm-client-streaming-benchmark.git && cd llm-client-streaming-benchmark
```
```bash
./start.sh
```
`start.sh` installs anything missing (Xcode Command Line Tools, uv + Python 3.12, Bun, Valkey 9.0.3 built from
source, NATS server 2.12.15 official build) into the repo or your home folder, without Homebrew or sudo, then opens
the dashboard at http://127.0.0.1:8091. Pick client counts, designs, runtimes and start a sweep; the dashboard starts
Valkey and NATS natively on demand. Stop the brokers afterwards with
`pkill -f "bin/valkey-server"; pkill -f "bin/nats-server"`.

Everything (load clients, publisher, app server, brokers) runs on one machine, so compare numbers taken on the same
Mac. Details: [docs/methodology.md](docs/methodology.md).

## The three designs

### Design A: consumer pool (Valkey Streams)
Every session's tokens go to a Valkey stream `tok:<sid>`. The app runs 50 workers; each runs `XREAD BLOCK` over the
100 stream keys it owns and pushes what it reads to those sessions' SSE queues.
- **+** Few connections (50 per app), reads many sessions' tokens per call.
- **−** Every wake-up re-sends all 100 keys, so Valkey does the most work of the three (89% of its single core at
  5,000 clients on Bun). New sessions aren't seen until the blocked worker wakes (fixed with a per-worker wake-up
  stream). On Valkey Cluster the 100 keys must share a hash tag, or `XREAD` fails with CROSSSLOT.

History: [docs/history/design-a-consumer-pool.md](docs/history/design-a-consumer-pool.md)

### Design B: Pub/Sub notify + single-key XREAD (Valkey)
The publisher does `XADD tok:<sid>` and `PUBLISH n:<sid>` in one pipeline. The app subscribes to each session's
channel; a notification marks the session pending, and pending sessions are read with single-key `XREAD`s sent in
pipelined batches (up to 300 per round trip).
- **+** Lowest tail latency and the least broker CPU; 6–8 Valkey connections. Single-key reads work on a cluster
  (use sharded Pub/Sub there).
- **−** If the subscriber connection drops, every session needs a re-read (not implemented here).

History: [docs/history/design-b-pubsub-notify.md](docs/history/design-b-pubsub-notify.md)

### Design C: NATS JetStream
The publisher does `js.publish_async("tok.<sid>")`. Default layout: one stream `TOK_G<g>` per 100 sessions and **one
ordered push consumer per group** in the app, which routes each message to its session by subject (like A's 100
keys per worker). Other layouts: one stream + consumer per session (`--nats-stream per_key`) and one shared stream
(`single`).
- **+** The server pushes; the app never polls. Close to B on latency with the grouped layout.
- **−** About 3× B's broker CPU (1.4 of 4 cores), almost all spent on socket writes and wake-ups rather than JetStream
  work. Per key adds 20,000 goroutines and a longer tail; the shared stream is far worse (consumers scan the
  interleaved stream under its lock).

History: [docs/history/design-c-nats-jetstream.md](docs/history/design-c-nats-jetstream.md)

## Results at 5,000 clients (50,000 tokens/s)
Native Valkey and NATS (`GOMAXPROCS=4`), one app process, 100 tokens per answer, 14-core MacBook.

| design | runtime | p50 | p99 | max | broker CPU (100% = 1 core) | broker conns |
|---|---|---|---|---|---|---|
| A · consumer pool | Bun | 5.5 ms | 8–10 ms | 16 ms | 89% (Valkey's ceiling is 100%) | 53 |
| **B · notify + XREAD** | **Bun** | **0.24 ms** | **1.5–2.3 ms** | **8–11 ms** | **47–48%** | 8 |
| C · JetStream grouped | Bun | 0.19–0.23 ms | 1.3–3.8 ms | 9–27 ms | 138–141% | 4 |
| C · JetStream per key | Bun | 0.21 ms | 4.3–8.0 ms | 22–41 ms | 155–169% | 4 |
| A | Python | 1.1 s | 2.2 s | 3.0 s | 21% | 53 |
| B | Python | 3.4 s | 7.2 s | 7.9 s | 21% | 8 |
| C grouped | Python | 1.1 s | 2.2 s | 2.3 s | 104% | 4 |

Ranges are across 2–3 passes. Full tables for 1,000 / 2,500 / 5,000 clients are in
[docs/history/runtime-and-environment.md](docs/history/runtime-and-environment.md) and the design C history.

**Takeaways**
1. **The jank was the Python app server.** A single Python process can't push 50k tokens/s over SSE: every design
   delays words by seconds and clumps them. Bun handles all three designs at this load.
2. **B is the best fit on Bun:** lowest tail, lowest broker CPU, fewest connections.
3. **C (grouped) is close on latency but costs ~3× the broker CPU.** NATS does fewer, smaller messages per token than
   Valkey but doesn't batch them; see "Why NATS per key costs more" in the C history.
4. **A works on Bun but runs Valkey near its single-core limit.**

**Not covered:** a real network between app and broker, broker clustering/replication, several app processes,
failure and reconnect behaviour, Linux.

## Repo layout
| path | what |
|---|---|
| `start.sh` | installs dependencies on macOS and starts the dashboard |
| `dashboard.py`, `static/` | web UI: sweeps, live view, charts, Python vs Bun comparison |
| `server.py` / `bunserver/server.ts` | the app server (all three designs) in Python / Bun |
| `publisher.py`, `loadclient.py`, `schedule.py` | simulated LLM, simulated browsers, session timelines |
| `run.py`, `nats_setup.py` | one benchmark run; JetStream stream setup per C layout |
| `tools/` | sweep tables, NATS profiling per C layout |
| `docs/` | [methodology](docs/methodology.md) and [history](docs/history/) of each design |
