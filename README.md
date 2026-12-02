# LLM token streaming benchmark

How should an app server fan LLM tokens out to thousands of browser clients over SSE without the text arriving
in jerky clumps? This repo load-tests three designs, each with a Python (FastAPI) and a Bun app server. Run them locally or against dedicated networked replicas.

A simulated LLM publishes 10 tokens/s for every session; simulated browsers read them over SSE and record when each
token arrives. The current CLI separates publisher-dispatch-to-frame latency, schedule-to-frame latency, and
recovery. Only validated normal runs are eligible for steady-state latency comparisons. The default dashboard is a disposable local fixture. The deployment guide covers
private service images, broker durability, ingress authorization and production rollout gates.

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

The dashboard runs everything on one machine. Use only **disposable, local**
brokers with its dedicated mode: the runner resets fixture keys/streams. For headless runs use a fresh name and
`uv run --frozen python run.py --dedicated-local-broker --name my-run-001 --design pubsub --runtime bun`.
See the [audit](docs/benchmark-audit.md), [test and hardening guide](docs/hardening.md),
and [methodology](docs/methodology.md).

## Distributed mode

- [Deployment and rollout guide](docs/production.md): private runtime images, staging Compose, authorization,
  broker profiles, health checks, and failure gates. The localhost staging ingress is not an authenticated gateway.
- [Distributed benchmark evidence](docs/distributed-results.md): two real app replicas, separate CPU sets and
  TCP connections, three Valkey primaries, and file-backed three-node JetStream.
- Use `--app-replicas 2` or repeat `--app-endpoint` with a borrowed, **fresh dedicated fixture range**.
  Cross-host tests default to correctness-only; unverified wall clocks cannot produce one-way latency.
- Set `SSE_PRODUCTION=1` and supply the private `SSE_INTERNAL_KEY` to trusted app/ingress boundaries.
  The ingress must authorize the application session against the immutable generation ID before forwarding.
  Never expose this internal key to browsers.

## The three designs

### Design A: consumer pool (Valkey Streams)
Every session's tokens go to a Valkey stream `tok:<sid>`. The app defaults to 50 workers with up to 100 distinct keys each, using `XREAD BLOCK`. Overlapping listeners
of one stream share a worker. `--wakeup` names and bounds one control stream per app worker.
- **+** Few connections (50 per app), reads many sessions' tokens per call.
- **−** Every wake-up re-sends all 100 keys, so Valkey does the most work of the three (89% of its single core at
  5,000 clients on Bun). New sessions aren't seen until the blocked worker wakes (fixed with a per-worker wake-up
  stream). On Valkey Cluster the 100 keys must share a hash tag, or `XREAD` fails with CROSSSLOT.

History: [docs/history/design-a-consumer-pool.md](docs/history/design-a-consumer-pool.md)

### Design B: Pub/Sub notify + single-key XREAD (Valkey)
The publisher does `XADD tok:<sid>` and `PUBLISH n:<sid>` in one pipeline. The app subscribes to each session's
channel; a notification marks the session pending, and pending sessions are read with single-key `XREAD`s sent in
pipelined batches (up to 300 per round trip).
- **+** Lowest broker CPU in the historical Bun sweeps; tail latency was not consistently lowest.
- **−** Pub/Sub is only a hint. Reconnect and staggered periodic XREAD reconciliation recover missing notifications,
  while adding read work. Optional `VALKEY_CLUSTER=1` routes reads by shard; classic Pub/Sub stays a cluster-wide hint.

History: [docs/history/design-b-pubsub-notify.md](docs/history/design-b-pubsub-notify.md)

### Design C: NATS JetStream
The publisher does `js.publish_async("tok.<sid>")`. Default layout: one stream `TOK_G<g>` per 100 sessions and **one
ordered push consumer per group** in the app, routing by subject. A lagging client replays its subject
temporarily, then rejoins shared delivery. Other layouts: one stream + consumer per session (`--nats-stream per_key`) and one shared stream
(`single`).
- **+** The server pushes; the app never polls. Close to B on latency with the grouped layout.
- **−** About 3× B's broker CPU (1.4 of 4 cores), almost all spent on socket writes and wake-ups rather than JetStream
  work. Per key adds 20,000 goroutines and a longer tail; the shared stream is far worse (consumers scan the
  interleaved stream under its lock).

History: [docs/history/design-c-nats-jetstream.md](docs/history/design-c-nats-jetstream.md)

## Historical results at 5,000 clients

The [legacy report](docs/report.html) and [audit](docs/benchmark-audit.md#what-the-published-numbers-actually-say)
retain the original data, not an apples-to-apples ranking under the repaired harness. On Bun, B's p99 ranged
from 1.52 to 34.52 ms across the displayed repeats. In two later sweep labels, A and grouped C were both faster
at p99; B used about a third of C's broker CPU. The original per-key C and later grouped C are different cohorts,
and exact effective settings for the two later labels weren't preserved in the report. Grouped C, not B, had
the fewest broker connections in those rows. Do not use the legacy measurements as production sizing or
durability claims.

## Repo layout
| path | what |
|---|---|
| `start.sh` | installs dependencies on macOS and starts the dashboard |
| `dashboard.py`, `static/` | web UI: sweeps, live view, charts, Python vs Bun comparison |
| `server.py` / `bunserver/server.ts` | the app server (all three designs) in Python / Bun |
| `production_publish.py` | bounded, idempotency-aware publisher helpers for an authorized upstream generation service |
| `publisher.py`, `loadclient.py`, `schedule.py` | simulated LLM, simulated browsers, session timelines |
| `run.py`, `nats_setup.py` | one benchmark run; JetStream stream setup per C layout |
| `tools/` | sweep tables, NATS profiling per C layout |
| `docs/` | [methodology](docs/methodology.md) and [history](docs/history/) of each design |
