# How the benchmark works

## Layout
| file | role |
|---|---|
| `server.py` | FastAPI SSE server for all three designs; wakeups and SSE coalescing are opt-in |
| `publisher.py` | simulated LLM: per-session timeline, multi-process; Valkey XADD/pipeline or JetStream publish with PubAck verification |
| `loadclient.py` | simulated frontends: records complete SSE frames, verifies payload, ordinal, cursor and completion |
| `schedule.py` | deterministic session timelines (rate, think time, tool-call pauses, staggered arrivals) |
| `bunserver/server.ts` | Bun port of `server.py`: same three designs, env vars, endpoints and SSE format (`run.py --runtime bun`) |
| `run.py` | orchestrates one scenario; writes result, status and versioned manifest in a new run directory |
| `dashboard.py`, `static/index.html` | web UI: starts sweeps, shows sampled runtime stats and completed results without adding an observer SSE socket |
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
uv run python run.py --dedicated-local-broker --name steady-5k-5tps --sessions 5000 --rate 5 --tokens 60
uv run python run.py --dedicated-local-broker --name sparse --mode staggered --sessions 1500 --window 60 --rate 20 --tokens 40 --think 0 0.05 --pause 0.05 2 5 [--wakeup]
(cd bunserver && bun install)   # once, for --runtime bun
uv run python run.py --dedicated-local-broker --name bun-c-2500 --runtime bun --design nats --sessions 2500 --rate 10 --tokens 100
```

## Dashboard app
```bash
uv run python dashboard.py        # http://127.0.0.1:8091 (PORT=... to change); ./start.sh does this for you
```
* Starts a sweep over client counts × designs × runtimes (one `run.py` each) and starts the native brokers if they're down.
* No separate live SSE observer is connected during measured runs. The dashboard uses recorded samples for timelines.
* Results by client count: latency p50/p75/p90/p95/p99, jank, CPU, per-session arrival strips, and a full table.
* Shows the system design diagram with the four failure points.

## Metrics and validation

* **Publisher dispatch → frame:** per-token time at publisher dispatch/enqueue to the client's complete SSE frame,
  using a common local clock. This includes the send path; it is not broker commit time or browser paint time.
* **Scheduled → frame:** same receive time measured against the token's intended dispatch. This exposes publisher
  scheduling lag that the first measure would hide.
* **Worker stamp:** receive processing for C, completed reads/pipelines for A/B. Worker-stage timings are useful
  diagnostics, not equivalent broker-acceptance timestamps. Use paired event samples, not percentile arithmetic.
* **Publication accounting:** capture actual completed/acknowledged batch work, planned token count, and timing.
  A local Valkey reply or a JetStream PubAck does not equate to the same power-loss/failover guarantee.
* **App interval rates:** actual elapsed seconds divide reset-on-read app counters. These are adapter operations, not
  proof of unique browser delivery. Use one collector; extra stats polls change the counters.
* **Recovery:** validate the actual phase for mid-answer and post-completion joins. Verify all expected application
  ordinals and one terminal event. Record replay latency separately; suppress normal latency rankings for recovery
  or invalid runs. Reload/overlap are simulated clients, not a browser persistence test.
* **Comparison:** record runtime, broker/storage configuration, schedule seed, topology and run provenance; run
  counterbalanced cohorts via `./sweep.sh`. Keep the original chart historical. For detail see the
  [audit](benchmark-audit.md) and [production test gates](hardening.md).
