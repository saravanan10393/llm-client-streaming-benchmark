# How the benchmark works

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
