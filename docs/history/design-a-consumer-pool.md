# Design A history: consumer pool (`XREAD BLOCK` over 100 keys per worker)

> Environment notes: runs before 2026-11-22 08:30 had Valkey and NATS in Podman containers (4-vCPU VM, with the
> VM's user-mode network proxy in every round trip); later runs are native on the Mac. Unless a table says otherwise,
> 10 tokens/s per stream, all sessions streaming at once, one app process, everything on one 14-core MacBook.
> Sections are in the order the experiments were run; the current summary is in the [main README](../../README.md).

The original spec, "Decoupled Consumer Pool": 50 workers, each running
`XREAD BLOCK 5000` over 100 stream keys with per-stream cursors, serving SSE from FastAPI.

## Results (MacBook, 14 cores; Valkey 9.0.3 in podman VM; 1 uvicorn process)

### 5,000 concurrent clients, all streaming at once
| tok/s per stream | runtime | aggregate tok/s | latency p50 / p99 / max | tokens > 50 ms late | bursted | Valkey CPU avg | server CPU | max loop stall |
|---|---|---|---|---|---|---|---|---|
| 2  | Python | 10k  | 7.7 / 17 / 31 ms | 0% | 0% | **69%** | 85% | 41 ms |
| 5  | Python | 25k  | 45 / 210 / 305 ms | 8.3% | 0% | 32% | 88% | 158 ms |
| 10 | Python | 50k  | **1.4 s / 2.7 s / 3.9 s** | 17% | **83%** | 18% | 84% (pegged) | 1.7 s |
| 20 | Python | 100k | **7.0 s / 18 s / 20 s** | 3%* | **97%** | 12% | 88% (pegged) | 3.9 s |

\*At 20 tok/s nearly every token arrives in a burst (gap ≈ 0), so "late gap" undercounts. The latency column is the real signal.
Token loss was **0** in every run, and the Redis connection count stayed at 50 (+3 for publishers and the sampler).
Coalescing SSE writes (`--coalesce`) did not help: the bottleneck sits before the queue.

### Session churn: new sessions registered while workers are blocked
1,500 sessions arriving over 60 s, 20 tok/s, tool-call pauses of 2–5 s.
| | runtime | first-token extra delay p50 / p95 / max | sessions > 250 ms | sessions > 1 s |
|---|---|---|---|---|
| spec as written | Python | 0.9 ms / **1.8 s** / **4.0 s** | **419 (28%)** | **194 (13%)** |
| + per-worker wake-up stream | Python | 0.7 ms / 1.6 ms / 5.9 ms | 0 | 0 |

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

Later A results (Bun app, native Valkey) are in [runtime-and-environment.md](runtime-and-environment.md).
