# Design B history: Pub/Sub notify + single-key XREAD

> Environment notes: runs before 2026-11-22 08:30 had Valkey and NATS in Podman containers (4-vCPU VM, with the
> VM's user-mode network proxy in every round trip); later runs are native on the Mac. Unless a table says otherwise,
> 10 tokens/s per stream, all sessions streaming at once, one app process, everything on one 14-core MacBook.
> Sections are in the order the experiments were run; the current summary is in the [main README](../../README.md).

## How it works (`--design pubsub`)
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
| clients | runtime | design | p50 | p75 | p90 | p99 | clumped | Valkey CPU | app CPU | lost |
|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | Python | A pool   | 1.4 ms | 1.8 ms | 2.2 ms | 3.9 ms | 0% | 32% | 59% | 0 |
| 1,000 | Python | B pubsub | 2.2 ms | 2.9 ms | 7.7 ms | 63 ms | 0.1% | 17% | 68% | 0 |
| 2,500 | Python | A pool   | 23 ms | 27 ms | 33 ms | 46 ms | 0% | 30% | 84% | 0 |
| 2,500 | Python | B pubsub | 727 ms | 1.5 s | 2.4 s | 4.5 s | 83% | 17% | 84% | 0 |
| 5,000 | Python | A pool   | 1.1 s | 1.3 s | 1.5 s | 2.0 s | 73% | 14% | 68% | 0 |
| 5,000 | Python | B pubsub | 3.5 s | 5.4 s | 7.1 s | 9.3 s | 96% | 16% | 89% | 0 |

B roughly halves Valkey CPU, because the per-wake 100-key re-registration is gone. But it saturates the Python
process sooner: every token costs one Pub/Sub message to parse, one task, and one separate XREAD round trip
through the pool. A instead batches many tokens into each XREAD reply.

### A vs batched B vs unbatched B (10 tok/s per stream, 60 tokens)
| clients | runtime | design | p50 | p75 | p90 | p99 | clumped | Valkey conns | Valkey CPU | app CPU | lost |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1,000 | Python | A pool        | 1.4 ms | 1.9 ms | 2.6 ms | 5.4 ms | 0% | 51 | 32% | 59% | 0 |
| 1,000 | Python | B batched     | 1.6 ms | 1.8 ms | 2.0 ms | 2.9 ms | 0% | 6 | 11% | 55% | 0 |
| 1,000 | Python | B unbatched   | 2.2 ms | 2.9 ms | 7.7 ms | 63 ms | 0.1% | 51 | 17% | 68% | 0 |
| 2,500 | Python | A pool        | 21 ms | 24 ms | 30 ms | 40 ms | 0% | 51 | 30% | 85% | 0 |
| 2,500 | Python | B batched     | 145 ms | 206 ms | 260 ms | 368 ms | 38% | 6 | 10% | 75% | 0 |
| 2,500 | Python | B unbatched   | 727 ms | 1.5 s | 2.4 s | 4.5 s | 83% | 51 | 17% | 84% | 0 |
| 5,000 | Python | A pool        | 1.1 s | 1.3 s | 1.5 s | 2.1 s | 75% | 53 | 12% | 70% | 0 |
| 5,000 | Python | B batched     | 2.4 s | 3.5 s | 4.2 s | 5.0 s | 95% | 8 | 12% | 78% | 0 |
| 5,000 | Python | B unbatched   | 3.5 s | 5.4 s | 7.1 s | 9.3 s | 96% | 53 | 16% | 89% | 0 |

* Batching makes B **about 9× faster at p90 at 2,500 clients** and lets it **use only 6–8 Valkey connections**,
  because the read pool is almost idle.
* Batched B **wins at 1,000 clients** (better tail latency, a third of the Valkey CPU) but **loses to A from 2,500 up**.
  B still does more Python work per token: one Pub/Sub message to parse per token, plus one XREAD per session per
  batch, and each XREAD returns only about 1.7 tokens. A gets many sessions' tokens back from one XREAD reply.
  Both designs are capped by the single Python event loop, not by Valkey (Valkey CPU stays ≤ 32%).
* Raising the batch cap to 2,000 made things worse (p90 366 ms against 260 ms at 2,500 clients): bigger
  replies block the event loop for longer.

Later B results (Bun app, native Valkey) are in [runtime-and-environment.md](runtime-and-environment.md).
