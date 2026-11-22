# History: Python vs Bun app server, Podman vs native brokers, the decision run

> Environment notes: runs before 2026-11-22 08:30 had Valkey and NATS in Podman containers (4-vCPU VM, with the
> VM's user-mode network proxy in every round trip); later runs are native on the Mac. Unless a table says otherwise,
> 10 tokens/s per stream, all sessions streaming at once, one app process, everything on one 14-core MacBook.
> Sections are in the order the experiments were run; the current summary is in the [main README](../../README.md).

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

## A and B with Valkey in Podman vs native (5,000 clients, 10 tok/s, 100 tokens)
Valkey 9.0.3 built from source and run natively on port 6391 (`--redis-url redis://127.0.0.1:6391`, same
`--maxclients 10000 --save "" --appendonly no`). One difference: the macOS build uses libc malloc, the container jemalloc.

| design | runtime | Valkey | p50 | p90 | p99 | clumped | Valkey CPU | app CPU | producer lag p99 |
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
| design | runtime | p50 | p90 | p99 | broker CPU | broker conns | producer lag p99 |
|---|---|---|---|---|---|---|---|
| A · consumer pool (Valkey) | Bun | 5.4 ms | 7.9 ms | 9.9 ms | 89% | 53 | 4 ms |
| B · pub/sub notify (Valkey) | Bun | **0.26 ms** | **0.44 ms** | **2.2 ms** | 48% | 8 | 1 ms |
| C · JetStream, stream per key | Bun | 0.24 ms | 0.58 ms | 13 ms | 157% | 4 | 13 ms |
| C · JetStream, shared stream | Bun | 320 ms | 408 ms | 587 ms | 111% | 4 | 21.8 s |

## Decision run: everything native (sweep `20261122-083150`, repeats `20261122-083809`, `20261122-083912`)
Valkey 9.0.3 and NATS 2.12.15 (JetStream, memory, R1, `GOMAXPROCS=4`) native on the Mac; one app process; 10 tok/s
per stream, 100 tokens, all sessions streaming at once. C = one stream per key. **No tokens lost or duplicated in any
of the 24 runs; the publisher stayed within 8 ms of its schedule in every run**, so latency figures aren't hiding
backpressure.

| clients | design | runtime | p50 | p90 | p99 | max | clumped | broker CPU | broker conns | app CPU |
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
