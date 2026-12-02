# Distributed performance evidence

These are **single-host, networked measurements**, not a physical multi-host,
multi-AZ or hard 1 GiB result. Two TCP-connected app replicas shared CPU affinity
0–1. The active broker nodes used 2–4 and the synthetic publisher/load clients
used 5–8. Both replicas ran with the internal gateway secret enabled, connected
to the broker through its private loopback TCP endpoints, and accepted exactly
2,500 initial SSE connections each. JetStream streams were assigned by group
so normal delivery did not consume each complete group twice.

Linux x86-64, Python 3.12.16 with uvloop, httptools and hiredis 3.5.0, Bun 1.4.5,
Valkey 9.0.8 and NATS 2.15.0. Each row is one valid run at **5,000 sessions,
10 tokens/s each, 80 tokens per answer**, coalescing off, publisher and receiver
sharing a verified host clock. All 2.4 million tokens across the six rows
arrived with the required order and terminal events, without loss or duplication.

| Design and broker profile | Runtime | Dispatch-to-frame p99 | Schedule-to-frame p99 | Actual publisher tok/s | Combined peak RSS | App / broker CPU seconds |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A: standalone Valkey, AOF everysec | python | 4.856 s | 4.856 s | 49,379 | 412 MiB | 29.1 / 4.7 |
| A: standalone Valkey, AOF everysec | bun | 85.19 ms | 88.47 ms | 49,327 | 294 MiB | 18.2 / 8.0 |
| B: three Valkey primaries, AOF everysec | python | 4.885 s | 4.886 s | 49,375 | 399 MiB | 28.2 / 6.9 |
| B: three Valkey primaries, AOF everysec | bun | 243.78 ms | 246.19 ms | 49,197 | 304 MiB | 15.9 / 7.3 |
| C: three-node JetStream, file / R3 | python | 7.364 s | 7.390 s | 49,306 | 1210 MiB | 37.0 / 19.6 |
| C: three-node JetStream, file / R3 | bun | 119.85 ms | 200.19 ms | 48,282 | 1501 MiB | 10.0 / 17.4 |

CPU seconds and RSS are sampled across app and active broker processes, including
benchmark setup/drain. RSS is not a cgroup memory peak and does not establish a
hard memory budget or include all charged kernel buffers. RSS across JetStream
nodes is the sum over all three broker processes, not the memory per node.
A, B and C use different durability and placement profiles; do not infer the
effect of a broker alone or compare these directly to the old one-process runs.
B's Redis stream reads route across primaries, but the fixture has no Valkey
replica election. These are single passes and not production SLO claims.

## Correctness checks

- For each design/runtime, a 100-session correctness sweep disconnected and
  resumed on a different live app replica, with no loss or duplicates.
- Three-primary Valkey socket tests cover cross-slot delivery and recovery from
  missing final notifications. The production writer's idempotent append was
  verified on standalone Valkey and on every primary.
- A JetStream socket test stopped the active stream leader in a file-backed
  R3 cluster, waited for a different leader, retried writes with the same
  IDs, and resumed on a second app replica. It checked precisely one DONE
  and lossless multiline Unicode production output. This is a quorum/replay
  correctness test, not a failover load or RTO claim.
- A synthetic one-hour publisher clock offset left the independent-clock run
  correct while suppressing one-way timing and aggregate publish rate.

## Reproduce and qualify

On Linux with the locked app dependencies and the pinned broker binaries on PATH:

```sh
TAG=distributed-r1 tools/distributed_local_matrix.sh
TAG=distributed-reload CLIENTS=100 TOKENS=20 BEHAVIOR=reload tools/distributed_local_matrix.sh
```

Use fresh tags and unused ports. CPU sets can be overridden through
`APP_CPUS`, `BROKER_CPUS`, and `LOAD_CPUS`; defaults need nine logical CPUs.
The local fixture is disposable. Do not point load tools at a production broker.

Next: repeat/counterbalance tests on the actual target network, exercise failover
under retained load, validate authenticated ingress and browsers, and enforce
the resource budget (including brokers and ingress if collocated). The
Compose example applies an *app per-replica* limit, not a cap shared by all
components. Do not merge or deploy on the basis of these single-host results.

[Structured evidence](distributed-results.json) · [Production runbook](production.md)
