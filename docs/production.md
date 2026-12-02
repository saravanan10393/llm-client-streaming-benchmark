# Deploy and qualify the streaming service

The service reads an immutable, **generation-specific** broker log and streams it
over SSE. The app replicas can be replaced independently of the log. That is
not an end-to-end exactly-once delivery claim: the receiver must persist a
cursor only after applying its corresponding token and handle a retry without
painting the same token twice.

## Local staging, not public ingress

Docker Engine with Compose v2 is sufficient. The default is Bun, Design B,
two app replicas with **2 CPU / 1 GiB each**, a separate Valkey container, a
separate JetStream container, and a loopback-only Nginx listener. Broker CPU
and storage are outside the app envelope. This is still one host and has no
broker failover, identity service, or public deployment credentials.

```sh
docker compose -f deploy/compose.yaml up --build -d --scale app=2 --wait
curl -N --max-time 4 http://127.0.0.1:8080/stream/0
```

The SSE response should flush `: connected` before the 4-second timeout; a
timeout here is expected because nothing was published. Set `SSE_RUNTIME=python`
for the other app image. Set `SSE_DESIGN=pool` for A or `SSE_DESIGN=nats` for C
and use the matching publisher; a JetStream administrator must provision the
corresponding streams first. Startup health checks are not a positive
end-to-end replay or SLO check. Shut down with
`docker compose -f deploy/compose.yaml down`; add `--volumes` only to discard
the disposable staging broker data.

The [Compose wiring](../deploy/compose.yaml) publishes no broker, app, or
monitoring port. Its uncredentialed brokers live on an internal network;
Nginx strips any client-supplied internal credential and exposes only SSE and
its own liveness path. Do not move its listener to a public interface. Version
tag defaults match the newer local test cohort, not the legacy
Valkey 9.0.3 / NATS 2.12.15 single-Mac cohort. Pin image digests and record the
application revision when evaluating or releasing. Production deploys the app
image only, with an independently provisioned ingress and brokers.

## Production topology and access boundary

```text
browser ── HTTPS/SSE ── authenticated routing tier ── private app replicas
                               │                           │
                         tenant/SID check                read/replay
                                                           │
upstream generation service ── private TLS/ACL ── durable broker
```

- The app's `SSE_PRODUCTION=1` requires a secret of at least 32 UTF-8 bytes in
  `SSE_INTERNAL_KEY`. Inject it from your deployment's secret manager. Accept
  browser requests only through an authenticated gateway that verifies the
  caller's tenant and authorization for that exact generation ID. For ordinary
  browser EventSource, use an appropriate authenticated same-origin session
  rather than a bearer secret in the URL. The app does not verify tenant
  membership. Strip an incoming `X-SSE-Internal-Key`, then set the trusted
  gateway-to-app header from the secret only after authorization. Restrict the
  app with network policy and private TLS/mTLS as appropriate; do not rely on a
  numeric ID or the shared key as end-user authorization. Coordinate key
  rotation between the gateway, app replicas, and internal scrapers.
- Never expose the broker admin, NATS monitor, or app `/stats` at public ingress.
  Use separate publisher, app-reader, and administration identities scoped to
  the service's key/channel/subject prefix. Allow the relevant stream reads,
  subscriptions and consumer operations explicitly; Valkey publisher ACLs
  also need the script commands/key/channel scopes. Keep broker URLs and
  credentials out of committed files, shell logs, request logs, and artifacts.
- Keep proxy caching, compression, response buffering, and response rewriting
  off for SSE. Forward `Last-Event-ID` verbatim; preserve the authorized
  `last_id` query for reload. Set every hop's idle timeout above the heartbeat
  interval (e.g. 45 s for 15 s heartbeats). Enforce a bounded slow-client policy.
  Do not retry an HTTP response after streaming has started; the client
  reconnects with its last applied cursor. Do not include sequence cursors,
  query strings, or body contents in telemetry; review gateway error-log
  redaction too. Terminate TLS at the edge and verify a real client sees
  individual frames before answer completion.
- Default routing for C grouped should prefer a healthy replica by
  `floor(numeric_generation_id / 100)` with a healthy-replica fallback. This
  reduces duplicate full group consumers. Balance *busy groups*, not just
  replica counts. Group affinity is a resource optimization, never an
  assumption for correctness; removing a replica must still allow cursor-based
  recovery on a different one. The simple local Nginx example uses
  least-connections; the production gateway must implement group affinity if
  needed and qualify the resulting topology. Do not hash the cursor.
- Health probes should not consume broker replay state. Use `/healthz` for
  process liveness, and prove real readiness with private, bounded checks of
  broker reachability and retained data on a synthetic generation. On rollout
  stop selecting the replica before stopping it; keep healthy capacity for a
  reconnect wave. Test forced termination as well as graceful drain.

### Runtime and broker settings

| Setting | What to set or verify |
| --- | --- |
| `DESIGN` | `pool` (A), `pubsub` (B), or `nats` (C); use the same design and broker prefix for every replica in an endpoint pool. |
| `REDIS_URL`, `VALKEY_CLUSTER` | A requires a non-cluster endpoint (its multi-key XREAD needs same-slot ownership); use `WAKEUP=1` for blocked worker enrollment. B can use cluster-aware single-key reads with `VALKEY_CLUSTER=1` and classic Pub/Sub notifications as hints. Test broadcasts to app replicas connected through different shards and verify reconciliation when notifications are lost. For cluster TLS, require valid certificates and routable advertised node addresses. A URL seed alone does not establish failover. |
| `NATS_SERVERS`, `NATS_URL`, `NATS_STREAM` | For C, use private TLS and set `NATS_SERVERS` to multiple reachable comma-separated seeds (takes precedence over `NATS_URL`); pre-provision the same layout the app expects. For a replicated deployment, start with file storage, 3 replicas spread across fault domains, explicit age/byte limits, and a duplicate window covering the permitted retry period. Monitor quorum, storage, consumer caps, and catch-up cost. `grouped` uses stream `TOK_G<group>` with that group's `tok.<sid>` subjects. |
| `SSE_HOST` / `PORT` (Bun), `UVICORN_HOST` / `UVICORN_PORT` (Python image) | Images bind port 8077 within a private network. Run one service process per container; scale replicas in the deployment controller. |
| `SSE_ACTIVE_MAX`, `SSE_QUEUE_MAX`, `BROKER_READ_COUNT`, `SSE_HEARTBEAT_S` | Bound live streams, pending tokens, broker reads and idle time. Queue depth is measured in tokens, not bytes; size with production text lengths. Tune `NOTIFY_RECONCILE_S` for B and `NATS_OWN_MAX` for C; demonstrate overload recovery before raising caps. |

For Valkey, provision a persistence/replication profile with a separate
storage budget, `noeviction`, and explicit failover expectations. Size retained
data for **complete** generations at peak admit rate × retention, and include
AOF rewrite/fork headroom, broker buffers, file descriptors, and network
connections. Failover of asynchronous replicas can lose acknowledged writes;
AOF every second also allows a crash-loss window. Decide on RPO/RTO and test the
selected replication and confirmation policies. For JetStream, do not use the
benchmark's ephemeral memory/R1 defaults as a durability statement. Provision
storage/account limits, test leader replacement under write load, and measure
the real latency tradeoff with durable writes enabled.

Do not switch an active generation between broker designs, since cursor
formats and broker offsets differ. Keep its original route through the resume
window or roll with a versioned generation/endpoint boundary. Treat missing,
invalid, or retained-gap state as explicit recovery (open a new authorized
generation or obtain the saved answer), never as a silent complete stream.

## Publishing and capacity gates

Use [`production_publish.py`](../production_publish.py) from the authorized
generation service, not the benchmark harness. Establish a single ordered
producer for each immutable generation ID and retain immutable original event
fields for exact retries. Always commit DONE as part of that ordered log.
The Valkey writer performs a single-key atomic batch with sequence validation,
deduplicates exact retries, and fixes expiry at generation creation. Lost
Pub/Sub notifications do not roll back a token. The JetStream writer uses
stable message IDs and acknowledgment within the configured duplicate window;
reconcile ambiguous results before retrying after that window. It does not
enforce producer ownership or content equality. Neither helper is a standalone
tenant service or a durable producer job manager. Text written by these helpers
uses the `~j:` prefix followed by a UTF-8 JSON string in the final SSE field.
After stripping the three numeric fields and their delimiters, parse the JSON
after the prefix (or use `decode_token` in Python). This preserves multiline
text, bars and Unicode without changing SSE framing. Do not mix raw synthetic
and production writers in one generation. Never run a destructive benchmark,
fixture reset, or stream-creation helper against production.

For an external fixture, use a dedicated staging account/broker and reserved,
unused session IDs. Use the runner's `--borrowed-broker` to prevent fixture
creation, deletion, and broker configuration changes; it **still writes
synthetic test data** to that range. Provide direct `--app-endpoint` URLs for
controlled replica tests. Use `--clock-mode correctness-only` across hosts
unless a benchmark explicitly implements valid clock-error accounting. A shared
host clock in the old Mac benchmark is not evidence of cross-host one-way
latency. [Disposable local cluster utility](../tools/local_broker_clusters.py)
is for isolated testing, not production provisioning.

Before setting a production SLO or choosing A/B/C, get repeatable runs and
record revision, runtime, broker versions/replication/persistence, placement,
clock setup, subscriber configuration, offered and delivered rate, error
counts, and p50/p95/p99. The updated Python Valkey path uses hiredis; label it
separately from historical results rather than treating the runtime change as
a pure broker comparison. Use the target **2 vCPU / 1 GiB app** cap, at least two
apps, and explicit broker/ingress/client resources. Include connection churn,
late and completed replay, resume at a different node, slow clients and burst
load. Fault-inject loss of a B subscriber without later traffic, terminate an
app replica during streaming, and qualify real broker failover and retention.
Single-host sockets, orderly restarts and synthetic latency alone do not
certify production capacity.

Suggested release gates, to validate against the product budget rather than
advertise as achieved: zero gaps, duplicates or false DONE in correctness
fixtures; no OOM or unbounded queues at target and during recovery; explicit
overload rather than corrupted streams; set measured p99 limits for first token,
inter-token delay, and resume-to-first-retained-token. Budget an admitted stream
for both client and upstream file descriptors in the proxy. Alert on sustained
admission rejections, queue shed, broker reconnect/reconciliation, gap responses,
loop lag, app/broker memory, CPU saturation, connection/file-descriptor and
storage headroom, JetStream consumer/quorum failures, and no-DONE rate. Scrape
private per-replica `/stats` with one collector because some counters reset
on read. Track end-to-end completion/latency at the ingest and client edges with
synchronized clocks or separate per-hop timings. Do not use customer identifiers
as high-cardinality labels.

The [integration workflow](../.github/workflows/sse-integration.yml) is a small
correctness gate: socket suites against real brokers for both runtimes, and an
isolated Compose ingress smoke that proves early frame flush, cursor forwarding,
terminal replay, and non-public metrics. It is not a long-load,
multi-host, security, or HA certification.
