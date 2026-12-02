#!/usr/bin/env bash
# Reproducible single-host networked matrix. Start only disposable, local brokers.
set -euo pipefail
cd "$(dirname "$0")/.."
TAG="${TAG:-distributed-$(date -u +%Y%m%dT%H%M%S)}"
[[ "$TAG" =~ ^[A-Za-z0-9_-]+$ ]] || { echo "invalid TAG" >&2; exit 2; }
PY="${PY:-.venv/bin/python}"
PY="$(cd "$(dirname "$PY")" && pwd)/$(basename "$PY")"
APP_CPUS="${APP_CPUS:-0-1}"
BROKER_CPUS="${BROKER_CPUS:-2-4}"
LOAD_CPUS="${LOAD_CPUS:-5-8}"
CLIENTS="${CLIENTS:-5000}"
TOKENS="${TOKENS:-80}"
RATE="${RATE:-10}"
CASES="${CASES:-python:pool bun:pool bun:pubsub python:pubsub python:nats bun:nats}"
BEHAVIOR="${BEHAVIOR:-normal}"
CLOCK_MODE="${CLOCK_MODE:-same-host}"
BASE_SID="${BASE_SID:-100000}"
PER_RUN_SID_STRIDE=10000
PORTS=(18077 18078)
work="$(mktemp -d)"
export SSE_INTERNAL_KEY
SSE_INTERNAL_KEY="$("$PY" -c 'import secrets; print(secrets.token_hex(32))')"
fixtures=
sampler=
apps=()
close_apps() {
  for pid in "${apps[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${apps[@]}"; do wait "$pid" 2>/dev/null || true; done
  apps=()
}
cleanup() {
  if [[ -n "$sampler" ]]; then kill "$sampler" 2>/dev/null || true; wait "$sampler" 2>/dev/null || true; fi
  close_apps
  if [[ -n "$fixtures" ]]; then kill "$fixtures" 2>/dev/null || true; wait "$fixtures" 2>/dev/null || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [[ "$CLIENTS" -gt "$PER_RUN_SID_STRIDE" ]]; then echo "only up to $PER_RUN_SID_STRIDE clients per fixture case"; exit 2; fi
taskset -c "$LOAD_CPUS" "$PY" tools/local_broker_clusters.py --work-dir "$work/brokers" --cpu-list "$BROKER_CPUS"   > "$work/fixture.log" 2>&1 &
fixtures=$!
for ((i=0;i<120;i++)); do
  if [[ -f "$work/brokers/topology.json" ]]; then break; fi
  if ! kill -0 "$fixtures" 2>/dev/null; then cat "$work/fixture.log"; exit 1; fi
  sleep .3
done
[[ -f "$work/brokers/topology.json" ]] || { cat "$work/fixture.log"; exit 1; }
echo "Fixture logs: $work; affinity app=$APP_CPUS broker=$BROKER_CPUS load=$LOAD_CPUS"
status=0
index=0
for spec in $CASES; do
  IFS=: read -r runtime design <<< "$spec"
  [[ "$runtime" == "python" || "$runtime" == "bun" ]] || exit 2
  sid=$((BASE_SID + index * PER_RUN_SID_STRIDE))
  index=$((index+1))
  name="$TAG/$runtime-$design-$BEHAVIOR-$index"
  redis=redis://127.0.0.1:16391
  nats=nats://127.0.0.1:14225
  servers="$nats,nats://127.0.0.1:14226,nats://127.0.0.1:14227"
  cluster=0; wakeup=0; extra=()
  case "$design" in
    pool) wakeup=1; extra+=(--wakeup) ;;
    pubsub) redis=redis://127.0.0.1:17391; cluster=1; extra+=(--valkey-cluster) ;;
    nats)
      NATS_SERVERS="$servers" FIRST="$sid" COUNT="$CLIENTS" taskset -c "$LOAD_CPUS" "$PY" - <<'PY'
import asyncio, os
import nats
from nats.js.api import RetentionPolicy, StorageType
async def main():
    first, count = int(os.environ["FIRST"]), int(os.environ["COUNT"])
    nc = await nats.connect(os.environ["NATS_SERVERS"].split(","))
    try:
        js = nc.jetstream(timeout=8)
        for g in range(first//100, (first+count-1)//100+1):
            await js.add_stream(name=f"TOK_G{g}",
                                subjects=[f"tok.{j}" for j in range(g*100, (g+1)*100)],
                                storage=StorageType.FILE, retention=RetentionPolicy.LIMITS,
                                num_replicas=3, max_age=900, max_bytes=3*1024*1024)
    finally:
        await nc.close()
asyncio.run(main())
PY
      extra+=(--nats-storage file --nats-replicas 3 --nats-max-age-s 900) ;;
    *) echo "invalid design: $design" >&2; exit 2 ;;
  esac
  for port in "${PORTS[@]}"; do
    common=(env SSE_PRODUCTION=1 REDIS_URL="$redis" VALKEY_CLUSTER="$cluster" NATS_SERVERS="$servers"
      DESIGN="$design" NATS_STREAM=grouped PORT="$port" SSE_HOST=127.0.0.1 NUM_WORKERS=30
      STREAMS_PER_WORKER=100 WAKEUP="$wakeup" COALESCE=0)
    if [[ "$runtime" == "python" ]]; then
      taskset -c "$APP_CPUS" "${common[@]}" "$PY" -m uvicorn server:app --host 127.0.0.1 --port "$port" \
        --loop uvloop --http httptools --log-level warning --backlog 8192 > "$work/$runtime-$design-$port-$index.log" 2>&1 &
    else
      taskset -c "$APP_CPUS" "${common[@]}" bun bunserver/server.ts > "$work/$runtime-$design-$port-$index.log" 2>&1 &
    fi
    apps+=("$!")
  done
  monitor_pids=()
  for pid in "${apps[@]}"; do monitor_pids+=(--app "$pid"); done
  case "$design" in
    pool) active_brokers=(valkey-16391) ;;
    pubsub) active_brokers=(valkey-17391 valkey-17392 valkey-17393) ;;
    nats) active_brokers=(nats-1 nats-2 nats-3) ;;
  esac
  for broker in "${active_brokers[@]}"; do
    pid="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["pids"][sys.argv[2]])' "$work/brokers/topology.json" "$broker")"
    monitor_pids+=(--broker "$pid")
  done
  taskset -c "$LOAD_CPUS" "$PY" tools/sample_process_resources.py "${monitor_pids[@]}" --out "$work/resources-$index.json" &
  sampler=$!
  echo "Running $name: $CLIENTS × $RATE tps × $TOKENS tokens"
  if ! taskset -c "$LOAD_CPUS" "$PY" run.py --name "$name" --runtime "$runtime" --design "$design" \
      --app-endpoint "http://127.0.0.1:${PORTS[0]}" --app-endpoint "http://127.0.0.1:${PORTS[1]}" \
      --clock-mode "$CLOCK_MODE" --sessions "$CLIENTS" --rate "$RATE" --tokens "$TOKENS" --behavior "$BEHAVIOR" \
      --redis-url "$redis" --nats-url "$nats" --nats-monitor "http://127.0.0.1:18225" \
      --borrowed-broker --sid-start "$sid" --workers 30 --per-worker 100 "${extra[@]}" \
      > "$work/run-$index.log" 2>&1; then
    tail -24 "$work/run-$index.log"
    status=1
  fi
  kill "$sampler" 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  sampler=
  if [[ -f "$work/resources-$index.json" && -d "results/$name" ]]; then
    cp "$work/resources-$index.json" "results/$name/resources.json"
  fi
  if [[ -f "results/$name/result.json" ]]; then
    "$PY" -c 'import json,sys; d=json.load(open(sys.argv[1])); print(json.dumps({k:d.get(k) for k in ("valid","loss","latency_ms","publisher_tokens_per_second","connection_check")}))' \
        "results/$name/result.json"
  fi
  close_apps
done
exit "$status"
