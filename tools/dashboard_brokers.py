"""Start only the disposable native broker processes needed by one dashboard case."""
import argparse
import json
import os
import signal
import socket
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

import redis

from local_broker_clusters import get_json, wait_until


def allocate_ports(count):
    with ExitStack() as sockets:
        reservations = [sockets.enter_context(socket.socket()) for _ in range(count)]
        for sock in reservations:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in reservations]


def run_fixture(work, design, profile, stream_replicas=1):
    if stream_replicas not in (1, 3) or (stream_replicas == 3 and profile != "replicated"):
        raise ValueError("R3 requires the three-broker profile")
    work.mkdir(mode=0o700, exist_ok=False)
    if any(c in str(work) for c in ('"', '\\', '\n', '\r')):
        raise ValueError("unsupported benchmark work directory characters")
    count = 3 if profile == "replicated" else 1
    kids, logs = [], []
    info = {"design": design, "profile": profile, "node_count": count, "pids": [],
            "placement": "localhost", "member_roles": []}

    def spawn(name, argv, cwd, env=None):
        log = (work / f"{name}.log").open("w")
        logs.append(log)
        child = subprocess.Popen(argv, cwd=cwd, stdout=log, stderr=subprocess.STDOUT, env=env)
        kids.append(child)
        info["pids"].append(child.pid)

    def stop(*_):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, stop)
    try:
        if design == "nats":
            ports = allocate_ports(count * 3)
            client, monitor, routes = ports[:count], ports[count:2*count], ports[2*count:]
            for i in range(count):
                node = work / f"nats-{i + 1}"
                node.mkdir()
                config = node / "server.conf"
                cluster = ""
                if count > 1:
                    peers = ", ".join(f'"nats://127.0.0.1:{route}"' for j, route in enumerate(routes) if j != i)
                    cluster = f"""
cluster {{
  name: sse-dashboard
  listen: 127.0.0.1:{routes[i]}
  routes: [{peers}]
}}
"""
                config.write_text(f"""server_name: benchmark-{i + 1}
listen: 127.0.0.1:{client[i]}
http: 127.0.0.1:{monitor[i]}
jetstream {{
  store_dir: "{node}/store"
  max_mem_store: 256MiB
  max_file_store: 512MiB
}}
{cluster}""")
                spawn(f"nats-{i+1}", ["nats-server", "-c", str(config)], node,
                      os.environ | {"GOMAXPROCS": os.getenv("NATS_PROCS", "4")})
            def nats_ready():
                return all(get_json(port, "healthz?js-enabled-only=true").get("status") == "ok"
                           and (count == 1 or (get_json(port, "routez")["num_routes"] >= count - 1
                                and get_json(port, "jsz")["meta_cluster"]["leader"]))
                           for port in monitor)
            wait_until(nats_ready, "JetStream health and cluster election", kids)
            info.update(kind="jetstream", member_roles=["jetstream"] * count, storage="file" if count > 1 else "memory",
                        stream_replicas=stream_replicas, nats_urls=[f"nats://127.0.0.1:{p}" for p in client],
                        nats_monitor=f"http://127.0.0.1:{monitor[0]}")
        else:
            ports = allocate_ports(count)
            for i, port in enumerate(ports):
                node = work / f"valkey-{i+1}"
                node.mkdir()
                flags = ["valkey-server", "--bind", "127.0.0.1", "--port", str(port), "--dir", str(node),
                         "--protected-mode", "yes", "--save", "", "--maxclients", "10000",
                         "--io-threads", os.getenv("VALKEY_IO_THREADS", "1"),
                         "--appendonly", "yes" if count > 1 else "no", "--appendfsync", "everysec",
                         "--repl-diskless-sync-delay", "0"]
                if i:
                    flags += ["--replicaof", "127.0.0.1", str(ports[0])]
                spawn(f"valkey-{i+1}", flags, node)
            clients = [redis.Redis(host="127.0.0.1", port=p, socket_connect_timeout=.5, socket_timeout=.5) for p in ports]
            def valkey_ready():
                try:
                    leader, *followers = [client.info("replication") for client in clients]
                except redis.RedisError:
                    return False
                return (leader["role"] == "master" and leader["connected_slaves"] == count - 1
                        and all(r["role"] == "slave" and r["master_link_status"] == "up"
                                and r["master_sync_in_progress"] == 0 for r in followers))
            try:
                wait_until(valkey_ready, "Valkey primary and synchronized followers", kids)
            finally:
                for client in clients:
                    client.close()
            info.update(kind="valkey", member_roles=["primary", *(["async follower"] * (count - 1))],
                        replication="asynchronous" if count > 1 else "none",
                        aof="everysec" if count > 1 else "off", redis_url=f"redis://127.0.0.1:{ports[0]}")
        staging = work / "topology.tmp"
        staging.write_text(json.dumps(info, indent=2))
        staging.replace(work / "topology.json")
        while all(child.poll() is None for child in kids):
            time.sleep(.25)
        raise RuntimeError("benchmark broker exited unexpectedly; inspect the case broker logs")
    finally:
        for child in reversed(kids):
            if child.poll() is None:
                child.terminate()
        for child in reversed(kids):
            try:
                child.wait(timeout=4)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        for log in logs:
            log.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--design", choices=("pool", "pubsub", "nats"), required=True)
    parser.add_argument("--profile", choices=("baseline", "replicated"), required=True)
    parser.add_argument("--stream-replicas", type=int, choices=(1, 3), default=1,
                        help="stream copies, independent of broker node count (default: R1)")
    args = parser.parse_args()
    run_fixture(args.work_dir.resolve(), args.design, args.profile, args.stream_replicas)
