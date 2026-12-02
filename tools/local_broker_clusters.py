#!/usr/bin/env python3
"""Start disposable, loopback-only Valkey/NATS nodes for distributed testing.

Install valkey-server, valkey-cli and nats-server in PATH. Pass a new directory
for logs and broker state; existing state is never removed. Keep this process
running until the benchmark finishes, then terminate it to stop only its kids.
One physical host, with real TCP clients/cluster routes and no HA implication.
"""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
from urllib.request import urlopen

VALKEY = (17391, 17392, 17393)
NATS = (14225, 14226, 14227)
MONITOR = (18225, 18226, 18227)
ROUTE = (16225, 16226, 16227)
STANDALONE = 16391


def wait_until(condition, description, children, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if any(child.poll() is not None for child in children):
            raise RuntimeError(f"broker exited waiting for {description}; see fixture logs")
        try:
            if condition():
                return
        except (OSError, ValueError, KeyError, subprocess.SubprocessError):
            pass
        time.sleep(0.2)
    raise RuntimeError(f"timeout waiting for {description}; see fixture logs")


def tcp(port):
    with socket.create_connection(("127.0.0.1", port), timeout=0.3):
        return True


def get_json(port, endpoint):
    with urlopen(f"http://127.0.0.1:{port}/{endpoint}", timeout=0.5) as res:
        return json.load(res)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--cpu-list", help="Linux taskset list for all fixture processes")
    args = parser.parse_args()
    work_dir = args.work_dir.resolve()
    work_dir.mkdir(exist_ok=False, parents=False)
    # Keep the work dir under the caller's control; NATS config uses a quoted path.
    if any(c in str(work_dir) for c in ('"', '\\', '\n', '\r')):
        raise SystemExit("unsupported path characters")
    children = []
    pids = {}
    files = []
    prefix = ["taskset", "-c", args.cpu_list] if args.cpu_list else []

    def spawn(name, argv, cwd, env=None):
        out = (work_dir / f"{name}.log").open("w")
        files.append(out)
        child = subprocess.Popen(prefix + argv, cwd=cwd, stdout=out, stderr=subprocess.STDOUT, env=env)
        children.append(child)
        pids[name] = child.pid

    def shutdown(_signum, _frame):
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, shutdown)
    try:
        for port in (STANDALONE, *VALKEY):
            data = work_dir / f"valkey-{port}"
            data.mkdir()
            flags = ["valkey-server", "--bind", "127.0.0.1", "--port", str(port), "--dir", str(data),
                     "--protected-mode", "yes", "--save", "", "--appendonly", "yes", "--appendfsync", "everysec"]
            if port in VALKEY:
                flags += ["--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf", "--cluster-node-timeout", "1000"]
            spawn(f"valkey-{port}", flags, data)

        for i, (client, http, route) in enumerate(zip(NATS, MONITOR, ROUTE), start=1):
            data = work_dir / f"nats-{i}"
            data.mkdir()
            routes = ", ".join(f'"nats://127.0.0.1:{p}"' for p in ROUTE if p != route)
            conf = data / "server.conf"
            conf.write_text(f'''server_name: dot-test-{i}
listen: 127.0.0.1:{client}
http: 127.0.0.1:{http}
jetstream {{
  store_dir: "{data}/store"
  max_mem_store: 64MiB
  max_file_store: 384MiB
}}
cluster {{
  name: dot-test
  listen: 127.0.0.1:{route}
  routes: [{routes}]
}}
''')
            spawn(f"nats-{i}", ["nats-server", "-c", str(conf)], data,
                  env=os.environ | {"GOMAXPROCS": "2"})
        wait_until(lambda: all(tcp(p) for p in (STANDALONE, *VALKEY, *NATS)), "TCP listeners", children)
        subprocess.run(["valkey-cli", "--cluster", "create", *[f"127.0.0.1:{p}" for p in VALKEY],
                        "--cluster-replicas", "0", "--cluster-yes"], check=True, timeout=15,
                       capture_output=True, text=True)
        wait_until(lambda: all("cluster_state:ok" in subprocess.check_output(
                   ["valkey-cli", "-p", str(p), "cluster", "info"], timeout=2, text=True) for p in VALKEY),
                   "all Valkey slots", children)
        wait_until(lambda: all(get_json(p, "routez")["num_routes"] >= 2 and
                               get_json(p, "jsz")["meta_cluster"]["leader"]
                               for p in MONITOR), "JetStream cluster elected leader", children)
        config = {
            "standalone": f"redis://127.0.0.1:{STANDALONE}",
            "cluster": [f"redis://127.0.0.1:{p}" for p in VALKEY],
            "nats": [f"nats://127.0.0.1:{p}" for p in NATS],
            "monitor": [f"http://127.0.0.1:{p}" for p in MONITOR],
            "cpu_list": args.cpu_list,
            "pids": pids,
        }
        temp = work_dir / "topology.pending"
        temp.write_text(json.dumps(config, indent=2) + "\n")
        temp.replace(work_dir / "topology.json")
        print(json.dumps(config), flush=True)
        while not any(c.poll() is not None for c in children):
            time.sleep(0.25)
        raise RuntimeError("broker exited; see fixture logs")
    finally:
        for child in reversed(children):
            if child.poll() is None:
                child.terminate()
        for child in reversed(children):
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        for file in files:
            file.close()


if __name__ == "__main__":
    main()
