#!/usr/bin/env python3
"""Exercise the one-command dashboard, then run a small real replicated sweep."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
URL = "http://127.0.0.1:18091"


def call(path, payload=None):
    kwargs = {} if payload is None else {
        "data": json.dumps(payload).encode(), "headers": {"Content-Type": "application/json"},
    }
    with urlopen(Request(URL + path, **kwargs), timeout=3) as response:
        if path == "/":
            return response.read().decode()
        return json.load(response)


def eventually(check, process, seconds):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if process.poll() is not None:
            raise RuntimeError(f"dashboard exited with {process.returncode}")
        try:
            found = check()
            if found:
                return found
        except (OSError, URLError, ValueError):
            pass
        time.sleep(0.2)
    raise TimeoutError("dashboard state did not reach the expected condition")


def check_demo(url, tokens):
    with urlopen(url, timeout=20) as stream:
        assert stream.headers.get_content_type() == "text/event-stream"
        assert stream.readline() == b": connected\n"
        try:
            with urlopen(url, timeout=5):
                raise AssertionError("a second demo connection was accepted")
        except HTTPError as e:
            assert e.code == 409, e.code
        received = []
        first_at = None
        done = False
        for line in stream:
            if line.startswith(b"event: done"):
                assert stream.readline() == f"data: {tokens}\n".encode()
                done = True
                break
            if line.startswith(b"data: "):
                if first_at is None:
                    first_at = time.monotonic()
                received.append(int(line[6:].split(b"|", 1)[0]))
        assert done and received == list(range(tokens)), received
        assert time.monotonic() - first_at >= 0.4, "demo did not arrive incrementally"


def main():
    with tempfile.TemporaryFile() as log:
        process = subprocess.Popen(
            ["bash", "./start.sh", "--replicated"], cwd=ROOT,
            env=dict(os.environ, PORT="18091", NO_OPEN="1"),
            stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            initial = eventually(lambda: (s if (s := call("/api/state")).get("sweep_id") else None), process, 240)
            assert initial["counts"] == [2500, 5000] and initial["profile"] == "replicated", initial
            assert initial["nats_stream_replicas"] == 1, initial
            assert len(initial["designs"]) == 3 and len(initial["runtimes"]) == 2 and initial["browser_demo"], initial
            assert "Replicated" in call("/")
            call("/api/stop", {})
            eventually(lambda: not call("/api/state")["running"], process, 60)
            payload = {"profile": "replicated", "replicas": 2, "counts": [120],
                       "designs": ["pool", "pubsub", "nats"],
                       "runtimes": ["bun", "python"], "behavior": "normal",
                       "rate": 10, "tokens": 10, "c_stream": "grouped", "wakeup": True, "browser_demo": True}
            sid = call("/api/sweep", payload)["sweep_id"]
            seen = set()

            def current_demo():
                state = call("/api/state")
                run = state.get("run") or {}
                url = run.get("demo_url")
                return url if url and url not in seen else None

            for _ in range(6):
                url = eventually(current_demo, process, 45)
                check_demo(url, payload["tokens"])
                seen.add(url)
            end = eventually(lambda: (s if not (s := call("/api/state"))["running"] else None), process, 240)
            assert not end["error"], end
            sweep = ROOT / "results" / "sweeps" / sid
            files = list(sweep.glob("*/result.json"))
            assert len(files) == 6, files
            for file in files:
                data = json.loads(file.read_text())
                assert data["valid"] and data["loss"]["received_tokens"] == 1200, data.get("loss")
                assert data["scheduled_to_delivery_ms"]["p99"] >= 0
                assert sum(data["connection_check"]["observed_per_replica"]) == 120 and all(data["connection_check"]["observed_per_replica"])
                assert data["connection_check"]["browser_demo_opens"] == 1
                app_totals = data["connection_check"]["terminal_server_sessions"]
                assert sum(r["opened"] for r in app_totals) == 121, app_totals
                resources = json.loads(file.with_name("resources.json").read_text())
                topology = json.loads(file.with_name("broker_topology.json").read_text())
                assert resources["processes"] == {"app": 2, "broker": 3}, resources
                assert topology["profile"] == "replicated" and topology["node_count"] == 3, topology
                if data["args"]["design"] == "nats":
                    assert topology["storage"] == "file" and topology["stream_replicas"] == 1, topology
                    assert data["args"]["nats_storage"] == "file" and data["args"]["nats_replicas"] == 1
                else:
                    assert topology["member_roles"] == ["primary", "async follower", "async follower"], topology
                assert resources["simultaneous_peak_rss_bytes"]["combined"] > 0
            # The file R3 control stays selectable without changing Valkey or the node count.
            payload.update(designs=["nats"], runtimes=["bun"], browser_demo=False, nats_stream_replicas=3)
            r3 = call("/api/sweep", payload)["sweep_id"]
            end = eventually(lambda: (s if not (s := call("/api/state"))["running"] else None), process, 60)
            assert not end["error"] and end["nats_stream_replicas"] == 3, end
            lane = ROOT / "results" / "sweeps" / r3 / "nats-bun-n120"
            result = json.loads((lane / "result.json").read_text())
            topology = json.loads((lane / "broker_topology.json").read_text())
            assert topology["node_count"] == 3 and topology["stream_replicas"] == 3
            assert result["valid"] and result["args"]["nats_replicas"] == 3 and result["args"]["nats_storage"] == "file"
            # UI reads the history API, not the raw on-disk run path.
            assert sid in json.dumps(call("/api/sweeps"))
            print("Replicated CLI auto-start, Stop and one incremental demo stream plus 120 measured connections in each of six lanes passed; file R3 control passed.")
        except BaseException:
            log.seek(0)
            print(log.read().decode(errors="replace")[-20000:])
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


if __name__ == "__main__":
    main()
