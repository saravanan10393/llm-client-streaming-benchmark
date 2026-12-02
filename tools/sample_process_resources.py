"""Sample simultaneous RSS and cumulative CPU for explicit benchmark PID groups."""
import argparse
import json
from pathlib import Path
import signal
import time

import psutil


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app", action="append", type=int, required=True)
    parser.add_argument("--broker", action="append", type=int, required=True)
    parser.add_argument("--out", type=Path, required=True)
    a = parser.parse_args()
    groups = {k: [psutil.Process(pid) for pid in ids]
              for k, ids in (("app", a.app), ("broker", a.broker))}
    first = {}
    last = {}
    peak = dict(app=0, broker=0, combined=0)
    samples = 0
    errors = 0
    alive = True

    def stop(*_):
        nonlocal alive
        alive = False

    signal.signal(signal.SIGTERM, stop)
    def sample():
        nonlocal samples, errors
        rss = {}
        try:
            for key, procs in groups.items():
                cpu = 0.0
                rss[key] = 0
                for p in procs:
                    times = p.cpu_times()
                    cpu += times.user + times.system
                    rss[key] += p.memory_info().rss
                first.setdefault(key, cpu)
                last[key] = cpu
        except psutil.Error:
            errors += 1
            return
        samples += 1
        rss["combined"] = rss["app"] + rss["broker"]
        for name, n in rss.items():
            peak[name] = max(n, peak[name])

    t0 = time.monotonic()
    while alive:
        sample()
        time.sleep(0.2)
    sample()
    result = {"processes": {key: len(procs) for key, procs in groups.items()},
              "sample_seconds": round(time.monotonic() - t0, 3), "samples": samples, "sample_errors": errors,
              "simultaneous_peak_rss_bytes": peak,
              "cpu_seconds": {k: round(last[k] - first[k], 3) for k in first}}
    temp = a.out.with_suffix(".pending")
    temp.write_text(json.dumps(result, indent=2) + "\n")
    temp.replace(a.out)


if __name__ == "__main__":
    main()
