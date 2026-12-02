"""Print a Markdown table for dashboard sweep IDs or CLI cohort IDs (relative to results/)."""
import argparse
import json
from pathlib import Path

RESULTS = Path(__file__).resolve().parents[1] / "results"


def text(v, suffix=""):
    return "–" if v is None else f"{v}{suffix}"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("ids", nargs="+", help="ID or relative path, e.g. sweeps/20261122-100741 or cohorts/<id>")
    args = ap.parse_args()
    root = RESULTS.resolve()
    files_found = False
    for name in args.ids:
        directory = (root / (name if "/" in name else f"sweeps/{name}")).resolve()
        if root not in directory.parents:
            ap.error("run directory must be under results/")
        print(f"## {directory.relative_to(root)}")
        print("| run | status | missing | duplicates | handoff p99 ms | scheduled p99 ms | broker CPU | app CPU | publish lag p99 ms |")
        print("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for path in sorted(directory.glob("*/result.json")):
            r = json.loads(path.read_text())
            files_found = True
            valid = r.get("valid")
            comparable = r.get("latency_comparable") is True
            status = ("historical (unverified)" if valid is None else "invalid" if not valid
                      else "valid live" if comparable else "correct recovery")
            latency = r.get("latency_ms", {}) if comparable else {}
            scheduled = r.get("scheduled_to_delivery_ms", {}) if comparable else {}
            print(f"| {path.parent.name} | {status} | {r['loss']['missing']} | {r['loss']['duplicates']} | "
                  f"{text(latency.get('p99'))} | {text(scheduled.get('p99'))} | "
                  f"{text(r['redis'].get('cpu_pct_avg'), '%')} | {text(r['server'].get('cpu_pct_avg'), '%')} | "
                  f"{text(r['confounds'].get('publisher_sched_lag_ms_p99'))} |")
    if not files_found:
        ap.exit(2, "no finished run files found\n")


if __name__ == "__main__":
    main()
