"""Markdown table of a dashboard sweep.

usage: python3 tools/sweep_table.py <sweep id> [<sweep id> ...]   (ids are folders in results/sweeps/)
"""
import glob
import json
import sys

for sd in sys.argv[1:]:
    print(f"## {sd}")
    print("| run | lost | p50 | p90 | p99 | p99.9 | max | broker CPU avg/max | conns | app CPU | pub lag p99 |")
    for f in sorted(glob.glob(f"results/sweeps/{sd}/*/result.json")):
        r = json.load(open(f))
        L, b, s = r["latency_ms"], r["redis"], r["server"]
        print(f"| {f.split('/')[-2]} | {r['loss']['missing'] + r['loss']['duplicates']} | {L['p50']} | {L['p90']} | {L['p99']} | "
              f"{L['p99.9']} | {L['max']} | {b['cpu_pct_avg']:.0f}/{b['cpu_pct_max']:.0f}% | {b['max_connections']} | "
              f"{s['cpu_pct_avg']:.0f}% | {r['confounds']['publisher_sched_lag_ms_p99']:.1f} |")
