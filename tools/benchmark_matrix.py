"""Run a counterbalanced three-design CLI cohort; preserve each raw run and its exit status."""
import argparse
import itertools
import random
import subprocess
import sys
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
from run import write_json

DESIGNS = ("pool", "pubsub", "nats")


def design_orders(seed, count):
    """All six permutations balance positions and immediate predecessors per six rounds."""
    rng = random.Random(seed)
    perms = list(itertools.permutations(DESIGNS))
    orders = []
    while len(orders) < count:
        rng.shuffle(perms)
        orders.extend(perms)
    return orders[:count]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--runtime", choices=("python", "bun"), default="bun")
    ap.add_argument("--sessions", type=int, default=100)
    ap.add_argument("--rate", type=float, default=10)
    ap.add_argument("--tokens", type=int, default=100)
    ap.add_argument("--repeats", type=int, default=6)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--cooldown-s", type=float, default=2)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--dedicated-local-broker", action="store_true")
    raw = sys.argv[1:]
    split = raw.index("--") if "--" in raw else len(raw)
    args = ap.parse_args(raw[:split])
    extra = raw[split + 1:]
    if args.repeats < 1 or args.cooldown_s < 0:
        ap.error("repeats must be positive and cooldown nonnegative")
    if not args.dry_run and not args.dedicated_local_broker:
        ap.error("use --dedicated-local-broker with disposable loopback-only brokers")
    owned = {"--name", "--design", "--runtime", "--sessions", "--rate", "--tokens", "--seed",
             "--dedicated-local-broker"}
    if any(x.split("=", 1)[0] in owned for x in extra):
        ap.error("after '--', pass only extra run.py flags, not cohort-owned flags")

    cohort = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    relative = Path("cohorts") / cohort
    plan = []
    for i, order in enumerate(design_orders(args.seed, args.repeats), 1):
        for design in order:
            stem = f"r{i:02}-{design}"
            plan.append({"round": i, "design": design, "name": str(relative / stem)})
    if args.dry_run:
        for item in plan:
            print(f"round {item['round']:02} {item['design']}")
        return 0

    out = HERE / "results" / relative
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    details = {"schema": 2, "cohort_id": cohort, "profile": vars(args), "plan": plan, "runs": []}
    write_json(out / "cohort.json", details)
    for i, item in enumerate(plan):
        command = [sys.executable, "run.py", "--dedicated-local-broker", "--name", item["name"], "--design", item["design"],
                   "--runtime", args.runtime, "--sessions", str(args.sessions), "--rate", str(args.rate),
                   "--tokens", str(args.tokens), "--seed", str(args.seed + item["round"] - 1), *extra]
        log = out / (Path(item["name"]).name + ".log")
        with log.open("w") as fp:
            rc = subprocess.run(command, cwd=HERE, stdout=fp, stderr=subprocess.STDOUT).returncode
        record = item | {"exit_code": rc}
        details["runs"].append(record)
        write_json(out / "cohort.json", details)
        print(f"{'PASS' if not rc else 'FAIL'} {item['name']} (log: {log.relative_to(HERE)})", flush=True)
        if i < len(plan) - 1:
            time.sleep(args.cooldown_s)
    return 2 if any(run["exit_code"] for run in details["runs"]) else 0


if __name__ == "__main__":
    sys.exit(main())
