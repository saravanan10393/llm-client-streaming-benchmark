"""Design C helper: JetStream stream layout for the session token subjects tok.<sid>.

usage: nats_setup.py create|delete <sessions> [nats_url] [grouped|per_key|single]
  per_key          : one stream TOK_<sid> per session capturing tok.<sid>
  single           : ONE stream "TOK" capturing tok.> (all sessions' subjects)
  grouped (default): one stream TOK_G<g> per GROUP (100) sessions, capturing tok.<g*100> ... tok.<g*100+99>
                     (the NATS analogue of design A's 100 keys per worker)
Memory storage, 1 replica, limits retention.
"""
import asyncio
import sys
import time

import nats
from nats.js.api import RetentionPolicy, StorageType
from nats.js.errors import NotFoundError

CONCURRENCY = 100
SHARED = "TOK"
GROUP = 100


def group_of(i: int) -> int:
    return i // GROUP


def group_stream(g: int) -> str:
    return f"TOK_G{g}"


def group_subjects(g: int, n: int) -> list[str]:
    return [subject(i) for i in range(g * GROUP, min((g + 1) * GROUP, n))]


def stream_name(i: int) -> str:
    return f"TOK_{i}"


def subject(i: int) -> str:
    return f"tok.{i}"


async def run(action: str, n: int, url: str, layout: str = "grouped"):
    nc = await nats.connect(url)
    js = nc.jetstream()
    sem = asyncio.Semaphore(CONCURRENCY)
    if layout == "single":
        t = time.time()
        try:
            await js.delete_stream(SHARED)
        except NotFoundError:
            pass
        if action == "create":
            await js.add_stream(name=SHARED, subjects=["tok.>"], storage=StorageType.MEMORY,
                                retention=RetentionPolicy.LIMITS, num_replicas=1, max_age=3600)
        print(f"{action}d 1 shared stream ({n} subjects) in {time.time() - t:.2f}s", flush=True)
        await nc.close()
        return time.time() - t

    grouped = layout == "grouped"

    async def one(i):  # i = session (per_key) or group (grouped)
        name, subjects = (group_stream(i), group_subjects(i, n)) if grouped else (stream_name(i), [subject(i)])
        async with sem:
            if action == "create":
                await js.add_stream(name=name, subjects=subjects, storage=StorageType.MEMORY,
                                    retention=RetentionPolicy.LIMITS, num_replicas=1, max_age=3600)
            else:
                try:
                    await js.delete_stream(name)
                except NotFoundError:
                    pass

    t = time.time()
    count = -(-n // GROUP) if grouped else n
    await asyncio.gather(*(one(i) for i in range(count)))
    print(f"{action}d {count} streams ({layout}) in {time.time() - t:.1f}s", flush=True)
    await nc.close()
    return time.time() - t


def main(action: str, n: int, url: str = "nats://127.0.0.1:4224", layout: str = "grouped") -> float:
    return asyncio.run(run(action, n, url, layout))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]), *(sys.argv[3:5]))
