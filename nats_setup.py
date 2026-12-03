"""Design C helper: JetStream stream layout for the session token subjects tok.<sid>.

usage: nats_setup.py create|delete <sessions> [nats_url] [grouped|per_key|single]
  per_key          : one stream TOK_<sid> per session capturing tok.<sid>
  single           : ONE stream "TOK" capturing tok.> (all sessions' subjects)
  grouped (default): one stream TOK_G<g> per GROUP (100) sessions, capturing tok.<g*100> ... tok.<g*100+99>
                     (the NATS analogue of design A's 100 keys per worker)
Default: memory storage, 1 replica, limits retention.
"""
import asyncio
import sys
import time

import nats
from nats.js.api import RetentionPolicy, StorageType
from nats.js.errors import NotFoundError

CONCURRENCY = 100
PROVISION_CONCURRENCY = 12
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


async def run(action: str, n: int, url: str, layout: str = "grouped", *,
              storage: str = "memory", replicas: int = 1, max_age_s: int = 3600):
    if action not in {"create", "delete"} or layout not in {"single", "grouped", "per_key"}:
        raise ValueError("unsupported action or layout")
    if n <= 0 or replicas not in {1, 2, 3, 4, 5} or max_age_s < 1 or storage not in {"memory", "file"}:
        raise ValueError("invalid JetStream profile")
    settings = dict(storage=StorageType(storage), retention=RetentionPolicy.LIMITS,
                    num_replicas=replicas, max_age=max_age_s)
    nc = await nats.connect(url)
    js = nc.jetstream(timeout=5)
    sem = asyncio.Semaphore(PROVISION_CONCURRENCY)

    async def request(op, *args, **kwargs):
        # Retrying a create with identical configuration or a delete on this
        # disposable stream is safe if its first reply timed out.
        for attempt in range(3):
            try:
                return await op(*args, **kwargs)
            except nats.errors.TimeoutError:
                if attempt == 2:
                    raise
                await asyncio.sleep(0.2)

    if layout == "single":
        t = time.time()
        try:
            await request(js.delete_stream, SHARED)
        except NotFoundError:
            pass
        if action == "create":
            await request(js.add_stream, name=SHARED, subjects=["tok.>"], **settings)
        print(f"{action}d 1 shared stream ({n} subjects) in {time.time() - t:.2f}s", flush=True)
        await nc.close()
        return time.time() - t

    grouped = layout == "grouped"

    async def one(i):  # i = session (per_key) or group (grouped)
        name, subjects = (group_stream(i), group_subjects(i, n)) if grouped else (stream_name(i), [subject(i)])
        async with sem:
            if action == "create":
                await request(js.add_stream, name=name, subjects=subjects, **settings)
            else:
                try:
                    await request(js.delete_stream, name)
                except NotFoundError:
                    pass

    t = time.time()
    count = -(-n // GROUP) if grouped else n
    await asyncio.gather(*(one(i) for i in range(count)))
    print(f"{action}d {count} streams ({layout}) in {time.time() - t:.1f}s", flush=True)
    await nc.close()
    return time.time() - t


async def verify_borrowed(n, first, url, layout):
    """Read-only preflight: require the intended resources and a fresh subject range."""
    nc = await nats.connect(url, connect_timeout=3, allow_reconnect=False)
    try:
        js = nc.jetstream(timeout=3)
        mapping = {}
        for i in range(first, first + n):
            name = SHARED if layout == "single" else group_stream(group_of(i)) if layout == "grouped" else stream_name(i)
            mapping.setdefault(name, []).append(subject(i))
        limit = asyncio.Semaphore(CONCURRENCY)

        async def stream_profile(name, subjects):
            async with limit:
                info = await js.stream_info(name)
                actual = set(info.config.subjects or [])
                if not set(subjects).issubset(actual) and "tok.>" not in actual and "tok.*" not in actual:
                    raise RuntimeError(f"Borrowed JetStream stream {name} is missing required benchmark subjects")
                return (name, {"storage": str(info.config.storage), "replicas": info.config.num_replicas,
                               "max_age_s": info.config.max_age})

        async def must_be_empty(name, sub):
            async with limit:
                try:
                    await js.get_last_msg(name, sub)
                except NotFoundError:
                    return
                raise RuntimeError(f"Borrowed JetStream fixture {sub} already contains data; use a fresh reserved range")

        profiles = dict(await asyncio.gather(*(stream_profile(name, subs) for name, subs in mapping.items())))
        await asyncio.gather(*(must_be_empty(name, sub) for name, subs in mapping.items() for sub in subs))
        return profiles
    finally:
        await nc.close()


def main(action: str, n: int, url: str = "nats://127.0.0.1:4224", layout: str = "grouped", **profile) -> float:
    return asyncio.run(run(action, n, url, layout, **profile))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]), *(sys.argv[3:5]))
