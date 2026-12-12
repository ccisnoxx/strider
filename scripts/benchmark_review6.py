"""Review 6: scoped dedup, in-memory claims and eight-consumer scheduling.

Run from the project root: PYTHONPATH=. python scripts/benchmark_review6.py
Starts its own socket-only Redis. Claim timings exclude setup, seeding and ACK.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from itertools import groupby
import json
from pathlib import Path
import random
from statistics import median
import subprocess
from tempfile import TemporaryDirectory
import threading
from time import perf_counter_ns, sleep
import uuid

import redis

from strider.dedup.redis_item_dedup import RedisItemDedup
from strider.network.item import Item
from strider.pipelines.sink_router import ItemDedupPlan, normalize_items_into_buckets
from strider.queue.base import InMemoryLeaseQueue
from strider.queue.partitioned import PartitionedQueueBackend


class Row(Item):
    __table_name__ = "products"


@contextmanager
def isolated_redis():
    with TemporaryDirectory() as tmp:
        socket = str(Path(tmp) / "r.sock")
        proc = subprocess.Popen(
            ["redis-server", "--port", "0", "--unixsocket", socket, "--dir", tmp,
             "--save", "", "--appendonly", "no"], stdout=subprocess.DEVNULL,
        )
        client = redis.Redis(unix_socket_path=socket, decode_responses=True)
        try:
            for _ in range(200):
                if proc.poll() is not None:
                    raise RuntimeError("Redis exited during startup")
                if Path(socket).exists() and client.ping():
                    break
                sleep(0.01)
            else:
                raise TimeoutError("Redis did not start")
            yield client
        finally:
            client.close()
            proc.terminate()
            proc.wait(timeout=5)


def dedup(client, n, repeats):
    backend = RedisItemDedup(namespace="bench", redis_client=client)
    calls = 0
    script = backend._script_get

    def counted(**kwargs):
        nonlocal calls
        calls += 1
        return script(**kwargs)

    backend._script_get = counted
    items = [Row(id=i, price=19) for i in range(n)]
    times = []
    for _ in range(repeats + 1):
        calls = 0
        plan = ItemDedupPlan()
        start = perf_counter_ns()
        buckets, _, _ = normalize_items_into_buckets(items, item_dedup=backend, dedup_plan=plan)
        times.append((perf_counter_ns() - start) / 1e6)
        assert plan.decisions == "1" * n and len(buckets[0]["rows"]) == n
    return {"items": n, "read_scripts": calls, "normalize_ms": round(median(times[1:]), 3)}


def claims(n, delayed):
    queue = InMemoryLeaseQueue(clock=lambda: 100.0)
    rng = random.Random(0)
    start = perf_counter_ns()
    for i in range(n):
        queue.enqueue(f"{i:06d}", "{}", priority=rng.randrange(1000),
                      delay_seconds=60 if delayed else 0)
    enqueue_ms = (perf_counter_ns() - start) / 1e6
    if delayed:
        for i in range(32):
            queue.enqueue(f"ready{i}", "{}")
    times = []
    for _ in range(32):
        start = perf_counter_ns()
        lease, = queue.claim("worker")
        times.append((perf_counter_ns() - start) / 1000)
        assert lease.attempt == 1
    return {"backlog": n, "delayed": delayed, "enqueue_ms": round(enqueue_ms, 3),
            "claim_us": round(median(times), 3)}


def fairness(client, mixed, limit):
    # Both bands stay non-empty throughout the mixed trial. Measure completion
    # order separately from the coordinator's decision order.
    workers, per_worker = 8, 64
    count = workers * per_worker
    options = dict(num_partitions=1, high_priority_burst_limit=limit)
    if client is None:
        q = PartitionedQueueBackend.in_memory(**options)
    else:
        q = PartitionedQueueBackend.redis(uuid.uuid4().hex, redis_client=client, **options)
    for i in range(count):
        q.enqueue(f"n{i}", "{}", priority=300)
        if mixed:
            q.enqueue(f"h{i}", "{}", priority=10)
    start = []

    def begin():
        start.append(perf_counter_ns())

    gate = threading.Barrier(workers, action=begin, timeout=10)

    def worker(i):
        events = []
        gate.wait()
        for _ in range(per_worker):
            lease, = q.claim(str(i))
            events.append((perf_counter_ns(), lease.request_id))
        return events

    with ThreadPoolExecutor(max_workers=workers) as pool:
        events = sorted(event for batch in pool.map(worker, range(workers)) for event in batch)
    assert len({rid for _, rid in events}) == count
    normal = [ts for ts, rid in events if rid.startswith("n")]
    bands = "".join(rid[0] for _, rid in events)
    longest = max((len(list(group)) for k, group in groupby(bands) if k == "h"), default=0)
    return {"claims_per_s": round(count * 1e9 / (events[-1][0] - start[0])),
            "normal_count": len(normal), "first_8_normal": bands[:8].count("n"),
            "normal_64_ms": round((normal[63] - start[0]) / 1e6, 3),
            "longest_returned_high": longest}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    cases = ["F1", "F3", "F2"]
    parser.add_argument("cases", nargs="*", default=cases, help="F1 F3 F2 (default: all)")
    parser.add_argument("--repeats", type=int, default=5, help="positive trial count for F1 and F2")
    args = parser.parse_args()
    if set(args.cases) - set(cases):
        parser.error("expected F1, F3 or F2")
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    with isolated_redis() as client:
        result = {"redis": client.info("server")["redis_version"], "repeats": args.repeats}
        if "F1" in args.cases:
            result["F1"] = [dedup(client, n, args.repeats) for n in (100, 500, 2000)]
        if "F3" in args.cases:
            result["F3"] = [claims(n, delayed) for delayed in (False, True)
                            for n in (1000, 10000, 50000)]
        if "F2" in args.cases:
            for name, connection in [("memory", None), ("redis", client)]:
                for mixed, limit in [(True, 1), (True, 4), (False, 4)]:
                    trials = [fairness(connection, mixed, limit) for _ in range(args.repeats)]
                    label = f"F2_{name}_{'mixed' if mixed else 'normal'}_{limit}"
                    result[label] = {k: median(row[k] for row in trials) for k in trials[0]}
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
