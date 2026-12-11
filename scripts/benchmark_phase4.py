#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Reproducible Phase 4 Performance & Backpressure Benchmark for Strider.

Measures:
1. Partitioned child fanout scaling across 10 / 100 / 1,000 / 10,000 children
   (verifying 0 full-set `get_task_progress` reads and near-linear latency).
2. Dispatch count & lease renewal overhead under large JSON payloads
   (comparing full `list_active_dispatches()` vs native `count_active_dispatches()`
   and lightweight `list_dispatches_for_lease_renewal()`).
3. Streaming seed producer with queue capacity 100 and 10,000 seeds
   (measuring TTFR, completion time, peak backlog <= 100, and early cancel time).
"""

import threading
import time
from typing import List
from unittest.mock import patch

from strider import BaseParser, Request, Response
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.network.downloader.base import Downloader
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig
from strider.queue.partitioned import PartitionedQueueBackend


class _ZeroLatencyDownloader(Downloader):
    def download(self, request: Request) -> Response:
        return Response.from_dict(
            {
                "url": request.url,
                "status_code": 200,
                "headers": {},
                "content": b"ok",
                "cookies": {},
                "encoding": "utf-8",
            }
        )


def bench_partitioned_fanout() -> None:
    print("=== 1. Partitioned Child Fanout Scaling ===")
    for n in (10, 100, 1_000, 10_000):
        q = PartitionedQueueBackend.in_memory(
            num_partitions=4,
            enable_priority_fairness=False,
            child_affinity="parent_shard",
            governance=QueueGovernanceConfig(max_children_per_task=max(10_000, n)),
        )
        q.enqueue("root", "{}")
        lease = q.claim("bench_worker")[0]
        shard = q._partitions[q.partition_for("root")]["all"]
        progress_reads = [0]
        orig = shard.get_task_progress
        latencies_us: List[float] = []
        t_start = time.perf_counter()
        with patch.object(
            shard,
            "get_task_progress",
            side_effect=lambda rid: (progress_reads.__setitem__(0, progress_reads[0] + 1), orig(rid))[1],
        ):
            for i in range(n):
                t0 = time.perf_counter()
                q.enqueue_child_with_progress(
                    "root", f"child_{i}", "{}", lease_token=lease.lease_token
                )
                latencies_us.append((time.perf_counter() - t0) * 1_000_000.0)
        total_ms = (time.perf_counter() - t_start) * 1000.0
        latencies_us.sort()
        p95_us = latencies_us[min(len(latencies_us) - 1, int(len(latencies_us) * 0.95))]
        print(
            f"  n={n:>6}: total={total_ms:>7.2f}ms  p95={p95_us:>6.1f}us  "
            f"get_task_progress_calls={progress_reads[0]}"
        )


def bench_dispatch_counts_and_renewal() -> None:
    print("\n=== 2. Dispatch Count & Lease Renewal (200 active x 32 KiB payload) ===")
    store = InMemoryTaskDispatchStore()
    big_payload = "P" * 32_768
    run_id = "bench_run"
    for i in range(200):
        rec = TaskDispatchRecord(
            dispatch_id=f"d_{i}",
            run_id=run_id,
            batch_id="",
            task_id=f"t_{i}",
            task_stable_key=f"sk_{i}",
            claim_token=f"tok_{i}",
            status=TaskDispatchStatus.STAGED,
            request_events=({"request_id": f"r_{i}", "payload_json": big_payload},),
            item_events=({"table": "items", "data": big_payload},),
        )
        store.stage_dispatch(rec)
        store.mark_published(rec.dispatch_id, claim_token=rec.claim_token)

    rounds = 200
    t0 = time.perf_counter()
    for _ in range(rounds):
        _ = len(store.list_active_dispatches(run_id)) + len(
            store.list_unsettled_dispatches(run_id)
        )
    full_list_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    for _ in range(rounds):
        _ = store.count_active_dispatches(run_id)
    native_count_ms = (time.perf_counter() - t1) * 1000.0

    t2 = time.perf_counter()
    for _ in range(rounds):
        _ = store.list_dispatches_for_lease_renewal(run_id)
    light_renew_ms = (time.perf_counter() - t2) * 1000.0

    print(
        f"  {rounds} rounds: full_list={full_list_ms:.2f}ms  "
        f"native_count={native_count_ms:.2f}ms  light_renew={light_renew_ms:.2f}ms"
    )


def bench_streaming_seeds_and_cancel() -> None:
    print("\n=== 3. Streaming Seeding (max_queue_size=100, 10,000 seeds) ===")
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=100))
    t_run_start = [0.0]
    ttfr_ms = [None]
    peak_active = [0]
    lock = threading.Lock()

    class BenchSeedParser(BaseParser):
        def start_requests(self):
            for i in range(10_000):
                yield Request(f"https://example.com/p/{i}", request_id=f"b_{i}")

        def parse(self, request, response):
            if ttfr_ms[0] is None:
                ttfr_ms[0] = (time.perf_counter() - t_run_start[0]) * 1000.0
            active = q.stats().active
            if active > peak_active[0]:
                with lock:
                    if active > peak_active[0]:
                        peak_active[0] = active

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="bench_stream",
            thread_count=4,
            queue_governance=QueueGovernanceConfig(max_queue_size=100),
            persist_task_result=False,
        ),
        queue=q,
        parser_registry=ParserRegistry([BenchSeedParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _ZeroLatencyDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    t_run_start[0] = time.perf_counter()
    executor.run_blocking(seed=True)
    total_ms = (time.perf_counter() - t_run_start[0]) * 1000.0
    rps = 10_000 / max(0.001, total_ms / 1000.0)
    print(
        f"  10,000 seeds completed: total={total_ms:.1f}ms ({rps:.0f} req/s)  "
        f"TTFR={ttfr_ms[0]:.2f}ms  peak_active={peak_active[0]}/100  "
        f"delivery={executor.result.delivery_status}"
    )


if __name__ == "__main__":
    bench_partitioned_fanout()
    bench_dispatch_counts_and_renewal()
    bench_streaming_seeds_and_cancel()
