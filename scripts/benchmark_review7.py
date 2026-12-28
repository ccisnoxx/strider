"""第七轮。--baseline 指向第六轮补充完成目录。每对交替顺序，先核对库存再输出 JSON 行。"""
import argparse
from collections import Counter
from contextlib import contextmanager, ExitStack
import gc
import json
from pathlib import Path
import sys
import threading
import time
import tracemalloc
from unittest.mock import patch
import uuid

import redis


def report(case, size, **fields):
    print(json.dumps(dict(case=case, size=size, **fields)), flush=True)


def pages(items):
    for i in range(0, len(items), 128):
        yield items[i:i + 128]


def peak_kib(operation):
    gc.collect()
    tracemalloc.start()
    try:
        operation()
        return round(tracemalloc.get_traced_memory()[1] / 1024)
    finally:
        tracemalloc.stop()


@contextmanager
def observe(client, *, legacy_key=None):
    """统计客户端请求和套接字发送，流水线内每条命令独立计数。"""
    commands, scans, groups = Counter(), Counter(), Counter()
    stats = dict(trips=0, commands=commands, scans=scans, groups=groups, sends=Counter(), legacy_reads=0, legacy_bytes=0)
    send = redis.Connection.send_packed_command
    execute = client.execute_command
    pipeline = redis.client.Pipeline.execute

    group = "other"

    def sent(conn, *args, **kwargs):
        stats["trips"] += 1
        stats["sends"][group] += 1
        return send(conn, *args, **kwargs)

    def record(cmd, args):
        nonlocal group
        commands[cmd] += 1
        key = str(args[2] if cmd in ("EVALSHA", "EVAL") else args[0] if args else "")
        if key.startswith("sq:"):
            group = "queue"
        elif key.startswith("strider:evoutbox:"):
            group = "outbox"
        elif cmd == "SCRIPT LOAD":
            group = "load"
        else:
            group = "dispatch_source"
        groups[group] += 1

    def counted(cmd, *args, **kwargs):
        record(cmd, args)
        result = execute(cmd, *args, **kwargs)
        if cmd in ("SSCAN", "HSCAN", "ZSCAN"):
            scans[cmd] = max(scans[cmd], len(result[1]))
        if cmd == "HGET" and args[0] == legacy_key and result:
            stats["legacy_reads"] += 1
            stats["legacy_bytes"] += len(result)
        return result

    def batched(pipe, *args, **kwargs):
        nonlocal group
        parts = set()
        for (cmd, *params), _ in pipe.command_stack:
            record(cmd, params)
            parts.add(group)
        if len(parts) > 1:
            group = "mixed"
        return pipeline(pipe, *args, **kwargs)

    gc.collect()
    with patch.object(redis.Connection, "send_packed_command", sent), \
            patch.object(client, "execute_command", counted), patch.object(redis.client.Pipeline, "execute", batched):
        start = time.perf_counter()
        yield stats
        stats["ms"] = round(1000 * (time.perf_counter() - start), 2)
    assert not commands.keys() & {"KEYS", "SCAN", "SMEMBERS", "HGETALL"}, commands


def normal(client, size, trace):
    from benchmark_review6 import measure_recovery, recovery_sample

    for traced in ([False, True] if trace else [False]):
        runner, verify, count, legacy = recovery_sample(client, size)
        rounds, maximum, reads, peak = measure_recovery(client, runner, traced)
        verify()
        assert count == size * 7 // 4
        assert [r[2:4] for r in rounds] == [(size // 16, size // 8), (0, 0)], rounds
        assert reads == [legacy, legacy] and not maximum.get("_reconcile_individually")
        assert not maximum.keys() & {"SMEMBERS", "HGETALL"}
        for name in ("_reconcile_page", "inspect_recovery_page", "HMGET"):
            assert 0 < maximum[name] <= 128, maximum
        if not traced:
            report("regular", count, rounds=rounds, maximum=maximum, legacy_bytes=reads,
                   remaining=count - size // 8)
        else:
            report("regular_peak", count, peak_KiB=peak)


def sharded(client, size):
    from strider.queue.partitioned import PartitionedQueueBackend
    q = PartitionedQueueBackend.redis(uuid.uuid4().hex, redis_client=client, num_partitions=4,
                                      enable_priority_fairness=False)
    ids = [f"item-{i}" for i in range(size)]
    for rid in ids:
        assert q.enqueue(rid, "{}")
    groups = []

    def track(inspect):
        def read(batch):
            groups.append(len(batch))
            return inspect(batch)
        return read

    with ExitStack() as stack:
        for shard in q._all_shards:
            stack.enter_context(patch.object(shard, "inspect_recovery_page", track(shard.inspect_recovery_page)))
            stack.enter_context(patch.object(shard, "get_request_state", side_effect=AssertionError("not grouped")))
        with observe(client) as stats:
            for page in pages(ids):
                states = q.inspect_recovery_page(page)
                assert set(states) == set(page) and all(s.value == "ready" for s, _ in states.values())
    assert 0 < max(groups) <= 128 and len(groups) <= 4 * ((size + 127) // 128)
    report("shards", size, calls=len(groups), max_group=max(groups), **stats)


def child_event(rid):
    from strider.core.event_identity import deferred_child_identity
    from strider.core.events import DEFERRED_CHILD_PUBLISH_HANDLER, RuntimeEvent
    key, eid = deferred_child_identity("r", rid)
    return RuntimeEvent(event_id=eid, idempotency_key=key, run_id="r", request_id="parent",
                        event_type="deferred_child", handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
                        payload={"child_id": rid, "parent_request_id": "parent", "payload_json": "{}"})


def children(client, kinds):
    from strider.core.base_parser import BaseParser
    from strider.core.events import RedisEventOutboxStore
    from strider.core.runtime import RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
    from strider.network.request import Request
    from strider.queue.redis_lease import RedisLeaseQueue

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/root", request_id="parent", auto_request=False)

    name = uuid.uuid4().hex
    q = RedisLeaseQueue(name, redis_client=client)
    src = RedisTaskSource(name, redis_client=client)
    assert src.add_tasks([{"id": "source"}]) == 1
    box = RedisEventOutboxStore(name, redis_client=client)
    runner = TaskBatchRunner(RuntimeConfig(spider_name="bench"), run_id="r", task_source=src,
                             queue=q, pipelines=[], parser_registry=ParserRegistry([Parser()]), event_outbox=box)
    store = runner.dispatch_store
    task, = src.claim_tasks(lease_seconds=3600, owner_id="r")
    runner._dispatch_task_record(task)
    for rid in kinds:
        assert store.register_child_enqueuing("r", "parent", rid)
        assert store.register_child_enqueued("r", "parent", rid)
    assert q.ack("parent", q.claim("worker")[0].lease_token)
    runner._on_request_finished("parent", "succeeded")
    did, _, status = store.get_node_owner("r", "parent")
    assert status == "SUCCEEDED"
    runner._prepare_legacy_intents()
    for batch in pages([rid for rid, k in kinds.items() if k in ("deferred", "foreign")]):
        assert box.stage_events([child_event(i) for i in batch])[0] == len(batch)
    for batch in pages([rid for rid, k in kinds.items() if k == "foreign"]):
        for rid in batch:
            assert q.enqueue(rid, "{}")
        leases = q.claim("other", count=len(batch))
        assert {lease.request_id for lease in leases} == set(batch)
        for lease in leases:
            assert q.ack(lease.request_id, lease.lease_token)
    for rid, kind in kinds.items():
        if kind == "ready":
            assert q.enqueue(rid, "{}")
    expected = {(rid, did) for rid in kinds}

    def verify():
        assert set(store.list_pending_nodes("r")) == expected
        assert src.get_task_lease_state(task.task_id)[0] == 2

    def resolve_one():
        if not any(k in ("deferred", "foreign") for k in kinds.values()):
            assert box.stage_events([child_event(next(iter(kinds)))])[0] == 1
        rec, = box.claim_events(worker_id="bench", limit=1)
        rid = rec.event.payload["child_id"]
        assert box.nack_event(rec.event.event_id, rec.lease_token, force_dead=True) == 2
        assert runner._reconcile_page([(rid, did)]) == 1
        assert store.get_node_owner("r", rid)[2] == "DEAD"
        expected.remove((rid, did))
        verify()
        if kinds[rid] == "foreign":
            assert q.get_request_state(rid).value == "succeeded"

    verify()
    return runner, verify, resolve_one


def abnormal(client, case, size, trace):
    mix = ("ready", "deferred", "foreign", "missing") if case == "mixed" else (case,)
    kinds = {f"child-{i}": mix[i % len(mix)] for i in range(size)}
    runner, verify, resolve_one = children(client, kinds)
    rounds = []

    def recover():
        assert runner.recover_unfinished_dispatches() == 0
        assert runner._reconcile_orphaned_tracked_requests() == 0

    def page(rows):
        stats["max_page"] = max(stats.get("max_page", 0), len(rows))
        stats["visited"] += len(rows)
        return reconcile(rows)

    def fallback(rows):
        stats["individual"] += len(rows)
        return individually(rows)

    reconcile, individually = runner._reconcile_page, runner._reconcile_individually
    try:
        for _ in range(2):
            with patch.object(runner, "_reconcile_page", page), \
                    patch.object(runner, "_reconcile_individually", fallback), \
                    observe(client, legacy_key=runner.dispatch_store._tree_nodes_key) as stats:
                stats.update(visited=0, individual=0)
                recover()
            assert stats["max_page"] <= 128 and stats["visited"] == size
            assert stats["individual"] == size - sum(k == "ready" for k in kinds.values())
            assert runner.context.missing_source_settlement == ("missing" in mix)
            verify()
            rounds.append(stats)
        peak = peak_kib(recover) if trace else None
        verify()
        resolve_one()
        report(case, size, rounds=rounds, peak_KiB=peak, remaining=size - 1)
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def event_sample(client, size, old, trace):
    from strider.core.events import RedisEventOutboxStore, RuntimeEvent

    def run():
        box = RedisEventOutboxStore(uuid.uuid4().hex, redis_client=client)
        view = box.for_run("r")
        stages = {}
        for label in ("stage", "alias"):
            rows = [RuntimeEvent("post_commit", "same", payload={"i": i}, run_id="r",
                                 event_id=f"e{i}", idempotency_key=f"{label}-{i}", request_id="request")
                    for i in range(size)]
            with observe(client) as stages[label]:
                for page in pages(rows):
                    count, ids = view.stage_events(page)
                    assert count == (len(page) if label == "stage" else 0)
                    assert ids == [e.event_id for e in page]
        assert client.hlen(box.key_idem) == size * 2
        batches = []

        def limited(script, suffix):
            def counted(*, keys, args):
                batches.append(len(args) - suffix)
                return script(keys=keys, args=args)
            return counted

        with ExitStack() as stack:
            for name, suffix in (("_script_backfill", 1), ("_script_verify_members", 1), ("_script_verify_aliases", 0)):
                if hasattr(box, name):
                    stack.enter_context(patch.object(box, name, limited(getattr(box, name), suffix)))
            with observe(client) as stages["cold"]:
                box.rebuild_run_index()
        assert 0 < max(batches) <= 128
        with observe(client) as stages["hot"]:
            view = box.for_run("r")
        done = set()
        with observe(client) as stages["deliver"]:
            while len(done) < size:
                records = view.claim_events(worker_id="bench", limit=128)
                assert records
                for rec in records:
                    eid = rec.event.event_id
                    assert eid not in done and view.ack_event(eid, rec.lease_token)
                    done.add(eid)
        assert done == {f"e{i}" for i in range(size)}
        with observe(client) as stages["purge"]:
            purged = sum(view.purge_terminal_events(succeeded_max_age_seconds=0, limit=128)["succeeded"]
                         for _ in range((size + 127) // 128))
        assert purged == size and not client.hlen(box.key_meta) and not client.hlen(box.key_data)
        aliases = client.hlen(box.key_idem)
        assert aliases == (size if old else 0), aliases
        assert all(not s["scans"] for k, s in stages.items() if k != "cold")
        return dict(stages=stages, inventory_page=max(batches), aliases_left=aliases)

    sample = run()
    report("events", size, peak_KiB=peak_kib(run) if trace else None, **sample)


def dynamic(size, trace):
    from strider.core.runtime import PipelineConfig, RuntimeConfig, RuntimeContext
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.queue.base import InMemoryLeaseQueue

    class Target(BasePipeline):
        def __init__(self, pid):
            self.pipeline_id = pid

        def save_items(self, table, rows):
            assert self.pipeline_id not in closed
            live.append(len(set(threading.enumerate()) - initial))
            writes.append(self.pipeline_id)
            return True

        def close(self):
            closed.append(self.pipeline_id)

    def run():
        closed.clear()
        writes.clear()
        live.clear()
        cfg = RuntimeConfig(spider_name="reuse", pipeline=PipelineConfig(
            allow_legacy_item_pipelines=True, max_legacy_custom_workers=1))
        ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[], receipt_store=InMemoryReceiptStore())
        expected = []
        try:
            cached = Target("cached")
            for i in range(size):
                pid = f"p{i}"
                target = Target(pid)
                for j in range(2):
                    item = Item(id=j)
                    item.table_name, item.pipelines = "data", [cached, target]
                    assert ctx.commit_items([item], request_id=f"{pid}-{j}", lease_token="", committed_pipelines=set())
                    expected.extend(("cached", pid))
                    assert pid not in closed and "cached" not in closed
                    # 退出旧实例由同一执行线程排队处理。第二次提交完成时才能核对。
                    if j:
                        assert len(closed) == i, (i, closed)
        finally:
            ctx.close()
        assert writes == expected and Counter(closed) == Counter(["cached", *expected[1::4]])
        assert max(live) == 1 and not set(threading.enumerate()) - initial

    initial = set(threading.enumerate())
    closed, writes, live = [], [], []
    start = time.perf_counter()
    run()
    report("dynamic", size, ms=round(1000 * (time.perf_counter() - start), 2), threads=max(live),
           closed=len(closed), writes=len(writes), peak_KiB=peak_kib(run) if trace else None)


def selection(client, case, size, old, trace):
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import RetryConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
    from strider.core.serialization import ParserRegistry
    from strider.dedup.redis_item_dedup import RedisItemDedup
    from strider.network.item import Item
    from strider.network.request import Request
    from strider.pipelines import BasePipeline
    from strider.pipelines.sink_router import normalize_items_into_buckets
    from strider.queue.redis_lease import RedisLeaseQueue

    fault = case in ("before", "after")
    targets = 2 if case == "dual" else 1

    class Product(Item):
        __table_name__ = "products"

    def row(i):
        return Product(id=i) if fault or case == "flat" else Product(id=i, attributes={"tags": [{"value": [i, i]}]})

    class Parser(BaseParser):
        def parse(self, request, response):
            for i in range(size):
                yield row(i)

    class Sink(BasePipeline):
        def __init__(self, target):
            self.pipeline_id = target
            self.ids = []

        def save_items(self, table, items):
            stats.setdefault("first_ms", elapsed())
            for item in items:
                i = item["id"]
                if case != "flat":
                    assert item["attributes"]["tags"][0]["value"] == [i, i]
                self.ids.append(i)
            return True

    def elapsed():
        return round(1000 * (time.perf_counter() - start), 2)

    def run():
        nonlocal stats, start
        stats = dict(saves=0, ack=0)
        q = RedisLeaseQueue(uuid.uuid4().hex, redis_client=client)
        history = RedisItemDedup(namespace=uuid.uuid4().hex, redis_client=client)
        if fault:
            buckets, _, _ = normalize_items_into_buckets([row(i) for i in range(size)], item_dedup=history)
            history.add([fp for bucket in buckets for fp in bucket["fingerprints"]])
        sinks = [Sink(f"target{i}") for i in range(targets)]
        q.enqueue_request(Request("https://example.invalid", parser_name="Parser", auto_request=False),
                          run_id="r", request_id="x", max_retries=2)
        ctx = RuntimeContext(RuntimeConfig(spider_name="bench", thread_count=1, persist_task_result=False,
                                           retry=RetryConfig(retry_delay_seconds=0)),
                             run_id="r", queue=q, parser_registry=ParserRegistry([Parser()]),
                             pipelines=sinks, item_dedup=history)
        script, ack = q._script_task_result, q.ack

        def store(*, keys, args):
            if args[0] == "save":
                stats["saves"] += 1
                stats["bytes"] = len(args[3].encode())
                if fault and stats["saves"] == 1:
                    if case == "after":
                        script(keys=keys, args=args)
                    raise redis.ConnectionError(case)
            result = script(keys=keys, args=args)
            if args[0] == "save":
                stats.setdefault("saved_ms", elapsed())
            return result

        def complete(rid, token):
            snap = json.loads(q.get_task_result(rid))
            assert snap["item_dedup_decisions"] == ("0" if fault else "1") * size
            stats["ack"] += 1
            stats.setdefault("confirmed_ms", elapsed())
            return ack(rid, token)

        try:
            with patch.object(q, "_script_task_result", store), patch.object(q, "ack", complete), \
                    patch.object(history, "get_many", wraps=history.get_many) as get, \
                    patch.object(history, "add", wraps=history.add) as add:
                start = time.perf_counter()
                RuntimeExecutor(ctx).run_blocking(seed=False)
                stats.update(ms=elapsed(), lookups=get.call_count, adds=add.call_count)
        finally:
            ctx.close()
        assert q.is_completed("x") and stats["ack"] == 1
        assert all(sink.ids == ([] if fault else list(range(size))) for sink in sinks)
        batches = (size + 499) // 500
        assert stats["lookups"] == batches * (2 if old and case == "before" else 1), stats
        assert stats["saves"] == (2 if case == "before" else 1), stats
        assert not fault or stats["adds"] == 0
        return stats

    stats, start = {}, 0.0
    sample = run()
    report(case, size, **sample, peak_KiB=peak_kib(run) if trace else None)


def benchmark(path, port, mode, baseline=False):
    sys.path[:0] = [path, str(Path(__file__).resolve().parent)]
    import strider
    from benchmark_review6 import dedup
    assert Path(strider.__file__).resolve().parent == Path(path).resolve() / "strider"
    mode, pair = mode.split("/")
    trace = pair == "1"
    small = mode == "check"
    with redis.Redis(host="127.0.0.1", port=port) as client:
        report("start", 0, pair=int(pair), old=baseline, root=path, server=client.info("server")["redis_version"])
        if mode in ("all", "standard", "check", "f1"):
            for filtered in (False, True):
                for size in ([1] if small else [0, 1, 499, 500, 501, 1000]):
                    # 第六轮补充完成时已保存全过滤快照，两版均须验证。
                    dedup(client, size, filtered=filtered, baseline=False)
            for case in ("flat", "nested", "dual", "before", "after"):
                selection(client, case, 4 if small else 1000, baseline, trace)
        if mode in ("all", "standard", "check", "events"):
            event_sample(client, 8 if small else 1000, baseline, trace)
            dynamic(3 if small else 100, trace)
        if mode in ("all", "standard", "check", "f2"):
            for size in ([128] if small else [128, 1024]):
                normal(client, size, trace)
                sharded(client, size * 7 // 4)
        if mode in ("all", "check", "children"):
            for size in ([8] if small else [100, 1000, 10000]):
                for case in ("deferred", "foreign", "missing", "mixed"):
                    abnormal(client, case, size, trace)


def main():
    from benchmark_review6 import run_pair
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--pairs", type=int, choices=range(1, 11), default=3)
    parser.add_argument("mode", choices=["check", "all", "standard", "f1", "f2", "events", "children"])
    args = parser.parse_args()
    if not __debug__ or not (args.baseline / "strider").is_dir():
        parser.error("需要正常启用断言并指定含有 strider 的基线目录")
    for pair in range(1, args.pairs + 1):
        run_pair(__file__, args.baseline, f"{args.mode}/{pair}", reverse=pair % 2 == 0, cold_scripts=True)


if __name__ == "__main__":
    main()
