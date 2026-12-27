"""第六轮隔离实测。--baseline 指向包含旧 strider/ 的目录，两版共用临时 Redis。"""
import argparse
from contextlib import ExitStack
import gc
from importlib import import_module
import json
from pathlib import Path
import socket
from statistics import median
import subprocess
import sys
import tempfile
import time
import tracemalloc
from unittest.mock import patch
import uuid

import redis


def measure(run):
    gc.collect()
    start = time.perf_counter()
    result = run()
    return result, round((time.perf_counter() - start) * 1000, 2)


def dedup(client, size, *, filtered, baseline):
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
    from strider.core.serialization import ParserRegistry
    from strider.dedup.redis_item_dedup import RedisItemDedup
    from strider.network.item import Item
    from strider.network.request import Request
    from strider.pipelines import BasePipeline
    from strider.queue.base import InMemoryLeaseQueue

    class Product(Item):
        __table_name__ = "products"

    class Parser(BaseParser):
        def parse(self, request, response):
            for i in range(size):
                yield Product(id=i)

    class Sink(BasePipeline):
        def save_items(self, table, items):
            if not written:
                first_writes.append(round((time.perf_counter() - started) * 1000, 2))
            written.extend(item["id"] for item in items)
            return True

    delivery = import_module("strider.core.delivery" if "strider.core.delivery" in sys.modules
                             else "strider.core.lease_processor")
    normalize = delivery._normalize_items_into_buckets
    timings, first_writes, first_saves = [], [], []
    for attempt in range(5):
        history = RedisItemDedup(namespace=uuid.uuid4().hex, redis_client=client)
        client.script_load(history._script_get.script)
        client.script_load(history._script_add.script)
        if filtered and size:
            buckets, _, _ = normalize([Product(id=i) for i in range(size)], item_dedup=history)
            history.add([fp for bucket in buckets for fp in bucket["fingerprints"]])
        written, selections, snapshots = [], [], []
        queue = InMemoryLeaseQueue()
        persist = queue.save_task_result

        def observe_selection(*args, **kwargs):
            result = normalize(*args, **kwargs)
            selections.append(kwargs["dedup_plan"].decisions)
            return result

        def save(rid, raw, **kwargs):
            result = persist(rid, raw, **kwargs)
            first_saves.append(round((time.perf_counter() - started) * 1000, 2))
            snapshots.append(raw)
            return result

        queue.save_task_result = save
        queue.enqueue_request(Request("https://example.invalid", parser_name="Parser", auto_request=False),
                              run_id="r", request_id="x")
        ctx = RuntimeContext(RuntimeConfig(spider_name="bench"), run_id="r", queue=queue,
                             parser_registry=ParserRegistry([Parser()]), pipelines=[Sink()], item_dedup=history)
        executor = RuntimeExecutor(ctx)
        original = client.execute_command
        counts = {"get": 0, "add": 0, "load": 0, "max_keys": 0}

        def counted(command, *args, **kwargs):
            if command == "EVALSHA" and args[0] == history._script_get.sha:
                counts["get"] += 1
                counts["max_keys"] = max(counts["max_keys"], len(args) - 5)
            elif command == "EVALSHA" and args[0] == history._script_add.sha:
                counts["add"] += 1
            elif command == "SCRIPT LOAD":
                counts["load"] += 1
            return original(command, *args, **kwargs)

        client.execute_command = counted
        try:
            if attempt == 4:
                tracemalloc.start()
            gc.collect()
            started = time.perf_counter()
            with patch.object(delivery, "_normalize_items_into_buckets", observe_selection):
                executor.run_blocking(seed=False)
            ms = round((time.perf_counter() - started) * 1000, 2)
            if attempt == 4:
                peak = tracemalloc.get_traced_memory()[1]
                tracemalloc.stop()
            elif attempt:
                timings.append(ms)
        finally:
            client.execute_command = original
            ctx.close()
        assert queue.is_completed("x") and written == ([] if filtered else list(range(size)))
        decisions = ("0" if filtered else "1") * size
        assert selections == [decisions]
        if not baseline or not filtered:
            assert len(snapshots) == int(bool(size))
        if snapshots:
            assert len(snapshots) == 1 and json.loads(snapshots[0])["item_dedup_decisions"] == decisions
        assert history.cardinality() == size
        batch = callable(getattr(history, "get_many", None))
        assert counts["get"] == ((size + 499) // 500 if batch else size), counts
        assert counts["add"] == (0 if filtered else (size + 499) // 500) and counts["load"] == 0, counts
        assert counts["max_keys"] <= 500
    print(json.dumps(dict(size=size, filtered=filtered, **counts, ms=timings, first_ms=first_writes[1:4],
                          saves=len(snapshots), snapshot_bytes=sum(len(s.encode()) for s in snapshots),
                          saved_ms=first_saves[1:4], rows_s=round(1000 * size / median(timings)),
                          peak_KiB=round(peak / 1024))), flush=True)


def recovery_sample(client, size):
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStatus, task_root_identity
    from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
    from strider.queue.redis_lease import RedisLeaseQueue

    name = uuid.uuid4().hex
    q = RedisLeaseQueue(name, redis_client=client)
    src = RedisTaskSource(name, redis_client=client)
    runner = TaskBatchRunner(RuntimeConfig(spider_name="bench"), run_id="r", task_source=src,
                             queue=q, pipelines=[], parser_registry=ParserRegistry([BaseParser()]))
    store = runner.dispatch_store
    groups = {"big": size, "acks": size // 8, "old": size // 8, "foreign": 1}
    groups.update({f"small{i}": 1 for i in range(size // 2)})
    groups.update({f"tail{i}": 0 for i in range(size // 16)})
    groups.update({f"done{i}": 0 for i in range(size // 16)})
    assert src.add_tasks({"id": k} for k in groups) == len(groups)
    tasks = src.claim_tasks(len(groups), lease_seconds=600, owner_id="r")
    assert len(tasks) == len(groups)
    expected, pending, terminal = set(), set(), set()
    for task in tasks:
        did = task.task_id
        run_id = "foreign" if did == "foreign" else "r"
        events = []
        for i in range(groups[did]):
            rid = f"{did}-{i}"
            identity = task_root_identity(run_id, did, None, rid)
            events.append(dict(request_id=rid, payload_json="{}", root_identity=identity))
            if run_id == "r":
                assert q.enqueue(rid, "{}", _root_identity=identity, priority=1 if did == "acks" else 500)
                expected.add((rid, did))
                if did != "acks":
                    pending.add((rid, did))
        rec = TaskDispatchRecord(did, run_id, "", did, task.stable_key, task.lease_token,
                                 TaskDispatchStatus.STAGED, request_events=tuple(events))
        assert store.stage_dispatch(rec)[0] == "staged"
        assert store.mark_publishing(did, claim_token=task.lease_token)
        decision = store.mark_published(did, claim_token=task.lease_token)
        if not events:
            assert decision.action == "ack"
            terminal.add(did)
            if did.startswith("done"):
                runner._apply_completion_decision(decision)
        if did == "old":
            meta = json.loads(client.hget(store._dispatches_key, did))
            meta.pop("tree_format")
            client.hset(store._dispatches_key, did, json.dumps(meta))
            tree = {event["request_id"]: "PENDING" for event in events}
            legacy = json.dumps(tree)
            client.hset(store._tree_nodes_key, did, legacy)
            client.hdel(store._pending_nodes_key(run_id), *tree)
    for _ in range(groups["acks"]):
        lease = q.claim("bench")[0]
        assert lease.request_id.startswith("acks-"), lease.request_id
        assert q.ack(lease.request_id, lease.lease_token)
    assert set(store.list_pending_nodes("r")) == expected
    assert {d.dispatch_id for d in store.list_active_dispatches("r")} == {d for _, d in expected}
    assert {d.dispatch_id for d in store.list_unsettled_dispatches("r")} == {
        did for did in terminal if did.startswith("tail")}
    runner._prepare_legacy_intents()

    def verify():
        assert set(store.list_pending_nodes("r")) == pending
        assert not store.list_unsettled_dispatches("r")
        assert store.list_pending_nodes("foreign") == [("foreign-0", "foreign")]
        assert not list(q.iter_pending_root_ack_ids())
        assert all(src.get_task_lease_state(did)[0] == 1 for did in terminal | {"acks"})
        assert all(src.get_task_lease_state(did)[0] == 2 for did in groups.keys() - terminal - {"acks"})
        assert all(q.get_request_state(rid).value == "ready" for rid, _ in pending)
        assert all(store.get_node_owner("r", rid)[2] == "SUCCEEDED" for rid, _ in expected - pending)
        runner.context.close()

    return runner, verify, len(expected), len(legacy)


def child_sample(client, case):
    """一个已确认父节点和一个旧子节点。两版本均使用相同的持久队列和派发存储。"""
    from strider.core.base_parser import BaseParser
    from strider.core.events import DEFERRED_CHILD_PUBLISH_HANDLER, InMemoryEventOutboxStore, RuntimeEvent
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
    src.add_tasks([{"id": "source"}])
    outbox = InMemoryEventOutboxStore()
    runner = TaskBatchRunner(RuntimeConfig(spider_name="bench"), run_id="r", task_source=src,
                             queue=q, pipelines=[], parser_registry=ParserRegistry([Parser()]),
                             event_outbox=outbox)
    store = runner.dispatch_store
    task, = src.claim_tasks(lease_seconds=600, owner_id="r")
    runner._dispatch_task_record(task)
    assert store.register_child_enqueuing("r", "parent", "child")
    assert store.register_child_enqueued("r", "parent", "child")
    assert q.ack("parent", q.claim("worker")[0].lease_token)
    # 只回调父节点。提前扫描整棵树会在计时前处理缺证的子节点。
    runner._on_request_finished("parent", "succeeded")
    assert store.get_node_owner("r", "parent")[2] == "SUCCEEDED"
    runner._prepare_legacy_intents()
    if case in ("deferred", "foreign"):
        from strider.core.event_identity import deferred_child_identity
        key, eid = deferred_child_identity("r", "child")
        event = RuntimeEvent(event_id=eid, idempotency_key=key, run_id="r", request_id="parent",
                             event_type="deferred_child", handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
                             payload={"child_id": "child", "parent_request_id": "parent", "payload_json": "{}"})
        assert outbox.stage_events([event])[0] == 1
        assert runner.context.is_deferred_child_pending("child")
    if case == "foreign":
        assert q.enqueue("child", "{}") and q.ack("child", q.claim("other")[0].lease_token)
    assert len(store.list_pending_nodes("r")) == 1

    def verify():
        pending = len(store.list_pending_nodes("r"))
        state = src.get_task_lease_state(task.task_id)[0]
        missing = runner.context.missing_source_settlement
        runner._close_seed_parsers()
        runner.context.close()
        return dict(pending=pending, source=state, missing=missing)

    return runner, verify, 1, 0


def measure_recovery(client, runner, trace):
    calls, rounds, maximum, legacy_reads = 0, [], {}, []
    send = redis.Connection.send_packed_command
    execute = client.execute_command
    store, queue = runner.dispatch_store, runner.context.queue

    def sent(conn, *args, **kwargs):
        nonlocal calls
        calls += 1
        return send(conn, *args, **kwargs)

    def counted(cmd, *args, **kwargs):
        result = execute(cmd, *args, **kwargs)
        if cmd in ("SSCAN", "HSCAN", "SMEMBERS", "HGETALL", "HMGET"):
            n = len(result[1] if cmd in ("SSCAN", "HSCAN") else result)
            maximum[cmd] = max(maximum.get(cmd, 0), n)
        if cmd == "HGET" and args[0] == store._tree_nodes_key and result:
            legacy_reads.append(len(result))
        return result

    def bounded(name, operation):
        def inspected(rows):
            maximum[name] = max(maximum.get(name, 0), len(rows))
            return operation(rows)
        return inspected

    peak = None
    with ExitStack() as scope:
        scope.enter_context(patch.object(redis.Connection, "send_packed_command", sent))
        scope.enter_context(patch.object(client, "execute_command", counted))
        for owner, name in ((runner, "_reconcile_page"), (queue, "inspect_recovery_page"),
                            (runner, "_reconcile_individually")):
            if hasattr(owner, name):
                scope.enter_context(patch.object(owner, name, bounded(name, getattr(owner, name))))
        gc.collect()
        if trace:
            tracemalloc.start()
            scope.callback(tracemalloc.stop)
        for _ in range(2):
            start = time.perf_counter()
            settled = runner.recover_unfinished_dispatches()
            mid = time.perf_counter()
            finished = runner._reconcile_orphaned_tracked_requests()
            end = time.perf_counter()
            rounds.append((round((mid - start) * 1000, 2), round((end - mid) * 1000, 2),
                           settled, finished, calls))
        if trace:
            peak = round(tracemalloc.get_traced_memory()[1] / 1024)
    return rounds, maximum, legacy_reads, peak


def recovery(client, *, baseline):
    cases = [128, 1024]
    # 早于 A1 的旧包没有独立的事件身份模块，仅比较原有树样本。
    if not baseline or "strider.core.event_identity" in sys.modules:
        cases.extend(["deferred", "foreign", "missing"])
    for case in cases:
        tree = isinstance(case, int)
        for trace in (False, True):
            runner, verify, count, legacy = (recovery_sample(client, case) if tree else child_sample(client, case))
            rounds, maximum, reads, peak = measure_recovery(client, runner, trace)
            outcome = verify()
            if tree:
                assert [r[2:4] for r in rounds] == [(case // 16, case // 8), (0, 0)], rounds
                if not baseline:
                    assert reads == [legacy, legacy], reads
                    assert not maximum.get("_reconcile_individually")
            elif not baseline:
                assert outcome == dict(pending=1, source=2, missing=case == "missing"), outcome
                assert all(r[2:4] == (0, 0) for r in rounds)
            if not baseline:
                assert "SMEMBERS" not in maximum and "HGETALL" not in maximum, maximum
                for name in ("_reconcile_page", "inspect_recovery_page", "HMGET"):
                    assert 0 < maximum[name] <= 128, maximum
            if not trace:
                print(json.dumps(dict(case=case, pending=count, legacy_bytes=legacy, legacy_reads=reads,
                                      rounds=rounds, max_response=maximum, outcome=outcome)), flush=True)
            else:
                print(json.dumps(dict(case=case, peak_KiB=peak)), flush=True)


def benchmark(path, port, mode, baseline=False):
    sys.path.insert(0, path)
    import strider
    assert Path(strider.__file__).resolve().parent == Path(path).resolve() / "strider"
    client = redis.Redis(host="127.0.0.1", port=port)
    print(path, client.info("server")["redis_version"], flush=True)
    if mode == "dedup":
        for filtered in (False, True):
            for size in (0, 1, 499, 500, 501, 1000):
                dedup(client, size, filtered=filtered, baseline=baseline)
    else:
        recovery(client, baseline=baseline)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("mode", choices=["dedup", "recovery"])
    args = parser.parse_args()
    run_pair(__file__, args.baseline, args.mode)


def run_pair(script, old_root, mode, *, reverse=False, cold_scripts=False):
    """每对候选共享一个独占实例。子进程仅从指定的源码目录导入 strider。"""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryDirectory() as tmp:
        server = subprocess.Popen(["redis-server", "--bind", "127.0.0.1", "--port", str(port),
                                   "--save", "", "--appendonly", "no", "--dir", tmp],
                                  stdout=subprocess.DEVNULL)
        try:
            client = redis.Redis(host="127.0.0.1", port=port)
            for _ in range(100):
                try:
                    if server.poll() is None and client.info("server")["process_id"] == server.pid:
                        break
                except redis.ConnectionError:
                    time.sleep(0.02)
            else:
                raise RuntimeError("Redis benchmark server unavailable")
            versions = [(True, old_root), (False, Path(script).resolve().parents[1])]
            for baseline, path in (reversed(versions) if reverse else versions):
                if path:
                    if cold_scripts:
                        assert server.poll() is None and client.info("server")["process_id"] == server.pid
                        client.script_flush()
                    subprocess.run([sys.executable, "-I", "-B", "-c",
                                    "import runpy,sys; runpy.run_path(sys.argv[1])['benchmark']("
                                    "sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5] == '1')",
                                    str(Path(script).resolve()), str(path.resolve()), str(port), mode,
                                    str(int(baseline))],
                                   cwd=tmp, check=True)
        finally:
            server.terminate()
            server.wait(timeout=10)
            print("Redis exit", server.returncode)


if __name__ == "__main__":
    main()
