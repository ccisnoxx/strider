"""显式运行。旧版与候选只在一次性 Redis 上依次读写。"""
import os
import subprocess
import sys
import time
from unittest.mock import patch
import uuid
import zipfile

import pytest
import redis

from review3_cutover import ROOT, isolated_redis as isolated_redis
from review5_cutover import prior as prior5  # noqa: F401

BASE = "7bd66bc3775b9b49b5985d5795030dcdb4ac876f"


@pytest.fixture(scope="module")
def prior6(tmp_path_factory):
    path = tmp_path_factory.mktemp("before6")
    archive = path / "prior.zip"
    subprocess.run(["git", "archive", "--format=zip", "-o", str(archive), BASE, "strider"],
                   cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as src:
        src.extractall(path)
    return path


@pytest.fixture
def backend(request):
    if os.environ.get("STRIDER_REDIS_CLUSTER_URL"):
        client = redis.RedisCluster.from_url(os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True)
        try:
            yield client, "cluster"
        finally:
            client.close()
    else:
        client = request.getfixturevalue("isolated_redis")
        yield client, str(client.connection_pool.connection_kwargs["port"])


def legacy(prior, port, name, phase):
    subprocess.run([sys.executable, "-I", "-B", "-c", """
import json, os, sys, redis
sys.path.insert(0, sys.argv[1])
from strider.network.request import Request
from strider.queue.base import QueueGovernanceConfig, TaskResult, Lease
from strider.queue.redis_lease import RedisLeaseQueue
assert 'generation' not in Lease.__dataclass_fields__
port, name, phase = sys.argv[2:]
client = (redis.RedisCluster.from_url(os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True)
          if port == 'cluster' else redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True))
q = RedisLeaseQueue(name, redis_client=client, governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.3))
if phase in ("old_dead", "old_uncertain"):
    from strider.queue.base import UncertaintyRecord
    q = RedisLeaseQueue(name, redis_client=client)
    assert q.enqueue_request(Request("https://example.invalid/old", auto_request=False,
        parser_name="Parser"), request_id="x", run_id="r")
    token = q.claim("old")[0].lease_token
    if phase == "old_dead":
        assert q.nack("x", token, force_dead=True) == 2
    else:
        assert q.record_uncertainty("x", token, UncertaintyRecord("r","x","sink","key","table","sig","lost"))
    assert q.release_delivery_receipt("x", q.get_delivery_receipt("x"))
elif phase == "rollback":
    assert not q.enqueue("x", "{}")
    assert q.enqueue("next", "{}")
    assert q.ack("next", q.claim("legacy")[0].lease_token)
else:
    assert q.enqueue_request(Request("https://example.invalid/x", auto_request=False,
        parser_name="Parser"), request_id="x", run_id="r")
    lease = q.claim("legacy")[0]
    if phase != "only_child":
        rows = ({"operation": "save", "table": "items", "rows": [{"id": 1}]},)
        old = json.dumps(TaskResult("before", "x", "old", item_events=rows).to_dict())
        if phase == "unreadable":
            old = "{broken"
        assert q.save_task_result("x", old, lease_token=lease.lease_token)[0] == "saved"
        if phase not in ("unknown_commit", "unreadable"):
            assert q.record_pipeline_committed("x", "reports:daily:csv", lease_token=lease.lease_token)
    else:
        assert q.record_child_enqueued("x", "child", lease_token=lease.lease_token)
    q.nack("x", lease.lease_token, force_dead=phase == "expire")
client.close()
""", str(prior), port, name, phase], cwd=prior, check=True, timeout=30)


def test_expired_progress_and_drained_rollback(prior6, backend):
    from strider.queue.redis_lease import RedisLeaseQueue
    client, port = backend
    name = "cut6_" + uuid.uuid4().hex
    legacy(prior6, port, name, "expire")
    q = RedisLeaseQueue(name, redis_client=client)
    deadline = time.monotonic() + 4
    while client.hexists(q.key_payload, "x"):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert q.get_task_result("x") and q.has_task_progress("x")
    assert q.enqueue("x", "new", _root_identity="business")
    lease = q.claim("new")[0]
    assert lease.generation and lease.payload == "new"
    assert not q.get_task_result("x") and not q.has_task_progress("x")
    assert q.ack("x", lease.lease_token)
    assert q.inspect_task_root("x")[1] == "business"
    q.release_root_ack("x", "business")
    assert not client.hlen(q.key_pending_root_acks)
    legacy(prior6, port, name, "rollback")
    assert q.is_completed("x") and q.is_completed("next")


@pytest.mark.parametrize("phase", ["snapshot", "only_child", "unknown_commit", "unreadable"])
def test_unbound_legacy_progress_stops(prior6, backend, phase):
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
    from strider.core.serialization import ParserRegistry
    from strider.queue.redis_lease import RedisLeaseQueue
    client, port = backend
    name = "unbound_" + uuid.uuid4().hex
    legacy(prior6, port, name, phase)
    seen = []

    class Parser(BaseParser):
        def parse(self, request, response):
            seen.append(request.url)
            return []

    q = RedisLeaseQueue(name, redis_client=client)
    previous = q.get_task_progress("x")
    saved = q.get_task_result("x")
    if phase in ("unknown_commit", "unreadable"):
        assert not q.has_task_progress("x") and saved
    else:
        assert previous["children" if phase == "only_child" else "pipelines"]
    ctx = RuntimeContext(RuntimeConfig(spider_name=name, thread_count=1), queue=q,
                         parser_registry=ParserRegistry([Parser()]), run_id="r", pipelines=[])
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=False)
    assert not seen and not q.is_completed("x")
    assert q.get_task_progress("x") == previous
    assert saved == q.get_task_result("x")
    expected = "Unreadable TaskResult" if phase == "unreadable" else "Unbound legacy"
    assert expected in q.get_dead_letters()[0].last_error
    assert executor.result.delivery_status == "failed"


@pytest.mark.parametrize("confirmed", [False, True])
def test_partitioned_publication_takeover_twice(backend, confirmed):
    from strider.queue.base import QueueState
    from strider.queue.partitioned import PartitionedQueueBackend
    client, _ = backend
    name = "p6_" + uuid.uuid4().hex

    def reopen():
        return PartitionedQueueBackend.redis(name, num_partitions=1, redis_client=client,
                                              enable_priority_fairness=False)

    class Crash(BaseException):
        pass

    q = reopen()
    hook = ((q._all_shards[0], "activate_staged_publish") if confirmed
            else (q.coordinator, "confirm_published"))
    with pytest.raises(Crash), patch.object(*hook, side_effect=Crash()):
        q.enqueue("x", "new", _root_identity="verified")
    for step in range(2):
        q = reopen()
        q.recover_pending_publishes()
        q.reconcile_coordinator_state()
        if not step:
            assert q.coordinator.active_count() == 1
            assert q.inspect_task_root("x") == (QueueState.READY, "verified")
            (lease,) = q.claim("worker", count=2)
            assert lease.generation and lease.payload == "new"
            assert q.ack("x", lease.lease_token)
        else:
            assert not q.claim("late") and q.is_completed("x")
            assert q.inspect_task_root("x") == (QueueState.SUCCEEDED, "verified")
            q.release_root_ack("x", "verified")
            assert q.coordinator.lookup_route("x") is None
        assert not q.has_unfinished_publications()


@pytest.mark.parametrize("state", ["old_dead", "old_uncertain", "expire"])
def test_legacy_inventory_or_expired_receipt_without_ledger(prior6, backend, state):
    from strider.queue.redis_lease import RedisLeaseQueue
    from test_review6_results import resume, worker_result
    client, port = backend
    ns = "legacy6_" + uuid.uuid4().hex
    legacy(prior6, port, ns, state)
    queue = RedisLeaseQueue(ns, redis_client=client)
    if state == "expire":
        end = time.monotonic() + 4
        while client.hexists(queue.key_payload, "x"):
            assert time.monotonic() < end
            time.sleep(0.01)
        assert queue.stats().dead == 0 and queue.get_delivery_receipt("x")
    else:
        assert not queue.get_delivery_receipt("x") and client.hexists(queue.key_payload, "x")
    for _ in range(2):
        code, _, _, result = worker_result(resume(RedisLeaseQueue(ns, redis_client=client), allow=True))
        assert code and "queue_run_results" in result["missing_evidence"]
        assert result["delivery_status"] == {
            "expire": "unknown", "old_dead": "failed", "old_uncertain": "uncertain",
        }[state]


def test_partitioned_run_outcome_survives_shard_confirmation(backend):
    from strider.queue.partitioned import PartitionedQueueBackend
    from test_review6_results import enqueue, resume, worker_result

    client, _ = backend
    ns = "run6_" + uuid.uuid4().hex

    def reopen():
        return PartitionedQueueBackend.redis(ns, num_partitions=2, redis_client=client)

    q = reopen()
    enqueue(q, "failed")
    old = q.claim("w")[0]
    assert q.nack("failed", old.lease_token, force_dead=True) == 2
    assert q.release_delivery_receipt("failed", q.get_delivery_receipt("failed"))
    assert q.delete_dead_letter("failed")
    enqueue(q, "failed")
    new = q.claim("new")[0]
    assert new.generation != old.generation
    assert q.ack("failed", new.lease_token)
    for _ in range(2):
        q = reopen()
        q.reconcile_coordinator_state()
        code, _, _, result = worker_result(resume(q))
        assert code and result["delivery_status"] == "partial_failure"
        assert (result["dead"], result["succeeded"]) == (1, 1)
        assert not q.has_unfinished_publications() and not q.coordinator.active_count()


def test_legacy_native_keys_need_external_confirmation(prior6, tmp_path):
    """旧版 64 字符边界两侧的真实调用与持久化事件。"""
    import json
    from strider.core.exceptions import MigrationError
    from strider.pipelines import BasePipeline
    from strider.pipelines.sink_router import buckets_from_item_events, execute_buckets_for_pipelines
    from strider.queue.base import InMemoryLeaseQueue

    sample = tmp_path / "keys.json"
    subprocess.run([sys.executable, "-I", "-B", "-c", """
import json, sys
sys.path.insert(0, sys.argv[1])
from strider.network.item import UpdateItem
from strider.pipelines import BasePipeline
from strider.pipelines.receipt import IdempotentPipelineWrapper, InMemoryReceiptStore
from strider.pipelines.sink_router import normalize_items_into_buckets, execute_buckets_for_pipelines
from strider.queue.base import InMemoryLeaseQueue
class Native(BasePipeline):
    pipeline_id = 'native'
    def save_items(self, *args):
        raise AssertionError
    def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kw):
        keys.extend(idempotency_keys)
        return True
samples = []
for width in (24, 25):
    field = 'v' * width
    item = UpdateItem(id=1, **{field: 2})
    item.table_name, item.update_key = 'products', (field,)
    buckets, events, _ = normalize_items_into_buckets([item])
    keys = []
    for pipe in (Native(), IdempotentPipelineWrapper(Native(), InMemoryReceiptStore())):
        execute_buckets_for_pipelines([pipe], buckets, request_id='x', run_id='r',
            lease_token='', committed_pipelines=set(), queue=InMemoryLeaseQueue(),
            batch_max_size=1, result_digest='same')
    samples.append((events, keys))
with open(sys.argv[2], 'w') as f:
    json.dump(samples, f)
""", str(prior6), str(sample)], cwd=prior6, check=True, timeout=20)

    accepted = []

    class Native(BasePipeline):
        pipeline_id = "native"
        def save_items(self, *args):
            raise AssertionError
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kw):
            accepted.extend(idempotency_keys)
            return True

    def recover(events):
        pipe = Native()
        pipe.legacy_native_key_evidence = {
            ("default:native", safe[0]): dict(targets=["default:native"], namespace="csv",
                                               mode="direct", status="accepted")
        }
        execute_buckets_for_pipelines([pipe], buckets_from_item_events(events),
            request_id="x", run_id="r", lease_token="", committed_pipelines=set(),
            queue=InMemoryLeaseQueue(), batch_max_size=1, result_digest="same")

    (short, safe), (long, ambiguous) = json.loads(sample.read_text())
    assert len(safe) == len(ambiguous) == 2
    assert safe[0] == safe[1] and ambiguous[0] != ambiguous[1]
    recover(short)
    for _ in range(2):
        with pytest.raises(MigrationError, match="legacy native key"):
            recover(long)
    assert accepted == safe[:1]


def test_rejected_old_source_with_a_slow_root(prior5, isolated_redis):
    """旧源已提交拒绝，租约续期先于旧根 ACK，仍须保存待核对义务。"""
    import signal
    from threading import Event
    import review5_cutover

    ns = "slowroot_" + uuid.uuid4().hex[:12]
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    child = subprocess.run([sys.executable, "-IB", review5_cutover.__file__, str(prior5),
                            "redis-root", ns, port], timeout=30)
    assert child.returncode == -signal.SIGKILL

    def start():
        return review5_cutover._runner(ns, None, isolated_redis, with_root=True)

    runner = start()
    runner._task_renew_interval_seconds = 0.03
    store, box = runner.dispatch_store, runner.context.event_outbox
    dispatch, = store.list_active_dispatches("same")
    assert runner.task_source.get_task_lease_state("1")[0] == -1
    deadline = time.monotonic() + 3
    while box.reap_expired(retry_delay_seconds=0) != (1, 0):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    rejected, next_tick = Event(), Event()
    renew, scan = runner.task_source.renew_task, store.iter_lease_renewals

    def observe_rejection(*args, **kwargs):
        ok = renew(*args, **kwargs)
        if not ok:
            rejected.set()
        return ok

    def scan_again(*args, **kwargs):
        if rejected.is_set():
            next_tick.set()
        return scan(*args, **kwargs)

    def parse(request, response):
        assert next_tick.wait(3)
        return []

    with patch.object(runner.task_source, "renew_task", side_effect=observe_rejection), patch.object(
        store, "iter_lease_renewals", side_effect=scan_again
    ), patch.object(runner.parser_registry.get("Reject"), "parse", side_effect=parse):
        runner.run_blocking()
    assert next_tick.is_set() and runner.result.succeeded == 1
    assert box.get_event("reject").status.value == "succeeded"
    assert store.get_dispatch(dispatch.dispatch_id).status.value == "FAILED"
    assert not store.count_active_dispatches("same")
    assert "source_settlement" in runner.result.missing_evidence
    assert store.purge_settled_dispatches(run_id="same", max_age_seconds=0) == 1
    second = start()
    second.run_blocking()
    assert "source_settlement" in second.result.missing_evidence


@pytest.mark.parametrize("kind", ["redis", "partitioned"])
def test_recover_published_ack_by_page(backend, kind):
    from test_review6_tasks import setup_runner
    from strider.queue.base import QueueGovernanceConfig

    client, _ = backend
    runner, queue, source, _ = setup_runner(
        kind, client, QueueGovernanceConfig(completed_tombstone_ttl_seconds=0))
    try:
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        lease = queue.claim("consumer")[0]
        assert queue.ack(lease.request_id, lease.lease_token)
        assert not queue.get_request_state("target")
        assert list(queue.iter_pending_root_ack_ids()) == ["target"]
        with patch.object(queue, "get_request_state", side_effect=AssertionError("single read")):
            assert runner._reconcile_orphaned_tracked_requests() == 1
            assert runner._reconcile_orphaned_tracked_requests() == 0
        assert not list(queue.iter_pending_root_ack_ids())
        assert runner.dispatch_store.get_node_owner("r", "target")[2] == "SUCCEEDED"
        assert source.get_task_lease_state(task.task_id)[0] == 1
    finally:
        runner._close_seed_parsers()
        runner.context.close()

@pytest.mark.parametrize("reset", [False, True])
@pytest.mark.parametrize("confirmed", [False, True])
def test_replay_after_purge_only_delivers_missing_target(backend, confirmed, reset):
    from threading import Event
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import ParserWorker, RetryConfig, RuntimeConfig, RuntimeContext
    from strider.core.serialization import ParserRegistry
    from strider.network.item import Item
    from strider.network.request import Request
    from strider.pipelines import BasePipeline
    from strider.queue.base import QueueGovernanceConfig
    from strider.queue.partitioned import PartitionedQueueBackend

    client, _ = backend
    name = "progress6_" + uuid.uuid4().hex
    parsed, writes = [], []

    class Crash(BaseException):
        pass

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id == "x":
                yield Request("https://example.invalid/child", request_id="child", auto_request=False)
                row = Item(value=1)
                row.table_name = "products"
                yield row

    class Target(BasePipeline):
        def __init__(self, label):
            self.pipeline_id = label

        def save_items(self, table, rows):
            writes.append((self.pipeline_id, rows[0]["value"]))
            return self.pipeline_id != "B" or len(writes) > 2

    def reopen():
        return PartitionedQueueBackend.redis(
            name, redis_client=client, num_partitions=1, enable_priority_fairness=False,
            governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.3))

    def consume(q, leases):
        ctx = RuntimeContext(RuntimeConfig(spider_name=name, thread_count=1, retry=RetryConfig(max_retries=0)),
                             queue=q, run_id="r", parser_registry=ParserRegistry([Parser()]),
                             pipelines=[Target("A"), Target("B")])
        worker = ParserWorker("worker", ctx, Event())
        try:
            for lease in leases:
                worker.process_lease(lease)
        finally:
            worker._close_owned_resources()
            ctx.close()

    q = reopen()
    q.enqueue_request(Request("https://example.invalid/x", parser_name="Parser", auto_request=False),
                      request_id="x", run_id="r", max_retries=0)
    first, = q.claim("first")
    consume(q, [first])
    q = reopen()
    progress = q.get_task_progress("x")
    assert progress["children"] == ["child"] and len(progress["pipelines"]) == 1
    shard = q._all_shards[0]
    failed = client.zscore(shard.key_dead, "x")
    hook = (shard, "activate_staged_publish") if confirmed else (q.coordinator, "confirm_published")
    with pytest.raises(Crash), patch.object(*hook, side_effect=Crash()):
        q.replay_dead_letter("x", reset_attempts=reset)
    deadline = time.monotonic() + 4
    while shard._server_time() < failed + 0.3:
        assert time.monotonic() < deadline
        time.sleep(0.005)
    assert not q.purge_expired_dead_letters()
    for _ in range(2):
        q = reopen()
        q.recover_pending_publishes()
        q.reconcile_coordinator_state()
    leases = {lease.request_id: lease for lease in q.claim("worker", count=3)}
    assert sorted(leases) == ["child", "x"]
    assert leases["x"].generation == first.generation and leases["x"].attempt == (1 if reset else 2)
    assert q.get_task_progress("x") == progress
    consume(q, leases.values())
    q = reopen()
    assert sorted(parsed) == ["child", "x"] and writes == [("A", 1), ("B", 1), ("B", 1)]
    assert not q.claim("late") and q.coordinator.active_count() == 0
    assert not q.has_unfinished_publications()
    q.close()


def _native_samples(source, path):
    """用原实现构造计划，捕获实际送到每个原生目标的键。"""
    import json
    from strider.core.task_identity import compute_deterministic_seed_request_id, make_bounded_stable_key

    rid = compute_deterministic_seed_request_id("r", "", make_bounded_stable_key("mem", "1"))
    subprocess.run([sys.executable, "-I", "-B", "-c", """
import json, sys
sys.path.insert(0, sys.argv[1])
from strider.core.runtime import RuntimeContext, RuntimeConfig
from strider.network.item import UpdateItem
from strider.pipelines import BasePipeline
from strider.pipelines.receipt import IdempotentPipelineWrapper, InMemoryReceiptStore
from strider.pipelines.sink_router import normalize_items_into_buckets
from strider.queue.base import InMemoryLeaseQueue
class Native(BasePipeline):
    def __init__(self, name):
        self.pipeline_id = name
    def save_items(self, *args):
        raise AssertionError
    def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kwargs):
        keys[self.pipeline_id], = idempotency_keys
        return mode != "history" or self.pipeline_id == "a"
samples = {}
for layout in ("single", "pair", "named"):
    for width in (24, 25, 40):
        for mode in ("direct", "wrapped", "history"):
            keys = {}
            field = "v" * width
            item = UpdateItem(id=1, **{field: 2})
            item.table_name, item.update_key = "products", (field,)
            pipes = [Native(name) for name in ("a" if layout == "single" else "ab")]
            store = InMemoryReceiptStore()
            names = dict(a="old", b="other")
            if mode == "history":
                pipes = [IdempotentPipelineWrapper(p, store, pipeline_name=names[p.pipeline_id]) for p in pipes]
            routes = None
            if layout == "named":
                routes, pipes = dict(zip(("left", "right"), pipes)), []
                item.pipeline_routes = list(routes)
            buckets, events, _ = normalize_items_into_buckets([item])
            ctx = RuntimeContext(RuntimeConfig(spider_name="legacy"), run_id="r",
                queue=InMemoryLeaseQueue(), pipelines=pipes, pipeline_routes=routes,
                receipt_store=InMemoryReceiptStore() if mode == "wrapped" else None)
            try:
                ok = ctx.commit_items([], request_id=sys.argv[3], lease_token="",
                                        committed_pipelines=set(), buckets=buckets)
                assert bool(ok) == (mode != "history" or layout == "single")
            finally:
                ctx.close()
            if mode == "history":
                samples[f"{layout}/{width}/receipts"] = (names, list(store._receipts))
            samples[f"{layout}/{width}/{mode}"] = (events, buckets, keys)
with open(sys.argv[2], "w") as f:
    json.dump(samples, f)
""", str(source), str(path), rid], cwd=source, check=True, timeout=25)
    return rid, json.loads(path.read_text())


@pytest.fixture(scope="module")
def native_samples(prior6, tmp_path_factory):
    return _native_samples(prior6, tmp_path_factory.mktemp("native") / "sample.json")


@pytest.mark.parametrize("mode", ["direct", "wrapped"])
@pytest.mark.parametrize("width", [24, 25, 40])
@pytest.mark.parametrize("case", ["single", "pair", "named", "shared", "missing", "prebucket"])
def test_native_target_cutover(native_samples, mode, width, case):
    from strider.core.exceptions import MigrationError
    from strider.core.runtime import RuntimeConfig, RuntimeContext
    from strider.pipelines import BasePipeline
    from strider.pipelines.delivery import execute_buckets_for_pipelines
    from strider.pipelines.delivery_plan import buckets_from_item_events
    from strider.pipelines.receipt import IdempotentPipelineWrapper, InMemoryReceiptStore
    from strider.queue.base import InMemoryLeaseQueue

    rid, samples = native_samples
    layout = case if case in ("single", "named") else "pair"
    events, raw, keys = samples[f"{layout}/{width}/{mode}"]
    opposite = "wrapped" if mode == "direct" else "direct"
    other = samples[f"{layout}/{width}/{opposite}"][2]
    assert (keys == other) == (width == 24)
    assert len(set(keys.values())) == 1
    applied, calls = {("a", keys["a"])}, []  # A 已生效、响应丢失，B 没有执行。
    store = InMemoryReceiptStore() if mode == "direct" else None

    class Native(BasePipeline):
        def __init__(self, name, route):
            self.pipeline_id = name
            if not (case == "missing" and name == "b"):
                self.legacy_native_key_evidence = {
                    (f"{route}:{name}", keys[name]): dict(
                        targets=["left:a", "right:b"] if layout == "named" else ["default:" + n for n in keys],
                        namespace="shared" if case == "shared" else name, mode=mode,
                        status="accepted" if name == "a" else "absent",
                    )
                }

        def save_items(self, *args):
            raise AssertionError

        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, operation, update_keys, **kw):
            assert operation == "update" and update_keys == ("v" * width,)
            assert table == "products" and rows == [{"id": 1, "v" * width: 2}]
            key, = idempotency_keys
            calls.append((self.pipeline_id, key))
            applied.add(calls[-1])
            return True

    def recover():
        routes = None
        pipes = [Native(name, "default") for name in keys]
        if layout == "named":
            routes = {"left": Native("a", "left"), "right": Native("b", "right")}
            pipes = []
        if case == "prebucket":
            if store:
                pipes = [IdempotentPipelineWrapper(p, store, pipeline_name="default:" + p.pipeline_id)
                         for p in pipes]
            return execute_buckets_for_pipelines(
                pipes, raw, request_id=rid, run_id="r", queue=InMemoryLeaseQueue(),
                batch_max_size=1, result_digest="old", lease_token="", committed_pipelines=set())
        ctx = RuntimeContext(RuntimeConfig(spider_name="legacy"), run_id="r", queue=InMemoryLeaseQueue(),
                             pipelines=pipes, pipeline_routes=routes, receipt_store=store)
        try:
            return ctx.commit_items([], request_id=rid, lease_token="", committed_pipelines=set(),
                                    buckets=buckets_from_item_events(events))
        finally:
            ctx.close()

    if case in ("shared", "missing") or width > 24:
        for _ in range(2):
            with pytest.raises(MigrationError, match="legacy native key") as caught:
                recover()
            assert rid in str(caught.value) and "target" in str(caught.value)
        assert not calls and not (store and store._receipts)
        assert applied == {("a", keys["a"])}
    else:
        assert recover()
        assert calls == list(keys.items()) and applied == set(keys.items())
        if store:
            assert len(store._receipts) == len(keys) and all(len(k[2]) <= 64 for k in store._receipts)


@pytest.mark.parametrize("case", [
    "confirmed", "unknown", "drop", "rename", "empty", "ordinary", "missing_route", "version", "bool",
    "layout", "unmarked_single",
])
def test_legacy_seed_reclaim_retains_old_plan(native_samples, case):
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStatus
    from strider.core.task_runtime import TaskBatchRunner, InMemoryTaskSource
    from strider.pipelines import BasePipeline
    from strider.queue.base import InMemoryLeaseQueue

    rid, samples = native_samples
    confirmed = case == "confirmed"
    layout = ("single" if case in ("rename", "unmarked_single")
              else "named" if case == "missing_route" else "pair")
    events, _, keys = samples[f"{layout}/24/wrapped"]
    if case in ("version", "bool", "layout"):
        events = [dict(events[0], native_key_version={"version": 2.0, "bool": True, "layout": 2}[case])]
    targets = ["left:a", "right:b"] if layout == "named" else ["default:" + n for n in keys]
    src, queue = InMemoryTaskSource([{"id": "1"}], max_retries=5), InMemoryLeaseQueue()
    store = src.create_default_dispatch_store()
    task, = src.claim_tasks()
    prior = TaskDispatchRecord(
        "old", "r", "", "1", task.stable_key, task.lease_token, TaskDispatchStatus.STAGED,
        request_events=() if confirmed else ({"request_id": "root", "payload_json": "{}"},),
        item_events=tuple(events))
    assert store.stage_dispatch(prior)[0] == "staged"
    calls, regenerated = [], []

    class Parser(BaseParser):
        def start_requests(self, task):
            regenerated.append(task.id)
            return []

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name
            if case not in ("unknown", "unmarked_single") and name in keys:
                self.legacy_native_key_evidence = {
                    (targets[list(keys).index(name)], keys[name]): dict(
                        targets=targets, namespace=name, mode="wrapped",
                        status="accepted" if name == "a" else "absent")
                }

        def save_items(self, *args):
            raise AssertionError

        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, execution_context, **kw):
            assert execution_context.request_id == rid
            calls.append((self.pipeline_id, idempotency_keys[0]))
            return True

    class Ordinary(BasePipeline):
        pipeline_id = "a"

        def update_items(self, table, items, update_keys=()):
            calls.append(("ordinary", items))
            return True

        def save_items(self, *args):
            raise AssertionError

    for _ in range(1 if confirmed else 2):
        assert src.nack_task(task.task_id, lease_token=task.lease_token)
        task, = src.claim_tasks()
        names = {"drop": "a", "rename": "c", "empty": "", "missing_route": ""}.get(case, keys)
        pipes = [Ordinary()] if case == "ordinary" else [Target(n) for n in names]
        routes = {"left": Target("a")} if case == "missing_route" else None
        runner = TaskBatchRunner(RuntimeConfig(spider_name="oldseed"), task_source=src,
            queue=queue, dispatch_store=store, run_id="r", pipelines=pipes, pipeline_routes=routes,
            parser_registry=ParserRegistry([Parser()]))
        try:
            runner._dispatch_task_record(task)
            assert not regenerated
            if confirmed:
                assert calls == list(keys.items()) and src.get_task_lease_state("1")[0] == 1
            else:
                current = store.prior_seed(prior)
                assert current.item_events == tuple(events) and not current.seed_items_committed
                assert not current.source_settled and not calls and runner.context.missing_source_settlement
                assert queue.get_request_state("root") is None and not runner._dispatch_failures
                assert src.get_task_lease_state("1")[:2] == (2, task.lease_token)
        finally:
            runner._close_seed_parsers()
            runner.context.close()



def test_parked_generation_restores_missing_run_record_before_replay(backend):
    from strider.queue.base import QueueGovernanceConfig
    from strider.queue.redis_lease import RedisLeaseQueue
    from test_review6_results import enqueue, park_unknown, resume, worker_result

    client, _ = backend
    ns = "replay6_" + uuid.uuid4().hex

    def reopen():
        return RedisLeaseQueue(ns, redis_client=client,
                               governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.2))

    q = reopen()
    enqueue(q, "x")
    park_unknown(q, q.claim("old")[0])
    assert q.release_delivery_receipt("x", q.get_delivery_receipt("x"))
    client.delete(q.key_run_results)
    assert q.resolve_uncertainty("x", action="replay")
    assert q.nack("x", q.claim("new")[0].lease_token, force_dead=True) == 2
    assert q.release_delivery_receipt("x", q.get_delivery_receipt("x"))
    deadline = time.monotonic() + 4
    while client.hexists(q.key_payload, "x"):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    for _ in range(2):
        code, _, _, result = worker_result(resume(reopen(), allow=True))
        assert code == 1 and result["delivery_status"] == "uncertain"
        assert result["uncertain"] == 1 and not result["dead"]


def test_staged_unknown_recovered_before_activation(backend):
    from strider.queue.partitioned import PartitionedQueueBackend
    from test_review6_results import enqueue, park_unknown, resume, worker_result

    client, _ = backend
    ns = "stage6_" + uuid.uuid4().hex

    def reopen():
        return PartitionedQueueBackend.redis(ns, redis_client=client, num_partitions=1,
                                             enable_priority_fairness=False)

    q = reopen()
    shard = q._all_shards[0]
    enqueue(q, "x")
    park_unknown(q, q.claim("old")[0])
    with patch.object(shard, "activate_staged_publish", side_effect=RuntimeError("interrupted")):
        with pytest.raises(RuntimeError, match="interrupted"):
            q.resolve_uncertainty("x")
    client.delete(shard.key_run_results)
    q = reopen()
    for _ in range(2):
        q.recover_pending_publishes()
        q.reconcile_coordinator_state()
    assert q.nack("x", q.claim("new")[0].lease_token, force_dead=True) == 2
    enqueue(q, "good")
    assert q.ack("good", q.claim("successful")[0].lease_token)
    for _ in range(2):
        code, _, _, result = worker_result(resume(reopen(), allow=True))
        assert code == 1 and result["delivery_status"] == "uncertain"
        assert result["uncertain"] == result["succeeded"] == 1 and not result["dead"]


def test_outbox_cold_index_interrupt_and_reopen(prior6, backend):
    from strider.core.events import RedisEventOutboxStore
    from test_review6_results import run_event
    client, port = backend
    ns = "events6_" + uuid.uuid4().hex
    subprocess.run([sys.executable, "-I", "-B", "-c", """
import os, sys, redis
sys.path.insert(0, sys.argv[1])
from strider.core.events import RedisEventOutboxStore, RuntimeEvent
port, name = sys.argv[2:]
client = (redis.RedisCluster.from_url(os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True)
          if port == 'cluster' else redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True))
box = RedisEventOutboxStore(name, redis_client=client)
assert not hasattr(box, "key_run_index")
for i, run in enumerate(["a", "a", "a", "b", ""]):
    event = RuntimeEvent("post_commit", "same", payload={"i": i}, event_id=str(i), run_id=run)
    assert box.stage_events([event])[0] == 1
    if i in (0, 1):
        rec, = box.claim_events(worker_id="a", lease_seconds=30)
        if i == 0:
            assert box.nack_event("0", rec.lease_token, force_dead=True) == 2
""", str(prior6), port, ns], check=True)
    box = RedisEventOutboxStore(ns, redis_client=client)
    before = box.get_event("1")
    assert before and not client.exists(box.key_run_index)
    original = box._script_backfill

    def interrupt(**kw):
        original(keys=kw["keys"], args=[kw["args"][0], ""])
        raise ConnectionError("lost after partial backfill")

    with patch.object(box, "_script_backfill", side_effect=interrupt):
        with pytest.raises(ConnectionError, match="partial backfill"):
            box.for_run("a")
    assert client.zscore(box.key_run_index, "!ready") is None
    assert box.stage_events([run_event("b", "fresh")])[0] == 1
    for _ in range(2):
        a = RedisEventOutboxStore(ns, redis_client=client).for_run("a")
        b = RedisEventOutboxStore(ns, redis_client=client).for_run("b")
        assert a.stats() == dict(pending=1, leased=1, dead=1, succeeded=0)
        assert b.stats() == dict(pending=2, leased=0, dead=0, succeeded=0)
        assert a.get_event("1") == before and b.get_event("1") is None
        assert a.get_event("4") is None and b.get_event("4") is None
    for store, expected in [(b, {"3", "fresh"}), (a, {"2"})]:
        claimed = store.claim_events(worker_id="new")
        assert {rec.event.event_id for rec in claimed} == expected
        for rec in claimed:
            assert store.ack_event(rec.event.event_id, rec.lease_token)
    assert box.stats() == dict(pending=1, leased=1, dead=1, succeeded=3)
    assert box.get_event("4").attempts == 0


def test_outbox_rollback_reused_id_then_rebuild(prior6, backend):
    from strider.core.events import RedisEventOutboxStore
    from test_review6_results import run_event
    client, port = backend
    ns = "rollback6_" + uuid.uuid4().hex
    box = RedisEventOutboxStore(ns, redis_client=client)
    left = box.for_run("a")
    left.stage_events([run_event("a", "reused")])
    item, = left.claim_events(worker_id="a")
    assert left.ack_event("reused", item.lease_token)
    subprocess.run([sys.executable, "-I", "-B", "-c", """
import os, sys, redis
sys.path.insert(0, sys.argv[1])
from strider.core.events import RedisEventOutboxStore, RuntimeEvent
port, name = sys.argv[2:]
client = (redis.RedisCluster.from_url(os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True)
          if port == 'cluster' else redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True))
box = RedisEventOutboxStore(name, redis_client=client)
assert not hasattr(box, "key_run_index")
assert box.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
for eid in ("reused", "waiting"):
    ev = RuntimeEvent("post_commit", "same", payload={"id": eid}, run_id="b", event_id=eid)
    assert box.stage_events([ev])[0] == 1
    if eid == "reused":
        item, = box.claim_events(worker_id="b")
        assert box.nack_event(eid, item.lease_token, force_dead=True) == 2
""", str(prior6), port, ns], check=True)
    # 即使操作员漏做冷重建，旧完成索引也不能删除新运行的死信。
    with pytest.raises(redis.ResponseError, match="index"):
        left.purge_terminal_events(succeeded_max_age_seconds=0)
    assert box.get_event("reused").event.run_id == "b"
    for _ in range(2):
        box.rebuild_run_index()
        a, b = box.for_run("a"), box.for_run("b")
        assert not any(a.stats().values())
        assert b.stats() == dict(pending=1, leased=0, dead=1, succeeded=0)
        assert not a.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"]
        assert b.get_dead_events()[0].event.event_id == "reused"
    event, = b.claim_events(worker_id="b")
    assert event.event.event_id == "waiting"
    assert b.ack_event("waiting", event.lease_token)


@pytest.mark.parametrize("kind", ["redis", "partitioned"])
@pytest.mark.parametrize("full", [True, False])
def test_filtered_result_takeover(backend, kind, full):
    from test_review6_dedup import check_filtered_recovery

    check_filtered_recovery(backend[0], kind, full, [1], "x")


@pytest.mark.parametrize("writer", ["prior6"] + (["a1"] if os.environ.get("STRIDER_REVIEW6_A1") else []))
@pytest.mark.parametrize("phase", ["child", "drain", "quarantine"])
def test_filtered_legacy_handoff(prior6, backend, writer, phase):
    """旧版只有混合输出可恢复。纯过滤须在旧侧排空或隔离，不能从空键推断首次选择。"""
    from test_review6_dedup import filtered_context
    from test_review6_results import Resume
    from test_review6_shutdown import worker_result
    from strider.queue.redis_lease import RedisLeaseQueue
    from strider.dedup.redis_item_dedup import RedisItemDedup

    client, port = backend
    name = "handoff_" + uuid.uuid4().hex
    source = prior6 if writer == "prior6" else os.environ["STRIDER_REVIEW6_A1"]
    subprocess.run([sys.executable, "-I", "-B", "-c", """
import json, os, sys, redis
from pathlib import Path
from unittest.mock import patch
sys.path[:0] = sys.argv[1:3]
import strider
assert Path(strider.__file__).resolve().parent == Path(sys.argv[1]).resolve() / "strider"
from test_review6_dedup import (BeforeAck, enqueue_filtered, expire_history, filtered_context,
                               filtered_history, process_once, RedisLeaseQueue)
port, name, phase = sys.argv[3:]
client = (redis.RedisCluster.from_url(os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True)
          if port == "cluster" else redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True))
q = RedisLeaseQueue(name, redis_client=client)
enqueue_filtered(q)
history, writes, parses = filtered_history(client, name), [], []
def context():
    return filtered_context(q, history, [1], writes, parses, full=True, child=phase == "child")
lease, = q.claim("old")
with patch.object(q, "ack", side_effect=BeforeAck):
    try:
        process_once(context(), lease)
    except BeforeAck:
        pass
    else:
        raise AssertionError("old ACK interruption not reached")
raw = q.get_task_result("x")
if phase == "child":
    assert json.loads(raw)["item_dedup_decisions"] == "0"
    assert q.ack("c", q.claim("child")[0].lease_token)
else:
    assert raw is None
if phase == "quarantine":
    expire_history(client, history)
    assert q.nack("x", lease.lease_token, force_dead=True, error="unverified old selection") == 2
else:
    assert q.nack("x", lease.lease_token, delay_seconds=0) == 1
    if phase == "drain":
        process_once(context(), q.claim("drain")[0])
        assert q.is_completed("x") and len(parses) == 2
    expire_history(client, history)
assert not writes
client.close()
""", str(source), str(ROOT / "tests"), port, name, phase], cwd=source, check=True, timeout=30)
    history = RedisItemDedup(namespace=name, redis_client=client)
    writes, parses = [], []
    q = RedisLeaseQueue(name, redis_client=client)
    prior = q.get_task_result("x")
    assert bool(prior) == (phase == "child")
    failed = phase == "quarantine" or (phase == "child" and writer == "prior6")
    with patch.object(history, "get_many", wraps=history.get_many) as get:
        for _ in range(2):
            ctx = filtered_context(RedisLeaseQueue(name, redis_client=client), history, [1], writes, parses, full=True)
            code, _, _, result = worker_result(Resume(ctx))
            assert not get.called and not writes and not parses
            assert q.is_completed("x") == (not failed)
            assert q.stats().dead == int(failed)
            if failed:
                assert code and result["dead"] == 1 and q.get_task_result("x") == prior
            elif writer == "a1" and phase == "child":
                assert q.is_completed("c") and code == 0 and result["succeeded"] == 2
