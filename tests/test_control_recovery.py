"""F04 本地恢复，使用隔离真实 Redis，逐项核对控制事实与实际队列。"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import json
from pathlib import Path
import sys
import time
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.control.seed_stream import RecoverySeedStream
from strider.core.base_parser import BaseParser
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.network.request import Request
from strider.queue import RedisLeaseQueue
from test_control_create_once import service
from test_diagnostics_inventory import local_redis
from test_review3_stage1_queue import queue_redis  # noqa: F401


ROOT = Path(__file__).resolve().parents[1]
PLAN = control.RecoveryPlan("checkpoint", "binding", "snapshot", 2)


@pytest.fixture
def runs(queue_redis):
    return service(queue_redis, "recovery_" + uuid4().hex)


def create(runs, key, previous=None, plan=PLAN, *, params=None, digest="d"):
    return runs.create_run_once(key, "demo", params or {}, digest, plan, previous)


def execute(runs, key):
    sup = control.WorkerSupervisor(
        runs.store, runs.command_queue, spider_registry={"demo": "tests.fixtures_recovery:recovering"},
        python_executable=sys.executable, cwd=str(ROOT),
        env={"PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"},
    )
    try:
        deadline = time.monotonic() + 15
        while not (record := runs.get_run(key)).status.is_terminal:
            assert time.monotonic() < deadline, record
            sup.process_once()
            time.sleep(0.02)
        assert record.exit_proof and record.exit_proof.matches(record)
        return record
    finally:
        sup.stop()


@pytest.mark.parametrize("mode,generated", [
    ("checkpoint", [b"a", b"b"]),
    ("deterministic_reseed", [b"a", b"a", b"b"]),
    ("consume_only", [b"a", b"b"]),
])
def test_real_worker_recovery(runs, mode, generated):
    client = runs.store.redis_client
    first = uuid4().hex
    second = uuid4().hex
    plan = control.RecoveryPlan(mode, "binding", "snapshot", 2)
    params = {"port": client.connection_pool.connection_kwargs["port"]}
    root = create(runs, first, plan=plan, params=params).record
    assert root.run_context == control.RunContext(first, first, plan)
    failed = execute(runs, first)
    assert failed.status == control.RunStatus.FAILED
    assert failed.seed_cursor == (2 if mode == "consume_only" else 1), failed.error
    assert failed.seed_complete is (mode == "consume_only")
    resumed = create(runs, second, first, plan, params=params, digest="new").record
    offset = int(mode == "checkpoint")
    assert resumed.run_context == control.RunContext(second, first, plan, first, offset)
    assert resumed.seed_cursor == (2 if mode == "consume_only" else offset)
    assert resumed.seed_complete == failed.seed_complete
    assert runs.get_run(first).successor_run_id == second
    assert not create(runs, second, first, plan, params=params, digest="new").created
    done = execute(runs, second)
    assert done.status == control.RunStatus.SUCCEEDED, done.error
    assert done.seed_cursor == 2 and done.seed_complete
    assert done == create(runs, second, first, plan, params=params, digest="new").record
    view = control.AdminRunView(done)
    assert view["run_context"] == resumed.run_context.to_dict()
    assert view["seed_cursor"] == 2 and view["seed_complete"]
    assert "activation_token" not in view
    assert [json.loads(x) for x in client.lrange(first + ":contexts", 0, -1)] == [
        root.run_context.to_dict(), resumed.run_context.to_dict()
    ]
    assert client.lrange(first + ":generated", 0, -1) == generated
    assert sorted(json.loads(x) for x in client.lrange(first + ":requests", 0, -1)) == [
        ["a", "https://example.invalid/a"], ["b", "https://example.invalid/b"]
    ]
    q = RedisLeaseQueue("demo:" + first, redis_client=client)
    assert set(client.zrange(q.key_completed, 0, -1)) == {b"a", b"b"}
    assert not client.hlen(q.key_payload)
    assert not client.exists(RedisLeaseQueue("demo:" + second, redis_client=client).key_seed_proofs)
    assert runs.store.count_active_runs() == 0
    assert runs.command_queue.stats() == control.CommandQueueStats()


@pytest.mark.parametrize("bad", [True, False, None, -1, 2**31, "1", 1.0])
def test_seed_declaration_and_progress_are_strict(bad):
    with pytest.raises(ValueError):
        replace(PLAN, seed_count=bad)
    with pytest.raises(ValueError):
        control.RunContext("new", "root", PLAN, "root", bad)
    ctx = control.RunContext("root", "root", PLAN)
    with pytest.raises(ValueError):
        control.RunRecord("root", "demo", run_context=ctx, seed_cursor=bad)


def test_contract_round_trip_and_invalid_combinations():
    assert replace(PLAN, seed_count=2**31 - 1).seed_count == 2**31 - 1
    ctx = control.RunContext("next", "root", PLAN, "root", 1)
    record = control.RunRecord("next", "demo", run_context=ctx, seed_cursor=2)
    assert control.RunRecord.from_dict(record.to_internal_dict()) == record
    assert control.RunContext.from_dict(ctx.to_dict()) == ctx
    assert control.RecoveryPlan.from_dict(PLAN.to_dict()) == PLAN
    assert "run_context" not in control.PublicRunView(record)
    with pytest.raises(ValueError):
        control.RecoveryPlan.from_dict(dict(mode="checkpoint", binding_id="a", snapshot_id="b"))
    for invalid in ({"mode": "file_cursor"}, {"snapshot_id": ""}, {"binding_id": " "}):
        with pytest.raises(ValueError):
            replace(PLAN, **invalid)
    for invalid in (
        {"seed_cursor": 3}, {"seed_cursor": 0}, {"seed_cursor": 1, "seed_complete": True},
        {"seed_complete": 1}, {"run_id": "other"},
    ):
        with pytest.raises(ValueError):
            replace(record, **invalid)
    with pytest.raises(ValueError):
        replace(ctx, recovery_plan=replace(PLAN, mode="deterministic_reseed"))
    with pytest.raises(ValueError):
        replace(ctx, previous_control_run_id=None)


def activate(runs, record, *, takeover=False, lease=30):
    store = runs.store
    if takeover:
        assert store.claim_owner(record.run_id, "lost", "host", 0.1, activation_token="old")[1]
        time.sleep(0.12)
    cmd = runs.command_queue.consume()
    assert cmd.run_id == record.run_id
    claimed, ok = store.claim_owner(
        record.run_id, "sup", "host", 30, activation_token="current", allow_expired_takeover=takeover,
    )
    assert ok and runs.command_queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
    active, ok = store.confirm_worker_activation(
        record.run_id, "sup", claimed.owner_epoch, pid=123, process_birth_time=1.0,
        activation_token="current", owner_lease_seconds=lease, execution_ref="pid:123",
    )
    assert ok
    return active


def fail_after_activation(runs, record):
    # 控制存储故障注入使用确定的执行身份。真实 poll 证明另由子进程用例覆盖。
    proof = control.LocalExitProof(
        record.run_id, record.owner_epoch, "host", "sup", "pid:123", 1,
        "local_process.poll", runs.store.server_time(), 123, 1.0,
    )
    assert runs.store.record_exit_proof(proof)[1]
    failed, ok = runs.store.release_owner(
        record.run_id, "sup", record.owner_epoch, final_status=control.RunStatus.FAILED, exit_code=1,
    )
    assert ok
    return failed


def root_request(key="a", body="v"):
    return Request(f"https://example.invalid/{key}", request_id=key, json={"value": body}, auto_request=False)


@contextmanager
def stream_for(runs, record, items, *, business=None):
    ctx = record.run_context
    queue = RedisLeaseQueue("demo:" + ctx.runtime_run_id, redis_client=business or runs.store.redis_client)

    class Source(BaseParser):
        def start_requests(self):
            return iter(items)

    runtime = RuntimeContext(
        RuntimeConfig(spider_name="demo", thread_count=1, require_idempotent_sinks=True),
        run_id=ctx.runtime_run_id, parser_registry=ParserRegistry([Source()]), queue=queue, pipelines=[],
    )
    try:
        executor = RuntimeExecutor(runtime, run_context=ctx)
        session = RecoverySeedStream(runs.store, ctx, record.owner_epoch, "current", {})
        session.bind(executor)
        yield executor, queue
    finally:
        runtime.close()


def assert_payloads(queue, runtime, expected):
    client = queue.get_shared_redis_client()
    def text(value):
        return value.decode() if isinstance(value, bytes) else value

    actual = {text(k): json.loads(v) for k, v in client.hgetall(queue.key_payload).items()}
    assert set(actual) == set(expected)
    assert {text(k) for k in client.zrange(queue.key_ready, 0, -1)} == set(expected)
    for key, value in actual.items():
        assert value["request_id"] == key and value["run_id"] == runtime
        assert value["url"] == f"https://example.invalid/{key}"
        assert value["json"] == {"value": "v"}


@pytest.mark.parametrize("mode", ["checkpoint", "deterministic_reseed"])
@pytest.mark.parametrize("lost", ["before_insert", "before_cursor", "after_cursor", "after_last"])
def test_interrupt_resume_and_exact_set(runs, mode, lost, monkeypatch):
    plan = replace(PLAN, mode=mode)
    first = uuid4().hex
    active = activate(runs, create(runs, first, plan=plan).record)
    with stream_for(runs, active, [root_request("a"), root_request("b")]) as (executor, queue):
        original = queue.enqueue_recovery_seed

        def interrupted(position, *args, **kwargs):
            if lost == "before_insert":
                raise ConnectionError("not sent")
            if lost == "after_cursor" and position == 1:
                raise ConnectionError("after confirmation")
            inserted = original(position, *args, **kwargs)
            if lost == "before_cursor":
                raise ConnectionError("reply lost")
            return inserted

        monkeypatch.setattr(queue, "enqueue_recovery_seed", interrupted)
        if lost == "after_last":
            def interrupt_finish():
                raise ConnectionError("after last confirmation")

            monkeypatch.setattr(executor.recovery_stream, "finish", interrupt_finish)
        with pytest.raises(ConnectionError):
            executor.seed_start_requests()
        present = {"before_insert": 0, "before_cursor": 1, "after_cursor": 1, "after_last": 2}[lost]
        assert_payloads(queue, first, "ab"[:present])
        previous = fail_after_activation(runs, active)
        assert previous.seed_cursor == (0 if lost == "before_cursor" else present)
        assert not previous.seed_complete
        assert create(runs, first, plan=plan).record == previous
    resumed = create(runs, "next", first, plan).record
    start = previous.seed_cursor if mode == "checkpoint" else 0
    assert resumed.run_context.resume_from == resumed.seed_cursor == start
    active = activate(runs, resumed, takeover=True)
    assert active.owner_epoch == 2 and active.seed_cursor == start
    with stream_for(runs, active, [root_request(k) for k in "ab"[start:]]) as (executor, queue):
        assert executor.seed_start_requests() == 2 - present
        assert_payloads(queue, first, "ab")
        assert queue.get_shared_redis_client().hget(queue.key_seed_proofs, "count") == b"2"
    current = runs.get_run("next")
    assert current.seed_complete and current.seed_cursor == 2
    assert create(runs, "next", first, plan).record == current
    with pytest.raises(control.RecoveryRejectedError):
        runs.store._report_seed_progress(
            previous.run_context, activation_token="current", owner_epoch=1, cursor=previous.seed_cursor,
            complete=False,
        )
    assert runs.get_run(first).seed_cursor == previous.seed_cursor


@pytest.mark.parametrize("case", ["under", "over", "missing_id", "duplicate", "foreign", "non_request", "stop"])
def test_invalid_stream_never_completes(runs, case):
    key = uuid4().hex
    active = activate(runs, create(runs, key).record)
    samples = {
        "under": [root_request()], "over": [root_request(k) for k in "abc"],
        "missing_id": [Request("https://example.invalid")], "duplicate": [root_request(), root_request()],
        "foreign": [root_request()], "non_request": [lambda: None], "stop": [],
    }
    with stream_for(runs, active, samples[case]) as (executor, q):
        if case == "foreign":
            q.enqueue_request(root_request(), run_id="other")
        if case == "stop":
            executor._stop_event.set()
            assert executor.seed_start_requests() == 0
        else:
            with pytest.raises(ValueError):
                executor.seed_start_requests()
        current = runs.get_run(key)
        assert not current.seed_complete
        assert current.seed_cursor == {"under": 1, "over": 2, "duplicate": 1}.get(case, 0)
        assert int(q.get_shared_redis_client().hget(q.key_seed_proofs, "count")) == current.seed_cursor


def test_zero_normal_exhaustion_and_new_run_count(runs):
    plan = replace(PLAN, seed_count=0)
    key = uuid4().hex
    rec = activate(runs, create(runs, key, plan=plan).record)
    assert not rec.seed_complete
    with stream_for(runs, rec, []) as (executor, _):
        assert executor.seed_start_requests() == 0
    assert fail_after_activation(runs, rec).seed_complete
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "rerun", plan=PLAN)
    independent = create(runs, "rerun", plan=plan).record
    assert independent.seed_cursor == 0 and not independent.seed_complete
    assert independent.run_context.runtime_run_id == "rerun"


def test_successor_cas_quota_reentry_and_expired_predecessor(queue_redis):
    runs = service(queue_redis, uuid4().hex, ttl=60)
    previous = fail_after_activation(runs, activate(runs, create(runs, "root").record))
    key = runs.store._run_key("root")
    before = queue_redis.pttl(key)

    def compete(index):
        try:
            return create(runs, f"child{index}", "root")
        except control.RecoveryRejectedError:
            return None

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(compete, range(12)))
    [created] = [r for r in results if r is not None]
    assert created.created
    winner = created.record.run_id
    assert runs.get_run("root").successor_run_id == winner
    assert 0 < queue_redis.pttl(key) <= before
    assert runs.command_queue.stats().pending == 1
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.save(previous)
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.save(control.RunRecord("root", "demo"))
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.transition("root", expected_statuses=None, updater=lambda r: setattr(r, "successor_run_id", None))
    assert runs.get_run("root").successor_run_id == winner
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "fork", "root")
    queue_redis.delete(key)
    result = create(runs, winner, "root")
    assert result.record == created.record and not result.created
    with pytest.raises(control.RunIdentityConflictError):
        create(runs, winner, "different")
    assert runs.command_queue.stats().pending == 1


def test_ambiguous_reply_and_interrupted_binding(runs, monkeypatch):
    from strider.control.store import _RUN_CREATE_AND_PUBLISH_LUA

    first = fail_after_activation(runs, activate(runs, create(runs, "first").record))
    client = runs.store.redis_client
    original = runs.store._script_create_and_publish

    def lose_reply(**kwargs):
        original(**kwargs)
        raise redis.ConnectionError("response lost")

    script = _RUN_CREATE_AND_PUBLISH_LUA.replace(
        "redis.call('SET', previous, ARGV[12], 'KEEPTTL')", "error('interrupted bind')"
    )
    monkeypatch.setattr(runs.store, "_script_create_and_publish", client.register_script(script))
    with pytest.raises(control.RunCreationUnconfirmedError):
        create(runs, "interrupted", "first")
    assert runs.get_run("first") == first
    assert runs.get_run("interrupted") is None
    assert runs.command_queue.stats().pending == 0 and not runs.store.count_active_runs()
    monkeypatch.setattr(runs.store, "_script_create_and_publish", lose_reply)
    with pytest.raises(control.RunCreationUnconfirmedError):
        create(runs, "next", "first")
    restarted = service(client, runs.store.namespace)
    result = create(restarted, "next", "first")
    assert not result.created and restarted.get_run("first").successor_run_id == "next"
    assert restarted.command_queue.stats().pending == 1


def test_reject_incomplete_or_different_predecessor(runs):
    root = create(runs, "first").record
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "next", "first")
    with pytest.raises(control.RunIdentityConflictError):
        create(runs, "first", plan=None)
    with pytest.raises(control.RunIdentityConflictError):
        create(runs, "first", plan=replace(PLAN, mode="consume_only"))
    fail_after_activation(runs, activate(runs, root))
    for changed in [
        {"plan": replace(PLAN, mode="consume_only")}, {"plan": replace(PLAN, binding_id="other")},
        {"plan": replace(PLAN, snapshot_id="other")}, {"plan": replace(PLAN, seed_count=1)},
        {"params": {"other": 1}}, {"previous": "absent"}, {"previous": "next"},
    ]:
        with pytest.raises(control.RecoveryRejectedError):
            create(runs, "next", **{"previous": "first", **changed})
    with pytest.raises(control.RecoveryRejectedError):
        runs.create_run_once("next", "other", {}, "d", PLAN, "first")
    assert not runs.get_run("first").successor_run_id
    assert not runs.get_run("next") and not runs.command_queue.stats().pending


@pytest.mark.parametrize("field", [
    "seed_count", "request_digest", "exit_proof_json", "cursor", "seed_intent", "seed_verified",
    "seed_dataset", "successor_run_id", "owner_lease_expires_at", "launch_pending", "termination_unverified",
])
def test_legacy_or_corrupt_evidence_cannot_be_adopted(runs, field):
    fail_after_activation(runs, activate(runs, create(runs, "first").record))
    client = runs.store.redis_client
    key = runs.store._run_key("first")
    data = json.loads(client.get(key))
    if field == "seed_count":
        del data["run_context"]["recovery_plan"]["seed_count"]
    elif field == "cursor":
        data["seed_cursor"] = 3
    else:
        del data[field]
    client.set(key, json.dumps(data))
    before = client.get(key)
    if field in ("seed_count", "request_digest"):
        assert control.AdminRunView(runs.get_run("first"))["run_context"] == data["run_context"]
        with pytest.raises(control.RunCreationUnconfirmedError):
            create(runs, "first")
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "next", "first")
    assert client.get(key) == before and runs.command_queue.stats().pending == 0


def test_lost_successor_field_cannot_fork_chain(runs):
    runs.max_active_runs = 2
    fail_after_activation(runs, activate(runs, create(runs, "first").record))
    second = create(runs, "second", "first").record
    client = runs.store.redis_client
    key = runs.store._run_key("first")
    data = json.loads(client.get(key))
    assert data.pop("successor_run_id") == "second"
    client.set(key, json.dumps(data))
    before = client.get(key)
    assert create(runs, "second", "first").record == second
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "third", "first")
    assert client.get(key) == before and not runs.get_run("third")
    assert runs.command_queue.stats().pending == 1


@pytest.mark.parametrize("field", ["seed_verified", "seed_dataset", "seed_intent"])
def test_docker_cannot_claim_partial_successor(runs, field):
    fail_after_activation(runs, activate(runs, create(runs, "first").record))
    create(runs, "second", "first")
    client = runs.store.redis_client
    key = runs.store._run_key("second")
    data = json.loads(client.get(key))
    del data[field]
    client.set(key, json.dumps(data))
    before = client.get(key)
    assert not runs.store.claim_owner(
        "second", "sup", "host", 30, activation_token="t", execution_backend="docker",
    )[1]
    assert client.get(key) == before and runs.command_queue.stats().pending == 1


def test_consume_only_requires_observed_end(runs):
    plan = replace(PLAN, mode="consume_only")
    active = activate(runs, create(runs, uuid4().hex, plan=plan).record)
    with stream_for(runs, active, []) as (executor, _):
        for key in "ab":
            executor.recovery_stream.enqueue(root_request(key), 0)
    previous = fail_after_activation(runs, active)
    assert previous.seed_cursor == 2 and not previous.seed_complete
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "next", previous.run_id, plan)


@pytest.mark.parametrize("fault", ["order", "body", "payload", "proof", "ready", "meta", "missing"])
def test_replay_rejects_changed_or_unverifiable_prefix(runs, fault):
    plan = replace(PLAN, mode="deterministic_reseed")
    first = uuid4().hex
    active = activate(runs, create(runs, first, plan=plan).record)
    with stream_for(runs, active, [root_request(k) for k in "ab"]) as (executor, q):
        assert executor.seed_start_requests() == 2
    fail_after_activation(runs, active)
    active = activate(runs, create(runs, "next", first, plan).record)
    client = runs.store.redis_client
    if fault == "payload":
        data = json.loads(client.hget(q.key_payload, "a"))
        data["json"] = {"value": "changed"}
        client.hset(q.key_payload, "a", json.dumps(data))
    if fault == "proof":
        client.delete(q.key_seed_proofs)
    if fault == "ready":
        client.zrem(q.key_ready, "a")
    if fault == "meta":
        client.hdel(q.key_meta, "a")
    if fault == "missing":
        client.hdel(q.key_payload, "a")
        client.zrem(q.key_ready, "a")
    sequence = [root_request(k) for k in ("ba" if fault == "order" else "ab")]
    if fault == "body":
        sequence[0] = root_request(body="changed")
    before = client.hgetall(q.key_payload)
    with pytest.raises(ValueError):
        with stream_for(runs, active, sequence) as (executor, _):
            executor.seed_start_requests()
    assert client.hgetall(q.key_payload) == before
    assert not runs.get_run("next").seed_complete and runs.get_run("next").seed_cursor == 0


@pytest.mark.parametrize("fault", ["expired", "fenced", "stop", "stale", "different_plan", "skip"])
def test_owner_check_at_publication_and_progress(runs, monkeypatch, fault):
    key = uuid4().hex
    active = activate(runs, create(runs, key).record, takeover=True, lease=0.35 if fault == "expired" else 30)
    store = runs.store
    with stream_for(runs, active, [root_request(), root_request("b")]) as (executor, q):
        original = q.enqueue_recovery_seed

        def pause(*args, **kwargs):
            if fault == "expired":
                time.sleep(0.4)
            if fault == "fenced":
                assert store.claim_termination(
                    key, expected_owner_epoch=2, terminator_id="sup", allow_same_owner=True,
                )[1]
            if fault == "stop":
                runs.stop_run(key)
            return original(*args, **kwargs)

        monkeypatch.setattr(q, "enqueue_recovery_seed", pause)
        with pytest.raises(ValueError):
            if fault in ("stale", "different_plan", "skip"):
                ctx = active.run_context
                if fault == "different_plan":
                    ctx = replace(ctx, recovery_plan=replace(PLAN, snapshot_id="other"))
                store._report_seed_progress(
                    ctx, owner_epoch=1 if fault == "stale" else 2,
                    activation_token="old" if fault == "stale" else "current",
                    cursor=2 if fault == "skip" else 0, complete=False,
                )
            else:
                executor.seed_start_requests()
        assert_payloads(q, key, "")
        assert q.get_shared_redis_client().hget(q.key_seed_proofs, "count") == b"0"
        assert runs.get_run(key).seed_cursor == 0 and not runs.get_run(key).seed_complete


def test_two_real_databases_restart_while_confirmation_missing(tmp_path, monkeypatch):
    ctl = tmp_path / "control"
    biz = tmp_path / "business"
    ctl.mkdir()
    biz.mkdir()
    first = uuid4().hex
    with local_redis(ctl) as client, local_redis(biz) as other:
        runs = service(client, first)
        active = activate(runs, create(runs, first).record)
        with stream_for(runs, active, [root_request()], business=other) as (executor, q):
            assert executor.recovery_stream.owner_key is None
            original = q.enqueue_recovery_seed

            def interrupt(*args, **kwargs):
                assert original(*args, **kwargs)
                raise ConnectionError("lost after enqueue")

            monkeypatch.setattr(q, "enqueue_recovery_seed", interrupt)
            with pytest.raises(ConnectionError):
                executor.seed_start_requests()
            assert_payloads(q, first, "a")
        previous = fail_after_activation(runs, active)
        assert previous.seed_intent and not previous.seed_cursor
        assert other.save() and client.save()

    with local_redis(ctl) as client, local_redis(biz) as other:
        runs = service(client, first)
        assert runs.get_run(first) == previous
        resumed = activate(runs, create(runs, "next", first).record)
        empty = tmp_path / "empty"
        empty.mkdir()
        with local_redis(empty) as wrong:
            with pytest.raises(ValueError, match="代次"):
                with stream_for(runs, resumed, [root_request()], business=wrong) as (executor, q):
                    executor.seed_start_requests()
            # 构建 RuntimeContext 时 P1-06 会初始化空事件索引。不得有队列、投种或事件正文。
            index = f"strider:evoutbox:{{demo:{first}}}:by_run_v1"
            assert list(wrong.scan_iter()) == [index]
            assert all(name.startswith("!") for name in wrong.zrange(index, 0, -1))
            assert other.zrange("sq:{demo:" + first + "}:ready", 0, -1) == ["a"]
        with stream_for(runs, resumed, [root_request(body="changed")], business=other) as (executor, q):
            with pytest.raises(control.RecoveryRejectedError):
                executor.seed_start_requests()
            assert_payloads(q, first, "a")
        with stream_for(runs, resumed, [root_request(), root_request("b")], business=other) as (executor, q):
            assert executor.seed_start_requests() == 1
            assert_payloads(q, first, "ab")
            assert not client.exists(q.key_seed_proofs)
        assert runs.get_run("next").seed_complete and runs.get_run("next").seed_intent is None


def test_split_store_expired_publication_is_rejected(runs, tmp_path, monkeypatch):
    key = uuid4().hex
    with local_redis(tmp_path) as business:
        active = activate(runs, create(runs, key).record, lease=0.3)
        with stream_for(runs, active, [root_request()], business=business) as (executor, q):
            original = q.enqueue_recovery_seed

            def expired(*args, **kwargs):
                time.sleep(0.35)
                return original(*args, **kwargs)

            monkeypatch.setattr(q, "enqueue_recovery_seed", expired)
            with pytest.raises(ValueError, match="授权"):
                executor.seed_start_requests()
            assert_payloads(q, key, "")
            assert runs.get_run(key).seed_cursor == 0


def test_missing_completed_proof_cannot_silently_replay(runs):
    key = uuid4().hex
    plan = replace(PLAN, mode="consume_only")
    client = runs.store.redis_client
    params = {"port": client.connection_pool.connection_kwargs["port"]}
    create(runs, key, plan=plan, params=params)
    assert execute(runs, key).seed_complete
    q = RedisLeaseQueue("demo:" + key, redis_client=client)
    assert client.zrem(q.key_completed, "a") == 1
    create(runs, "next", key, plan, params=params)
    failed = execute(runs, "next")
    assert failed.status == control.RunStatus.FAILED and "证据" in failed.error
    assert client.lrange(key + ":generated", 0, -1) == [b"a", b"b"]


def test_unverified_start_and_wrong_factory_cannot_seed(runs):
    key = uuid4().hex
    store = runs.store
    create(runs, key)
    for backend, token in (("kubernetes", "t"), ("docker", None)):
        record, claimed = store.claim_owner(
            key, "sup", "host", 30, activation_token=token, execution_backend=backend,
        )
        assert not claimed and record.owner_epoch == 0
    data = json.loads(store.redis_client.get(store._run_key(key)))
    del data["run_context"]["recovery_plan"]["seed_count"]
    store.redis_client.set(store._run_key(key), json.dumps(data))
    assert not store.claim_owner(key, "sup", "host", 30, activation_token="t")[1]
    sup = control.WorkerSupervisor(
        store, runs.command_queue, spider_registry={"demo": "tests.fixtures_recovery:recovering"}
    )
    try:
        assert sup.process_once()
        rejected = runs.get_run(key)
        assert rejected.status == control.RunStatus.FAILED and rejected.owner_epoch == 0
    finally:
        sup.stop()
    other = uuid4().hex
    create(runs, other, plan=replace(PLAN, snapshot_id="new"))
    failed = execute(runs, other)
    assert failed.status == control.RunStatus.FAILED and "工厂" in failed.error
    assert failed.seed_cursor == 0 and not failed.seed_complete
    assert not store.redis_client.exists(other + ":contexts")


@pytest.mark.parametrize("field,invalid", [
    ("seed_cursor", False), ("seed_complete", 0), ("seed_verified", 0.0),
    ("request_digest", "another"), ("seed_generation", None),
])
def test_generic_transition_cannot_retype_or_overwrite_frozen_data(runs, field, invalid):
    original = create(runs, "first").record
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.transition("first", expected_statuses=None, updater=lambda r: setattr(r, field, invalid))
    assert runs.get_run("first") == original


@pytest.mark.parametrize("mode", ["checkpoint", "deterministic_reseed"])
def test_repeat_recovery_preserves_prefix_and_only_latest_can_continue(runs, mode):
    first = uuid4().hex
    plan = replace(PLAN, mode=mode)
    root = activate(runs, create(runs, first, plan=plan).record)

    def cut():
        yield root_request()
        raise RuntimeError("producer interrupted")

    with stream_for(runs, root, cut()) as (executor, queue):
        with pytest.raises(RuntimeError, match="interrupted"):
            executor.seed_start_requests()
        assert_payloads(queue, first, "a")
    fail_after_activation(runs, root)
    middle = activate(runs, create(runs, "second", first, plan).record)
    # 新代在继续投种或重验前中断，不能忘记祖先已确认的 A。
    failed = fail_after_activation(runs, middle)
    assert failed.seed_verified == 1 and failed.seed_cursor == int(mode == "checkpoint")
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "fork", first, plan)
    last = activate(runs, create(runs, "third", "second", plan).record)
    assert last.run_context.runtime_run_id == first
    assert last.run_context.previous_control_run_id == "second"
    assert last.seed_generation == root.seed_generation
    with stream_for(runs, last, [root_request(k) for k in "ab"[last.seed_cursor:]]) as (executor, queue):
        assert executor.seed_start_requests() == 1
        assert_payloads(queue, first, "ab")
    assert runs.get_run("third").seed_complete
    assert runs.get_run("second").successor_run_id == "third"
    assert runs.get_run(first).successor_run_id == "second"


def test_switch_before_first_intent_never_initializes_two_queues(runs, tmp_path):
    key = uuid4().hex
    original = runs.store.redis_client
    first = activate(runs, create(runs, key).record)
    with stream_for(runs, first, []) as (_, q):
        dataset = runs.get_run(key).seed_dataset
        assert dataset and not runs.get_run(key).seed_intent
    fail_after_activation(runs, first)
    second = activate(runs, create(runs, "second", key).record)
    assert second.seed_dataset == dataset
    with local_redis(tmp_path) as wrong:
        with pytest.raises(ValueError, match="代次"):
            with stream_for(runs, second, [root_request()], business=wrong) as (executor, _):
                executor.seed_start_requests()
        assert not wrong.exists(q.key_payload, q.key_ready, q.key_seed_proofs)
        assert not original.exists(q.key_payload, q.key_ready)
    fail_after_activation(runs, second)
    third = activate(runs, create(runs, "third", "second").record)
    with stream_for(runs, third, [root_request(k) for k in "ab"]) as (executor, queue):
        assert executor.seed_start_requests() == 2
        assert_payloads(queue, key, "ab")
    assert runs.get_run("third").seed_dataset == dataset


def test_guarded_recovery_publishes_attachments_once_on_cold_cache(runs, queue_redis, monkeypatch):
    fail_after_activation(runs, activate(runs, create(runs, "root").record))
    keys = [f"{runs.store.namespace}:console:{kind}:child" for kind in ("profile", "directive")]

    def publish(check, data):
        return runs.create_run_once(
            "child", "demo", {}, "d", PLAN, "root", before_publish=check,
            attachments=tuple((key, data, 60) for key in keys),
        )

    def reject():
        raise RuntimeError("expired")

    with pytest.raises(RuntimeError, match="expired"):
        publish(reject, b"stale")
    assert not queue_redis.exists(*keys) and not runs.get_run("child")
    assert runs.command_queue.stats().pending == 0

    calls = []
    original = queue_redis.execute_command

    def trace(*args, **kwargs):
        calls.append(args[0])
        return original(*args, **kwargs)

    def cold():
        queue_redis.script_flush()
        monkeypatch.setattr(queue_redis, "execute_command", trace)

    assert publish(cold, b"current").created
    assert calls[0] == "EVAL"
    assert not publish(lambda: None, b"changed").created
    assert all(0 < queue_redis.ttl(key) <= 60 for key in keys)
    assert all(value in (b"current", "current") for value in queue_redis.mget(keys))
    assert runs.command_queue.stats().pending == 1
