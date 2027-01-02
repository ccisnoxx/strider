"""F04 真实 Redis 协作。控制命名空间按成员独立，业务运行共用。"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import json
import sys
from threading import Event
import time
from uuid import uuid4

import pytest
import redis

from strider import control, diagnostics
from strider.control import worker_entry
from strider.control.recovery import CooperationMember
from strider.control.seed_stream import RecoverySeedStream
from strider.core.base_parser import BaseParser
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.queue import RedisLeaseQueue
from test_control_create_once import ROOT, service
from test_control_recovery import activate, root_request
from test_diagnostics_inventory import local_redis
from test_review3_stage1_queue import queue_redis  # noqa: F401


def plan(count=2):
    return control.CooperationPlan.from_dict(dict(
        runtime_run_id=uuid4().hex, seeder_id="seeder", consumer_ids=["consumer"],
        binding_id="binding", snapshot_id="snapshot", seed_count=count,
    ))


def create(client, p, member, params=None):
    runs = service(client, p.runtime_run_id + member)
    record = runs.create_run_once(member, "demo", params or {}, "digest-" + member, cooperation=p).record
    return runs, record


def supervisor(runs, factory="cooperating"):
    return control.WorkerSupervisor(
        runs.store, runs.command_queue, spider_registry={"demo": "tests.fixtures_cooperation:" + factory},
        python_executable=sys.executable, cwd=str(ROOT),
        env={"PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"},
    )


def until(condition, *supervisors):
    deadline = time.monotonic() + 15
    while not condition():
        assert time.monotonic() < deadline
        for sup in supervisors:
            sup.process_once()
        time.sleep(0.02)


@pytest.mark.parametrize("first,separate", [("seeder", False), ("consumer", False), ("seeder", True)])
def test_two_local_workers(queue_redis, first, separate, monkeypatch, request):
    client, p = queue_redis, plan()
    control_client = client
    if separate:
        control_client = redis.Redis(host="127.0.0.1", port=client.connection_pool.connection_kwargs["port"], db=1)
        request.addfinalizer(control_client.close)
    runtime = p.runtime_run_id
    params = {"port": client.connection_pool.connection_kwargs["port"], "ids": [[], 2**60 + 1]}
    group = control.RedisCooperation(client, "demo", p, params)
    assert group.namespace == "demo:" + runtime
    group.prepare()
    q = RedisLeaseQueue(group.namespace, redis_client=client)
    generation = client.hget(q.key_seed_proofs, "generation")
    runs = {key: create(control_client, p, key, params)[0] for key in p.members}
    if separate:
        # 旧 Supervisor 已领取但未激活。原 START 重投只能由新一代启动一个 seeder。
        assert runs[first].store.claim_owner(first, "lost", "host", 0.1, activation_token="old")[1]
        time.sleep(0.15)
    sups = {k: supervisor(r) for k, r in runs.items()}

    def records():
        return [r.get_run(k) for k, r in runs.items()]

    try:
        until(lambda: runs[first].get_run(first).seed_dataset, sups[first])
        for _ in range(3):
            group.prepare()
            sups[first].process_once()
            time.sleep(0.05)
        assert not client.exists(runtime + ":generators") and not client.hlen(q.key_payload)
        assert group.settle(records()) is None
        until(lambda: client.llen(runtime + ":generators"), *sups.values())
        group.prepare()
        time.sleep(0.2)
        assert all(r.status == control.RunStatus.RUNNING and not r.seed_complete for r in records())
        client.rpush(runtime + ":release", "go")
        until(lambda: all(r.status.is_terminal for r in records()), *sups.values())
        done = records()
        for r in done:
            assert r.status == control.RunStatus.SUCCEEDED, r.error
            assert r.exit_proof and r.exit_proof.matches(r) and r.exit_proof.exit_code == 0
            assert r.terminal_receipt["owner_epoch"] == r.owner_epoch and r.request_digest == "digest-" + r.run_id
            assert r.seed_complete and r.seed_cursor == 2 and r.seed_generation.encode() == generation
            assert control.AdminRunView(r)["cooperation"] == p.to_dict()
            assert r == create(control_client, p, r.run_id, params)[1]
            assert runs[r.run_id].store.count_active_runs() == 0
            assert runs[r.run_id].command_queue.stats() == control.CommandQueueStats()
        assert done[0].owner_epoch == (2 if separate else 1)
        assert done[1].owner_epoch == 1
        assert done[0].seed_dataset == done[1].seed_dataset
        assert sorted(client.lrange(runtime + ":members", 0, -1)) == [b"consumer", b"seeder"]
        assert client.lrange(runtime + ":generators", 0, -1) == [b"seeder"]
        assert sorted(client.lrange(runtime + ":requests", 0, -1)) == [b"a", b"b"]
        assert set(client.zrange(q.key_completed, 0, -1)) == {b"a", b"b"}
        for i in range(2):
            q.verify_recovery_seed(i, done[0].seed_dataset)
        group.prepare()
        assert client.hget(q.key_seed_proofs, "count") == b"2"
        assert client.hget(q.key_seed_proofs, "generation") == generation

        # 有效终态才允许核对 F02。两个成员各自读取共享结果，组成功数仍只算实际唯一 ACK。
        reads = []
        inventory = diagnostics.queue_inventory

        def observe(queue, **kwargs):
            result = inventory(queue, **kwargs)
            reads.append(result.require("cooperative_acks"))
            return result

        monkeypatch.setattr(diagnostics, "queue_inventory", observe)
        for changes in (dict(owner_epoch=7), dict(request_digest="other"), dict(seed_generation="other"),
                        dict(cooperation=replace(p, snapshot_id="other")), dict(exit_proof=None),
                        dict(parameters={}), dict(terminal_receipt=None), dict(cooperation_attempt="other")):
            assert group.settle([done[0], replace(done[1], **changes)]) is None
        assert group.settle([done[0]] * 2) is None and group.settle(done[:1]) is None
        assert not reads
        decision = group.settle(done)
        assert decision.succeeded == 2 and group.settle(reversed(done)) == decision
        assert reads == [2, 2]
        assert all(r.terminal_receipt["run_result"]["cooperation_seal"] == decision.cooperation_seal for r in done)
        assert client.scard(q.key_cooperative_acks) == 2 and q.key_cooperative_acks != q.key_acknowledged_epochs
        with ThreadPoolExecutor(max_workers=4) as pool:
            assert list(pool.map(group.settle, [done] * 8)) == [decision] * 8
        assert client.delete(q.key_cooperative_acks)
        monkeypatch.setattr(diagnostics, "queue_inventory", inventory)
        assert group.settle(done) is None and "cooperative_acks" in inventory(q).missing
    finally:
        for sup in sups.values():
            sup.stop()


@pytest.mark.parametrize("value", [None, True, False, 1.0, -1, "1", 2**31])
def test_seed_count_is_required_and_strict(value):
    with pytest.raises(ValueError):
        plan(value)


def test_contract_and_ordered_identity(queue_redis):
    p = replace(plan(2**31 - 1), consumer_ids=("consumer", "last"))
    data = p.to_dict()
    assert control.CooperationPlan.from_dict(data) == p
    assert p.members == ("seeder", "consumer", "last")
    data["consumer_ids"].reverse()
    reordered = control.CooperationPlan.from_dict(data)
    assert reordered != p
    for bad in ((), ["seeder"], ["consumer"] * 2, [p.runtime_run_id], "other", ["id_e1"], [""]):
        with pytest.raises(ValueError):
            replace(p, consumer_ids=bad)
    del data["seed_count"]
    with pytest.raises(ValueError):
        control.CooperationPlan.from_dict(data)
    runs, r = create(queue_redis, p, "seeder")
    assert "cooperation" not in control.PublicRunView(r)
    assert control.RunRecord.from_dict(r.to_internal_dict()) == r
    for different in (reordered, None, replace(p, binding_id="changed"), replace(p, seed_count=0)):
        with pytest.raises(control.RunIdentityConflictError):
            runs.create_run_once(r.run_id, "demo", {}, r.request_digest, cooperation=different)
    with pytest.raises(control.RunIdentityConflictError):
        runs.create_run_once("consumer", "demo", {}, "d", cooperation=reordered)
    with pytest.raises(control.RecoveryRejectedError):
        runs.create_run_once("consumer", "demo", {}, "d", cooperation=replace(p, seed_count=1))
    with pytest.raises(ValueError):
        runs.create_run_once("other", "demo", {}, "d", cooperation=p)
    with pytest.raises(ValueError):
        runs.create_run_once("consumer", "demo", {}, "d", control.RecoveryPlan(
            "checkpoint", "binding", "snapshot", 1,
        ), cooperation=p)
    with pytest.raises(ValueError):
        runs.store.save(replace(r, cooperation=reordered))
    with pytest.raises(ValueError):
        runs.store.transition(r.run_id, expected_statuses=(r.status,), updater=lambda x: setattr(x, "cooperation", None))
    assert runs.get_run(r.run_id) == r and runs.get_run("consumer") is None


@contextmanager
def stream(client, p, key, *, business=None, takeover=False, lease=30, token="current", epoch=None):
    runs, r = create(client, p, key)
    if r.status == control.RunStatus.QUEUED:
        r = activate(runs, r, takeover=takeover, lease=lease)
    member = CooperationMember(key, p)
    session = RecoverySeedStream(runs.store, member, epoch or r.owner_epoch, token, {})
    queue = RedisLeaseQueue("demo:" + p.runtime_run_id, redis_client=business or client)
    runtime = RuntimeContext(
        RuntimeConfig(spider_name="demo", thread_count=1, require_idempotent_sinks=True),
        run_id=p.runtime_run_id, parser_registry=ParserRegistry([BaseParser()]), queue=queue, pipelines=[],
    )
    try:
        session.bind(RuntimeExecutor(runtime))
        yield session
    finally:
        runtime.close()


def test_barrier_takeover_and_initialization(queue_redis):
    c, p = queue_redis, plan()
    group = control.RedisCooperation(c, "demo", p, {})
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda _: group.prepare(), range(12)))
    group.verify_prepared(source=c.info("server")["run_id"])
    with pytest.raises(ValueError):
        group.verify_prepared(source="prior")
    for different, params in (
        (p, {"x": 1}), (replace(p, binding_id="other"), {}), (replace(p, snapshot_id="other"), {}),
        (replace(p, consumer_ids=("other",)), {}), (replace(p, seed_count=1), {}),
        (replace(p, seeder_id="consumer", consumer_ids=("seeder",)), {}),
    ):
        with pytest.raises(ValueError):
            control.RedisCooperation(c, "demo", different, params).prepare()
    with stream(c, p, "seeder", takeover=True) as a:
        assert a.owner_epoch == 2 and not a.arrive()
        with pytest.raises(ValueError):
            a.enqueue(root_request(), 0)
        group.prepare()
        with pytest.raises(ValueError):
            with stream(c, p, "seeder", token="old", epoch=1) as old:
                old.arrive()
        assert not a.arrive()
        with stream(c, p, "consumer") as b:
            assert b.arrive() and a.arrive()
            with pytest.raises(ValueError):
                b.enqueue(root_request(), 0)
            assert a.enqueue(root_request(), 0)
            group.prepare()
            assert not b.observed_exhaustion()
            assert a.enqueue(root_request("b"), 0)
            assert not b.observed_exhaustion()
            a.finish()
            assert b.observed_exhaustion()
            group.prepare()
            assert set(c.zrange(a.queue.key_ready, 0, -1)) == {b"a", b"b"}
            assert group.settle([a.store.get("seeder"), b.store.get("consumer")]) is None


@pytest.mark.parametrize("fault", ["stop_peer", "stop_self", "expired_peer", "abort", "lost_slot", "lost_group"])
def test_gate_checked_atomically_at_publication(queue_redis, monkeypatch, fault):
    c, p = queue_redis, plan()
    group = control.RedisCooperation(c, "demo", p, {})
    group.prepare()
    lease = 0.35 if fault == "expired_peer" else 30
    with stream(c, p, "seeder") as a, stream(c, p, "consumer", lease=lease) as b:
        assert not b.arrive() and a.arrive() and b.arrive()
        original = a.queue.enqueue_recovery_seed

        def interrupt(*args, **kwargs):
            if fault.startswith("stop"):
                key = "consumer" if fault == "stop_peer" else "seeder"
                service(c, p.runtime_run_id + key).stop_run(key)
            elif fault == "abort":
                b.abort()
            elif fault == "expired_peer":
                time.sleep(0.4)
            elif fault == "lost_group":
                c.delete(group._keys[0])
            else:
                c.hdel(group._keys[0], "member:2")
            return original(*args, **kwargs)

        monkeypatch.setattr(a.queue, "enqueue_recovery_seed", interrupt)
        with pytest.raises(ValueError):
            a.enqueue(root_request(), 0)
        assert c.hlen(a.queue.key_payload) == 0 and not a.store.get("seeder").seed_cursor
        if fault.startswith("lost"):
            with pytest.raises(ValueError):
                group.prepare()
        assert group.settle([a.store.get("seeder"), b.store.get("consumer")]) is None


@pytest.mark.parametrize("lost_reply", [False, True])
def test_restart_after_first_enqueue(tmp_path, lost_reply, monkeypatch):
    p = plan()
    with local_redis(tmp_path) as c:
        group = control.RedisCooperation(c, "demo", p, {})
        group.prepare()
        with stream(c, p, "consumer") as b, stream(c, p, "seeder") as a:
            assert not b.arrive() and a.arrive()
            if lost_reply:
                original = a.queue.enqueue_recovery_seed

                def lose(*args, **kwargs):
                    assert original(*args, **kwargs)
                    raise ConnectionError("入队后响应丢失")

                monkeypatch.setattr(a.queue, "enqueue_recovery_seed", lose)
                with pytest.raises(ConnectionError):
                    a.enqueue(root_request(), 0)
            else:
                assert a.enqueue(root_request(), 0)
            before = a.store.get("seeder")
            assert before.seed_cursor == int(not lost_reply)
            assert c.save()
    with local_redis(tmp_path) as c:
        group = control.RedisCooperation(c, "demo", p, {})
        group.prepare()
        assert create(c, p, "seeder")[1] == before
        with stream(c, p, "consumer") as b, stream(c, p, "seeder") as a:
            assert b.arrive() and a.arrive()
            with pytest.raises(ValueError):
                a.enqueue(root_request(body="wrong"), 0)
            assert not a.enqueue(root_request(), 0)
            assert a.enqueue(root_request("b"), 0)
            a.finish()
            assert b.observed_exhaustion()
            assert c.zcard(a.queue.key_ready) == 2 and c.hget(a.queue.key_seed_proofs, "count") == "2"
            assert a.store.get("seeder").seed_dataset == before.seed_dataset
            assert c.save()
    with local_redis(tmp_path) as c:
        group = control.RedisCooperation(c, "demo", p, {})
        group.prepare()
        assert all(create(c, p, key)[1].seed_complete for key in p.members)
        with pytest.raises(ValueError):
            with stream(c, p, "seeder") as a:
                a.arrive()
        assert group.settle([create(c, p, key)[1] for key in p.members]) is None
        assert c.zcard(RedisLeaseQueue(group.namespace, redis_client=c).key_ready) == 2


def test_zero_needs_exhaustion_and_missing_dataset_cannot_rebind(queue_redis, tmp_path):
    p = plan(0)
    with local_redis(tmp_path) as business:
        group = control.RedisCooperation(business, "demo", p, {})
        with pytest.raises(ValueError):
            with stream(queue_redis, p, "consumer", business=business):
                pass
        group.prepare()
        with stream(queue_redis, p, "seeder", business=business) as a, stream(
            queue_redis, p, "consumer", business=business,
        ) as b:
            assert a.owner_key is b.owner_key is None
            assert not a.arrive() and b.arrive() and a.arrive()
            assert not b.observed_exhaustion()
            with pytest.raises(ValueError):
                a.enqueue(root_request(), 0)
            with ThreadPoolExecutor(max_workers=1) as pool:
                done = pool.submit(a.finish)
                until(lambda: b.observed_exhaustion())
                done.result(timeout=2)
            assert group.settle([a.store.get("seeder"), b.store.get("consumer")]) is None
    with local_redis(tmp_path) as empty:
        control.RedisCooperation(empty, "demo", p, {}).prepare()
        with pytest.raises(ValueError):
            with stream(queue_redis, p, "seeder", business=empty):
                pass


@pytest.mark.parametrize("fault", ["stop", "stale", "expired", "bad_token"])
def test_worker_rejected_before_calling_factory(queue_redis, fault, monkeypatch):
    c, p = queue_redis, plan()
    runs, r = create(c, p, "seeder", {"port": c.connection_pool.connection_kwargs["port"]})
    active = activate(runs, r, takeover=True, lease=0.1 if fault == "expired" else 30)
    if fault == "stop":
        runs.stop_run("seeder")
    if fault == "expired":
        time.sleep(0.15)
    monkeypatch.setattr(worker_entry, "_perform_activation_handshake", lambda **_: {
        "parameters": r.parameters, "activation_token": "other" if fault == "bad_token" else "current",
        "owner_epoch": 1 if fault == "stale" else active.owner_epoch, "cooperation": p.to_dict(),
        "store_config": supervisor(runs)._extract_worker_store_config(),
    })
    with pytest.raises(control.RecoveryRejectedError):
        worker_entry.main([
            "--run-id", "seeder", "--target", "tests.fixtures_cooperation:cooperating",
            "--activation-handshake", "--ready-file", "unused",
        ])
    assert not c.exists(p.runtime_run_id + ":members")


def test_seeder_disappears_before_end(queue_redis):
    c, p = queue_redis, plan()
    control.RedisCooperation(c, "demo", p, {}).prepare()
    with stream(c, p, "consumer") as b, stream(c, p, "seeder", lease=0.25) as a:
        assert not b.arrive() and a.arrive() and b.arrive()
        time.sleep(0.3)
        with pytest.raises(ValueError):
            b.observed_exhaustion()
        assert not b.store.get("consumer").seed_complete


def test_separate_databases_require_fresh_peer_for_each_position(queue_redis, tmp_path):
    c, p = queue_redis, plan()
    with local_redis(tmp_path) as business:
        group = control.RedisCooperation(business, "demo", p, {})
        group.prepare()
        with stream(c, p, "seeder", business=business) as a, stream(
            c, p, "consumer", business=business, lease=1.5,
        ) as b, ThreadPoolExecutor(max_workers=1) as pool:
            assert not b.arrive() and a.arrive() and b.arrive()
            first = pool.submit(a.enqueue, root_request(), 0)
            until(lambda: group._proposal())
            assert not first.done() and not b.observed_exhaustion()
            assert first.result(timeout=2)
            previous = group._proposal()
            service(c, p.runtime_run_id + "consumer").stop_run("consumer")
            second = pool.submit(a.enqueue, root_request("b"), 0)
            until(lambda: group._proposal() != previous)
            with pytest.raises(ValueError):
                b.observed_exhaustion()
            with pytest.raises(ValueError):
                second.result(timeout=3)
            assert business.zrange(a.queue.key_ready, 0, -1) == ["a"]
            assert a.store.get("seeder").seed_cursor == 1


def test_legacy_plan_missing_count_read_only(queue_redis):
    c, p = queue_redis, plan()
    runs, r = create(c, p, "seeder")
    key = runs.store._run_key(r.run_id)
    data = json.loads(c.get(key))
    old = p.to_dict()
    del old["seed_count"]
    data["cooperation_json"] = json.dumps(old)
    c.set(key, json.dumps(data))
    assert control.AdminRunView(runs.get_run(r.run_id))["cooperation"] == old
    with pytest.raises(control.RunCreationUnconfirmedError):
        create(c, p, "seeder")
    assert not runs.store.claim_owner("seeder", "sup", "host", 1)[1]
    sup = supervisor(runs)
    try:
        until(lambda: runs.get_run(r.run_id).status.is_terminal, sup)
        failed = runs.get_run(r.run_id)
        assert failed.status == control.RunStatus.FAILED and failed.execution_ref is None
    finally:
        sup.stop()


def test_factory_cannot_substitute_snapshot(queue_redis):
    c, p = queue_redis, replace(plan(), snapshot_id="wrong")
    params = {"port": c.connection_pool.connection_kwargs["port"]}
    group = control.RedisCooperation(c, "demo", p, params)
    group.prepare()
    runs, r = create(c, p, "seeder", params)
    sup = supervisor(runs)
    try:
        until(lambda: runs.get_run(r.run_id).status.is_terminal, sup)
        failed = runs.get_run(r.run_id)
        assert failed.status == control.RunStatus.FAILED and failed.exit_proof.matches(failed)
        assert not c.exists(p.runtime_run_id + ":members")
        assert not c.exists(p.runtime_run_id + ":generators")
    finally:
        sup.stop()


def test_stop_while_waiting_does_not_reopen_after_prepare(queue_redis):
    c, p = queue_redis, plan()
    params = {"port": c.connection_pool.connection_kwargs["port"]}
    group = control.RedisCooperation(c, "demo", p, params)
    group.prepare()
    runs, r = create(c, p, "seeder", params)
    sup = supervisor(runs)
    try:
        until(lambda: c.hexists(group._keys[0], "member:1"), sup)
        runs.stop_run("seeder")
        until(lambda: runs.get_run(r.run_id).status.is_terminal, sup)
        stopped = runs.get_run("seeder")
        assert stopped.status == control.RunStatus.STOPPED and stopped.exit_proof.matches(stopped)
        group.prepare()
        with pytest.raises(ValueError):
            group.verify_prepared(source=c.info("server")["run_id"])
        assert c.hget(group._keys[0], "state") == b"aborted"
        assert not c.exists(p.runtime_run_id + ":generators")
        assert not stopped.seed_complete and not stopped.seed_cursor
    finally:
        sup.stop()


def test_different_creation_cannot_replace_arrival(queue_redis):
    c, p = queue_redis, plan()
    group = control.RedisCooperation(c, "demo", p, {})
    group.prepare()
    with stream(c, p, "consumer") as b:
        assert not b.arrive()
        other = service(c, "different_" + p.runtime_run_id)
        another = other.create_run_once("consumer", "demo", {}, "digest-consumer", cooperation=p).record
        duplicate = activate(other, another)
        assert duplicate.cooperation_attempt != b.member.cooperation_attempt
        assert duplicate.owner_epoch == b.member.owner_epoch
        session = RecoverySeedStream(other.store, b.context, duplicate.owner_epoch, "current", {})
        runtime = RuntimeContext(
            RuntimeConfig(spider_name="demo", thread_count=1, require_idempotent_sinks=True),
            run_id=p.runtime_run_id, parser_registry=ParserRegistry([BaseParser()]), queue=b.queue, pipelines=[],
        )
        try:
            session.bind(RuntimeExecutor(runtime))
            with pytest.raises(ValueError):
                session.arrive()
        finally:
            runtime.close()
        with stream(c, p, "seeder") as a:
            assert a.arrive() and b.arrive()
            assert a.enqueue(root_request(), 0)


def test_exhaustion_during_concurrent_membership_check(queue_redis, monkeypatch):
    c, p = queue_redis, plan(0)
    control.RedisCooperation(c, "demo", p, {}).prepare()
    paused, resume = Event(), Event()
    with stream(c, p, "consumer") as b, stream(c, p, "seeder") as a:
        assert not b.arrive() and a.arrive() and b.arrive()
        report = a._report

        def interleave(*args, **kwargs):
            # 只挂起保活线程的首次查权，耗尽线程也会独立查权。
            if kwargs.get("check_member") and not paused.is_set():
                paused.set()
                assert resume.wait(5)
            return report(*args, **kwargs)

        monkeypatch.setattr(a, "_report", interleave)
        with ThreadPoolExecutor(max_workers=1) as pool:
            check = pool.submit(a.maintain_membership)
            try:
                assert paused.wait(5)
                a.finish()
            finally:
                resume.set()
            check.result(timeout=2)
        with pytest.raises(control.RecoveryRejectedError):
            report(0, False)
        assert b.observed_exhaustion() and a.store.get("seeder").seed_complete
