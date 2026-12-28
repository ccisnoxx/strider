"""F04、F02、F05。与普通 Docker 用例共享专用网络、HTTP、Redis 和 MySQL 夹具。"""

from dataclasses import replace
import json
import os
from unittest.mock import patch

import pytest
from redis import Redis

from test_control_exit_proof import IMAGE, case, docker, wait_for  # noqa: F401
from test_docker_worker import committed_orders, orders  # noqa: F401
from test_review3_stage1_queue import queue_redis  # noqa: F401
from strider import RedisEventOutboxStore, control as c
from strider.control.recovery import CooperationMember
from strider.diagnostics import event_inventory, queue_inventory
from strider.queue import RedisLeaseQueue


pytestmark = [
    pytest.mark.skipif(not (IMAGE and os.getenv("STRIDER_TEST_G2_PASSWORD")), reason="需要专用容器验收环境"),
    pytest.mark.parametrize("case", ["docker"], indirect=True),
]


@pytest.fixture
def workers(case):
    case.service.max_active_runs = 2
    case.sup.env_allowlist = ()
    case.backend.extra_run_args += ("-e", "STRIDER_TEST_G2_PASSWORD")
    case.sup.spider_registry["demo"] = "tests.fixtures_docker_seed:orders"
    try:
        yield case
    finally:
        for key in ("a", "b", "next"):
            for cid in docker("ps", "-aq", "--no-trunc", "--filter", "label=strider.run_id=" + case.rid + key).splitlines():
                docker("rm", "-f", cid)


def launch(workers, key):
    cmd = workers.queue.consume()
    assert cmd.run_id == key
    assert workers.sup._handle_start(cmd)
    assert workers.sup._handle_start(cmd)
    assert workers.queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
    record = workers.store.get(key)
    assert record.execution_backend == "docker" and not record.launch_pending
    assert record.execution_ref.startswith("docker:") and len(record.execution_ref) == 71
    return record.execution_ref[7:]


def complete(record, cid):
    assert record.status == c.RunStatus.SUCCEEDED, record.error
    assert record.seed_complete and not record.owner_lease_expires_at and not record.seed_intent
    assert record.exit_proof.matches(record) and record.exit_proof.execution_ref == "docker:" + cid
    assert record.exit_proof.exit_code == 0 and record.exit_proof.source == "docker.inspect"
    assert record.terminal_receipt["owner_epoch"] == record.owner_epoch
    assert record.terminal_receipt["run_result"]["delivery_status"] == "complete"
    assert c.AdminRunView(record)["terminal_receipt"] == record.terminal_receipt
    assert not docker("ps", "-aq", "--filter", "id=" + cid)


def check_orders(rid, queue, client, sql):
    counts = queue_inventory(queue)
    assert counts["completed"] == 2
    assert not any(counts[k] for k in ("ready", "delayed", "processing", "dead", "uncertain", "pending_acks"))
    outbox = RedisEventOutboxStore(queue.queue_id, redis_client=client)
    events = event_inventory(outbox, runtime_run_id=rid)
    assert not events.missing and not any(events[k] for k in ("pending", "leased", "dead"))
    commits = committed_orders(rid, client, sql, queue)
    assert set(commits.values()) == {"1", "2"} and len(commits) == 2
    return commits


def check_group_acks(rid, queue, client, sql, attempts):
    sql.execute("SELECT request_id,fencing_token FROM strider_sink_commits WHERE run_id=%s", (rid,))
    commits = sorted(sql.fetchall())
    acks = {}
    for ref in client.smembers(queue.key_cooperative_acks):
        length, runtime, generation, request_id = ref.split(":", 3)
        assert (length, runtime) == (str(len(rid.encode())), rid) and generation
        outcome = json.loads(client.hget(queue.key_run_results, ref))
        assert outcome["state"] == "succeeded" and request_id not in acks
        proof = outcome["cooperation"]
        assert proof["attempt"] == attempts.count(request_id)
        acks[request_id] = dict(fence=proof["fence"], attempt=proof["attempt"], generation=generation)
    assert sorted((key, row["fence"]) for key, row in acks.items()) == commits
    return acks


def check_late_member(workers, plan, keys, ids):
    current = workers.store.get(keys[0])
    assert current.owner_epoch == 2 and current.worker_heartbeat_at
    assert not workers.store.record_worker_heartbeat(
        current.run_id, owner_epoch=1, activation_token="old", execution_ref=current.execution_ref,
    )
    for epoch, ref in ((1, current.execution_ref), (2, "docker:" + ids[keys[1]]), (2, None)):
        with pytest.raises(c.RecoveryRejectedError):
            workers.store._report_seed_progress(
                CooperationMember(current.run_id, plan), member=current, check_member=True,
                cursor=0, complete=False, dataset=current.seed_dataset, execution_ref=ref,
                owner_epoch=epoch, activation_token=current.activation_token,
            )


def fence_seeder(workers, group, ids, queue, client, sql):
    rid = workers.rid
    keys = group.plan.members
    current = workers.store.get(group.plan.seeder_id)
    # 已到齐，但原 seeder 在第一笔入队之前被终止栅栏撤权。
    assert workers.store.claim_termination(
        current.run_id, expected_owner_epoch=2, terminator_id=current.supervisor_id,
        expected_execution_ref=current.execution_ref, allow_same_owner=True,
    )[1]
    client.rpush(rid + ":go", "yes")
    assert docker("wait", *ids.values()).splitlines() == ["1", "1"]
    for key in keys:
        workers.store.transition(key, expected_statuses=None, updater=lambda r: setattr(r, "owner_lease_expires_at", 1))
    assert workers.observer(workers.reopen()).reconcile_runs() == 2
    failed = [workers.store.get(k) for k in keys]
    assert all(r.status == c.RunStatus.FAILED and r.exit_proof.matches(r) and not r.seed_cursor for r in failed)
    assert failed[0].terminal_receipt is None and not workers.store.count_active_runs()
    assert group.settle(failed) is None and "cooperative_acks" in queue_inventory(queue).missing
    assert not client.scard(queue.key_cooperative_acks) and not client.exists(rid + ":requests")
    sql.execute("SELECT COUNT(*) FROM orders")
    assert sql.fetchone() == (0,)
    print("FENCED_RESULT", json.dumps(dict(run=rid, ids=ids, epochs=[r.owner_epoch for r in failed],
          exit_codes=[r.exit_code for r in failed], pending=True, committed=0)))


@pytest.mark.parametrize("scenario", ["normal", "retry", "empty", "fenced"])
def test_docker_group(workers, orders, scenario, request):
    rid = workers.rid
    port, client, sql = orders
    params = dict(scenario=scenario, port=port)
    shared = scenario in ("normal", "fenced")
    if shared:
        params["shared_port"] = workers.redis.connection_pool.connection_kwargs["port"]
        client = Redis(host="127.0.0.1", port=params["shared_port"], decode_responses=True)
        request.addfinalizer(client.close)
    count = 0 if scenario == "empty" else 2
    if not count:
        workers.sup.spider_registry["demo"] = "tests.fixtures_docker_seed:empty"
    plan = c.CooperationPlan(rid, rid + "a", (rid + "b",), "binding", "snapshot", count)
    group = c.RedisCooperation(client, "demo", plan, params)
    queue = RedisLeaseQueue(group.namespace, redis_client=client)
    group.prepare()
    generation = client.hget(queue.key_seed_proofs, "generation")
    ids = {}

    def create(key):
        return workers.service.create_run_once(key, "demo", params, "digest-" + key, cooperation=plan)

    keys = plan.members if scenario != "retry" else tuple(reversed(plan.members))
    for key in keys:
        assert create(key).created
        if key == keys[0]:
            # 丢在领取之后、尚未记录任何启动意图。后继领取必须使用新代。
            assert workers.store.claim_owner(
                key, "old", "host", 10, activation_token="old", execution_backend="docker",
            )[1]
            workers.store.transition(key, expected_statuses=None, updater=lambda r: setattr(r, "owner_lease_expires_at", 1))
        ids[key] = launch(workers, key)
        if key == keys[0]:
            wait_for(lambda: workers.store.get(key).seed_dataset)
            group.prepare()
            assert not client.exists(rid + ":generators") and not workers.store.get(key).seed_complete
            assert "cooperative_acks" in queue_inventory(queue).missing
    assert len(set(ids.values())) == 2
    wait_for(lambda: client.llen(rid + ":generators"))
    assert client.lrange(rid + ":generators", 0, -1) == [plan.seeder_id]
    check_late_member(workers, plan, keys, ids)
    owner_key, stamp = json.loads(client.hget(queue.key_cooperation, "member:1"))
    assert owner_key == (workers.store._run_key(plan.seeder_id) if shared else "")
    assert stamp[6] == "docker:" + ids[plan.seeder_id]
    assert group.settle([workers.store.get(k) for k in keys]) is None
    group.prepare()
    if scenario == "fenced":
        fence_seeder(workers, group, ids, queue, client, sql)
        return
    client.rpush(rid + ":go", "yes")
    assert docker("wait", *ids.values()).splitlines() == ["0", "0"]
    assert workers.sup.reap_finished() == 2
    records = [workers.store.get(k) for k in keys]
    assert sorted(client.lrange(rid + ":calls", 0, -1)) == sorted(keys)
    assert not workers.store.count_active_runs()
    for r in records:
        complete(r, ids[r.run_id])
        assert r.seed_generation == generation and r.seed_cursor == count
        assert c.AdminRunView(r)["cooperation"] == plan.to_dict()
        assert create(r.run_id) == c.RunCreationResult(r, False)
    assert not workers.queue.stats().pending
    group.prepare()
    decision = group.settle(records)
    assert decision is not None and decision.succeeded == count
    seal = decision.cooperation_seal
    assert group.settle(reversed(records), expected_cooperation_seal=seal) == decision
    assert group.settle(records, expected_cooperation_seal="stale") is None
    assert group.settle(records[:1]) is None
    assert group.settle([replace(records[0], owner_epoch=1), records[1]]) is None
    assert {r.terminal_receipt["run_result"]["cooperation_seal"] for r in records} == {seal}
    inv = queue_inventory(queue, expected_cooperation_seal=seal)
    assert inv.require("cooperative_acks") == count and inv.scope.cooperation_seal == seal
    assert queue.key_cooperative_acks != queue.key_acknowledged_epochs
    attempts = sorted(client.lrange(rid + ":requests", 0, -1))
    acks = check_group_acks(rid, queue, client, sql, attempts)
    commits = {}
    if count:
        assert client.smembers(rid + ":participants") == set(keys)
        assert attempts == (["1", "1", "2"] if scenario == "retry" else ["1", "2"])
        commits = check_orders(rid, queue, client, sql)
        item = client.spop(queue.key_cooperative_acks)
        assert item and client.sadd(queue.key_cooperative_acks, "unrelated")
    else:
        assert not attempts
        sql.execute("SELECT COUNT(*) FROM orders")
        assert sql.fetchone() == (0,)
        assert client.delete(queue.key_cooperative_ack_header)
    assert group.settle(records, expected_cooperation_seal=seal) is None
    assert "cooperative_acks" in queue_inventory(queue, expected_cooperation_seal=seal).missing
    print("GROUP_RESULT", json.dumps(dict(scenario=scenario, run=rid, ids=ids, generation=generation,
          epochs=[r.owner_epoch for r in records], attempts=attempts, commits=commits, acks=acks,
          unique=count, missing=True)))


@pytest.mark.parametrize("mode", ["checkpoint", "deterministic_reseed", "consume_only"])
def test_docker_recovery(workers, orders, mode):
    rid = workers.rid
    port, client, sql = orders
    params = dict(scenario=mode, port=port)
    queue = RedisLeaseQueue("demo:" + rid, redis_client=client)
    plan = c.RecoveryPlan(mode, "binding", "snapshot", 2)
    assert workers.service.create_run_once(rid, "demo", params, "root", plan).created
    cid = launch(workers, rid)
    consume = mode == "consume_only"
    if not consume:
        wait_for(lambda: client.zscore(queue.key_completed, "1") is not None)
        assert workers.get().seed_cursor == 1 and not workers.get().seed_complete
        docker("kill", cid)
    assert int(docker("wait", cid)) == (1 if consume else 137)
    successor = rid + "next"

    def resume():
        return workers.service.create_run_once(successor, "demo", params, "next", plan, rid)

    with pytest.raises(c.RecoveryRejectedError):
        resume()
    workers.expire()
    peer = workers.observer(workers.reopen())
    assert peer.reconcile_runs() == 1 and not peer.reconcile_runs()
    previous = workers.get()
    assert previous.status == c.RunStatus.FAILED and previous.exit_proof.matches(previous)
    assert previous.seed_complete is consume and previous.seed_cursor == (2 if consume else 1)
    assert previous.exit_proof.execution_ref == "docker:" + cid
    if mode == "checkpoint":
        key = workers.store._run_key(rid)
        original = workers.redis.get(key)
        missing = json.loads(original)
        del missing["seed_intent"]
        workers.redis.set(key, json.dumps(missing))
        with pytest.raises(c.RecoveryRejectedError):
            resume()
        assert not workers.store.get(successor) and not workers.queue.stats().pending
        workers.redis.set(key, original)
    created = resume()
    ctx = c.RunContext(successor, rid, plan, rid, int(mode == "checkpoint"))
    assert created.created and created.record.run_context == ctx and not resume().created
    assert workers.get().successor_run_id == successor
    with pytest.raises(c.RecoveryRejectedError):
        workers.service.create_run_once(rid + "other", "demo", params, "fork", plan, rid)
    next_id = launch(workers, successor)
    assert docker("wait", next_id) == "0"
    workers.sup.reap_finished()
    done = workers.store.get(successor)
    complete(done, next_id)
    assert done.seed_cursor == 2 and done.seed_generation == previous.seed_generation
    assert done.seed_dataset == previous.seed_dataset and not workers.store.count_active_runs()
    assert resume().record == done and not workers.queue.stats().pending
    assert [json.loads(s) for s in client.lrange(rid + ":contexts", 0, -1)] == [
        previous.run_context.to_dict(), ctx.to_dict(),
    ]
    generated = client.lrange(rid + ":generated", 0, -1)
    assert generated == (["1", "1", "2"] if mode == "deterministic_reseed" else ["1", "2"])
    assert sorted(client.lrange(rid + ":requests", 0, -1)) == ["1", "2"]
    commits = check_orders(rid, queue, client, sql)
    print("RECOVERY_RESULT", json.dumps(dict(mode=mode, run=rid, previous=cid, container=next_id,
          offset=ctx.resume_from, cursor=done.seed_cursor, generated=generated, commits=commits)))


@pytest.mark.parametrize("fault", ["drop_plan", "snapshot", "cursor", "attempt", "mixed"])
def test_mismatched_docker_plan_never_calls_factory(workers, orders, fault):
    port, client, sql = orders
    rid = workers.rid
    params = dict(scenario="normal", port=port)
    member = fault in ("attempt", "mixed")
    plan = c.CooperationPlan(rid, rid + "a", (rid + "b",), "binding", "snapshot", 2)
    key = plan.seeder_id if member else rid
    if member:
        c.RedisCooperation(client, "demo", plan, params).prepare()
        workers.service.create_run_once(key, "demo", params, "group", cooperation=plan)
    else:
        recovery = c.RecoveryPlan("checkpoint", "binding", "snapshot", 2)
        workers.service.create_run_once(key, "demo", params, "recovery", recovery)
    original = workers.backend._runner

    def change(cmd, data, timeout):
        if cmd[1] == "exec":
            payload = json.loads(data)
            if fault == "drop_plan":
                del payload["run_context"]
            elif fault == "snapshot":
                payload["run_context"]["recovery_plan"]["snapshot_id"] = "other"
            elif fault == "cursor":
                payload["seed_cursor"] = False
            elif fault == "attempt":
                payload["cooperation_attempt"] = "other"
            else:
                payload["run_context"] = {}
            data = json.dumps(payload).encode()
        return original(cmd, data, timeout)

    with patch.object(workers.backend, "_runner", side_effect=change):
        cid = launch(workers, key)
    assert docker("wait", cid) == "2"
    assert workers.sup.reap_finished() == 1
    rec = workers.store.get(key)
    assert rec.status == c.RunStatus.FAILED and rec.exit_proof.matches(rec)
    assert not rec.seed_cursor and not rec.seed_complete and rec.terminal_receipt is None
    assert not client.exists(rid + ":calls") and not workers.store.count_active_runs()
    sql.execute("SELECT COUNT(*) FROM orders")
    assert sql.fetchone() == (0,)
