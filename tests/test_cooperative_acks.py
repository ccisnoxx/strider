"""F02 与 F05 共用真实 Redis。子进程链见 test_control_cooperation，本文件注入明确的执行身份。"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import json
import shutil
import tempfile
import time

import pytest
import redis

from strider import control
from strider.diagnostics import InventoryUnavailable, queue_inventory
from strider.queue import RedisLeaseQueue
from test_control_cooperation import create, plan, stream, supervisor, until
from test_control_create_once import service
from test_control_recovery import root_request
from test_diagnostics_inventory import local_redis, server_at, snapshot
from test_review3_stage1_queue import queue_redis  # noqa: F401


@contextmanager
def group_members(client, n=1, **kwargs):
    p = plan(n)
    group = control.RedisCooperation(client, "demo", p, {})
    group.prepare()
    with stream(client, p, "seeder", **kwargs) as a, stream(client, p, "consumer") as b:
        assert not a.arrive() and b.arrive() and a.arrive()
        for i in range(n):
            assert a.enqueue(root_request(f"r:{i}"), 3)
        a.finish()
        assert b.observed_exhaustion()
        yield group, a, b


def record_terminal(session, seal):
    store = session.store
    key, epoch = session.context.control_run_id, session.owner_epoch
    assert store.record_worker_terminal(
        key, activation_token="current", owner_epoch=epoch, status=control.RunStatus.SUCCEEDED,
        exit_code=0, run_result={"cooperation_seal": seal, "delivery_status": "complete"},
    )[1]
    proof = control.LocalExitProof(
        key, epoch, "host", "sup", "pid:123", 0, "local_process.poll", store.server_time(), 123, 1.0,
    )
    assert store.record_exit_proof(proof)[1]
    row, ok = store.release_owner(key, "sup", epoch, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
    assert ok and row.exit_proof.matches(row)
    return row


def sealed_records(a, b):
    first = a.seal_acks()
    assert a.seal_acks() == first
    assert "cooperative_acks" not in queue_inventory(b.queue)
    assert b.seal_acks() == first
    return [record_terminal(s, first) for s in (a, b)]


def drain(queue, count):
    for _ in range(count):
        lease, = queue.claim("worker")
        assert queue.ack(lease.request_id, lease.lease_token)


@pytest.mark.parametrize("retry", ["nack", "expired", "lost_reply"])
def test_unique_across_retry_members_and_duplicate_ack(queue_redis, retry, monkeypatch):
    c = queue_redis
    with group_members(c) as (group, a, b):
        first, = a.queue.claim("same-worker-name", lease_seconds=0.05 if retry == "expired" else 30)
        key, token = first.request_id, first.lease_token
        q = RedisLeaseQueue(group.namespace, redis_client=c)
        assert not q.ack(key, token) and not b.queue.ack(key, token)
        with pytest.raises(ValueError):
            q.claim("stranger")
        if retry == "expired":
            time.sleep(0.08)
            assert not a.queue.renew(key, token)
            assert not a.queue.ack(key, token)
            a.queue.reap_expired()
        else:
            assert a.queue.nack(key, token) == 1
        second, = b.queue.claim("same-worker-name")
        assert first.generation == second.generation and second.attempt == 2
        assert not a.queue.ack(key, token) and not a.queue.ack(key, second.lease_token)
        assert not b.queue.ack(key, token)
        assert not c.scard(q.key_cooperative_acks)
        ack = b.queue.ack
        if retry == "lost_reply":
            original = b.queue._script_ack

            def lost(**args):
                assert original(**args) == 1
                raise redis.ConnectionError("响应丢失")

            from strider.queue.base import QueueConnectionError

            with monkeypatch.context() as m:
                m.setattr(b.queue, "_script_ack", lost)
                with pytest.raises(QueueConnectionError):
                    ack(key, second.lease_token)
        else:
            with ThreadPoolExecutor(max_workers=5) as pool:
                assert sum(pool.map(lambda _: ack(key, second.lease_token), range(10))) == 1
        assert not ack(key, second.lease_token)
        ref, = c.smembers(q.key_cooperative_acks)
        assert ref.decode().endswith(f":{second.generation}:{key}")
        raw = json.loads(c.hget(q.key_run_results, ref))
        assert raw["lease_token"] == second.lease_token
        proof = raw["cooperation"]
        assert (proof["index"], proof["attempt"], proof["fence"]) == (2, 2, second.fencing_token)
        assert not c.hlen(q.key_acknowledged_epochs)
        assert "cooperative_acks" not in queue_inventory(q)
        rows = sealed_records(a, b)
        decision = group.settle(rows)
        assert decision.succeeded == queue_inventory(q).require("cooperative_acks") == 1
        assert decision == group.settle(rows[::-1])
        assert not group.settle([replace(rows[0], owner_epoch=99), rows[1]])
        assert not group.settle([rows[0], replace(rows[1], status=control.RunStatus.FAILED)])


@pytest.mark.parametrize("fault", ["stop", "epoch", "expired", "fence", "dataset", "role", "publication"])
def test_revoke_between_grant_and_ack(queue_redis, fault, monkeypatch):
    c = queue_redis
    with group_members(c, takeover=True) as (group, a, b):
        q = a.queue
        assert a.owner_epoch == 2
        lease, = q.claim("w")
        original = q._script_ack

        def revoked(**kwargs):
            if fault == "stop":
                service(c, group.plan.runtime_run_id + "seeder").stop_run("seeder")
            elif fault == "fence":
                assert a.store.claim_termination("seeder", expected_owner_epoch=2, terminator_id="sup",
                                                 allow_same_owner=True)[1]
            elif fault == "role":
                c.hset(q.key_cooperation, "member:1", c.hget(q.key_cooperation, "member:2"))
            elif fault == "dataset":
                c.hset(q.key_seed_proofs, "dataset", "other")
            elif fault == "publication":
                meta = json.loads(c.hget(q.key_meta, lease.request_id))
                c.hset(q.key_meta, lease.request_id, json.dumps(dict(meta, generation="other")))
            else:
                run_key = a.store._run_key("seeder")
                row = json.loads(c.get(run_key))
                if fault == "epoch":
                    row["owner_epoch"] += 1
                else:
                    row["owner_lease_expires_at"] = 1
                c.set(run_key, json.dumps(row))
            return original(**kwargs)

        monkeypatch.setattr(q, "_script_ack", revoked)
        assert not q.ack(lease.request_id, lease.lease_token)
        assert not c.scard(q.key_cooperative_acks) and not c.hlen(q.key_run_results)
        assert c.hget(q.key_payload, lease.request_id) and c.zcard(q.key_processing) == 1
        assert "cooperative_acks" not in queue_inventory(q)


def test_true_zero_requires_every_seal_and_member_receipt(queue_redis):
    c = queue_redis
    with group_members(c, 0) as (group, a, b):
        q = a.queue
        assert not c.exists(q.key_cooperative_acks)
        before = queue_inventory(q)
        with pytest.raises(InventoryUnavailable, match="unsealed"):
            before.require("cooperative_acks")
        with pytest.raises(InventoryUnavailable, match="unverified_override"):
            before["cooperative_acks"] = 0
        rows = sealed_records(a, b)
        group.prepare()
        inventory = queue_inventory(q)
        assert inventory["cooperative_acks"] == group.settle(rows).succeeded == 0
        assert inventory.scope.index_generation == rows[0].seed_generation
        assert inventory.scope.runtime_run_id == group.plan.runtime_run_id
        assert inventory.scope.cooperation_seal == group.settle(rows).cooperation_seal
        wrong = replace(rows[1], terminal_receipt=dict(rows[1].terminal_receipt, run_result={}))
        assert group.settle([rows[0], wrong]) is None
        for changes in ({"succeeded": 1}, {"cooperation_seal": "other"}):
            receipt = rows[1].terminal_receipt
            conflict = dict(receipt, run_result=dict(receipt["run_result"], **changes))
            assert group.settle([rows[0], replace(rows[1], terminal_receipt=conflict)]) is None
        c.hdel(q.key_cooperative_ack_header, "seal:2")
        assert group.settle(rows) is None and "cooperative_acks" not in queue_inventory(q)


@pytest.mark.parametrize("damage", [
    "lost_set", "one_removed", "equal_swap", "lost_outcome", "substitute_outcome", "lost_header", "expiration",
    "lost_member", "bad_member", "seed_swap", "missing_seed", "different_dataset", "tree_instead", "pending",
])
def test_incomplete_evidence_never_becomes_zero(queue_redis, damage):
    c = queue_redis
    with group_members(c, 2) as (group, a, b):
        q = a.queue
        drain(q, 2)
        rows = sealed_records(a, b)
        decision = group.settle(rows)
        assert decision.succeeded == 2
        key = q.key_cooperative_acks
        ref = next(iter(c.smembers(key)))
        if damage == "lost_set":
            c.delete(key)
        elif damage in ("one_removed", "equal_swap"):
            c.srem(key, ref)
            if damage == "equal_swap":
                c.sadd(key, "alien")
        elif damage == "lost_outcome":
            c.hdel(q.key_run_results, ref)
        elif damage == "substitute_outcome":
            raw = json.loads(c.hget(q.key_run_results, ref))
            raw["lease_token"] = "another"
            c.hset(q.key_run_results, ref, json.dumps(raw))
        elif damage == "lost_header":
            c.delete(q.key_cooperative_ack_header)
        elif damage == "expiration":
            c.expire(key, 60)
        elif damage == "lost_member":
            c.hdel(q.key_cooperation, "member:2")
        elif damage == "bad_member":
            c.hset(q.key_cooperation, "member:2", "[]")
        elif damage == "seed_swap":
            c.hset(q.key_seed_proofs, "0", c.hget(q.key_seed_proofs, "1"))
        elif damage == "missing_seed":
            c.delete(q.key_seed_proofs)
        elif damage == "different_dataset":
            c.hset(q.key_cooperation, "dataset", "other")
        elif damage == "tree_instead":
            c.delete(key)
            c.hset(q.key_acknowledged_epochs, mapping={"r:0": "1", "r:1": "1"})
        else:
            c.hset(q.key_cooperative_ack_header, "pending", ref)
        broken = queue_inventory(q, expected_cooperation_seal=decision.cooperation_seal)
        assert "cooperative_acks" not in broken and "cooperative_acks" in broken.missing
        assert group.settle(rows, expected_cooperation_seal=decision.cooperation_seal) is None
        assert group.settle(rows) is None


@pytest.mark.parametrize("n", [0, 2])
def test_rdb_restart_and_rollback_need_external_anchor(tmp_path, n):
    old = tmp_path / "old"
    old.mkdir()
    with local_redis(tmp_path) as c:
        with group_members(c, n) as (group, a, b):
            p = group.plan
            if n:
                drain(a.queue, 1)
                lease, = b.queue.claim("before-backup")
            assert c.save()
            shutil.copyfile(tmp_path / "dump.rdb", old / "dump.rdb")
            if n:
                assert b.queue.ack(lease.request_id, lease.lease_token)
            rows = sealed_records(a, b)
            decision = group.settle(rows)
            assert decision.succeeded == n
            anchor = decision.cooperation_seal
            assert c.save()
    with local_redis(tmp_path) as c:
        group = control.RedisCooperation(c, "demo", p, {})
        group.prepare()
        q = RedisLeaseQueue(group.namespace, redis_client=c)
        assert queue_inventory(q).missing["cooperative_acks"] == "ack_continuity_missing"
        assert group.settle(rows) is None and group.settle(rows, expected_cooperation_seal="other") is None
        assert queue_inventory(q, expected_cooperation_seal=anchor).require("cooperative_acks") == n
        assert group.settle(rows, expected_cooperation_seal=anchor) == decision
        reread = [service(c, p.runtime_run_id + k).get_run(k) for k in p.members]
        assert group.settle(reread, expected_cooperation_seal=anchor) == decision
    with local_redis(old) as c:
        group = control.RedisCooperation(c, "demo", p, {})
        group.prepare()
        q = RedisLeaseQueue(group.namespace, redis_client=c)
        assert c.scard(q.key_cooperative_acks) == n // 2
        assert "cooperative_acks" not in queue_inventory(q, expected_cooperation_seal=anchor)
        assert group.settle(rows, expected_cooperation_seal=anchor) is None
        assert group.settle(rows) is None
        # 恢复时仍持有原成员、同一代和有效租约。进程更换本身应阻断新领取及旧令牌兑现。
        with stream(c, p, "consumer") as restored:
            assert restored.arrive() and restored.complete
            with pytest.raises(ValueError):
                restored.queue.claim("stale")
            if n:
                assert c.zscore(q.key_processing, lease.request_id) > time.time()
                assert not restored.queue.ack(lease.request_id, lease.lease_token)
                assert c.scard(q.key_cooperative_acks) == 1
            with pytest.raises(ValueError):
                restored.seal_acks()
    empty = tmp_path / "empty"
    empty.mkdir()
    with local_redis(empty) as c:
        other = control.RedisCooperation(c, "demo", p, {})
        other.prepare()
        assert other.settle(rows, expected_cooperation_seal=anchor) is None


def test_verified_pages_no_mutation_and_interleaved_swap(tmp_path, monkeypatch):
    with local_redis(tmp_path) as c, group_members(c, 131) as (group, a, b):
        q = a.queue
        drain(q, 131)
        rows = sealed_records(a, b)
        # 普通完成墓碑可独立淘汰。完整 ACK 集合、头、控制回执和实际明细须保留。
        c.delete(q.key_completed)

        def evidence():
            data, writes, calls = snapshot(c)
            # Redis rehash 可改变 DUMP 枚举顺序。集合、哈希按完整内容比较，其他键保留原始序列化。
            for key in data:
                if c.type(key) == "set":
                    data[key] = c.smembers(key)
                elif c.type(key) == "hash":
                    data[key] = c.hgetall(key)
            return data, writes, calls

        before = evidence()
        stats = queue_inventory(q)
        assert stats["completed"] == 0 and stats["cooperative_acks"] == 131
        assert all(c.ttl(key) == -1 for key in (
            q.key_cooperative_acks, q.key_cooperative_ack_header, q.key_run_results, q.key_cooperation,
        ))
        assert group.settle(rows).succeeded == 131
        after = evidence()
        assert before[:2] == after[:2]
        assert after[2]["cmdstat_eval"] - before[2]["cmdstat_eval"] == 5
        original = redis.client.Pipeline.eval
        pages = []

        def repeated_page(pipe, script, *args):
            assert len(pages) < 2
            pages.append(pages[0] if pages else original(pipe, script, *args))
            assert pages[0][-3] == 3
            return pages[0]

        with monkeypatch.context() as m:
            m.setattr(redis.client.Pipeline, "eval", repeated_page)
            with pytest.raises(InventoryUnavailable, match="invalid_ack_page"):
                queue_inventory(q)

        visits = []

        def change(pipe, script, *args):
            result = original(pipe, script, *args)
            if not visits:
                old = c.hget(q.key_cooperative_ack_header, "tail")
                c.srem(q.key_cooperative_acks, old)
                c.sadd(q.key_cooperative_acks, "equal-size-swap")
            visits.append(1)
            return result

        monkeypatch.setattr(redis.client.Pipeline, "eval", change)
        with pytest.raises(InventoryUnavailable):
            queue_inventory(q)
        assert len(visits) == 2
        assert group.settle(rows) is None


def test_no_zero_when_admitted_work_is_lost(queue_redis):
    c = queue_redis
    with group_members(c) as (group, a, b):
        q = a.queue
        c.delete(q.key_ready, q.key_meta, q.key_payload)
        with pytest.raises(ValueError):
            a.seal_acks()
        assert "cooperative_acks" not in queue_inventory(q)
        assert group.settle([]) is None


def test_new_publication_and_same_request_id_are_distinct(queue_redis):
    c = queue_redis
    with group_members(c) as (group, a, b):
        q = a.queue
        drain(q, 1)
        c.delete(q.key_completed)
        assert q.enqueue_request_with_status(
            root_request("r:0", "new"), run_id=group.plan.runtime_run_id, request_id="r:0"
        ) == ("r:0", True)
        drain(b.queue, 1)
        rows = sealed_records(a, b)
        assert group.settle(rows).succeeded == 2
        assert len(q.get_run_outcomes(group.plan.runtime_run_id).states) == 2


@pytest.mark.parametrize("count,factory", [(0, "empty_ack"), (1, "unique_ack")])
def test_real_workers_seal_zero_or_one_after_retry(queue_redis, count, factory):
    c = queue_redis
    p = plan(count)
    runtime = p.runtime_run_id
    params = {"port": c.connection_pool.connection_kwargs["port"], "count": count}
    group = control.RedisCooperation(c, "demo", p, params)
    group.prepare()
    runs = [create(c, p, k, params)[0] for k in p.members]
    supervisors = [supervisor(r, factory) for r in runs]

    def records():
        return [r.get_run(k) for k, r in zip(p.members, runs)]

    try:
        until(lambda: all(r.status.is_terminal for r in records()), *supervisors)
        rows = records()
        assert all(r.status == control.RunStatus.SUCCEEDED for r in rows), [r.error for r in rows]
        assert all(r.exit_proof.matches(r) and r.exit_proof.exit_code == 0 for r in rows)
        assert c.lrange(runtime + ":generators", 0, -1) == [b"seeder"]
        assert sorted(c.lrange(runtime + ":members", 0, -1)) == [b"consumer", b"seeder"]
        assert c.llen(runtime + ":attempts") == 2 * count
        q = RedisLeaseQueue(group.namespace, redis_client=c)
        assert c.scard(q.key_cooperative_acks) == count
        group.prepare()
        decision = group.settle(rows)
        assert decision.succeeded == queue_inventory(q).require("cooperative_acks") == count
        assert decision == group.settle(records()[::-1])
        assert all(r.store.count_active_runs() == 0 for r in runs)
    finally:
        for sup in supervisors:
            sup.stop()


@pytest.mark.parametrize("fault", [
    "seed", "body_before_claim", "body_after_claim", "fence", "attempt", "fence_float", "fence_other",
])
def test_origin_cannot_be_replaced_before_ack(queue_redis, fault):
    c = queue_redis
    with group_members(c) as (group, a, b):
        q, rid = a.queue, "r:0"
        body = json.loads(c.hget(q.key_payload, rid))
        body["url"] = "https://example.invalid/replaced"
        if fault == "body_before_claim":
            c.hset(q.key_payload, rid, json.dumps(body))
        lease, = q.claim("w")
        if fault == "seed":
            c.hset(q.key_seed_proofs, "0", json.dumps([rid]))
        if fault == "body_after_claim":
            c.hset(q.key_payload, rid, json.dumps(body))
        if fault in ("fence", "attempt", "fence_float", "fence_other"):
            stored = json.loads(c.hget(q.key_lease, rid))
            if fault == "fence_float":
                stored["fencing_token"] = 1.5
            elif fault == "fence_other":
                stored["fencing_token"] += 1
            else:
                del stored["attempt" if fault == "attempt" else "fencing_token"]
            c.hset(q.key_lease, rid, json.dumps(stored))
        assert not q.ack(rid, lease.lease_token)
        assert not c.scard(q.key_cooperative_acks) and c.hlen(q.key_lease) == 1
        assert "cooperative_acks" not in queue_inventory(q)
        assert group.settle([]) is None


@pytest.mark.parametrize("stage", ["claim", "ack"])
def test_rollback_of_only_remote_control_cannot_grant_after_stop(queue_redis, tmp_path, stage):
    business = queue_redis
    p = plan()
    group = control.RedisCooperation(business, "demo", p, {})
    group.prepare()
    with tempfile.TemporaryDirectory(dir="/tmp") as short:
        endpoint = short + "/control.sock"
        with server_at(tmp_path, endpoint) as c:
            with stream(c, p, "consumer", business=business) as b, stream(c, p, "seeder", business=business) as a:
                assert not b.arrive() and a.arrive() and b.arrive()
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(a.enqueue, root_request(), 2)
                    until(lambda: group._proposal())
                    assert not b.observed_exhaustion()
                    assert pending.result(timeout=2)
                if stage == "ack":
                    lease, = b.queue.claim("consumer")
                assert c.save()
                service(c, p.runtime_run_id + "consumer").stop_run("consumer")
                assert b.store.get("consumer").status == control.RunStatus.STOPPING
        with server_at(tmp_path, endpoint) as restored:
            b.store = service(restored, p.runtime_run_id + "consumer").store
            old = b.store.get("consumer")
            assert old.status == control.RunStatus.RUNNING
            assert old.owner_lease_expires_at > time.time()
            with pytest.raises(control.RecoveryRejectedError):
                if stage == "ack":
                    b.queue.ack(lease.request_id, lease.lease_token)
                else:
                    b.queue.claim("consumer")
            assert not business.scard(b.queue.key_cooperative_acks)


def test_partial_ack_cannot_be_sealed(queue_redis):
    c = queue_redis
    with group_members(c) as (group, a, b):
        q = a.queue
        lease, = q.claim("w")
        # 让实际 ACK 在写入运行明细之后、追加协作集合之前遭遇 WRONGTYPE。
        c.set(q.key_completed, "interrupted")
        with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
            q.ack(lease.request_id, lease.lease_token)
        c.delete(q.key_completed)
        ref = c.hget(q.key_cooperative_ack_header, "pending")
        assert ref and c.hexists(q.key_run_results, ref) and not c.scard(q.key_cooperative_acks)
        assert not q.ack(lease.request_id, lease.lease_token)
        with pytest.raises(ValueError):
            group.prepare()
        with pytest.raises(ValueError):
            b.seal_acks()
        assert queue_inventory(q).missing["cooperative_acks"] == "ack_evidence_incomplete"


def test_pre_f02_records_remain_read_only(queue_redis):
    c, p = queue_redis, plan()
    group = control.RedisCooperation(c, "demo", p, {})
    group.prepare()
    runs, r = create(c, p, "seeder")
    key = runs.store._run_key(r.run_id)
    data = json.loads(c.get(key))
    assert data.pop("cooperation_control_source") == c.info("server")["run_id"]
    c.set(key, json.dumps(data))
    q = RedisLeaseQueue(group.namespace, redis_client=c)
    assert c.delete(q.key_cooperative_ack_header)
    assert runs.get_run(r.run_id).cooperation == p
    with pytest.raises(control.RunCreationUnconfirmedError):
        create(c, p, "seeder")
    assert not runs.store.claim_owner("seeder", "sup", "host", 1)[1]
    with pytest.raises(ValueError):
        group.prepare()
    assert "cooperative_acks" not in queue_inventory(q)
    assert not c.exists(q.key_cooperative_ack_header)


@pytest.mark.parametrize("count", [0, 1, 128, 129])
def test_settlement_view_checks_one_scan_and_invalidates_changed_keys(queue_redis, monkeypatch, count):
    from strider import diagnostics

    with group_members(queue_redis, count) as (group, a, b):
        drain(a.queue, count)
        rows = sealed_records(a, b)
        seal = rows[0].terminal_receipt["run_result"]["cooperation_seal"]
        scans = []
        original = diagnostics.queue_inventory

        def observe(*args, **kwargs):
            scans.append(1)
            return original(*args, **kwargs)

        monkeypatch.setattr(diagnostics, "queue_inventory", observe)
        with group.settlement_view(rows, expected_cooperation_seal=seal) as decision:
            assert decision.inventory.counts["cooperative_acks"] == decision.succeeded == count
            assert decision.dataset == rows[0].seed_dataset
            with pytest.raises(TypeError):
                decision.inventory.counts["processing"] = 1
            with pytest.raises(TypeError):
                decision.inventory.missing["cooperative_acks"] = "lost"
            with pytest.raises(AttributeError):
                decision.inventory.scope = None
        assert scans == [1]
        with pytest.raises(redis.WatchError):
            with group.settlement_view(rows, expected_cooperation_seal=seal):
                queue_redis.hset(a.queue.key_prior_failures, "changed", "1")
