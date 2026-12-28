"""Opt-in, cold 7ec3043 -> candidate -> 7ec3043 -> candidate acceptance.

Run with pytest explicitly in a checkout containing the baseline commit. Only
point the MySQL and optional Redis Cluster environment at disposable test data.
Both drained and direct_takeover must preserve the original business decision;
see docs/review3-preflight.md.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from unittest.mock import patch
import uuid
import zipfile

import pytest
import redis


ROOT = Path(__file__).resolve().parents[1]
BASE = "7ec30439f1d68da7eaf1c4a235a3fa09b0656071"


@pytest.fixture(scope="module")
def baseline(tmp_path_factory):
    folder = tmp_path_factory.mktemp("prior")
    archive = folder / "strider.zip"
    subprocess.run(
        ["git", "archive", "--format=zip", "-o", str(archive), BASE, "strider"],
        cwd=ROOT,
        check=True,
    )
    with zipfile.ZipFile(archive) as src:
        src.extractall(folder)
    return folder


def _phase(root, phase, namespace, *params):
    # A blocking subprocess boundary prevents overlapping old and new writers.
    subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            str(Path(__file__).resolve()),
            str(root),
            phase,
            namespace,
            *params,
        ],
        check=True,
        timeout=45,
    )


def _test_db(**options):
    from strider.db.mysqldb import MysqlDB

    # Require the complete, explicitly selected disposable database configuration.
    prefix = "STRIDER_MYSQL_TEST_"
    return MysqlDB(
        ip=os.environ[prefix + "HOST"],
        port=int(os.environ[prefix + "PORT"]),
        db=os.environ[prefix + "DB"],
        user_name=os.environ[prefix + "USER"],
        user_pass=os.environ[prefix + "PASS"],
        **options,
    )


def _legacy_mysql(namespace, phase):
    from strider.core.task_dispatch import (
        MysqlTaskDispatchStore,
        TaskDispatchRecord,
        TaskDispatchStatus,
    )

    assert "state_intent" not in TaskDispatchRecord.__dataclass_fields__
    db = _test_db()
    try:
        store = MysqlTaskDispatchStore(
            db,
            dispatch_table=namespace,
            tree_table=namespace + "_nodes",
            requeue_epoch_table=namespace + "_epochs",
        )
        entry = TaskDispatchRecord(
            dispatch_id="active",
            run_id="run",
            batch_id="b",
            batch_epoch=3,
            task_id="a",
            task_stable_key="a",
            claim_token="first",
            status=TaskDispatchStatus.STAGED,
            request_events=({"request_id": "root", "payload_json": "{}"},),
            item_events=({"row": {"name": "历史数据"}},),
            event_events=({"event_type": "post_commit", "payload": {"n": 7}},),
        )
        if phase == "mysql-rollback":
            # A cold rollback must not require a destructive schema downgrade.
            assert store.get_dispatch("adopted").source_settled
            rollback = replace(
                entry,
                dispatch_id="rollback",
                task_id="c",
                task_stable_key="c",
                request_events=(),
            )
            assert store.stage_dispatch(rollback)[0] == "staged"
            assert store.mark_published("rollback", claim_token="first").action == "ack"
            assert store.mark_source_settled("rollback")
            return
        assert store.stage_dispatch(entry)[0] == "staged"
        assert store.mark_seed_items_committed("active", claim_token="first")
        assert store.mark_published("active", claim_token="first").action == "none"
        assert store.register_child_enqueuing("run", "root", "child")
        assert store.finish_node("run", "root", "succeeded").action == "none"
        done = replace(
            entry,
            dispatch_id="done",
            task_id="b",
            task_stable_key="b",
            request_events=(),
            requeue_epoch=2,
        )
        assert store.stage_dispatch(done)[0] == "staged"
        assert store.mark_published("done", claim_token="first").action == "ack"
        assert store.mark_source_settled("done")
    finally:
        db.close()


def test_mysql8_populated_legacy_dispatch_migration(baseline):
    from strider.core.events import TaskStateEvent
    from strider.core.task_dispatch import MysqlTaskDispatchStore, TaskDispatchStatus
    from pymysql.err import OperationalError

    table = "cutover_" + uuid.uuid4().hex[:12]
    db = _test_db()
    tables = dict(
        dispatch_table=table,
        tree_table=table + "_nodes",
        requeue_epoch_table=table + "_epochs",
    )
    try:
        _phase(baseline, "seed-mysql", table)

        def columns():
            return dict(
                db.find(
                    "SELECT COLUMN_NAME,CONCAT(DATA_TYPE,':',IS_NULLABLE) "
                    "FROM information_schema.columns WHERE TABLE_SCHEMA=DATABASE() "
                    f"AND TABLE_NAME='{table}' ORDER BY ORDINAL_POSITION"
                )
            )

        before = columns()
        assert "state_intent" not in before
        rows_sql = f"SELECT * FROM `{table}` ORDER BY dispatch_id"
        legacy = db.find(rows_sql)
        assert len(legacy) == 2
        # A retained reader holds an MDL shared lock. A timed-out migration
        # must not mark the schema ready or change any of the old rows.
        ddl_db = _test_db(
            set_session=["SET SESSION lock_wait_timeout = 1"], max_retries=1
        )
        try:
            retry_store = MysqlTaskDispatchStore(ddl_db, **tables)
            conn, cursor = db.get_connection()
            try:
                cursor.execute(rows_sql)
                cursor.fetchall()
                with pytest.raises(OperationalError) as timeout:
                    retry_store.ensure_schema()
                assert timeout.value.args[0] == 1205
            finally:
                conn.rollback()
                db.close_connection(conn, cursor)
            assert columns() == before and db.find(rows_sql) == legacy
            barrier = threading.Barrier(2)

            def migrate(store):
                barrier.wait(timeout=5)
                store.ensure_schema()
                assert store.get_dispatch("active").seed_items_committed

            with ThreadPoolExecutor(max_workers=2) as workers:
                first = workers.submit(migrate, retry_store)
                second = workers.submit(migrate, MysqlTaskDispatchStore(db, **tables))
                first.result(timeout=15)
                second.result(timeout=15)
        finally:
            ddl_db.close()
        store = MysqlTaskDispatchStore(db, **tables)
        store.ensure_schema()
        assert columns() == {**before, "state_intent": "mediumtext:YES", "seed_cursor": "bigint:NO"}
        assert list(db.find(rows_sql)) == [(*row, None, 0) for row in legacy]
        assert db.find(f"SELECT DISTINCT child_identity, child_fence FROM `{table}_nodes`") == [("", 0)]
        active = store.get_dispatch("active")
        assert active.seed_items_committed and not active.state_intent
        assert active.item_events[0]["row"]["name"] == "历史数据"
        done = store.get_dispatch("done")
        assert done.requeue_epoch == 2 and done.source_settled
        assert store.get_node_owner("run", "child") == ("active", "a", "PENDING")

        intent = TaskStateEvent(
            "a",
            state=-1,
            event_id="denied",
            dispatch_id="active",
            lease_token="first",
            reason="迁移🧪" * 10000,
        )
        raw = json.dumps(intent.to_dict(), ensure_ascii=False)
        assert len(raw.encode()) > 65535
        assert store.mark_explicit_updated(
            "run", "a", dispatch_id="active", state_intent=raw
        )
        assert store.abort_dispatch("active", claim_token="first", reason="handoff")
        next_claim = replace(
            active,
            dispatch_id="adopted",
            claim_token="second",
            status=TaskDispatchStatus.STAGED,
            seed_items_committed=False,
        )
        assert store.stage_dispatch(next_claim)[0] == "staged"
        fresh = MysqlTaskDispatchStore(db, **tables)
        adopted = fresh.get_dispatch("adopted")
        assert adopted.explicit_updated and adopted.seed_items_committed
        assert adopted.state_intent == raw
        assert fresh.get_node_owner("run", "child") == ("adopted", "a", "PENDING")
        assert fresh.mark_published("adopted", claim_token="second").action == "none"
        decision = fresh.finish_node("run", "child", "dead", "failure")
        assert decision.action == "nack_dead" and decision.explicit_updated
        assert decision.claim_token == "second"
        assert fresh.mark_source_settled("adopted")

        _phase(baseline, "mysql-rollback", table)
        reopened = MysqlTaskDispatchStore(db, **tables)
        legacy_write = reopened.get_dispatch("rollback")
        assert legacy_write.source_settled and not legacy_write.state_intent
        assert reopened.get_dispatch("adopted").state_intent == raw
    finally:
        for name in tables.values():
            db.execute(f"DROP TABLE IF EXISTS `{name}`")
        db.close()


def _intent_phase(phase, namespace, port, abandon=""):
    from strider.core.base_parser import BaseParser
    from strider.core.events import (
        EventOutboxDispatcher,
        RedisEventOutboxStore,
        TaskStateEvent,
    )
    from strider.core.runtime import RuntimeConfig, ParserWorker
    from strider.core.serialization import ParserRegistry
    from strider.core.task_dispatch import MysqlTaskDispatchStore, TaskDispatchRecord
    from strider.core.task_runtime import MysqlTaskSource, TaskBatchRunner
    from strider.network.request import Request
    from strider.queue.redis_lease import RedisLeaseQueue

    class Reject(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/root", auto_request=False)

        def parse(self, request, response):
            if request.url.endswith("/tail"):
                return
            if abandon:
                yield Request("https://example.invalid/tail", auto_request=False)
            yield TaskStateEvent("1", state=-1, event_id="reject")

    assert ("state_intent" in TaskDispatchRecord.__dataclass_fields__) == (
        phase in ("intent-new", "intent-start")
    )
    db = _test_db()
    tasks = namespace + "_tasks"
    client = redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True)
    queue = RedisLeaseQueue(namespace, redis_client=client)
    box = RedisEventOutboxStore(namespace, redis_client=client)
    if phase == "intent-old":
        db.execute(
            f"CREATE TABLE `{tasks}` (id INT PRIMARY KEY, url VARCHAR(255) NOT NULL, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB"
        )
        db.execute(f"INSERT INTO `{tasks}` (id,url) VALUES (1,'root')")
    src = MysqlTaskSource(tasks, ["id", "url"], mysqldb=db, auto_migrate_schema=True)
    store = MysqlTaskDispatchStore(
        db,
        task_table=tasks,
        fenced_with_task_table=True,
        dispatch_table=namespace,
        tree_table=namespace + "_nodes",
        requeue_epoch_table=namespace + "_epochs",
    )
    store.ensure_schema()
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="reject"),
        run_id="r",
        queue=queue,
        pipelines=[],
        parser_registry=ParserRegistry([Reject()]),
        task_source=src,
        dispatch_store=store,
        event_outbox=box,
    )
    try:
        if phase == "intent-old":
            runner._dispatch_task_record(src.claim_tasks(lease_seconds=60)[0])
            worker = ParserWorker("w", runner.context, threading.Event())
            try:
                worker.process_lease(queue.claim("w")[0])
            finally:
                worker._close_owned_resources()
            assert src.get_task_lease_state("1")[0] == 2
            assert box.get_event("reject").status.value == "pending"
            if abandon:
                assert queue.stats().active == 1
                event = box.get_event("reject").event
                did = event.payload["dispatch_id"]
                assert store.abort_dispatch(
                    did, claim_token=event.payload["lease_token"]
                )
                assert store.get_dispatch(did).source_settled
                return
            assert queue.stats().active == 0
            return

        if phase in ("intent-new", "intent-start"):
            # Force lease loss before the first delivery without a wall-clock sleep.
            db.execute(
                f"UPDATE `{tasks}` SET claim_expires_at=UNIX_TIMESTAMP(NOW(6))-10 WHERE state=2"
            )
            src.reap_expired_tasks()
            if phase == "intent-start":
                from strider.core.exceptions import MigrationError

                # An accidentally changed run/Outbox cannot bypass the gate,
                # even if 7ec3043 wrote source_settled=1 on lease loss.
                for run_id in ("other", "r"):
                    wrong = TaskBatchRunner(
                        RuntimeConfig(spider_name="reject"),
                        run_id=run_id,
                        queue=queue,
                        pipelines=[],
                        parser_registry=ParserRegistry([Reject()]),
                        task_source=src,
                        dispatch_store=store,
                        event_outbox=RedisEventOutboxStore(
                            namespace + "_empty", redis_client=client
                        ),
                    )
                    with (
                        patch.object(
                            src,
                            "claim_tasks",
                            side_effect=AssertionError("early claim"),
                        ),
                        patch.object(
                            wrong.executor,
                            "start_run",
                            side_effect=AssertionError("early worker"),
                        ),
                        pytest.raises(
                            MigrationError, match="original run|missing Outbox"
                        ),
                    ):
                        wrong.run_blocking()
                    assert src.get_task_lease_state("1")[0] == 0
                    assert box.get_event("reject").status.value == "pending"
                runner.run_blocking()
                assert runner.result.delivery_status == "failed"
                assert runner.result.source_failed == 1
                assert queue.stats().active == queue.stats().dead == 0
                return
            runner.recover_unfinished_dispatches()
            for task in src.claim_tasks(lease_seconds=60):
                runner._dispatch_task_record(task)
        sender = EventOutboxDispatcher(
            box, runner.context.event_handlers, retry_backoff_seconds=0
        )
        for _ in range(3):
            sender.drain_once()
    finally:
        runner._close_seed_parsers()
        runner.context.close()
        db.close()
        client.close()


@pytest.mark.parametrize("drain", [True, False], ids=["drained", "direct_takeover"])
def test_mysql8_legacy_intent_cutover(baseline, isolated_redis, drain):
    """E1 across versions: a rejected task must never turn into a success."""
    from strider.core.events import RedisEventOutboxStore

    ns = "legacy_" + uuid.uuid4().hex[:14]
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    db = _test_db()
    box = RedisEventOutboxStore(ns, redis_client=isolated_redis)
    try:
        _phase(baseline, "intent-old", ns, port)
        unresolved = (
            f"SELECT COUNT(*) FROM `{ns}` WHERE explicit_updated=1 AND source_settled=0"
        )
        assert db.find(unresolved, limit=1) == (1,)
        if drain:
            _phase(baseline, "intent-drain", ns, port)
            assert db.find(unresolved, limit=1) == (0,)
            assert box.get_event("reject").status.value == "succeeded"
        _phase(ROOT, "intent-new", ns, port)
        (state,) = db.find(f"SELECT state FROM `{ns}_tasks` WHERE id=1", limit=1)
        event = box.get_event("reject")
        print(
            "legacy rejection:",
            "drain=",
            drain,
            "state=",
            state,
            "event=",
            event.status.value,
            "attempts=",
            event.attempts,
        )
        assert (state, event.status.value) == (-1, "succeeded")
        assert db.find(unresolved, limit=1) == (0,)
    finally:
        for suffix in ("", "_tasks", "_nodes", "_epochs"):
            db.execute(f"DROP TABLE IF EXISTS `{ns}{suffix}`")
        db.close()


@pytest.mark.parametrize("abandon", ["", "abort"], ids=["completed", "old_abort"])
def test_mysql8_runner_cutover(baseline, isolated_redis, abandon):
    """Run the actual startup gate before any actor, including after an old lease abort."""
    from strider.core.events import RedisEventOutboxStore

    ns = "start_" + uuid.uuid4().hex[:14]
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    db = _test_db()
    try:
        _phase(baseline, "intent-old", ns, port, abandon)
        box = RedisEventOutboxStore(ns, redis_client=isolated_redis)
        before = box.get_event("reject").event
        _phase(ROOT, "intent-start", ns, port, abandon)
        assert db.find(f"SELECT state FROM `{ns}_tasks`", limit=1) == (-1,)
        event = box.get_event("reject")
        assert event.event == before and event.status.value == "succeeded"
        assert box.stats() == dict(pending=0, leased=0, dead=0, succeeded=1)
        rows = db.find(f"SELECT state_intent, source_settled FROM `{ns}`")
        assert len(rows) == 2
        for intent, settled in rows:
            assert json.loads(intent) == before.to_dict() and settled == 1
    finally:
        for suffix in ("", "_tasks", "_nodes", "_epochs"):
            db.execute(f"DROP TABLE IF EXISTS `{ns}{suffix}`")
        db.close()


def _redis_phase(phase, namespace, port):
    from strider.core.events import (
        DEFERRED_CHILD_PUBLISH_HANDLER,
        EventOutboxDispatcher,
        RedisEventOutboxStore,
        RuntimeEvent,
    )
    from strider.core.runtime import RuntimeConfig, RuntimeContext
    from strider.queue.partitioned import PartitionedQueueBackend
    from strider.queue.redis_lease import RedisLeaseQueue

    client = (
        redis.RedisCluster.from_url(
            os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True
        )
        if port == "cluster"
        else redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True)
    )
    queue = PartitionedQueueBackend.redis(
        namespace, redis_client=client, num_partitions=2, enable_priority_fairness=False
    )
    box = RedisEventOutboxStore(namespace, redis_client=client)
    is_new = phase in ("upgrade", "reupgrade")
    assert hasattr(box, "key_deferred_active") == is_new
    assert hasattr(queue, "recover_pending_publishes") == is_new

    def deferred(cid):
        return RuntimeEvent(
            "deferred_child",
            DEFERRED_CHILD_PUBLISH_HANDLER,
            {"child_id": cid, "payload_json": "{}"},
            event_id=cid,
            idempotency_key=cid,
        )

    def is_drained():
        inventory = box.stats()
        return (
            queue.stats().active == 0
            and queue.coordinator.active_count() == 0
            and not any(client.hlen(shard.key_staged) for shard in queue._all_shards)
            and inventory["pending"] == inventory["leased"] == 0
        )

    class Cut(BaseException):
        pass

    try:
        if phase == "legacy":
            assert queue.enqueue("dead", "{}")
            (failed,) = queue.claim("old")
            assert queue.nack("dead", failed.lease_token, force_dead=True) == 2
            assert queue.enqueue("ready", "{}")
            for rid, obj, method in (
                ("reserved", queue.coordinator, "confirm_published"),
                ("confirmed", RedisLeaseQueue, "activate_staged_publish"),
            ):
                with patch.object(obj, method, side_effect=Cut()), pytest.raises(Cut):
                    queue.enqueue(rid, "{}")
            assert queue.coordinator.active_count() == 3 and queue.stats().ready == 1
            assert box.stage_events([deferred("leased")])[0] == 1
            box.claim_events(worker_id="legacy", lease_seconds=0.1)
            assert box.stage_events([deferred("pending")])[0] == 1
            assert box.stats() == dict(leased=1, pending=1, dead=0, succeeded=0)
            return
        if phase == "rollback":
            assert is_drained()
            assert box.stats()["succeeded"] == 2
            assert box.stage_events([deferred("leased"), deferred("pending")])[0] == 0
            for rid in ("ready", "dead", "leased", "pending", "reserved", "confirmed"):
                assert queue.is_completed(rid) and not queue.enqueue(rid, "{}")
            assert queue.enqueue("rollback-ready", "{}")
            assert box.stage_events([deferred("rollback-deferred")])[0] == 1
            return

        assert not client.exists(box.key_deferred_active)
        assert box.has_active_event_type("deferred_child")
        ids = {"leased", "pending"} if phase == "upgrade" else {"rollback-deferred"}
        assert client.smembers(box.key_deferred_active) == ids | {"\x00"}
        if phase == "upgrade":
            deadline = time.monotonic() + 3
            while box.stats()["leased"] and time.monotonic() < deadline:
                box.reap_expired(retry_delay_seconds=0)
                time.sleep(0.02)
            assert box.stats()["pending"] == 2
            queue.recover_pending_publishes()
            assert queue.stats().ready == 3
            expected = ids | {"ready", "reserved", "confirmed"}
        else:
            expected = ids | {"rollback-ready"}

        context = RuntimeContext(
            RuntimeConfig(spider_name="cutover"),
            queue=queue,
            event_outbox=box,
            run_id="cutover",
            pipelines=[],
        )
        try:
            sender = EventOutboxDispatcher(box, context.event_handlers)
            sender.drain_once()
            assert not box.has_active_event_type("deferred_child")
            assert box.stats() == dict(
                leased=0, pending=0, dead=0, succeeded=2 if phase == "upgrade" else 3
            )
            received = []
            for _ in range(len(expected)):
                (job,) = queue.claim("candidate")
                received.append(job.request_id)
                assert queue.ack(job.request_id, job.lease_token)
            if phase == "upgrade":
                # 7ec3043 无代次与进度清单。先证明自动回放停止且死信保留。
                from strider.queue.base import QueueConnectionError
                with pytest.raises(QueueConnectionError, match="Missing progress or generation"):
                    queue.replay_dead_letter("dead")
                assert queue.has_dead_letter("dead") and queue.coordinator.active_count() == 0
                # 此隔离样本由上面的 legacy 阶段直接 NACK，从未运行 Parser 或 Sink。
                # 仅对这个已核对零副作用的样本离线补齐代次，继续验证中断、接管及回切。
                shard = next(shard for shard in queue._all_shards if shard.has_dead_letter("dead"))
                assert client.hget(shard.key_payload, "dead") == "{}"
                assert not shard.get_task_result("dead") and not shard.has_task_progress("dead")
                meta = json.loads(client.hget(shard.key_meta, "dead"))
                assert not meta.get("generation")
                meta.update(generation=uuid.uuid4().hex, has_result=0, child_count=0, sink_count=0)
                client.hset(shard.key_meta, "dead", json.dumps(meta))
                # Only the interrupted replay remains: shard stats look empty,
                # but rollback must wait for confirmation and physical activation.
                with (
                    patch.object(
                        RedisLeaseQueue, "activate_staged_publish", side_effect=Cut()
                    ),
                    pytest.raises(Cut),
                ):
                    queue.replay_dead_letter("dead")
                assert (
                    queue.stats().active == 0 and queue.coordinator.active_count() == 1
                )
                assert (
                    sum(client.hlen(shard.key_staged) for shard in queue._all_shards)
                    == 1
                )
                assert not is_drained()
                queue.recover_pending_publishes()
                (replay,) = queue.claim("candidate")
                received.append(replay.request_id)
                expected.add("dead")
                assert queue.ack(replay.request_id, replay.lease_token)
            assert sorted(received) == sorted(expected)
            assert queue.claim("candidate") == [] and queue.stats().dead == 0
            assert is_drained()
            print(phase, sorted(received), box.stats(), flush=True)
        finally:
            context.close()
    finally:
        client.close()


def test_redis_cold_cutover_and_rollback(baseline, request):
    # These fixtures only launch a private test process. The optional Cluster
    # target must be an equally disposable test cluster.
    if os.environ.get("STRIDER_REDIS_CLUSTER_URL"):
        client = redis.RedisCluster.from_url(
            os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True
        )
        port = "cluster"
    else:
        client = request.getfixturevalue("isolated_redis")
        port = str(client.connection_pool.connection_kwargs["port"])
    ns = "cutover_" + uuid.uuid4().hex
    index = f"strider:evoutbox:{{{ns}}}:deferred_active_v1"
    try:
        _phase(baseline, "legacy", ns, port)
        _phase(ROOT, "upgrade", ns, port)
        # Both version processes have exited. Only invalidate the derived index.
        assert client.smembers(index) == {"\x00"}
        assert client.delete(index) == 1
        _phase(baseline, "rollback", ns, port)
        _phase(ROOT, "reupgrade", ns, port)
        assert client.smembers(index) == {"\x00"}
    finally:
        if port == "cluster":
            client.close()


if __name__ == "__main__":
    root, step, namespace, *args = sys.argv[1:]
    sys.path.insert(0, root)
    import strider

    assert Path(strider.__file__).resolve().parent.parent == Path(root).resolve()
    if step in ("seed-mysql", "mysql-rollback"):
        _legacy_mysql(namespace, step)
    elif step.startswith("intent-"):
        _intent_phase(step, namespace, *args)
    else:
        _redis_phase(step, namespace, *args)
else:
    from test_review3_stage4_outbox import isolated_redis as isolated_redis
