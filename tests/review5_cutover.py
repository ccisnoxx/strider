"""Crash between source commit and dispatch settlement, without overlapping versions."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from unittest.mock import patch
import uuid
import zipfile

import pytest
import redis

if __name__ == "__main__":
    sys.path[:0] = [sys.argv[1], str(Path(__file__).resolve().parent)]

from review4_cutover import BASE, ROOT, _runner as mysql_runner, _test_db, isolated_redis as isolated_redis


@pytest.fixture(scope="module")
def prior(tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp("review5_legacy")
    archive = tmp_path / "prior.zip"
    subprocess.run(["git", "archive", "--format=zip", "-o", str(archive), BASE, "strider"],
                   cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as src:
        src.extractall(tmp_path)
    return tmp_path


def _runner(ns, db, client, *, with_root=False):
    if db is not None:
        return mysql_runner(ns, db, client)
    from strider.core.base_parser import BaseParser
    from strider.core.events import RedisEventOutboxStore, TaskStateEvent
    from strider.core.runtime import RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
    from strider.network.request import Request
    from strider.queue.redis_lease import RedisLeaseQueue

    class Reject(BaseParser):
        def start_requests(self, task):
            if with_root:
                yield Request("https://example.invalid/root", auto_request=False, request_id="root")
            yield TaskStateEvent("1", state=-1, event_id="reject")

        def parse(self, request, response):
            assert request.request_id == "root"
            return []

    return TaskBatchRunner(
        RuntimeConfig(spider_name=ns, thread_count=1, allow_partial_success=True),
        run_id="same", task_source=RedisTaskSource(ns, redis_client=client),
        queue=RedisLeaseQueue(ns, redis_client=client),
        event_outbox=RedisEventOutboxStore(ns, redis_client=client),
        pipelines=[], parser_registry=ParserRegistry([Reject()]), check_task_interval=0.01,
    )


def _interrupt(root, backend, ns, port):
    import strider
    assert Path(strider.__file__).resolve().parent.parent == Path(root).resolve()
    client = redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True)
    db = _test_db() if backend == "mysql" else None
    runner = _runner(ns, db, client, with_root=backend == "redis-root")
    src = runner.task_source
    if db is None:
        src.add_tasks([{"id": "1"}])
    elif hasattr(src, "prepare_run_results"):
        src.prepare_run_results()
    (task,) = src.claim_tasks(owner_id="same:runner")
    runner._dispatch_task_record(task)
    (record,) = runner.context.event_outbox.claim_events(worker_id="interrupted", lease_seconds=0.1)
    nack = src.nack_task

    def commit_then_die(*args, **kwargs):
        assert nack(*args, **kwargs)
        os.kill(os.getpid(), signal.SIGKILL)

    with patch.object(src, "nack_task", side_effect=commit_then_die):
        runner._handle_task_state_event(record.event)
    raise AssertionError("interruption point not reached")


@pytest.mark.parametrize("backend", ["redis", "redis-root", "mysql"])
@pytest.mark.parametrize("old", [True, False], ids=["3cca7fc", "current"])
def test_kill_after_source_commit_then_resume(prior, isolated_redis, backend, old):
    from strider.control.worker_entry import _execute_worker_detailed

    ns = "crash_" + uuid.uuid4().hex[:12]
    db = _test_db() if backend == "mysql" else None
    try:
        if db is not None:
            db.execute(f"CREATE TABLE `{ns}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
            db.execute(f"INSERT INTO `{ns}` (id) VALUES (1)")
        port = str(isolated_redis.connection_pool.connection_kwargs["port"])
        child = subprocess.run([sys.executable, "-IB", __file__, str(prior if old else ROOT),
                                backend, ns, port], timeout=30)
        assert child.returncode == -signal.SIGKILL
        runner = _runner(ns, db, isolated_redis, with_root=backend == "redis-root")
        assert runner.task_source.get_task_lease_state("1")[0] == -1
        store, box = runner.dispatch_store, runner.context.event_outbox
        if backend == "redis-root":
            (active,) = store.list_active_dispatches("same")
            assert active.status.value == "PUBLISHED"
            assert runner.context.queue.stats().ready == 1
        else:
            assert store.count_unsettled_dispatches("same") == 1
        assert box.stats()["leased"] == 1
        deadline = time.monotonic() + 3
        while box.reap_expired(retry_delay_seconds=0) != (1, 0):
            assert time.monotonic() < deadline
            time.sleep(0.02)

        def resume(worker):
            with patch("strider.control.worker_entry._load_target", return_value=lambda **kw: worker):
                rc, status, _, result = _execute_worker_detailed("test:job", "same", {})
            assert worker.tasks_claimed == 0
            assert store.count_unsettled_dispatches("same") == 0
            assert box.get_event("reject").status.value == "succeeded"
            assert box.get_event("reject").attempts == 2
            if backend == "redis-root":
                assert store.count_active_dispatches("same") == 0
                assert worker.context.queue.stats().active == 0
            if old and backend.startswith("redis"):
                # Legacy Redis dropped the source owner on terminal writes.
                assert result["delivery_status"] == "incomplete", result
                assert "source_settlement" in result["missing_evidence"]
            else:
                assert (result["source_failed"], result["delivery_status"]) == (1, "failed")
            assert (rc, status.value) == (1, "failed")

        resume(runner)
        if backend == "redis-root":
            assert runner.result.succeeded == 1
        assert store.purge_settled_dispatches(run_id="same", max_age_seconds=0) == 1
        if db is not None:
            from strider.core.task_runtime import MysqlTaskSource

            replacement = MysqlTaskSource(ns, ["id"], mysqldb=db)
            replacement.prepare_run_results()
            assert replacement.reset_for_new_batch() == 1
            (task,) = replacement.claim_tasks(owner_id="other:runner")
            assert replacement.ack_task(task.task_id, lease_token=task.lease_token)
            assert replacement.run_counts("other:runner")["succeeded"] == 1
        resume(_runner(ns, db, isolated_redis))
    finally:
        if db is not None:
            for suffix in ("", "_d", "_d_intents", "_nodes", "_epochs"):
                db.execute(f"DROP TABLE IF EXISTS `{ns}{suffix}`")
            if db.find("SHOW TABLES LIKE 'strider_task_run_results'"):
                db.execute(f"DELETE FROM strider_task_run_results WHERE source_table='{ns}'")
            db.close()


if __name__ == "__main__":
    _interrupt(*sys.argv[1:])


def test_legacy_dispatch_preserves_exact_identity_during_upgrade(prior):
    from dataclasses import replace
    from strider.core.exceptions import MigrationError
    from strider.core.task_dispatch import MysqlTaskDispatchStore

    ns = "identity_" + uuid.uuid4().hex[:12]
    db = _test_db()
    script = """
import sys
sys.path[:0] = sys.argv[1:3]
from review3_cutover import _test_db
from strider.core.task_dispatch import MysqlTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus
db = _test_db()
ns = sys.argv[3]
store = MysqlTaskDispatchStore(db, dispatch_table=ns, tree_table=ns+'_n', requeue_epoch_table=ns+'_r')
record = TaskDispatchRecord(dispatch_id='first', run_id='Run', task_id='1', batch_id='b',
    claim_token='old', task_stable_key='key', status=TaskDispatchStatus.STAGED,
    request_events=({'request_id':'a','payload_json':'{}'},))
assert store.stage_dispatch(record)[0] == 'staged'
assert store.mark_seed_items_committed('first', claim_token='old')
assert store.bump_requeue_epoch('Run','b','key') == 1
db.close()
"""
    try:
        subprocess.run([sys.executable, "-IB", "-c", script, str(prior), str(ROOT / "tests"), ns],
                       cwd=prior, timeout=30, check=True)
        store = MysqlTaskDispatchStore(db, dispatch_table=ns, tree_table=ns+"_n", requeue_epoch_table=ns+"_r")
        store.ensure_schema()
        old = store.get_dispatch("first")
        assert old.seed_items_committed
        assert store.list_active_dispatches("run") == []
        assert store.count_active_dispatches("run") == 0
        assert store.get_node_owner("run", "a") is None
        assert store.get_node_owner("Run", "A") is None
        assert store.get_request_context("run", "a") is None
        assert store.list_dispatches_for_lease_renewal("run") == []
        assert store.retention_stats("run")["active"] == 0
        assert store.get_requeue_epoch("Run", "b", "key") == 1
        assert store.get_requeue_epoch("run", "b", "key") == 0
        entry = replace(old, dispatch_id="second", run_id="run", claim_token="new", seed_items_committed=False)
        with pytest.raises(MigrationError, match="migrate_identity_schema"):
            store.bump_requeue_epoch("run", "b", "key")
        with pytest.raises(MigrationError, match="migrate_identity_schema"):
            store.stage_dispatch(entry)
        assert store.get_requeue_epoch("Run", "b", "key") == 1
        store.migrate_identity_schema()
        store.migrate_identity_schema()
        assert store.get_dispatch("first") == old
        assert store.bump_requeue_epoch("run", "b", "key") == 1
        assert store.get_requeue_epoch("Run", "b", "key") == 1
        assert store.stage_dispatch(entry)[0] == "staged"
        assert not store.get_dispatch("second").seed_items_committed
        assert store.get_node_owner("run", "a")[0] == "second"
        assert store.get_node_owner("Run", "a")[0] == "first"
    finally:
        for suffix in ("", "_n", "_r", "_intents"):
            db.execute(f"DROP TABLE IF EXISTS `{ns}{suffix}`")
        db.close()


def test_legacy_redis_scope_requires_identity_before_adoption(prior, isolated_redis):
    from dataclasses import replace
    from strider.core.exceptions import MigrationError
    from strider.core.task_dispatch import RedisTaskDispatchStore, TaskDispatchStatus

    ns = "legacy_scope_" + uuid.uuid4().hex
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    script = """
import sys, redis
sys.path.insert(0, sys.argv[1])
from strider.core.task_dispatch import RedisTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus
store = RedisTaskDispatchStore(sys.argv[2], redis_client=redis.Redis(port=int(sys.argv[3])))
original = TaskDispatchRecord(dispatch_id="first", run_id="a|b", batch_id="c", task_id="t",
    task_stable_key="key", claim_token="old", status=TaskDispatchStatus.STAGED)
assert store.stage_dispatch(original)[0] == "staged"
assert store.mark_seed_items_committed("first", claim_token="old")
assert store.bump_requeue_epoch("a|b","c","other") == 1
"""
    subprocess.run([sys.executable, "-IB", "-c", script, str(prior), ns, port],
                   cwd=prior, timeout=30, check=True)
    store = RedisTaskDispatchStore(ns, redis_client=isolated_redis)
    old = store.get_dispatch("first")
    alias = replace(old, run_id="a", batch_id="b|c", dispatch_id="alias",
                    claim_token="unrelated", seed_items_committed=False)
    assert store.stage_dispatch(alias)[0] == "staged"
    assert not store.get_dispatch("alias").seed_items_committed
    assert store.get_dispatch("first").status == TaskDispatchStatus.STAGED
    successor = replace(old, dispatch_id="second", claim_token="new", seed_items_committed=False)
    assert store.stage_dispatch(successor)[0] == "staged"
    assert store.get_dispatch("second").seed_items_committed
    assert store.get_dispatch("first").status == TaskDispatchStatus.ABORTED
    with pytest.raises(MigrationError, match="Ambiguous legacy Redis"):
        store.get_requeue_epoch("a", "b|c", "other")
    assert store.get_requeue_epoch("a", "b|c", "key") == 0


def test_drain_administrative_resolution_before_rollback(prior, request):
    """Old coordinators cannot interpret M. Drain it before letting them see the namespace."""
    from test_review5_queue_recovery import make_queue, park_uncertainty

    namespace = "rollback_" + uuid.uuid4().hex
    cluster = os.environ.get("STRIDER_REDIS_CLUSTER_URL")
    if cluster:
        client = redis.RedisCluster.from_url(cluster, decode_responses=True)
        port = "cluster"
    else:
        client = request.getfixturevalue("isolated_redis")
        port = str(client.connection_pool.connection_kwargs["port"])
    try:
        queue = make_queue(client, namespace)
        park_uncertainty(queue)
        fault = ConnectionError("coordination unavailable after durable shard ACK")
        with patch.object(queue.coordinator, "release_active", side_effect=fault):
            with pytest.raises(ConnectionError) as caught:
                queue.resolve_uncertainty("x", action="mark_completed")
        assert caught.value is fault
        route = queue.coordinator.inspect_route("x")
        assert route[1] == "M" and not route[3]
        shard = queue._partitions[0]["all"]
        assert shard.get_acknowledged_epoch("x") == route[2]
        assert queue.has_unfinished_publications()

        fresh = make_queue(client, namespace)
        fresh.recover_pending_publishes()
        assert not fresh.has_unfinished_publications()
        assert fresh.is_completed("x") and shard.get_acknowledged_epoch("x") is None
        script = """
import os, sys, redis
sys.path.insert(0, sys.argv[1])
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.base import QueueGovernanceConfig
client = (redis.RedisCluster.from_url(os.environ['STRIDER_REDIS_CLUSTER_URL'], decode_responses=True)
          if sys.argv[3] == 'cluster' else redis.Redis(port=int(sys.argv[3]), decode_responses=True))
queue = PartitionedQueueBackend.redis(sys.argv[2], redis_client=client, num_partitions=1,
    enable_priority_fairness=False, governance=QueueGovernanceConfig(max_queue_size=200))
assert queue.is_completed("x")
assert not queue.enqueue("x", "{}")
assert not queue.claim("rollback")
client.close()
"""
        subprocess.run([sys.executable, "-IB", "-c", script, str(prior), namespace, port],
                       cwd=prior, timeout=30, check=True)
    finally:
        if cluster:
            client.close()
