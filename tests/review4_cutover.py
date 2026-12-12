"""Opt-in 3cca7fc -> candidate: take over an exhausted task event on real stores."""
from pathlib import Path
import subprocess
import sys
import uuid
import zipfile

import redis


BASE = "3cca7fc8ee8dffe8defa40903158172c70d2389e"
ROOT = Path(__file__).resolve().parents[1]


def _runner(ns, db, client):
    from strider.core.base_parser import BaseParser
    from strider.core.events import RedisEventOutboxStore, TaskStateEvent
    from strider.core.runtime import RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_dispatch import MysqlTaskDispatchStore
    from strider.core.task_runtime import MysqlTaskSource, TaskBatchRunner
    from strider.queue.redis_lease import RedisLeaseQueue

    class Reject(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent("1", state=-1, event_id="reject", reason="业务拒绝")

    src = MysqlTaskSource(ns, ["id"], mysqldb=db, auto_migrate_schema=True)
    store = MysqlTaskDispatchStore(
        db, dispatch_table=ns + "_d", tree_table=ns + "_nodes",
        requeue_epoch_table=ns + "_epochs", task_table=ns, fenced_with_task_table=True,
    )
    store.ensure_schema()
    return TaskBatchRunner(
        RuntimeConfig(spider_name=ns, thread_count=1, allow_partial_success=True),
        run_id="same", task_source=src, dispatch_store=store,
        queue=RedisLeaseQueue(ns, redis_client=client),
        event_outbox=RedisEventOutboxStore(ns, redis_client=client),
        pipelines=[], parser_registry=ParserRegistry([Reject()]), check_task_interval=0.01,
    )


def _old_process(ns, port):
    import strider
    assert Path(strider.__file__).resolve().parent.parent == Path(sys.argv[1]).resolve()
    db = _test_db()
    client = redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True)
    runner = _runner(ns, db, client)
    try:
        src, box = runner.task_source, runner.context.event_outbox
        assert not hasattr(src, "run_counts")
        (task,) = src.claim_tasks(owner_id="same:runner")
        runner._dispatch_task_record(task)
        for attempt in range(1, 4):
            (record,) = box.claim_events(worker_id="old")
            assert record.event.event_id == "reject" and record.attempts == attempt
            box.nack_event("reject", record.lease_token, delay_seconds=0, error="source unavailable")
        assert box.stats()["dead"] == 1 and src.get_task_lease_state("1")[0] == 2
        assert runner.dispatch_store.count_unsettled_dispatches("same") == 1
    finally:
        runner._close_seed_parsers()
        runner.context.close()
        client.close()
        db.close()


def test_mysql8_and_redis_resume_after_old_delivery_exhaustion(tmp_path, isolated_redis):
    from unittest.mock import patch
    from strider.control.worker_entry import _execute_worker_detailed
    from strider.core.events import RedisEventOutboxStore

    archive = tmp_path / "old.zip"
    subprocess.run(["git", "archive", "--format=zip", "-o", str(archive), BASE, "strider"],
                   cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as src:
        src.extractall(tmp_path)
    ns = "cutover_" + uuid.uuid4().hex[:16]
    db = _test_db()
    try:
        db.execute(f"CREATE TABLE `{ns}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
        db.execute(f"INSERT INTO `{ns}` (id) VALUES (1)")
        port = str(isolated_redis.connection_pool.connection_kwargs["port"])
        subprocess.run([sys.executable, "-IB", __file__, str(tmp_path), ns, port],
                       check=True, timeout=30)
        box = RedisEventOutboxStore(ns, redis_client=isolated_redis)
        before = box.get_event("reject")
        assert before.attempts == 3 and before.status.value == "dead"
        assert box.purge_terminal_events(dead_max_age_seconds=0)["dead"] == 1
        assert box.get_event("reject") is None
        assert box.get_task_state_outcome(before.event) == before.status
        resumed = _runner(ns, db, isolated_redis)
        with patch("strider.control.worker_entry._load_target", return_value=lambda **kw: resumed):
            rc, status, _, result = _execute_worker_detailed("test:job", "same", {})
        assert resumed.tasks_claimed == 0
        assert db.find(f"SELECT state FROM `{ns}`", limit=1) == (-1,)
        assert resumed.dispatch_store.count_unsettled_dispatches("same") == 0
        assert (result["source_failed"], result["source_succeeded"]) == (1, 0)
        assert (rc, status.value, result["delivery_status"]) == (1, "failed", "failed")
    finally:
        for suffix in ("", "_d", "_d_intents", "_nodes", "_epochs"):
            db.execute(f"DROP TABLE IF EXISTS `{ns}{suffix}`")
        if db.find("SHOW TABLES LIKE 'strider_task_run_results'"):
            db.execute(f"DELETE FROM strider_task_run_results WHERE source_table='{ns}'")
        db.close()


if __name__ == "__main__":
    sys.path[:0] = [sys.argv[1], str(Path(__file__).resolve().parent)]
    from review3_cutover import _test_db
    _old_process(*sys.argv[2:])
else:
    from review3_cutover import _test_db, isolated_redis as isolated_redis
