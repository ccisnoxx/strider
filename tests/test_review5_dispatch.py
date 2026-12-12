"""Run-scoped settlement and retention on independent storage clients."""
from dataclasses import replace
import uuid

import pytest
import redis
from test_mysql8_integration import _make_db, mysql_test_cfg as mysql_test_cfg
from test_review3_stage4_outbox import isolated_redis as isolated_redis
from test_review4_intents import _drop_mysql, _mysql_store

from strider.core.task_dispatch import (
    RedisTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus,
)


def _entry(run, did):
    return TaskDispatchRecord(
        dispatch_id=did, run_id=run, batch_id="", task_id=did, task_stable_key=did,
        claim_token="claim_" + did, status=TaskDispatchStatus.STAGED,
    )


def _settle(store, entry):
    assert store.stage_dispatch(entry)[0] == "staged"
    assert store.mark_published(entry.dispatch_id, claim_token=entry.claim_token).action == "ack"
    assert store.mark_source_settled(entry.dispatch_id)


def test_run_purge_advances_past_unrelated_redis_prefix(isolated_redis):
    ns = "gc_" + uuid.uuid4().hex
    producer = RedisTaskDispatchStore(ns, redis_client=isolated_redis)
    port = isolated_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port, decode_responses=True) as client:
        cleaner = RedisTaskDispatchStore(ns, redis_client=client)
        for i in range(9):
            _settle(producer, _entry("keep", str(i)))
        for i in range(2):
            _settle(producer, _entry("drop", f"d{i}"))
        waiting = _entry("drop", "waiting")
        assert producer.stage_dispatch(waiting)[0] == "staged"
        assert producer.mark_published("waiting", claim_token=waiting.claim_token).action == "ack"
        pages = [cleaner.purge_settled_dispatches(run_id="drop", limit=1, max_age_seconds=0)
                 for _ in range(6)]
        assert max(pages) == 1 and sum(pages) == 2, pages
        assert producer.count_unsettled_dispatches("drop") == 1
        assert producer.get_dispatch("waiting") is not None
        assert all(producer.get_dispatch(str(i)) is not None for i in range(9))
        assert not any(producer.get_dispatch(f"d{i}") for i in range(2))


@pytest.mark.parametrize("first,second", [("Run", "run"), ("résumé", "resume"), ("t", "t ")])
def test_mysql8_purge_cannot_erase_another_run(mysql_test_cfg, first, second):
    ns = "dispatch5_" + uuid.uuid4().hex[:10]
    db = _make_db(mysql_test_cfg)
    other = _make_db(replace(mysql_test_cfg, charset="utf8") if first == "Run" else mysql_test_cfg)
    try:
        producer, cleaner = _mysql_store(db, ns), _mysql_store(other, ns)
        _settle(producer, _entry(first, "keep"))
        _settle(producer, _entry(second, "drop"))
        removed = cleaner.purge_settled_dispatches(run_id=second, max_age_seconds=0)
        assert (removed, producer.get_dispatch("keep") is not None,
                producer.get_dispatch("drop") is None) == (1, True, True)
        assert producer.bump_requeue_epoch(first, "b", "k") == 1
        assert cleaner.get_requeue_epoch(second, "b", "k") == 0
    finally:
        _drop_mysql(db, [ns + s for s in ("_d", "_n", "_r", "_d_intents")])
        db.close()
        other.close()


def test_redis_batch_identity_keeps_delimiters_separate(isolated_redis):
    ns = "id_" + uuid.uuid4().hex
    store = RedisTaskDispatchStore(ns, redis_client=isolated_redis)
    first = replace(_entry("a|b", "first"), batch_id="c", task_stable_key="key")
    second = replace(_entry("a", "second"), batch_id="b|c", task_stable_key="key")
    assert store.stage_dispatch(first)[0] == "staged"
    assert store.mark_seed_items_committed(first.dispatch_id, claim_token=first.claim_token)
    assert store.stage_dispatch(second)[0] == "staged"
    assert store.get_dispatch(first.dispatch_id).status == TaskDispatchStatus.STAGED
    assert not store.get_dispatch(second.dispatch_id).seed_items_committed
    assert store.bump_requeue_epoch_for_dispatch(first.dispatch_id) == 1
    assert store.get_requeue_epoch(first.run_id, first.batch_id, "key") == 1
    assert store.get_requeue_epoch(second.run_id, second.batch_id, "key") == 0
