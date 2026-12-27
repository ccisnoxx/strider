# -*- coding: utf-8 -*-
"""
Phase 1 Core Review Remediation Regression Suite.

Covers:
- P0-1: Child enqueue lost reply, child finishing before parent retry, deterministic
  rejection vs uncertain error handling, critical TaskDispatchStore callback propagation,
  stale lease worker non-destruction, and orphan reconciler parent-active protection.
- P0-2: MysqlTaskDispatchStore `event_events_json` persistence, legacy table ALTER TABLE
  migration, 3-backend (InMemory / Redis / MySQL) crash-recovery parity, and fail-fast
  durable TaskDispatchStore initialization without silent in-memory downgrade.
- 9.1: MysqlTaskDispatchStore convergence queries emit locking current reads (`FOR UPDATE`)
  to prevent InnoDB REPEATABLE READ stale snapshot hangs on concurrent sibling completion.
- 4.3: Cross-process PYTHONHASHSEED-invariant Request V2 JSON serialization & child/result
  digests, plus legacy `digest_version=1` TaskResult rolling-upgrade compatibility.
- P0-3: PartitionedQueueBackend RESERVED -> PUBLISHED lifecycle, atomic same-shard
  in-place `takeover_reservation`, epoch-fenced rollback/eviction, and post-ACK leaked
  active capacity recovery (on-demand on `full` and background via `reap_expired`) across
  both InMemory and real local Redis.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from unittest.mock import patch

import pytest
import redis

from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    PostCommitEvent,
    TaskStateEvent,
)
from strider.core.runtime import (
    ParserWorker,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
)
from strider.core.serialization import (
    ParserRegistry,
)
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import (
    InMemoryTaskSource,
    MysqlTaskSource,
    RedisTaskSource,
    TaskBatchRunner,
)
from strider.network.request import Request
from strider.pipelines.sink_router import (
    compute_children_digest,
)
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueConnectionError,
    QueueFullError,
    QueueGovernanceConfig,
    QueueState,
    TaskResult,
)
from strider.queue.partitioned import PartitionedQueueBackend


class _SimulatedCrash(BaseException):
    """Simulates abrupt process termination (e.g. SIGKILL) bypassing `except Exception`."""


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_p1_review():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not installed")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_p1_review_redis_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            tmpdir,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, db=0, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.kill()
        pytest.fail("Timed out starting local redis-server")
    try:
        yield client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


class _SqliteMysqlMappingDB:
    """In-memory SQLite adapter exercising MysqlTaskDispatchStore DDL, SQL & column mapping."""

    def __init__(self):
        self.conn = sqlite3.connect(":memory:")
        self.executed_sql: list[str] = []

    def execute(self, sql: str):
        self.executed_sql.append(sql)
        adapted = sql.split("ENGINE=")[0].strip()
        adapted = re.sub(r"(?m)^\s*(?:UNIQUE KEY|INDEX) .*?$", "", adapted)
        adapted = re.sub(r",\s*\)$", ")", adapted)
        self.conn.execute(adapted)
        self.conn.commit()

    def get_connection(self):
        raw_cur = self.conn.cursor()
        parent = self

        class _Cursor:
            def execute(self, sql: str, params=()):
                parent.executed_sql.append(sql)
                adapted = sql.replace(" FOR UPDATE", "").replace("%s", "?")
                if " ON DUPLICATE KEY UPDATE " in adapted:
                    adapted = adapted.split(" ON DUPLICATE KEY UPDATE ", 1)[0]
                return raw_cur.execute(adapted, params).rowcount

            def __getattr__(self, name: str):
                return getattr(raw_cur, name)

        return self.conn, _Cursor()

    def close_connection(self, conn, cursor):
        cursor.close()


# ---------------------------------------------------------------------------
# P0-1: Child Enqueue Reply Loss, Retry Sync, Critical Callbacks & Reconciler
# ---------------------------------------------------------------------------


def test_p0_1_child_reply_lost_keeps_tree_node_and_propagates_child_failure():
    class DropOnceQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self.drop_once = True

        def enqueue_child_with_progress(self, *args, **kwargs):
            res = super().enqueue_child_with_progress(*args, **kwargs)
            if self.drop_once:
                self.drop_once = False
                raise QueueConnectionError("simulated lost reply after server commit")
            return res

    class ParentChildParser(BaseParser):
        def start_requests(self, task):
            yield Request(
                "https://example.invalid/parent",
                request_id="parent",
                auto_request=False,
                priority=1,
            )

        def parse(self, request, response):
            yield Request(
                "https://example.invalid/child",
                request_id="child",
                auto_request=False,
                priority=500,
            )

        def exception_request(self, request, response, e):
            return None

    tree = InMemoryTaskDispatchStore()
    q = DropOnceQueue()
    src = InMemoryTaskSource([{"id": "t1"}])
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p0_1_lost", retry=RetryConfig(retry_delay_seconds=0)),
        run_id="r_lost",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([ParentChildParser()]),
        task_source=src,
        dispatch_store=tree,
    )
    worker = ParserWorker("w1", runner.context, threading.Event())
    try:
        task = src.claim_tasks(limit=1, owner_id="tester", lease_seconds=60)[0]
        runner._dispatch_task_record(task)

        # Attempt 1: server commits child + progress, client loses reply -> NACKs parent
        l1 = q.claim("w1")[0]
        assert l1.request_id == "parent"
        worker.process_lease(l1)
        assert tree.get_node_owner("r_lost", "child") is not None

        # Attempt 2: parent retries, sees child in progress, ACKs parent while child is READY
        l2 = q.claim("w1")[0]
        assert l2.request_id == "parent"
        worker.process_lease(l2)
        assert q.stats().ready == 1
        assert tree.get_node_owner("r_lost", "child") is not None
        assert src.get_state("t1") == 2  # MUST remain in-progress until child finishes!

        # Child eventually dead-letters -> task MUST converge to -1 (failed), never 1
        child_lease = q.claim("w1")[0]
        assert child_lease.request_id == "child"
        q.nack("child", child_lease.lease_token, force_dead=True, error="child dead")
        runner.context.notify_task_finished("child", "dead", "child dead")
        assert src.get_state("t1") == -1
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("child_outcome", ["dead", "succeeded"])
def test_p0_1_child_finishes_before_parent_retry_syncs_terminal_state(child_outcome):
    class DropOnceQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self.drop_once = True

        def enqueue_child_with_progress(self, *args, **kwargs):
            res = super().enqueue_child_with_progress(*args, **kwargs)
            if self.drop_once:
                self.drop_once = False
                raise QueueConnectionError("simulated lost reply")
            return res

    class ParentChildParser(BaseParser):
        def start_requests(self, task):
            yield Request(
                "https://example.invalid/p",
                request_id="p_sync",
                auto_request=False,
                priority=1,
            )

        def parse(self, request, response):
            yield Request(
                "https://example.invalid/c",
                request_id="c_sync",
                auto_request=False,
                priority=500,
            )

        def exception_request(self, request, response, e):
            return None

    tree = InMemoryTaskDispatchStore()
    q = DropOnceQueue()
    src = InMemoryTaskSource([{"id": "t_sync"}])
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p0_1_sync", retry=RetryConfig(retry_delay_seconds=0)),
        run_id="r_sync",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([ParentChildParser()]),
        task_source=src,
        dispatch_store=tree,
    )
    worker = ParserWorker("w_sync", runner.context, threading.Event())
    try:
        task = src.claim_tasks(limit=1, owner_id="tester", lease_seconds=60)[0]
        runner._dispatch_task_record(task)

        l1 = q.claim("w_sync")[0]
        assert l1.request_id == "p_sync"
        worker.process_lease(l1)

        # Simulate child finishing BEFORE parent retries (and even if its tree node was missing!)
        c_lease = q.claim("w_sync", count=2)
        child_l = next(le for le in c_lease if le.request_id == "c_sync")
        parent_l = next(le for le in c_lease if le.request_id == "p_sync")
        if child_outcome == "dead":
            q.nack("c_sync", child_l.lease_token, force_dead=True, error="early_dead")
            runner.context.notify_task_finished("c_sync", "dead", "early_dead")
        else:
            q.ack("c_sync", child_l.lease_token)
            runner.context.notify_task_finished("c_sync", "succeeded")

        # Parent retries now: MUST NOT resurrect child and must settle to exact outcome
        worker.process_lease(parent_l)
        expected_state = -1 if child_outcome == "dead" else 1
        assert src.get_state("t_sync") == expected_state
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


def test_p0_1_deterministic_reject_aborts_but_prewrite_error_survives_reconciler_and_critical_cb_raises():
    # A. Pre-write connection error (child NOT written) while parent is still PENDING:
    #    orphan reconciler MUST NOT prematurely mark child DEAD before parent retries!
    class PreWriteFailOnceQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self.fail_once = True

        def enqueue_child_with_progress(self, *args, **kwargs):
            if self.fail_once:
                self.fail_once = False
                raise QueueConnectionError("connection dropped BEFORE server write")
            return super().enqueue_child_with_progress(*args, **kwargs)

    class TwoStepParser(BaseParser):
        def start_requests(self, task):
            yield Request(
                "https://example.invalid/p",
                request_id="p_pre",
                auto_request=False,
                priority=1,
            )

        def parse(self, request, response):
            if request.request_id == "p_pre":
                yield Request(
                    "https://example.invalid/c",
                    request_id="c_pre",
                    auto_request=False,
                    priority=500,
                )

        def exception_request(self, request, response, e):
            return None

    tree = InMemoryTaskDispatchStore()
    q = PreWriteFailOnceQueue()
    src = InMemoryTaskSource([{"id": "t_pre"}])
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p0_1_pre", retry=RetryConfig(retry_delay_seconds=0)),
        run_id="r_pre",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([TwoStepParser()]),
        task_source=src,
        dispatch_store=tree,
    )
    worker = ParserWorker("w_pre", runner.context, threading.Event())
    try:
        task = src.claim_tasks(limit=1, owner_id="tester", lease_seconds=60)[0]
        runner._dispatch_task_record(task)

        l1 = q.claim("w_pre")[0]
        worker.process_lease(l1)
        assert q.get_request_state("c_pre") is None
        assert tree.get_node_owner("r_pre", "c_pre")[2] == "PENDING"

        # Reconciler runs BEFORE parent retries -> MUST NOT mark c_pre DEAD!
        assert runner._reconcile_orphaned_tracked_requests() == 0
        assert tree.get_node_owner("r_pre", "c_pre")[2] == "PENDING"

        # Parent retries -> enqueues c_pre -> both succeed -> task converges to 1!
        l2 = q.claim("w_pre")[0]
        assert l2.request_id == "p_pre"
        worker.process_lease(l2)
        c_l = q.claim("w_pre")[0]
        assert c_l.request_id == "c_pre"
        worker.process_lease(c_l)
        assert src.get_state("t_pre") == 1
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()

    # B. Stale worker pre-registered an un-enqueued child, winning parent succeeds without it ->
    #    reconciler cleanly prunes un-enqueued reservation via force_abort_pending_child!
    tree_stale = InMemoryTaskDispatchStore()
    q_stale = InMemoryLeaseQueue()
    src_stale = InMemoryTaskSource([{"id": "t_stale"}])
    runner_stale = TaskBatchRunner(
        RuntimeConfig(spider_name="p0_1_stale"),
        run_id="r_stale",
        queue=q_stale,
        pipelines=[],
        parser_registry=ParserRegistry([BaseParser()]),
        task_source=src_stale,
        dispatch_store=tree_stale,
    )
    try:
        t = src_stale.claim_tasks(limit=1, owner_id="tester", lease_seconds=60)[0]
        d = TaskDispatchRecord(
            dispatch_id="dsp_stale",
            run_id="r_stale",
            batch_id="",
            task_id="t_stale",
            task_stable_key=t.stable_key,
            claim_token=t.lease_token,
            status=TaskDispatchStatus.STAGED,
            request_events=(
                {"request_id": "p_s", "payload_json": "{}", "priority": 1,
                 "explicit_id": True, "root_identity": "stale-parent"},
            ),
        )
        assert q_stale.enqueue("p_s", "{}", _root_identity="stale-parent")
        tree_stale.stage_dispatch(d)
        tree_stale.mark_published("dsp_stale", claim_token=t.lease_token)
        # Stale worker pre-registered ghost child but never enqueued it
        assert tree_stale.register_child_enqueuing("r_stale", "p_s", "c_ghost") is True
        # Winning worker finishes p_s without c_ghost in progress
        pl = q_stale.claim("w")[0]
        q_stale.ack("p_s", pl.lease_token)
        assert runner_stale.context.notify_task_finished("p_s", "succeeded")
        assert src_stale.get_state("t_stale") == 2
        # Reconciler detects p_s SUCCEEDED + c_ghost not in progress + not in queue -> prunes cleanly
        assert runner_stale._reconcile_orphaned_tracked_requests() == 1
        assert src_stale.get_state("t_stale") == 1
    finally:
        runner_stale.context.close()

    # C. Critical on_child_enqueuing failure MUST propagate instead of swallowing silently!
    def _boom(_p, _c):
        raise RuntimeError("dispatch_store_unavailable")

    ctx_crit = RuntimeContext(
        RuntimeConfig(spider_name="crit_cb"),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        on_child_enqueuing=_boom,
        on_child_enqueued=_boom,
    )
    try:
        with pytest.raises(RuntimeError, match="dispatch_store_unavailable"):
            ctx_crit.notify_child_enqueuing("p", "c")
        with pytest.raises(RuntimeError, match="dispatch_store_unavailable"):
            ctx_crit.notify_child_enqueued("p", "c")
    finally:
        ctx_crit.close()

    # D. Deterministic QueueFullError when child absent safely aborts pre-registered node
    class FullChildQueue(InMemoryLeaseQueue):
        def enqueue_child_with_progress(self, *args, **kwargs):
            raise QueueFullError("queue full")

    tree_full = InMemoryTaskDispatchStore()
    q_full = FullChildQueue()
    src_full = InMemoryTaskSource([{"id": "t_full"}])
    runner_full = TaskBatchRunner(
        RuntimeConfig(spider_name="p0_1_full", retry=RetryConfig(retry_delay_seconds=0)),
        run_id="r_full",
        queue=q_full,
        pipelines=[],
        parser_registry=ParserRegistry([TwoStepParser()]),
        task_source=src_full,
        dispatch_store=tree_full,
    )
    worker_full = ParserWorker("w_full", runner_full.context, threading.Event())
    try:
        task = src_full.claim_tasks(limit=1, owner_id="tester", lease_seconds=60)[0]
        runner_full._dispatch_task_record(task)
        l1 = q_full.claim("w_full")[0]
        worker_full.process_lease(l1)
        assert tree_full.get_node_owner("r_full", "c_pre") is None
    finally:
        worker_full._close_owned_resources()
        runner_full._close_seed_parsers()
        runner_full.context.close()


# ---------------------------------------------------------------------------
# P0-2 & 9.1: MySQL event_events_json, Legacy Migration, Parity & FOR UPDATE
# ---------------------------------------------------------------------------


def test_p0_2_seed_event_crash_recovery_parity_across_all_three_backends(
    local_redis_p1_review,
):
    class SeedEventParser(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent("t_ev", state=-1, reason="explicit_reject")
            yield PostCommitEvent("on_notify", {"id": 99})

        def parse(self, request, response):
            return []

    def _run_recovery(store):
        src = InMemoryTaskSource([{"id": "t_ev"}])
        box = InMemoryEventOutboxStore()
        handled = []

        def _build():
            return TaskBatchRunner(
                RuntimeConfig(spider_name="p0_2_ev"),
                run_id="r_ev",
                parser_registry=ParserRegistry([SeedEventParser()]),
                task_source=src,
                dispatch_store=store,
                queue=InMemoryLeaseQueue(),
                pipelines=[],
                event_outbox=box,
                event_handlers={"on_notify": lambda ev: handled.append(ev.payload)},
            )

        task = src.claim_tasks(limit=1, owner_id="tester", lease_seconds=60)[0]
        first = _build()
        try:
            with patch.object(first, "_publish_dispatch", side_effect=_SimulatedCrash):
                try:
                    first._dispatch_task_record(task)
                except _SimulatedCrash:
                    pass
        finally:
            first._close_seed_parsers()
            first.context.close()

        saved = store.list_active_dispatches("r_ev")
        assert len(saved) == 1
        assert len(saved[0].event_events) == 2

        second = _build()
        try:
            assert second.recover_unfinished_dispatches() == 1
            EventOutboxDispatcher(box, second.context.event_handlers).drain_once()
            assert src.get_state("t_ev") == -1
            assert handled == [{"id": 99}]
        finally:
            second.context.close()

    # 1. InMemory
    _run_recovery(InMemoryTaskDispatchStore())

    # 2. Real Redis
    local_redis_p1_review.flushdb()
    _run_recovery(
        RedisTaskDispatchStore(
            f"p0_2_ev_{uuid.uuid4().hex[:8]}", redis_client=local_redis_p1_review
        )
    )

    # 3. MysqlTaskDispatchStore (SQLite dialect adapter)
    db = _SqliteMysqlMappingDB()
    try:
        _run_recovery(MysqlTaskDispatchStore(db))
    finally:
        db.conn.close()


def test_p0_2_mysql_legacy_table_migration_and_9_1_locking_current_reads():
    db = _SqliteMysqlMappingDB()
    try:
        # Pre-create legacy dispatch table WITHOUT `event_events_json`
        db.conn.execute(
            """
            CREATE TABLE `strider_task_dispatches` (
                `dispatch_id` VARCHAR(96) PRIMARY KEY,
                `run_id` VARCHAR(96) NOT NULL,
                `batch_id` VARCHAR(64) NOT NULL DEFAULT '',
                `task_table` VARCHAR(64) NOT NULL DEFAULT '',
                `task_id` VARCHAR(128) NOT NULL,
                `task_stable_key` VARCHAR(128) NOT NULL,
                `user_task_id` VARCHAR(128) NULL DEFAULT NULL,
                `claim_token` VARCHAR(96) NOT NULL,
                `status` VARCHAR(24) NOT NULL,
                `request_events_json` MEDIUMTEXT NOT NULL,
                `item_events_json` MEDIUMTEXT NOT NULL,
                `seed_items_committed` TINYINT NOT NULL DEFAULT 0,
                `explicit_updated` TINYINT NOT NULL DEFAULT 0,
                `batch_explicit_updated` TINYINT NOT NULL DEFAULT 0,
                `source_settled` TINYINT NOT NULL DEFAULT 0,
                `superseded_prior` TINYINT NOT NULL DEFAULT 0,
                `last_error` VARCHAR(1024) NULL DEFAULT NULL,
                `created_at` DOUBLE NOT NULL,
                `updated_at` DOUBLE NOT NULL
            )
            """
        )
        db.conn.execute(
            """
            INSERT INTO `strider_task_dispatches`
            (`dispatch_id`, `run_id`, `batch_id`, `task_table`, `task_id`, `task_stable_key`,
             `user_task_id`, `claim_token`, `status`, `request_events_json`, `item_events_json`,
             `seed_items_committed`, `explicit_updated`, `batch_explicit_updated`,
             `source_settled`, `superseded_prior`, `last_error`, `created_at`, `updated_at`)
            VALUES ('dsp_legacy', 'r_mig', '', '', 't_old', 'mem:t_old', NULL, 'tok_old',
                    'PUBLISHED', '[]', '[]', 0, 0, 0, 0, 0, NULL, 1.0, 1.0)
            """
        )
        db.conn.commit()

        store = MysqlTaskDispatchStore(db)
        store.ensure_schema()

        # Legacy row loads cleanly with empty event_events tuple
        legacy = store.get_dispatch("dsp_legacy")
        assert legacy is not None and legacy.event_events == ()

        # New row persists & reads event_events + 9.1 convergence uses FOR UPDATE current reads
        rec = TaskDispatchRecord(
            dispatch_id="dsp_new",
            run_id="r_mig",
            batch_id="",
            task_id="t_new",
            task_stable_key="mem:t_new",
            claim_token="tok_new",
            status=TaskDispatchStatus.STAGED,
            request_events=(
                {"request_id": "req_a", "payload_json": "{}", "priority": 1, "explicit_id": True},
                {"request_id": "req_b", "payload_json": "{}", "priority": 1, "explicit_id": True},
            ),
            event_events=({"event_type": "post_commit", "handler_name": "h", "payload": {"k": 1}},),
        )
        status, staged = store.stage_dispatch(rec)
        assert status == "staged"
        assert len(staged.event_events) == 1
        assert store.get_dispatch("dsp_new").event_events == rec.event_events

        db.executed_sql.clear()
        store.mark_published("dsp_new", claim_token="tok_new")
        assert store.finish_node("r_mig", "req_a", "succeeded").action == "none"
        dec = store.finish_node("r_mig", "req_b", "succeeded")
        assert dec.action == "ack"

        # 9.1 invariant: both PENDING and DEAD convergence checks use locking FOR UPDATE reads
        pending_queries = [
            s for s in db.executed_sql if "`status` = 'PENDING'" in s and "SELECT" in s.upper()
        ]
        dead_queries = [
            s for s in db.executed_sql if "`status` = 'DEAD'" in s and "SELECT" in s.upper()
        ]
        assert pending_queries and all("FOR UPDATE" in q.upper() for q in pending_queries)
        assert dead_queries and all("FOR UPDATE" in q.upper() for q in dead_queries)
    finally:
        db.conn.close()


def test_p0_2_durable_dispatch_store_init_failure_fails_fast_by_default():
    class BrokenMysqlSource(MysqlTaskSource):
        def __init__(self):
            self._task_table = "t_broken"
            self._task_state = "state"
            self._use_leased_sql = True
            self._owns_db = False

        def create_default_dispatch_store(self):
            raise ConnectionError("mysql unreachable")

    class BrokenRedisSource(RedisTaskSource):
        def __init__(self):
            self._owns_client = False

        def create_default_dispatch_store(self):
            raise ConnectionError("redis unreachable")

    for src in (BrokenMysqlSource(), BrokenRedisSource()):
        with pytest.raises(RuntimeError, match="Failed to initialize durable default TaskDispatchStore"):
            TaskBatchRunner(
                RuntimeConfig(spider_name="fail_fast"),
                parser_registry=ParserRegistry([BaseParser()]),
                task_source=src,
                queue=InMemoryLeaseQueue(),
                pipelines=[],
            )

        # Explicit opt-in dev fallback succeeds and flags dispatch_store_degraded=True
        runner = TaskBatchRunner(
            RuntimeConfig(spider_name="opt_in_fallback"),
            parser_registry=ParserRegistry([BaseParser()]),
            task_source=src,
            queue=InMemoryLeaseQueue(),
            pipelines=[],
            allow_in_memory_dispatch_fallback=True,
        )
        try:
            assert isinstance(runner.dispatch_store, InMemoryTaskDispatchStore)
            assert runner.dispatch_store_degraded is True
        finally:
            runner.context.close()


# ---------------------------------------------------------------------------
# 4.3: Cross-Process PYTHONHASHSEED Digest Stability & Legacy v1 Compatibility
# ---------------------------------------------------------------------------


def test_4_3_cross_process_pythonhashseed_digest_stability_and_v1_upgrade():
    probe_code = (
        "import hashlib, json\n"
        "from strider.network.request import Request\n"
        "from strider.core.serialization import compute_deterministic_child_request_id, serialize_request_v2\n"
        "from strider.pipelines.sink_router import compute_children_digest, compute_result_digest\n"
        "req = Request('https://example.invalid/a', timeout=15, verify=True, stream=False, "
        "allow_redirects=False, max_redirects=1, headers={'Z': '1', 'A': '2'})\n"
        "rid = compute_deterministic_child_request_id('r', 'parent', req, 0)\n"
        "payload = serialize_request_v2(req, request_id=rid, run_id='r')\n"
        "plain_hash = hashlib.sha256(payload.encode('utf-8')).hexdigest()\n"
        "child = {'child_id': rid, 'payload_json': payload, 'priority': 300}\n"
        "print(json.dumps([rid, payload, compute_children_digest([child], child_payload_digests=[plain_hash]), "
        "compute_result_digest([child], [], child_payload_digests=[plain_hash])]))\n"
    )
    results = []
    for seed in ("1", "2", "3", "42"):
        out = subprocess.check_output(
            [sys.executable, "-c", probe_code],
            env=dict(os.environ, PYTHONHASHSEED=seed),
            text=True,
            timeout=30,
        )
        results.append(json.loads(out.strip()))

    assert all(r == results[0] for r in results[1:])

    # Legacy TaskResult (no digest_version -> version 1) with unsorted payload JSON keys
    # still matches canonical v2 children_digest!
    rid, canonical_payload, v2_children_digest, _ = results[0]
    parsed = json.loads(canonical_payload)
    unsorted_opts = dict(reversed(list(parsed["options"].items())))
    parsed["options"] = unsorted_opts
    legacy_payload = json.dumps(parsed, ensure_ascii=False, separators=(",", ":"))
    assert legacy_payload != canonical_payload

    legacy_tr = TaskResult.from_dict(
        {
            "result_id": "res_legacy",
            "request_id": "parent",
            "payload_digest": "legacy_hash",
            "children": [{"child_id": rid, "payload_json": legacy_payload, "priority": 300}],
            "replayable": False,
            "children_replayable": True,
        }
    )
    assert legacy_tr.digest_version == 1
    assert compute_children_digest(list(legacy_tr.children)) == v2_children_digest
    assert TaskResult(result_id="r2", request_id="p", payload_digest="d").digest_version == 2


# ---------------------------------------------------------------------------
# P0-3: PartitionedQueueBackend RESERVED -> PUBLISHED, Epoch & ACK Leak Recovery
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_p0_3_partitioned_admission_gap_ack_gap_and_epoch_fencing(
    backend_kind, local_redis_p1_review
):
    now_box = [1000.0]

    def _make_pq(max_q=None, child_affinity="parent_shard", grace=60.0):
        gov = QueueGovernanceConfig(max_queue_size=max_q)
        if backend_kind == "memory":
            pq = PartitionedQueueBackend.in_memory(
                num_partitions=2,
                clock=lambda: now_box[0],
                governance=gov,
                enable_priority_fairness=False,
                child_affinity=child_affinity,
            )
            pq._orphan_grace_seconds = grace
            return pq
        qid = f"p03_{uuid.uuid4().hex[:8]}"
        pq = PartitionedQueueBackend.redis(
            qid,
            num_partitions=2,
            redis_client=local_redis_p1_review,
            governance=gov,
            enable_priority_fairness=False,
            child_affinity=child_affinity,
        )
        pq._orphan_grace_seconds = grace
        return pq

    # 1. Admission gap (crash between coordinator admission and shard child write):
    #    immediate retry MUST self-heal atomically and actually enqueue child!
    pq1 = _make_pq(child_affinity="parent_shard")
    assert pq1.enqueue("parent", "{}") is True
    lease = pq1.claim("w")[0]
    shard = pq1._partitions[pq1.partition_for("parent")]["all"]

    with patch.object(shard, "enqueue_child_with_progress", side_effect=_SimulatedCrash):
        try:
            pq1.enqueue_child_with_progress(
                "parent", "child", "{}", lease_token=lease.lease_token
            )
        except _SimulatedCrash:
            pass

    code = pq1.enqueue_child_with_progress(
        "parent", "child", "{}", lease_token=lease.lease_token
    )
    assert code == 1
    assert "child" in pq1.get_task_progress("parent")["children"]
    assert pq1.get_request_state("child") == QueueState.READY
    assert pq1.coordinator.active_count() == 2

    # 2. ACK gap (crash after shard.ack before coordinator.release_active) with max_queue_size=1:
    #    next enqueue MUST reconcile leaked PUBLISHED active slot and admit cleanly!
    pq2 = _make_pq(max_q=1)
    assert pq2.enqueue("first", "{}") is True
    l_first = pq2.claim("w")[0]
    with patch.object(pq2.coordinator, "release_active", side_effect=_SimulatedCrash):
        try:
            pq2.ack("first", l_first.lease_token)
        except _SimulatedCrash:
            pass
    assert pq2.stats().active == 0
    assert pq2.coordinator.active_count() == 1

    assert pq2.enqueue("second", "{}") is True
    assert pq2.stats().active == 1
    assert pq2.coordinator.active_count() == 1
    assert pq2.is_completed("first") is True

    # 3. Background reap_expired heals leaked post-ACK slots + aged RESERVED orphans,
    #    and epoch fencing blocks stale rollback after takeover!
    pq3 = _make_pq(max_q=5, grace=0.05)
    assert pq3.enqueue("leaked_ack", "{}") is True
    l_leak = pq3.claim("w")[0]
    with patch.object(pq3.coordinator, "release_active", side_effect=_SimulatedCrash):
        try:
            pq3.ack("leaked_ack", l_leak.lease_token)
        except _SimulatedCrash:
            pass
    assert pq3.coordinator.active_count() == 1
    pq3.reap_expired(limit=50)
    assert pq3.coordinator.active_count() == 0

    # Epoch fencing: stale rollback from old epoch cannot wipe new epoch after takeover
    admit1 = pq3.coordinator.admit_and_register(
        "ep_req", 0, "all", max_queue_size=5, strict_global=True, completed_ttl=60.0
    )
    assert admit1.status == "admitted" and admit1.state == "R" and admit1.epoch > 0
    new_ep = pq3.coordinator.takeover_reservation(
        "ep_req", expected_route=(0, "all"), expected_epoch=admit1.epoch
    )
    assert new_ep > admit1.epoch
    assert pq3.coordinator.rollback_admission(
        "ep_req", expected_route=(0, "all"), expected_epoch=admit1.epoch
    ) is False
    assert pq3.coordinator.active_count() == 1
    assert pq3.coordinator.confirm_published("ep_req", expected_epoch=new_ep) is True

    # Aged RESERVED orphan (never written to shard) is reclaimed by reap_expired after grace window
    admit_orphan = pq3.coordinator.admit_and_register(
        "aged_orphan", 0, "all", max_queue_size=5, strict_global=True, completed_ttl=60.0
    )
    assert admit_orphan.status == "admitted"
    if backend_kind == "memory":
        now_box[0] += 1.0
    else:
        time.sleep(0.1)
    pq3.reap_expired(limit=50)
    assert pq3.coordinator.lookup_route("aged_orphan") is None
