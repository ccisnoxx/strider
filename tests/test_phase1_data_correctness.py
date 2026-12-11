# -*- coding: utf-8 -*-
"""
Phase 1 regression tests:
- P0-1: Item-level pipeline routing (operation, table, route, update_keys, schema_version)
- P0-2: Immutable TaskResult + chunk/result-digest progress preventing multi-sink divergence
- P0-3: TransactionalPipeline single-tx MySQL receipts, within-batch dedup, zero N+1
- P0-4: Per-Run Queue namespace isolation, QueueBackendType Enum, strict run_id claim validation
- P0-5/6 & P1 Queue: Single-Lua atomic child enqueue, completed tombstones, O(1) Set progress,
        replay capacity check, reaper delay validation, unified param validation, idle DLQ TTL
- P1 JSON Schema: Key collision rejection, strict bool/int validation, depth/node caps,
        bytes envelope escaping, FingerprintPolicy round-trip
"""

import json
import re
import shutil
import socket
import subprocess
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import pytest
import redis

from strider import Item, Request, UpdateItem
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    ParserWorker,
    PipelineConfig,
    QueueBackendType,
    RedisConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import (
    DeserializationError,
    ParserRegistry,
    SerializationError,
    deserialize_request_v2,
    ensure_json_safe,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
from strider.network.downloader.base import Downloader
from strider.network.request import FingerprintPolicy
from strider.pipelines import BasePipeline
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper,
    MysqlReceiptStore,
    StaleFencingTokenError,
    sink_execution_context,
)
from strider.queue import (
    InMemoryLeaseQueue,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
    RedisLeaseQueue,
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_p1():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _free_port()
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
            "--bind",
            "127.0.0.1",
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("redis-server failed to start for Phase 1 tests")
    try:
        yield port, client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()


class _FakeResp:
    def __init__(self, url: str, body: str = "ok", status_code: int = 200):
        self.url = url
        self.text = body
        self.status_code = status_code

    def close(self):
        pass


class _StubDownloader(Downloader):
    def __init__(self, body_fn=None):
        self._body_fn = body_fn

    def download(self, request):
        body = self._body_fn(request) if self._body_fn else "ok"
        return _FakeResp(request.url, body=body)


# ===========================================================================
# P0-1: Item-level pipeline routing & UpdateItem update_keys isolation
# ===========================================================================


def test_p0_item_level_pipeline_routing_and_update_keys():
    default_saved: List[Tuple[str, List[Dict[str, Any]]]] = []
    default_updated: List[Tuple[str, Tuple[str, ...], List[Dict[str, Any]]]] = []
    audit_saved: List[Tuple[str, List[Dict[str, Any]]]] = []
    metrics_saved: List[Tuple[str, List[Dict[str, Any]]]] = []

    class _DefaultPipe(BasePipeline):
        pipeline_id = "default_main"

        def save_items(self, table, items):
            default_saved.append((table, [dict(r) for r in items]))
            return True

        def update_items(self, table, items, update_keys=()):
            default_updated.append((table, tuple(update_keys), [dict(r) for r in items]))
            return True

    class _CustomPipe(BasePipeline):
        def __init__(self, sink_list, pid):
            self._sink = sink_list
            self.pipeline_id = pid

        def save_items(self, table, items):
            self._sink.append((table, [dict(r) for r in items]))
            return True

    audit_pipe = _CustomPipe(audit_saved, "audit_sink")
    metrics_pipe = _CustomPipe(metrics_saved, "metrics_sink")

    class _OrderV1(Item):
        __table_name__ = "orders"
        __schema_version__ = 1

    class _OrderV2(Item):
        __table_name__ = "orders"
        __schema_version__ = 2

    class _OrderUpdate(UpdateItem):
        __table_name__ = "orders"

    class _RoutingParser(BaseParser):
        name = "routing_p"

        def start_requests(self):
            yield Request("https://example.com/orders")

        def parse(self, request, response):
            # Same table "orders": item_a has NO custom pipeline -> MUST go to default
            item_a = _OrderV1(order_id="A1", amount=10)
            item_a.pipelines = None
            yield item_a

            # Same table "orders": item_b routes to audit_pipe ONLY via static pipeline_routes
            item_b = _OrderV1(order_id="B1", amount=20)
            item_b.pipeline_routes = "audit"
            yield item_b

            # Same table "orders": item_c routes to metrics_pipe ONLY via static pipeline_routes
            item_c = _OrderV1(order_id="C1", amount=30)
            item_c.pipeline_routes = "metrics"
            yield item_c

            # Same table "orders": schema_version=2 separates bucket from v1
            item_v2 = _OrderV2(order_id="V2", amount=40, currency="USD")
            item_v2.pipelines = None
            yield item_v2

            # Same table "orders": two UpdateItems with DIFFERENT update_key
            upd_1 = _OrderUpdate(order_id="A1", status="paid")
            upd_1.update_key = ("status",)
            yield upd_1

            upd_2 = _OrderUpdate(order_id="A1", price=99)
            upd_2.update_key = ("price",)
            yield upd_2

    ctx = RuntimeContext(
        RuntimeConfig(spider_name="routing_spider", thread_count=1),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([_RoutingParser()]),
        pipelines=[_DefaultPipe()],
        pipeline_routes={"audit": [audit_pipe], "metrics": [metrics_pipe]},
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx).run_blocking(seed=True)

    # Default pipeline received item_a (v1) and item_v2 (v2) in separate buckets, NEVER item_b/item_c!
    assert len(default_saved) == 2
    assert default_saved[0] == ("orders", [{"order_id": "A1", "amount": 10}])
    assert default_saved[1] == (
        "orders",
        [{"order_id": "V2", "amount": 40, "currency": "USD"}],
    )

    # Audit pipeline received ONLY item_b; Metrics pipeline received ONLY item_c
    assert audit_saved == [("orders", [{"order_id": "B1", "amount": 20}])]
    assert metrics_saved == [("orders", [{"order_id": "C1", "amount": 30}])]

    # Both UpdateItem update_key groups were respected independently
    assert default_updated == [
        ("orders", ("status",), [{"order_id": "A1", "status": "paid"}]),
        ("orders", ("price",), [{"order_id": "A1", "price": 99}]),
    ]


# ===========================================================================
# P0-2: Immutable TaskResult & chunk-level progress prevent multi-sink split-brain
# ===========================================================================


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_p0_task_result_prevents_multi_sink_divergence_on_page_mutation(
    backend_kind, local_redis_p1
):
    def _make_queue(name: str):
        if backend_kind == "redis":
            port, client = local_redis_p1
            client.flushdb()
            return RedisLeaseQueue(name, host="127.0.0.1", port=port)
        return InMemoryLeaseQueue()

    # Case A: Default persist_task_result=True replays immutable R1 so PipeA & PipeB NEVER diverge
    page_state = {"version": "R1", "price": 100}
    fetch_calls = []
    pipe_a_rows = []
    pipe_b_rows = []
    pipe_b_fail_once = {"fail": True}

    class _PipeA(BasePipeline):
        pipeline_id = "pipe_a"

        def save_items(self, table, items):
            pipe_a_rows.extend(items)
            return True

    class _PipeB(BasePipeline):
        pipeline_id = "pipe_b"

        def save_items(self, table, items):
            if pipe_b_fail_once["fail"]:
                pipe_b_fail_once["fail"] = False
                return False
            pipe_b_rows.extend(items)
            return True

    class _ProdItem(Item):
        __table_name__ = "products"

    class _MutatingParser(BaseParser):
        name = "mut_p"

        def parse(self, request, response):
            data = json.loads(response.text)
            yield _ProdItem(sku="SKU1", version=data["version"], price=data["price"])

    def _body_fn(req):
        fetch_calls.append(dict(page_state))
        return json.dumps(page_state)

    q_a = _make_queue("p0_replay_immutable")
    ctx_a = RuntimeContext(
        RuntimeConfig(
            spider_name="div_guard",
            thread_count=1,
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0, lease_seconds=10.0),
        ),
        queue=q_a,
        parser_registry=ParserRegistry([_MutatingParser()]),
        pipelines=[_PipeA(), _PipeB()],
        downloader_factory=lambda _: _StubDownloader(_body_fn),
        run_id="run_div_a",
    )
    try:
        q_a.enqueue_request(
            Request("https://example.com/p/1", parser_name="mut_p"),
            request_id="req_mut_1",
            run_id="run_div_a",
            max_retries=3,
        )
        worker = ParserWorker("w1", ctx_a, threading.Event())
        lease1 = q_a.claim("w1", lease_seconds=10.0, count=1)[0]
        worker.process_lease(lease1)

        assert pipe_a_rows == [{"sku": "SKU1", "version": "R1", "price": 100}]
        assert pipe_b_rows == []
        assert len(fetch_calls) == 1

        # Remote page mutates BEFORE retry!
        page_state["version"] = "R2"
        page_state["price"] = 999

        lease2 = q_a.claim("w1", lease_seconds=10.0, count=1)[0]
        worker.process_lease(lease2)

        # Immutable TaskResult replayed -> ZERO redundant fetch, PipeA & PipeB both have R1!
        assert len(fetch_calls) == 1
        assert pipe_a_rows == [{"sku": "SKU1", "version": "R1", "price": 100}]
        assert pipe_b_rows == [{"sku": "SKU1", "version": "R1", "price": 100}]
        assert q_a.stats().active == 0
    finally:
        ctx_a.close()

    # Case B: Chunk-level progress (batch_max_size=2, 4 items -> chunk 0 ok, chunk 1 fails once)
    chunk_writes = []
    chunk_fail_once = {"fail": True}

    class _ChunkPipe(BasePipeline):
        pipeline_id = "chunk_sink"

        def save_items(self, table, items):
            if len(chunk_writes) == 1 and chunk_fail_once["fail"]:
                chunk_fail_once["fail"] = False
                return False
            chunk_writes.append([r["idx"] for r in items])
            return True

    class _FourItemParser(BaseParser):
        name = "four_p"

        def parse(self, request, response):
            for i in range(4):
                yield _ProdItem(idx=i)

    q_b = _make_queue("p0_chunk_progress")
    ctx_b = RuntimeContext(
        RuntimeConfig(
            spider_name="chunk_test",
            thread_count=1,
            pipeline=PipelineConfig(batch_max_size=2),
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0, lease_seconds=10.0),
        ),
        queue=q_b,
        parser_registry=ParserRegistry([_FourItemParser()]),
        pipelines=[_ChunkPipe()],
        downloader_factory=lambda _: _StubDownloader(),
        run_id="run_chunk",
    )
    try:
        q_b.enqueue_request(
            Request("https://example.com/four", parser_name="four_p"),
            request_id="req_chunk_1",
            run_id="run_chunk",
            max_retries=3,
        )
        w = ParserWorker("w_chunk", ctx_b, threading.Event())
        w.process_lease(q_b.claim("w_chunk", lease_seconds=10.0, count=1)[0])
        assert chunk_writes == [[0, 1]]  # chunk 0 committed, chunk 1 failed
        w.process_lease(q_b.claim("w_chunk", lease_seconds=10.0, count=1)[0])
        assert chunk_writes == [[0, 1], [2, 3]]  # chunk 0 NOT replayed, only chunk 1 written!
    finally:
        ctx_b.close()

    # Case C: Non-replayable (persist_task_result=False) detects digest drift & NEVER mixes R1/R2
    for policy in ("dead_letter", "reset_progress"):
        p_state = {"ver": "R1"}
        a_out = []
        b_out = []
        b_fail = {"flag": True}

        class _PA(BasePipeline):
            pipeline_id = "pa"

            def save_items(self, table, items):
                a_out.extend(items)
                return True

        class _PB(BasePipeline):
            pipeline_id = "pb"

            def save_items(self, table, items):
                if b_fail["flag"]:
                    b_fail["flag"] = False
                    return False
                b_out.extend(items)
                return True

        class _DriftParser(BaseParser):
            name = "drift_p"

            def parse(self, request, response):
                yield _ProdItem(ver=json.loads(response.text)["ver"])

        q_c = _make_queue(f"p0_conflict_{policy}")
        ctx_c = RuntimeContext(
            RuntimeConfig(
                spider_name=f"conflict_{policy}",
                thread_count=1,
                retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0, lease_seconds=10.0),
                persist_task_result=False,
                result_conflict_policy=policy,
            ),
            queue=q_c,
            parser_registry=ParserRegistry([_DriftParser()]),
            pipelines=[_PA(), _PB()],
            downloader_factory=lambda _: _StubDownloader(lambda _: json.dumps(p_state)),
            run_id=f"run_{policy}",
        )
        try:
            q_c.enqueue_request(
                Request("https://example.com/drift", parser_name="drift_p"),
                request_id=f"req_drift_{policy}",
                run_id=f"run_{policy}",
                max_retries=3,
            )
            w = ParserWorker("w_c", ctx_c, threading.Event())
            w.process_lease(q_c.claim("w_c", lease_seconds=10.0, count=1)[0])
            assert a_out == [{"ver": "R1"}]
            assert b_out == []

            # Live page changes to R2 before retry
            p_state["ver"] = "R2"
            w.process_lease(q_c.claim("w_c", lease_seconds=10.0, count=1)[0])

            if policy == "dead_letter":
                # Task moved to DLQ; PipeB NEVER wrote R2!
                assert q_c.stats().dead == 1
                assert b_out == []
                assert "TaskResultConflictError" in (
                    q_c.get_dead_letters()[0].last_error or ""
                )
            else:
                # Progress reset: BOTH PipeA and PipeB wrote R2 cleanly!
                assert q_c.stats().active == 0
                assert q_c.stats().dead == 0
                assert a_out == [{"ver": "R1"}, {"ver": "R2"}]
                assert b_out == [{"ver": "R2"}]
        finally:
            ctx_c.close()


# ===========================================================================
# P0-3: TransactionalPipeline single-tx MySQL receipts, within-batch dedup, zero N+1
# ===========================================================================


class _AcidFakeMysqlDB:
    """In-process transactional MySQL DB simulator with real commit/rollback semantics."""

    def __init__(self, fail_business_on_call: Optional[int] = None):
        self._host = "127.0.0.1"
        self._port = 3306
        self._db = "strider_test"
        self.fences: Dict[Tuple[str, str], int] = {}
        self.receipts: Dict[Tuple[str, str, str, str], int] = {}
        self.business_rows: List[Tuple[str, tuple]] = []
        self.commit_count = 0
        self.rollback_count = 0
        self.select_queries = 0
        self.business_exec_calls = 0
        self.fail_business_on_call = fail_business_on_call

    def get_connection(self):
        conn = _AcidFakeConn(self)
        return conn, _AcidFakeCursor(conn)

    def close_connection(self, conn, cursor):
        pass


class _AcidFakeConn:
    def __init__(self, db: _AcidFakeMysqlDB):
        self.db = db
        self.tx_fences = dict(db.fences)
        self.tx_receipts = dict(db.receipts)
        self.tx_business = list(db.business_rows)
        self._savepoints: Dict[str, Tuple[dict, dict, list]] = {}

    def commit(self):
        self.db.fences = dict(self.tx_fences)
        self.db.receipts = dict(self.tx_receipts)
        self.db.business_rows = list(self.tx_business)
        self.db.commit_count += 1

    def rollback(self):
        self.tx_fences = dict(self.db.fences)
        self.tx_receipts = dict(self.db.receipts)
        self.tx_business = list(self.db.business_rows)
        self.db.rollback_count += 1


class _AcidFakeCursor:
    def __init__(self, conn: _AcidFakeConn):
        self.conn = conn
        self._result: List[tuple] = []

    def execute(self, sql: str, params=None):
        s = sql.strip()
        upper = s.upper()
        if upper.startswith("SAVEPOINT "):
            name = s.split()[1]
            self.conn._savepoints[name] = (
                dict(self.conn.tx_fences),
                dict(self.conn.tx_receipts),
                list(self.conn.tx_business),
            )
            return 0
        if upper.startswith("ROLLBACK TO SAVEPOINT "):
            name = s.split()[3]
            f, r, b = self.conn._savepoints[name]
            self.conn.tx_fences, self.conn.tx_receipts, self.conn.tx_business = (
                dict(f),
                dict(r),
                list(b),
            )
            return 0
        if "STRIDER_TASK_FENCES" in upper:
            if upper.startswith("INSERT IGNORE"):
                run_id, req_id, tok, _now = params
                if (run_id, req_id) not in self.conn.tx_fences:
                    self.conn.tx_fences[(run_id, req_id)] = int(tok)
                    return 1
                return 0
            if upper.startswith("SELECT FENCING_TOKEN"):
                run_id, req_id = params
                val = self.conn.tx_fences.get((run_id, req_id))
                self._result = [(val,)] if val is not None else []
                return len(self._result)
            if upper.startswith("UPDATE"):
                tok, _now, run_id, req_id = params
                self.conn.tx_fences[(run_id, req_id)] = int(tok)
                return 1
        if "STRIDER_SINK_RECEIPTS" in upper:
            if upper.startswith("SELECT ITEM_KEY"):
                self.conn.db.select_queries += 1
                run_id, req_id, pipe_name = params[0], params[1], params[2]
                wanted = set(params[3:])
                self._result = [
                    (ikey,)
                    for (r, q, ikey, p) in self.conn.tx_receipts
                    if r == run_id and q == req_id and p == pipe_name and ikey in wanted
                ]
                return len(self._result)
            if upper.startswith("INSERT IGNORE"):
                run_id, req_id, ikey, pipe_name, tok, _now = params
                key = (run_id, req_id, ikey, pipe_name)
                if key not in self.conn.tx_receipts:
                    self.conn.tx_receipts[key] = int(tok)
                    return 1
                return 0
        raise AssertionError(f"Unexpected SQL in fake cursor: {sql}")

    def executemany(self, sql: str, rows):
        upper = sql.strip().upper()
        if "STRIDER_SINK_RECEIPTS" in upper and upper.startswith("INSERT IGNORE"):
            inserted = 0
            for params in rows:
                run_id, req_id, ikey, pipe_name, tok, _now = params
                key = (run_id, req_id, ikey, pipe_name)
                if key not in self.conn.tx_receipts:
                    self.conn.tx_receipts[key] = int(tok)
                    inserted += 1
            return inserted

        # Business table INSERT / UPDATE
        self.conn.db.business_exec_calls += 1
        if (
            self.conn.db.fail_business_on_call is not None
            and self.conn.db.business_exec_calls == self.conn.db.fail_business_on_call
        ):
            raise RuntimeError("Simulated DB crash during business SQL!")
        m = re.search(r"INTO\s+`?([A-Za-z0-9_]+)`?", sql, re.IGNORECASE)
        table = m.group(1) if m else "unknown"
        for r in rows:
            self.conn.tx_business.append((table, tuple(r)))
        return len(rows)

    def fetchone(self):
        return self._result[0] if self._result else None

    def fetchall(self):
        return list(self._result)


def test_p0_transactional_mysql_receipt_acid_batch_dedup_and_no_n_plus_1():
    # 1. Single-transaction ACID rollback on business failure (ZERO orphan receipts, ZERO business rows)
    db = _AcidFakeMysqlDB(fail_business_on_call=1)
    receipt_store = MysqlReceiptStore(db)
    mysql_pipe = MysqlPipeline(db=db, pipeline_id="mysql_orders")
    assert mysql_pipe.supports_receipt_store(receipt_store) is True
    wrapped = IdempotentPipelineWrapper(
        mysql_pipe, receipt_store, pipeline_name="mysql_orders"
    )

    batch = [
        {"id": 1, "name": "alpha"},
        {"id": 1, "name": "alpha"},  # duplicate row in SAME batch!
        {"id": 2, "name": "beta"},
    ]

    # Attempt 1: business SQL fails -> ENTIRE transaction rolled back!
    with sink_execution_context(run_id="run_tx", request_id="req_tx1", fencing_token=1):
        assert wrapped.save_items("orders", batch) is False
    assert db.rollback_count == 1
    assert db.commit_count == 0
    assert db.business_rows == []
    assert db.receipts == {}

    # Attempt 2: succeeds in ONE single transaction; duplicate row in same batch deduplicated!
    with sink_execution_context(run_id="run_tx", request_id="req_tx1", fencing_token=2):
        assert wrapped.save_items("orders", batch) is True
    assert db.commit_count == 1
    assert len(db.business_rows) == 2  # ONLY id=1 and id=2, NOT 3!
    assert len(db.receipts) == 2

    # Attempt 3 (simulating crash AFTER commit, BEFORE Redis ACK): zero duplicate writes!
    with sink_execution_context(run_id="run_tx", request_id="req_tx1", fencing_token=3):
        assert wrapped.save_items("orders", batch) is True
    assert len(db.business_rows) == 2

    # Stale fencing_token=2 < 3 rejected & rolled back with StaleFencingTokenError!
    with sink_execution_context(run_id="run_tx", request_id="req_tx1", fencing_token=2):
        with pytest.raises(StaleFencingTokenError):
            wrapped.save_items("orders", [{"id": 3, "name": "gamma"}])
    assert len(db.business_rows) == 2
    assert db.rollback_count == 2

    # 2. Non-transactional sink: within-batch dedup + zero N+1 SELECT/tx + native idempotency hook
    db_n1 = _AcidFakeMysqlDB()
    store_n1 = MysqlReceiptStore(db_n1)
    native_calls = []

    class _NativeIdempotentHttpPipe(BasePipeline):
        def save_items(self, table, items):
            raise AssertionError("Should use native write_with_idempotency_keys")

        def write_with_idempotency_keys(
            self,
            table,
            items,
            *,
            idempotency_keys,
            execution_context,
            operation,
            update_keys,
        ):
            native_calls.append((table, list(items), list(idempotency_keys), operation))
            return True

    wrapped_http = IdempotentPipelineWrapper(
        _NativeIdempotentHttpPipe(), store_n1, pipeline_name="http_sink"
    )
    rows_25 = [{"id": i, "v": f"val_{i}"} for i in range(25)] + [
        {"id": 0, "v": "val_0"}  # duplicate within same batch!
    ]
    with sink_execution_context(run_id="run_n1", request_id="req_n1", fencing_token=1):
        assert wrapped_http.save_items("events", rows_25) is True

    assert len(native_calls) == 1
    assert len(native_calls[0][1]) == 25  # within-batch duplicate removed BEFORE writing!
    assert len(native_calls[0][2]) == 25
    # Batch SELECT (1 for filter_uncommitted_batch + 1 inside record_receipts_batch), NOT 25+25!
    assert db_n1.select_queries <= 2
    assert db_n1.commit_count <= 2  # 1 advance_fence + 1 batched record_receipts_batch!


# ===========================================================================
# P0-4: Multi-Run Queue isolation, QueueBackendType Enum, strict run_id check
# ===========================================================================


def test_p0_multi_run_queue_isolation_backend_enum_and_run_id_validation(local_redis_p1):
    port, client = local_redis_p1
    client.flushdb()

    # 1. QueueBackendType Enum rejects typos immediately
    with pytest.raises(ValueError, match="Invalid queue_backend"):
        RuntimeConfig(spider_name="orders", queue_backend="redsi")

    # 2. Explicit queue_backend="memory" is NEVER silently overridden by redis.url
    cfg_mem = RuntimeConfig(
        spider_name="orders",
        queue_backend=QueueBackendType.MEMORY,
        redis=RedisConfig(url=f"redis://127.0.0.1:{port}/0"),
    )
    ctx_mem = RuntimeContext(cfg_mem)
    try:
        assert isinstance(ctx_mem.queue, InMemoryLeaseQueue)
    finally:
        ctx_mem.close()

    # 3. Two runs of same spider default to isolated Redis namespaces (spider_name:run_id)
    cfg_redis = RuntimeConfig(
        spider_name="orders",
        queue_backend=QueueBackendType.REDIS,
        redis=RedisConfig(host="127.0.0.1", port=port),
    )
    ctx_a = RuntimeContext(cfg_redis, run_id="run_A_1234")
    ctx_b = RuntimeContext(cfg_redis, run_id="run_B_5678")
    try:
        assert ctx_a.queue_namespace == "orders:run_A_1234"
        assert ctx_b.queue_namespace == "orders:run_B_5678"
        assert ctx_a.queue_namespace != ctx_b.queue_namespace

        ctx_a.queue.enqueue_request(
            Request("https://example.com/a"), request_id="req_a", run_id=ctx_a.run_id
        )
        # Run B MUST NOT see Run A's tasks!
        assert ctx_b.queue.claim("w_b", lease_seconds=5.0, count=5) == []
        assert len(ctx_a.queue.claim("w_a", lease_seconds=5.0, count=5)) == 1
    finally:
        ctx_a.close()
        ctx_b.close()

    # 4. Multiple workers sharing one logical Run via worker_group_id + same run_id cooperate cleanly
    cfg_grp = RuntimeConfig(
        spider_name="orders",
        worker_group_id="shard_01",
        queue_backend=QueueBackendType.REDIS,
        redis=RedisConfig(host="127.0.0.1", port=port),
    )
    ctx_w1 = RuntimeContext(cfg_grp, run_id="run_shared_grp")
    ctx_w2 = RuntimeContext(cfg_grp, run_id="run_shared_grp")
    try:
        assert ctx_w1.queue_namespace == "orders:shard_01"
        assert ctx_w2.queue_namespace == "orders:shard_01"
        ctx_w1.queue.enqueue_request(
            Request("https://example.com/shared"),
            request_id="req_grp_1",
            run_id="run_shared_grp",
        )
        claimed = ctx_w2.queue.claim("w2", lease_seconds=5.0, count=1)
        assert len(claimed) == 1
        assert claimed[0].request_id == "req_grp_1"
    finally:
        ctx_w1.close()
        ctx_w2.close()

    # 5. Claim-time run_id enforcement rejects cross-run tasks on an explicitly shared queue
    parsed = []

    class _RunCheckParser(BaseParser):
        name = "rc_p"

        def parse(self, request, response):
            parsed.append(request.url)
            return []

    shared_q = InMemoryLeaseQueue()
    ctx_run_a = RuntimeContext(
        RuntimeConfig(spider_name="shared_sp", queue_id="explicit_shared", thread_count=1),
        queue=shared_q,
        parser_registry=ParserRegistry([_RunCheckParser()]),
        pipelines=[],
        downloader_factory=lambda _: _StubDownloader(),
        run_id="run_A",
    )
    try:
        # Enqueue a task belonging to run_B onto the shared queue
        shared_q.enqueue_request(
            Request("https://example.com/foreign", parser_name="rc_p"),
            request_id="req_foreign",
            run_id="run_B",
        )
        worker_a = ParserWorker("w_a", ctx_run_a, threading.Event())
        lease = shared_q.claim("w_a", lease_seconds=5.0, count=1)[0]
        worker_a.process_lease(lease)

        assert parsed == []  # Foreign task MUST NOT execute!
        assert ctx_run_a.failed_count == 1
        assert shared_q.stats().dead == 1
        assert "RunIdMismatchError" in (shared_q.get_dead_letters()[0].last_error or "")
    finally:
        ctx_run_a.close()


# ===========================================================================
# P0-5/6 & P1 Queue: Atomic child enqueue, tombstones, Set progress, governance
# ===========================================================================


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_p0_p1_queue_atomic_child_tombstone_set_progress_and_governance(
    backend_kind, local_redis_p1
):
    gov = QueueGovernanceConfig(
        max_queue_size=2,
        max_delay_seconds=30.0,
        max_lease_seconds=60.0,
        max_claim_count=10,
        max_reap_limit=50,
        max_id_length=64,
        max_children_per_task=2,
        completed_tombstone_ttl_seconds=0.15,
        dead_letter_ttl_seconds=0.25,
    )
    if backend_kind == "redis":
        port, client = local_redis_p1
        client.flushdb()
        q = RedisLeaseQueue("p1_gov_atomic", host="127.0.0.1", port=port, governance=gov)
    else:
        q = InMemoryLeaseQueue(governance=gov)

    try:
        # 1. Unified parameter validation
        with pytest.raises(QueueLimitError):
            q.enqueue("", '{"a":1}')
        with pytest.raises(QueueLimitError):
            q.enqueue("x" * 65, '{"a":1}')
        with pytest.raises(QueueLimitError):
            q.enqueue("ok", '{"a":1}', priority=float("nan"))
        with pytest.raises(QueueLimitError):
            q.enqueue("ok", '{"a":1}', priority=True)
        with pytest.raises(QueueLimitError):
            q.enqueue("ok", '{"a":1}', max_retries=-1)
        with pytest.raises(QueueLimitError):
            q.enqueue("ok", '{"a":1}', delay_seconds=-1.0)
        with pytest.raises(QueueLimitError):
            q.claim("w1", lease_seconds=0.0)
        with pytest.raises(QueueLimitError):
            q.claim("w1", lease_seconds=float("inf"))
        with pytest.raises(QueueLimitError):
            q.claim("w1", lease_seconds=999.0)
        with pytest.raises(QueueLimitError):
            q.claim("w1", lease_seconds=5.0, count=11)
        with pytest.raises(QueueLimitError):
            q.reap_expired(retry_delay_seconds=float("nan"))
        with pytest.raises(QueueLimitError):
            q.reap_expired(retry_delay_seconds=120.0)
        with pytest.raises(QueueLimitError):
            q.reap_expired(limit=51)

        # 2. Single-Lua atomic child enqueue + parent progress
        assert q.enqueue("parent_1", '{"p":1}') is True
        p_lease = q.claim("w1", lease_seconds=10.0, count=1)[0]

        # Stale lease token rejected BEFORE enqueuing child!
        assert (
            q.enqueue_child_with_progress(
                "parent_1",
                "child_1",
                '{"c":1}',
                lease_token="wrong_token",
            )
            == 0
        )
        assert q.stats().ready == 0
        assert q.get_task_progress("parent_1") == {"children": [], "pipelines": []}

        # Valid lease atomically enqueues child & records progress (active=2: parent_1 + child_1)
        assert (
            q.enqueue_child_with_progress(
                "parent_1",
                "child_1",
                '{"c":1}',
                lease_token=p_lease.lease_token,
            )
            == 1
        )
        assert q.get_task_progress("parent_1")["children"] == ["child_1"]
        # Idempotent repeat returns 2 without hitting max_queue_size
        assert (
            q.enqueue_child_with_progress(
                "parent_1",
                "child_1",
                '{"c":1}',
                lease_token=p_lease.lease_token,
            )
            == 2
        )
        # Queue is now full (active=2 == max_queue_size) -> second child raises QueueFullError
        with pytest.raises(QueueFullError):
            q.enqueue_child_with_progress(
                "parent_1",
                "child_2",
                '{"c":2}',
                lease_token=p_lease.lease_token,
            )
        assert q.get_task_progress("parent_1")["children"] == ["child_1"]

        # Verify O(1) Redis Set storage and TTL on Redis backend
        if backend_kind == "redis":
            port, client = local_redis_p1
            set_key = q._key_progress_children("parent_1")
            assert client.type(set_key) == "set"
            assert client.pttl(set_key) > 0

        # 3. Completed request tombstone prevents duplicate re-enqueue after ack
        c1_lease = q.claim("w2", lease_seconds=10.0, count=1)[0]
        assert q.ack(c1_lease.request_id, c1_lease.lease_token) is True
        assert q.is_completed("child_1") is True
        assert q.enqueue("child_1", '{"c":1}') is False  # blocked by tombstone!

        # Wait past completed_tombstone_ttl_seconds=0.15 -> tombstone expires
        time.sleep(0.20)
        assert q.is_completed("child_1") is False

        # 4. Dead-letter replay enforces max_queue_size without dropping dead letter
        assert q.ack(p_lease.request_id, p_lease.lease_token) is True
        assert q.enqueue("dlq_item", '{"d":1}') is True
        dl = q.claim("w1", lease_seconds=10.0, count=1)[0]
        assert q.nack(dl.request_id, dl.lease_token, force_dead=True, error="boom") == 2
        assert q.stats().dead == 1

        # Fill active capacity (max_queue_size=2)
        assert q.enqueue("fill_1", '{"f":1}') is True
        assert q.enqueue("fill_2", '{"f":2}') is True
        with pytest.raises(QueueFullError):
            q.replay_dead_letter("dlq_item")
        assert q.stats().dead == 1  # Still safely in DLQ!

        # Free one slot -> replay succeeds
        f1 = q.claim("w1", lease_seconds=10.0, count=1)[0]
        assert q.ack(f1.request_id, f1.lease_token) is True
        assert q.replay_dead_letter("dlq_item") is True
        assert q.stats().dead == 0

        # 5. On Redis: idle queue dead-letter keys auto-expire via PEXPIRE even without reaper
        if backend_kind == "redis":
            f2 = q.claim("w1", lease_seconds=10.0, count=1)[0]
            assert q.ack(f2.request_id, f2.lease_token) is True
            d_re = q.claim("w1", lease_seconds=10.0, count=1)[0]
            assert (
                q.nack(d_re.request_id, d_re.lease_token, force_dead=True, error="idle")
                == 2
            )
            assert q.stats().active == 0
            assert q.stats().dead == 1
            time.sleep(0.32)
            assert q.stats().dead == 0
            port, client = local_redis_p1
            assert client.exists(q.key_payload) == 0
            assert client.exists(q.key_meta) == 0
    finally:
        q.close()


# ===========================================================================
# P1: JSON Schema hardening (key collision, strict bools, depth/nodes, bytes escape, FingerprintPolicy)
# ===========================================================================


def test_p1_json_schema_collisions_strict_bools_depth_bytes_escape_and_fp_policy():
    # 1. Mapping key collision raises SerializationError instead of silent overwrite
    with pytest.raises(SerializationError, match="key collision"):
        ensure_json_safe({1: "a", "1": "b"})
    with pytest.raises(SerializationError, match="key collision"):
        ensure_json_safe({True: "a", "True": "b"})

    # 2. Strict boolean & integer validation in deserialize_request_v2
    for bad_field, bad_val in [
        ("filter_repeat", "false"),
        ("auto_request", 1),
        ("request_sync", "0"),
        ("random_user_agent", "no"),
        ("is_abandoned", 0),
        ("render", "true"),
        ("use_session", "false"),
        ("make_absolute_links", 1),
        ("priority", True),
        ("retry_times", -1),
        ("retry_times", False),
    ]:
        payload = json.dumps(
            {"schema_version": 2, "url": "https://example.com", bad_field: bad_val}
        )
        with pytest.raises(DeserializationError):
            deserialize_request_v2(payload)

    # 3. Depth and node count caps enforced on both serialize and deserialize
    deep: Any = "leaf"
    for _ in range(70):
        deep = [deep]
    with pytest.raises(SerializationError, match="nesting depth"):
        ensure_json_safe(deep)
    with pytest.raises(DeserializationError, match="nesting depth"):
        safe_loads("[" * 70 + "1" + "]" * 70, allow_legacy_literal=False)
    # Extreme depth triggering Python RecursionError is also converted cleanly
    with pytest.raises(DeserializationError, match="nesting depth"):
        safe_loads("[" * 1500 + "1" + "]" * 1500, allow_legacy_literal=False)

    with pytest.raises(SerializationError, match="node count"):
        ensure_json_safe(list(range(200)), max_nodes=50)
    with pytest.raises(DeserializationError, match="node count"):
        safe_loads(json.dumps(list(range(200))), allow_legacy_literal=False, max_nodes=50)

    # 4. Bytes envelope escaping: business dicts shaped like __strider_b64__ are NEVER corrupted into bytes
    tricky_payload = {
        "real_bytes": b"hello\x00world",
        "business_dict": {"__strider_b64__": "YWJj"},
        "escaped_dict": {"__strider_escaped__": {"k": 1}},
        "nested_business_with_bytes": {"__strider_b64__": b"inner"},
    }
    encoded = safe_dumps(tricky_payload, allow_bytes_envelope=True)
    restored = safe_loads(encoded, allow_legacy_literal=False, restore_bytes=True)
    assert restored == tricky_payload
    assert isinstance(restored["real_bytes"], bytes)
    assert isinstance(restored["business_dict"], dict)
    assert restored["business_dict"] == {"__strider_b64__": "YWJj"}
    assert restored["escaped_dict"] == {"__strider_escaped__": {"k": 1}}
    assert restored["nested_business_with_bytes"] == {"__strider_b64__": b"inner"}

    # Request V2 body round-trip preserves both raw bytes and business dict without collision
    req_dict_body = Request(
        "https://example.com/api",
        method="POST",
        data={"__strider_b64__": "not_actually_bytes"},
    )
    restored_dict_req = deserialize_request_v2(serialize_request_v2(req_dict_body))
    assert restored_dict_req.requests_kwargs["data"] == {
        "__strider_b64__": "not_actually_bytes"
    }
    req_bytes_body = Request("https://example.com/bin", method="POST", data=b"\x01\x02\x03")
    restored_bytes_req = deserialize_request_v2(serialize_request_v2(req_bytes_body))
    assert restored_bytes_req.requests_kwargs["data"] == b"\x01\x02\x03"

    # 5. FingerprintPolicy survives Queue V2 serialization with identical deduplication semantics
    custom_policy = FingerprintPolicy(
        include_method=False,
        include_body=False,
        include_headers=("X-Tenant", "X-Region"),
        include_cookies=True,
        include_identity=("account_id",),
    )
    req_fp = Request(
        "https://example.com/resource",
        method="POST",
        headers={"X-Tenant": "acme", "X-Region": "us"},
        cookies={"sid": "abc"},
        account_id="acct_42",
        fingerprint_policy=custom_policy,
    )
    fp_before = req_fp.fingerprint
    v2_json = serialize_request_v2(req_fp, request_id="req_fp_1", run_id="run_fp")
    restored_fp_req = deserialize_request_v2(v2_json)
    assert restored_fp_req.fingerprint_policy == custom_policy
    assert restored_fp_req.fingerprint == fp_before
