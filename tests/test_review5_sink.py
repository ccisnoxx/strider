"""Receipt identity must have the same equality as the caller's business IDs."""

import uuid

import pytest

from test_mysql8_integration import _make_db, mysql_test_cfg  # noqa: F401
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper, MysqlReceiptStore, sink_execution_context,
)


@pytest.fixture
def receipt_tables(mysql_test_cfg):
    db = _make_db(mysql_test_cfg)
    suffix = uuid.uuid4().hex[:12]
    business, receipt, fence = (f"r5_{prefix}_{suffix}" for prefix in ("biz", "rec", "fence"))
    store = MysqlReceiptStore(db, receipt_table=receipt, fence_table=fence)
    try:
        db.execute(f"CREATE TABLE `{business}` (id INT AUTO_INCREMENT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB")
        yield db, business, store
    finally:
        for name in (business, receipt, fence):
            db.execute(f"DROP TABLE IF EXISTS `{name}`")
        db.close()


@pytest.mark.parametrize("field", ["run_id", "request_id", "pipeline_name", "item_key"])
@pytest.mark.parametrize("identities", [("Case", "case"), ("résumé", "resume"), ("job", "job ")])
def test_mysql8_receipts_preserve_exact_identity_and_replay(receipt_tables, field, identities):
    db, table, store = receipt_tables
    store.ensure_schema()
    for token in (1, 2):
        for identity in identities:
            args = dict(run_id="run", request_id="request", pipeline_name="pipeline", item_key="item")
            args[field] = identity
            item_key = args.pop("item_key")
            target = IdempotentPipelineWrapper(
                MysqlPipeline(db=db), store, pipeline_name=args.pop("pipeline_name"),
                item_key_fn=lambda table, row, index, key=item_key: key,
            )
            with sink_execution_context(**args, fencing_token=token):
                assert target.save_items(table, [{"v": 1}])
        assert db.find(f"SELECT v FROM `{table}` ORDER BY id") == [(1,), (1,)]
        assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`") == [(2,)]


def test_mysql8_explicit_migration_preserves_old_commits_after_process_kill(receipt_tables, tmp_path):
    import io
    import os
    from pathlib import Path
    import signal
    import select
    import subprocess
    import sys
    import tarfile

    from strider.core.exceptions import MigrationError

    db, table, store = receipt_tables
    root = Path(__file__).resolve().parents[1]
    archived = subprocess.check_output(["git", "archive", "3cca7fc", "strider"], cwd=root)
    with tarfile.open(fileobj=io.BytesIO(archived)) as source:
        source.extractall(tmp_path, filter="data")
    script = r'''
import os,sys,time
sys.path.insert(0, os.environ['STRIDER_R5_OLD_ROOT'])
from strider.db.mysqldb import MysqlDB
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore,IdempotentPipelineWrapper,sink_execution_context
assert os.environ['STRIDER_R5_OLD_ROOT'] in __import__('strider').__file__
db=MysqlDB(ip=os.environ['STRIDER_MYSQL_TEST_HOST'],port=int(os.environ['STRIDER_MYSQL_TEST_PORT']),
    db=os.environ['STRIDER_MYSQL_TEST_DB'],user_name=os.environ['STRIDER_MYSQL_TEST_USER'],
    user_pass=os.environ['STRIDER_MYSQL_TEST_PASS'])
store=MysqlReceiptStore(db,receipt_table=os.environ['STRIDER_R5_RECEIPT'],fence_table=os.environ['STRIDER_R5_FENCE'])
store.ensure_schema()
wrapped=IdempotentPipelineWrapper(MysqlPipeline(db=db),store,pipeline_name='mysql')
with sink_execution_context(run_id='Case',request_id='request',fencing_token=7):
    assert wrapped.save_items(os.environ['STRIDER_R5_BUSINESS'],[{'v':1}])
print('business_and_receipt_committed',flush=True)
while True:time.sleep(1)
'''
    env = dict(os.environ, STRIDER_R5_OLD_ROOT=str(tmp_path), STRIDER_R5_BUSINESS=table,
               STRIDER_R5_RECEIPT=store._receipt_table, STRIDER_R5_FENCE=store._fence_table)
    child = subprocess.Popen([sys.executable, "-c", script], cwd=tmp_path, env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert select.select([child.stdout], [], [], 15)[0], "old process did not commit in time"
        assert child.stdout.readline().strip() == "business_and_receipt_committed"
        child.send_signal(signal.SIGKILL)
        assert child.wait(timeout=15) == -signal.SIGKILL
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=15)
        child.stdout.close()
        child.stderr.close()

    before_receipts = db.find(f"SELECT * FROM `{store._receipt_table}`")
    before_fences = db.find(f"SELECT * FROM `{store._fence_table}`")
    assert len(before_receipts) == len(before_fences) == 1
    with pytest.raises(MigrationError, match="migrate_mysql_identity_columns"):
        store.ensure_schema()
    assert db.find(f"SELECT * FROM `{store._receipt_table}`") == before_receipts
    assert db.find(f"SELECT * FROM `{store._fence_table}`") == before_fences
    store.migrate_identity_schema()
    assert db.find(f"SELECT * FROM `{store._receipt_table}`") == before_receipts
    assert db.find(f"SELECT * FROM `{store._fence_table}`") == before_fences
    store.ensure_schema()
    store.migrate_identity_schema()
    reopened = MysqlReceiptStore(db, receipt_table=store._receipt_table, fence_table=store._fence_table)
    reopened.ensure_schema()
    target = IdempotentPipelineWrapper(MysqlPipeline(db=db), reopened, pipeline_name="mysql")
    for run, token in (("Case", 8), ("case", 1), ("case", 2)):
        with sink_execution_context(run_id=run, request_id="request", fencing_token=token):
            assert target.save_items(table, [{"v": 1}])
    assert db.find(f"SELECT v FROM `{table}` ORDER BY id") == [(1,), (1,)]
    assert db.find(f"SELECT run_id,fencing_token FROM `{store._fence_table}` ORDER BY run_id") == [("Case", 8), ("case", 2)]


def test_mysql8_explicit_migration_is_restartable_and_preserves_column_contract(receipt_tables):
    from strider.db.identity import migrate_mysql_identity_columns, validate_mysql_identity_columns
    db, _, store = receipt_tables
    # Only one of two tables exists: migration can precede the owner's initializer.
    db.execute(f"CREATE TABLE `{store._fence_table}` ("
               "run_id VARCHAR(64) NOT NULL COMMENT 'owner ID',"
               "request_id VARCHAR(128) NOT NULL DEFAULT '',"
               "fencing_token BIGINT NOT NULL DEFAULT 0, updated_at DOUBLE NOT NULL,"
               "PRIMARY KEY (run_id,request_id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")
    db.execute(f"INSERT INTO `{store._fence_table}` VALUES ('owner','seed',7,100)")
    assert migrate_mysql_identity_columns(db, store._fence_table, ("run_id",))
    store.migrate_identity_schema()
    store.ensure_schema()
    assert not migrate_mysql_identity_columns(db, store._fence_table, ("run_id", "request_id"))
    validate_mysql_identity_columns(db, store._fence_table, ("run_id", "request_id"))
    assert db.find(f"SELECT run_id,request_id,fencing_token,updated_at,seed_batch_size FROM `{store._fence_table}`") == [("owner", "seed", 7, 100.0, None)]
    conn, cursor = db.get_connection()
    try:
        cursor.execute("SELECT COLUMN_NAME,COLUMN_DEFAULT,IS_NULLABLE,CHARACTER_MAXIMUM_LENGTH,COLUMN_COMMENT "
                       "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s "
                       "AND COLUMN_NAME IN ('run_id','request_id') ORDER BY COLUMN_NAME", (store._fence_table,))
        assert list(cursor.fetchall()) == [("request_id", "", "NO", 128, ""), ("run_id", None, "NO", 64, "owner ID")]
    finally:
        db.close_connection(conn, cursor)


@pytest.mark.parametrize("wrapped", [False, True])
def test_native_identity_framing_distinguishes_runs_and_replays_exactly(wrapped):
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.pipelines.sink_router import _invoke_pipeline_chunk

    class Native(BasePipeline):
        def __init__(self):
            self.keys = set()
            self.writes = []
        def save_items(self, table, rows):
            raise AssertionError("native hook must be used")
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kwargs):
            for key, row in zip(idempotency_keys, rows):
                if key not in self.keys:
                    self.keys.add(key)
                    self.writes.append(dict(row))
            return True

    sink = Native()
    target = IdempotentPipelineWrapper(sink, InMemoryReceiptStore(), pipeline_name="native") if wrapped else sink
    for token in (1, 2):
        for run, request in (("a:b", "c"), ("a", "b:c"), ("a:b:c", "d"), ("a:b", "c:d")):
            with sink_execution_context(run_id=run, request_id=request, fencing_token=token) as context:
                assert _invoke_pipeline_chunk(target, op="save", table="items", chunk=[{"v": 1}],
                                              update_keys=(), execution_context=context)
        assert sink.writes == [{"v": 1}] * 4


def test_native_identity_framing_preserves_unambiguous_legacy_keys():
    import hashlib
    from strider.pipelines.receipt import native_idempotency_key
    for run, request in (("run", "request"), ("run", "run:seed:Parser"), ("", "legacy")):
        old = hashlib.sha256(f"{run}:{request}:save:row_key".encode()).hexdigest()[:48]
        assert native_idempotency_key(run, request, "save:row_key") == old


def test_native_custom_item_key_delimiter_cannot_alias_another_request():
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import InMemoryReceiptStore

    class Native(BasePipeline):
        def __init__(self):
            self.keys = set()
            self.writes = []
        def save_items(self, table, rows):
            raise AssertionError("native hook must be used")
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kwargs):
            for key, row in zip(idempotency_keys, rows):
                if key not in self.keys:
                    self.keys.add(key)
                    self.writes.append(dict(row))
            return True

    sink, store = Native(), InMemoryReceiptStore()
    for token in (1, 2):
        for request, raw_key in (("q", ":save:x"), ("q:save:", "x")):
            target = IdempotentPipelineWrapper(
                sink, store, pipeline_name="native", item_key_fn=lambda t, row, i, key=raw_key: key,
            )
            with sink_execution_context(run_id="r", request_id=request, fencing_token=token):
                assert target.save_items("items", [{"v": 1}])
        assert sink.writes == [{"v": 1}, {"v": 1}]


@pytest.mark.parametrize("wrapped", [False, True])
def test_native_update_field_identity_is_not_a_comma_join(wrapped):
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.pipelines.sink_router import _invoke_pipeline_chunk

    class Native(BasePipeline):
        def __init__(self):
            self.keys = set()
            self.applied = []
        def save_items(self, table, rows):
            raise AssertionError("native hook must be used")
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, update_keys, **kwargs):
            for key in idempotency_keys:
                if key not in self.keys:
                    self.keys.add(key)
                    self.applied.append(tuple(update_keys))
            return True

    sink = Native()
    target = IdempotentPipelineWrapper(sink, InMemoryReceiptStore(), pipeline_name="native") if wrapped else sink
    for token in (1, 2):
        for fields in (("a,b",), ("a", "b")):
            with sink_execution_context(run_id="r", request_id="request", fencing_token=token) as context:
                assert _invoke_pipeline_chunk(target, op="update", table="items", chunk=[{"a,b": 1, "a": 2, "b": 3}],
                                              update_keys=fields, execution_context=context)
        assert sink.applied == [("a,b",), ("a", "b")]


def test_mysql8_receipt_update_field_identity_preserves_both_operations(receipt_tables):
    db, table, store = receipt_tables
    store.ensure_schema()
    db.execute(f"ALTER TABLE `{table}` ADD COLUMN `a,b` INT DEFAULT 0, ADD COLUMN a INT DEFAULT 0, ADD COLUMN b INT DEFAULT 0")
    db.execute(f"INSERT INTO `{table}` (id,v) VALUES (1,1)")
    target = IdempotentPipelineWrapper(MysqlPipeline(db=db), store, pipeline_name="mysql")
    for token in (1, 2):
        for fields in (("a,b",), ("a", "b")):
            with sink_execution_context(run_id="r", request_id="request", fencing_token=token):
                assert target.update_items(table, [{"id": 1, "v": 1, "a,b": 10, "a": 20, "b": 30}], update_keys=fields)
        assert db.find(f"SELECT `a,b`,a,b FROM `{table}`") == [(10, 20, 30)]
    assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`") == [(2,)]


@pytest.fixture
def native_operation_sink():
    from strider.pipelines import BasePipeline

    class Native(BasePipeline):
        def __init__(self):
            self.keys = set()
            self.applied = []
        def save_items(self, table, rows):
            raise AssertionError("native hook must be used")
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, operation, **kwargs):
            for key, row in zip(idempotency_keys, rows):
                if key not in self.keys:
                    self.keys.add(key)
                    self.applied.append((operation, dict(row)))
            return True
    return Native()


@pytest.mark.parametrize("wrapped", [False, True])
def test_native_request_boundary_cannot_be_reinterpreted_as_an_operation(native_operation_sink, wrapped):
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.pipelines.sink_router import _invoke_pipeline_chunk

    sink = native_operation_sink
    target = IdempotentPipelineWrapper(sink, InMemoryReceiptStore(), pipeline_name="native") if wrapped else sink
    for token in (1, 2):
        for request, operation, fields in (("request:update", "save", ()), ("request", "update", ("save",))):
            with sink_execution_context(run_id="run", request_id=request, fencing_token=token) as context:
                assert _invoke_pipeline_chunk(target, op=operation, table="items", chunk=[{"save": 1}],
                                              update_keys=fields, execution_context=context)
        assert sink.applied == [("save", {"save": 1}), ("update", {"save": 1})]


@pytest.mark.parametrize("raw_key_size", [52, 53, 59, 60, 100])
def test_native_custom_key_compression_preserves_cross_operation_identity(native_operation_sink, raw_key_size):
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.pipelines.sink_router import _invoke_pipeline_chunk

    sink = native_operation_sink
    target = IdempotentPipelineWrapper(
        sink, InMemoryReceiptStore(), pipeline_name="native", item_key_fn=lambda table, row, index: "x" * raw_key_size,
    )
    for token in (1, 2):
        for request, operation, fields in (("request:update", "save", ()), ("request", "update", ("save",))):
            with sink_execution_context(run_id="run", request_id=request, fencing_token=token) as context:
                assert _invoke_pipeline_chunk(target, op=operation, table="items", chunk=[{"save": 1}],
                                              update_keys=fields, execution_context=context)
        assert sink.applied == [("save", {"save": 1}), ("update", {"save": 1})]


@pytest.mark.parametrize("first_operation,fields,compressed_tag", [("save", (), "save"), ("update", ("field",), "upd")])
def test_native_compressed_scope_cannot_alias_update_field(native_operation_sink, first_operation, fields, compressed_tag):
    import hashlib
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.pipelines.sink_router import _invoke_pipeline_chunk

    sink, store = native_operation_sink, InMemoryReceiptStore()
    raw_key = "x" * 100
    uncompressed = f"save:{raw_key}" if first_operation == "save" else f"update:field:{raw_key}"
    compressed_key = hashlib.sha256(uncompressed.encode()).hexdigest()[:48]
    for token in (1, 2):
        for request, operation, update_fields, key in (
            ("request:update", first_operation, fields, raw_key),
            ("request", "update", (compressed_tag,), compressed_key),
        ):
            target = IdempotentPipelineWrapper(
                sink, store, pipeline_name="native", item_key_fn=lambda table, row, index, value=key: value,
            )
            with sink_execution_context(run_id="run", request_id=request, fencing_token=token) as context:
                assert _invoke_pipeline_chunk(target, op=operation, table="items", chunk=[{"field": 1}],
                                              update_keys=update_fields, execution_context=context)
        assert sink.applied == [(first_operation, {"field": 1}), ("update", {"field": 1})]


@pytest.mark.parametrize("wrapped", [False, True])
def test_native_seed_legacy_key_is_unchanged_through_both_entrypoints(native_operation_sink, wrapped):
    import hashlib
    from strider.pipelines.receipt import InMemoryReceiptStore, default_item_key
    from strider.pipelines.sink_router import _invoke_pipeline_chunk

    sink = native_operation_sink
    target = IdempotentPipelineWrapper(sink, InMemoryReceiptStore(), pipeline_name="native") if wrapped else sink
    row = {"v": 1}
    with sink_execution_context(run_id="run", request_id="run:seed:Parser", fencing_token=1) as context:
        assert _invoke_pipeline_chunk(target, op="save", table="items", chunk=[row],
                                      update_keys=(), execution_context=context)
    old_preimage = f"run:run:seed:Parser:save:{default_item_key('items', row)}"
    assert sink.keys == {hashlib.sha256(old_preimage.encode()).hexdigest()[:48]}
    assert sink.applied == [("save", row)]
