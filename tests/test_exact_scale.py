"""F11 三档对照，显式 STRIDER_F11_SCALE=1，要求私有 MySQL 8 和 Redis 8。

使用确定性静态索引样本，单独验证读取规模。实际业务写入见 test_exact_mysql。
每个样本的两种读取各自启动干净解释器，RSS 含启动，不含装载数据的父进程。
"""

from dataclasses import asdict
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time
from unittest.mock import patch
from uuid import uuid4

import pymysql
import pytest
import redis

from strider.core.runtime import MysqlConfig
from strider.diagnostics import queue_inventory
from strider.exact_view import ReadBudget, exact_view
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue
from test_console_exact_view import payload
from test_console_mysql_evidence import ledger, mysql_test_cfg  # noqa: F401
from test_mysql8_integration import _make_db
from test_review3_stage1_queue import queue_redis  # noqa: F401


_MARKER = "x" * 32
_BODY = payload(_MARKER)
_SINK = "sink"


def _id(i):
    return f"{i:032x}"


def _kind(i, n):
    return "ready" if i < n // 2 else "delayed" if i < n * 3 // 4 else "completed"


def _populate(c, q, store, n):
    db = store._db
    result = dict(evidence_source="sink_commit", status="committed", ok=True, statement_count=1,
                  statement_sizes=[1], receipt_reserved_count=1, committed_count=1, duplicate_count=0,
                  warning_count=0, failed_count=0, inserted_count=1, updated_count=0, ignored_count=0,
                  affected_rows=1, breakdown_ambiguous=False)
    now = int(time.time())
    scores = {"ready": 10, "delayed": now + 3600, "completed": now}
    c.mset({q.key_eviction_baseline: 1, q.key_tombstone_evictions: 0})
    for start in range(0, n, 500):
        receipts, commits = [], []
        body, meta, members = {}, {}, {}
        for i in range(start, min(start + 500, n)):
            rid, kind = _id(i), _kind(i, n)
            members.setdefault(kind, {})[rid] = scores[kind]
            if kind != "completed":
                body[rid] = _BODY.replace(_MARKER, rid)
                meta[rid] = json.dumps(dict(generation=rid, priority=10, attempts=0))
            receipts.append((i + 1, "run", rid, "item", _SINK, 1, now))
            commits.append((rid, "run", _SINK, rid, "target", 1, "strict",
                            json.dumps(dict(result, first_receipt_id=i+1))))
        with c.pipeline(transaction=False) as pipe:
            for kind, ids in members.items():
                pipe.zadd(getattr(q, "key_" + kind), ids)
            if body:
                pipe.hset(q.key_payload, mapping=body)
                pipe.hset(q.key_meta, mapping=meta)
            pipe.execute()
        db.add_batch(f"INSERT INTO `{store._receipt_table}` VALUES (%s,%s,%s,%s,%s,%s,%s)", receipts)
        db.add_batch(f"INSERT INTO `{store.commit_table}` VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", commits)


def _size(data):
    return len(json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode())


def _measure(mode, n, client, q, store):
    stock = queue_inventory(q)
    summary = dict(counts=dict(stock), missing=stock.missing, scope=asdict(stock.scope))
    result = dict(mode=mode, n=n, archive=_size(summary), api=_size({"queue": summary}), rows=0,
                  pages=0, peak_rows=0, peak_bytes=0, response=0, resumes=0)
    assert stock["ready"] == n // 2 and stock["delayed"] == stock["completed"] == n // 4
    if mode == "summary":
        result["response"] = result["api"]
        return result
    # 按位置直接生成独立预期，不收集全部键。
    cursor, budget = None, ReadBudget()
    with exact_view("run", queue=q, receipt_store=store, sink_ids=(_SINK,)) as view:
        assert view.total == n * 3
        while True:
            page = view.read(cursor, budget=budget)
            cursor = page.cursor
            if page.complete:
                assert page.seal and not page.rows and result["rows"] == 3 * n
                break
            for row in page.rows:
                i = result["rows"] % n
                section = result["rows"] // n
                rid = _id(i)
                assert row["request_id"] == rid
                if section == 0:
                    assert row["kind"] == _kind(i, n)
                    if row["kind"] != "completed":
                        assert row["payload_sha256"] == sha256(_BODY.replace(_MARKER, rid).encode()).hexdigest()
                elif section == 1:
                    assert row["kind"] == "commit" and row["commit_id"] == rid
                    assert row["first_receipt_id"] == i+1
                else:
                    assert row["kind"] == "receipt" and row["receipt_id"] == i+1
                result["rows"] += 1
            if page.rows:
                result["pages"] += 1
                result["peak_rows"] = max(result["peak_rows"], len(page.rows))
                result["peak_bytes"] = max(result["peak_bytes"], page.response_bytes)
                result["response"] += page.response_bytes
                assert len(page.rows) <= 500 and page.response_bytes <= 4194304
            if page.reason:
                result["resumes"] += 1
                budget = ReadBudget()
    return result


def _child(mode, n, port, namespace, receipts, fences):
    metrics = dict(redis_commands=0, redis_calls=0, mysql_commands=0, mysql_bytes=0)
    name = "f11-" + uuid4().hex

    class Meter(redis.Connection):
        def send_command(self, *args, **kwargs):
            metrics["redis_commands"] += 1
            return super().send_command(*args, **kwargs)

        def pack_commands(self, commands):
            commands = list(commands)
            metrics["redis_commands"] += len(commands)
            return super().pack_commands(commands)

        def send_packed_command(self, *args, **kwargs):
            metrics["redis_calls"] += 1
            return super().send_packed_command(*args, **kwargs)

    pool = redis.ConnectionPool(connection_class=Meter, host="127.0.0.1", port=port, client_name=name)
    client = redis.Redis(connection_pool=pool)
    inspector = redis.Redis(host="127.0.0.1", port=port)
    q = RedisLeaseQueue(namespace, redis_client=client)
    db = _make_db(MysqlConfig(
        host=os.environ["STRIDER_MYSQL_TEST_HOST"], port=int(os.environ["STRIDER_MYSQL_TEST_PORT"]),
        database=os.environ["STRIDER_MYSQL_TEST_DB"], username=os.environ["STRIDER_MYSQL_TEST_USER"],
        password=os.environ["STRIDER_MYSQL_TEST_PASS"],
    ))
    store = MysqlReceiptStore(db, receipt_table=receipts, fence_table=fences)
    send, receive = pymysql.Connection._execute_command, pymysql.Connection._read_bytes

    unanswered = set()
    metrics.update(mysql_roundtrips=0, mysql_queries=0)

    def command(conn, *args):
        assert conn not in unanswered
        metrics["mysql_commands"] += 1
        if args[0] == pymysql.constants.COMMAND.COM_QUERY:
            metrics["mysql_queries"] += 1
        result = send(conn, *args)
        unanswered.add(conn)
        return result

    def received(conn, count):
        data = receive(conn, count)
        if conn in unanswered:
            metrics["mysql_roundtrips"] += 1
            unanswered.remove(conn)
        metrics["mysql_bytes"] += len(data)
        return data

    def sent():
        selected = [r for r in inspector.client_list() if r["name"] == name]
        assert selected
        return sum(int(r["tot-net-out"]) for r in selected)

    try:
        # 预热两个连接，以排除建连开销。观察连接独立于计数端点。
        with client.pipeline() as p:
            p.watch(q.key_ready)
            client.ping()
        before = sent()
        metrics.update(redis_commands=0, redis_calls=0)
        with patch.object(pymysql.Connection, "_execute_command", command), patch.object(
            pymysql.Connection, "_read_bytes", received,
        ):
            start = time.monotonic()
            result = _measure(mode, n, client, q, store)
            elapsed = time.monotonic() - start
        assert not unanswered
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        result.update(metrics, seconds=round(elapsed, 4), redis_bytes=sent()-before,
                      rss_kib=int(peak / 1024) if sys.platform == "darwin" else peak)
        print(json.dumps(result))
    finally:
        pool.disconnect()
        inspector.close()
        db.close()


@pytest.mark.skipif(os.environ.get("STRIDER_F11_SCALE") != "1", reason="独立 F11 规模入口")
@pytest.mark.parametrize("n", [0, 10000, 100000])
def test_scale(ledger, queue_redis, n):
    c, store = queue_redis, ledger[1]
    ns = uuid4().hex + ":run"
    _populate(c, RedisLeaseQueue(ns, redis_client=c), store, n)
    for mode in ("summary", "exact"):
        command = [sys.executable, "-B", str(Path(__file__).resolve()), mode, str(n),
                   str(c.connection_pool.connection_kwargs["port"]), ns, store._receipt_table, store._fence_table]
        proc = subprocess.run(command, capture_output=True, text=True, timeout=300,
                              env=dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1])))
        assert proc.returncode == 0, proc.stderr[-1500:]
        report = json.loads(proc.stdout.strip().splitlines()[-1])
        assert report["rows"] == (0 if mode == "summary" else 3*n)
        print("F11_METRICS", json.dumps(report, sort_keys=True), flush=True)


if __name__ == "__main__":
    _child(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), *sys.argv[4:])
