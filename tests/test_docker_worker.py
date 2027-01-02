"""普通 Docker Spider 联验。仅在显式指定的隔离环境中使用专属 Redis 和 MySQL。"""

from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import subprocess
from threading import Thread
import time
from unittest.mock import patch

import pymysql
import pytest
from redis import Redis

from test_control_exit_proof import IMAGE, case, check_proof, docker, interrupt_and_takeover, wait_for  # noqa: F401
from test_review3_stage1_queue import queue_redis  # noqa: F401
from strider import RedisEventOutboxStore, control as c
from strider.db.mysqldb import MysqlDB
from strider.diagnostics import event_inventory, queue_inventory
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue


pytestmark = [
    pytest.mark.skipif(not IMAGE, reason="需要 Docker 镜像和共享测试网络"),
    pytest.mark.parametrize("case", ["docker"], indirect=True),
]


class OrdersHTTP(BaseHTTPRequestHandler):
    def do_GET(self):
        number = self.path.rsplit("/", 1)[-1]
        self.send_response(200)
        self.end_headers()
        self.wfile.write(number.encode())


@pytest.fixture
def orders(case):
    rid = case.rid
    password = os.environ["STRIDER_TEST_G2_PASSWORD"]
    assert rid.isascii() and rid.isidentifier()  # Case 生成独立 UUID 库名。
    for _ in range(150):
        try:
            connection = pymysql.connect(host="db", user="root", password=password, autocommit=True)
            break
        except pymysql.err.OperationalError:
            time.sleep(0.1)
    else:
        pytest.fail("私有 MySQL 未就绪")
    with closing(connection), connection.cursor() as sql, Redis(host="biz", decode_responses=True) as client:
        sql.execute(f"CREATE DATABASE `{rid}` CHARACTER SET utf8mb4")
        try:
            connection.select_db(rid)
            with closing(MysqlDB(ip="db", user_name="root", user_pass=password, db=rid)) as writer:
                writer.execute("CREATE TABLE orders(id INT PRIMARY KEY, amount INT NOT NULL) ENGINE=InnoDB")
                MysqlReceiptStore(writer).ensure_schema()
            with ThreadingHTTPServer(("127.0.0.1", 0), OrdersHTTP) as server:
                thread = Thread(target=server.serve_forever, args=(0.05,))
                thread.start()
                try:
                    yield server.server_port, client, sql
                finally:
                    server.shutdown()
                    thread.join()
        finally:
            sql.execute(f"DROP DATABASE `{rid}`")


def business_evidence(rid, client, sql):
    queue = RedisLeaseQueue(rid, redis_client=client)
    counts = queue_inventory(queue)
    events = event_inventory(RedisEventOutboxStore(rid, redis_client=client), runtime_run_id=rid)
    assert not events.missing and not any(events[k] for k in ("pending", "leased", "dead"))
    assert set(counts.missing) == {"cooperative_acks"}
    assert counts["completed"] == 2
    assert not any(counts[k] for k in (
        "ready", "delayed", "processing", "dead", "uncertain", "staged", "pending_acks",
        "failure_receipts", "tombstone_evictions",
    ))
    return committed_orders(rid, client, sql, queue)


def committed_orders(rid, client, sql, queue):
    sql.execute("SELECT id,amount FROM orders ORDER BY id")
    assert sql.fetchall() == ((1, 100), (2, 200))
    sql.execute("SELECT request_id,pipeline_name,fencing_token FROM strider_sink_receipts WHERE run_id=%s", (rid,))
    receipts = sql.fetchall()
    sql.execute("SELECT request_id,sink_id,fencing_token,commit_id,result FROM strider_sink_commits WHERE run_id=%s",
                (rid,))
    commits = sql.fetchall()
    assert len(receipts) == len(commits) == 2
    assert sorted(receipts) == sorted(row[:3] for row in commits)
    assert set(client.zrange(queue.key_completed, 0, -1)) == {row[0] for row in receipts}
    sql.execute("SELECT request_id,fencing_token FROM strider_task_fences WHERE run_id=%s", (rid,))
    assert sorted(sql.fetchall()) == sorted((row[0], row[2]) for row in commits)
    for _, sink, fence, _, raw in commits:
        result = json.loads(raw)
        assert sink == "default:main" and fence > 0
        assert result["ok"] and result["status"] == "committed"
        assert result["inserted_count"] == result["committed_count"] == result["receipt_reserved_count"] == 1
    return {row[3]: row[0] for row in commits}


@pytest.mark.skipif(not os.getenv("STRIDER_TEST_G2_PASSWORD"), reason="需要专用 biz Redis 和 db MySQL")
@pytest.mark.parametrize("point", [
    "normal", "before_activate", "activation_reply_lost", "before_receipt",
    "before_save", "before_release", "before_reread",
])
def test_docker_orders(case, orders, point):
    port, client, sql = orders
    rid = case.rid
    params = {"port": port, "frozen": [[], 2**60 + 1], "interrupt": point == "before_receipt"}
    case.sup.spider_registry["demo"] = "tests.fixtures_worker_targets:docker_orders"
    case.sup.env_allowlist = ()
    case.backend.extra_run_args += ("-e", "STRIDER_TEST_G2_PASSWORD")
    case.sup.worker_heartbeat_interval_seconds = 0.2
    if point == "before_activate":
        case.sup.activation_timeout_seconds = 2
    assert case.service.create_run_once(rid, "demo", params, "a" * 64).created
    command = case.queue.consume()
    real = case.backend._runner
    activations = []

    def observe(cmd, data, timeout):
        if cmd[1] != "exec":
            if cmd[1] == "run":
                assert case.get().launch_pending and "--params-json" not in cmd
            return real(cmd, data, timeout)
        rec = case.get()
        assert rec.execution_ref == "docker:" + cmd[3] and not rec.launch_pending
        assert rec.worker_heartbeat_at is None and client.get("calls:" + rid) is None
        assert rec.activation_token not in cmd and rec.request_digest not in cmd
        activations.append(cmd[3])
        if point == "before_activate":
            raise subprocess.TimeoutExpired(cmd, timeout)
        sent = real(cmd, data, timeout)
        assert sent.returncode == 0
        if point == "activation_reply_lost":
            raise subprocess.TimeoutExpired(cmd, timeout)
        return sent

    with patch.object(case.backend, "_runner", side_effect=observe):
        assert case.sup._handle_start(command)
        assert case.sup._handle_start(command)
        assert case.queue.ack(command.command_id, receipt_token=command.receipt_token)
    cid, = activations
    assert not case.service.create_run_once(rid, "demo", params, "a" * 64).created
    if point == "before_activate":
        assert docker("wait", cid) == "2"
        assert case.sup.reap_finished() == 1
        rec = case.get()
        assert rec.status == c.RunStatus.FAILED and rec.exit_proof.exit_code == 2
        assert not rec.worker_heartbeat_at and not rec.terminal_receipt and not case.store.count_active_runs()
        assert not client.exists("calls:" + rid)
        sql.execute("SELECT COUNT(*) FROM orders")
        assert sql.fetchone() == (0,)
        return

    wait_for(lambda: client.get("calls:" + rid) == "1")
    start = case.get()
    assert start.worker_heartbeat_at and not start.terminal_receipt and not start.exit_proof
    wait_for(lambda: case.get().worker_heartbeat_at > start.worker_heartbeat_at)
    client.rpush("resume:" + rid, "go")
    if point == "before_receipt":
        wait_for(lambda: client.exists("committed:" + rid))
        docker("kill", cid)
    code = int(docker("wait", cid))
    finished = docker("inspect", "--format", "{{.State.FinishedAt}}", cid)
    rec = case.get()
    assert not rec.exit_proof and rec.owner_lease_expires_at and case.store.count_active_runs() == 1
    evidence = business_evidence(rid, client, sql)
    assert len(evidence) == 2
    if point == "before_receipt":
        assert code == 137 and rec.terminal_receipt is None
        case.expire()
        assert case.observer(case.reopen()).reconcile_runs() == 1
        assert case.get().status == c.RunStatus.FAILED and not case.get().terminal_receipt
    else:
        assert code == 0 and rec.terminal_receipt["owner_epoch"] == 1
        result = rec.terminal_receipt["run_result"]
        assert result["execution_status"] == "succeeded" and result["delivery_status"] == "complete"
        assert result["succeeded"] == 2 and not result["pending_events"]
        if point in ("before_save", "before_release", "before_reread"):
            interrupt_and_takeover(case, point)
        else:
            assert case.sup.reap_finished() == 1
        check_proof(case, "succeeded")
    final = case.get()
    assert final.exit_proof.execution_ref == "docker:" + cid and final.exit_proof.finished_at == finished
    assert final.exit_proof.matches(final) and final.exit_proof.exit_code == code
    assert c.AdminRunView(final)["terminal_receipt"] == rec.terminal_receipt
    assert case.get() == final and not case.store.count_active_runs()
    assert not docker("ps", "-aq", "--filter", "label=strider.run_id=" + rid)
    assert client.get("calls:" + rid) == "1" and business_evidence(rid, client, sql) == evidence
    print("G2_EVIDENCE", json.dumps(dict(point=point, run=rid, epoch=final.owner_epoch, container=cid,
          status=final.status.value, exit_code=code, finished=finished, commits=evidence,
          receipt=bool(final.terminal_receipt), calls=1, active=0)))


@pytest.mark.parametrize("point", ["before_bind", "after_bind", "wrong_db", "expired", "stop"])
def test_docker_interrupted_binding(case, point):
    """控制连接指错库、绑定结果未知或报到前失权都不能运行真实容器内的工厂。"""
    rid = case.rid
    case.sup.activation_timeout_seconds = 2
    case.sup.spider_registry["demo"] = "tests.fixtures_worker_targets:counted_run_target"
    case.service.create_run_once(rid, "demo", {"output_file": "/tmp/started"}, "a" * 64)
    confirm = case.store.confirm_worker_activation
    original = case.backend._runner
    config = case.sup._extract_worker_store_config()
    if point == "wrong_db":
        config["db"] = 7
    ids = []

    def bind(*args, **kwargs):
        ids.append(kwargs["execution_ref"][7:])
        if point == "before_bind":
            raise ConnectionError(point)
        result = confirm(*args, **kwargs)
        assert result[1]
        if point == "after_bind":
            raise ConnectionError(point)
        return result

    def deliver(cmd, data, timeout):
        if cmd[1] == "exec":
            if point == "expired":
                case.expire()
            elif point == "stop":
                case.service.stop_run(rid)
        return original(cmd, data, timeout)

    with patch.object(case.store, "confirm_worker_activation", side_effect=bind), patch.object(
        case.sup, "_extract_worker_store_config", return_value=config,
    ), patch.object(case.backend, "_runner", side_effect=deliver):
        command = case.queue.consume()
        if point in {"before_bind", "after_bind"}:
            # 原主已登记待清理，随即消失。容器须自行退出，再由新主独立取证。
            with patch.object(case.sup, "_recover_docker", return_value=False) as recover, pytest.raises(
                ConnectionError, match=point,
            ):
                case.sup._handle_start(command)
            recover.assert_called_once()
            pending = case.get()
            assert pending.status == c.RunStatus.STOPPING and pending.termination_unverified
        else:
            assert case.sup._handle_start(command)
    cid, = ids
    assert docker("wait", cid) == "2"
    rec = case.get()
    assert rec.launch_pending == (point == "before_bind")
    assert rec.terminal_receipt is None and rec.worker_heartbeat_at is None and rec.exit_proof is None
    assert case.store.count_active_runs() == 1
    assert "/tmp/started" not in docker("diff", cid)
    case.expire()
    other = case.observer(case.reopen())
    assert other.reconcile_runs() == 1 and not other.reconcile_runs()
    final = case.get()
    assert final.exit_proof.matches(final) and final.exit_proof.exit_code == 2
    assert final.exit_proof.execution_ref == "docker:" + cid and final.terminal_receipt is None
    assert final.status == (c.RunStatus.FAILED if point in {"wrong_db", "expired"} else c.RunStatus.STOPPED)
    assert not case.store.count_active_runs()
    assert not docker("ps", "-aq", "--filter", "label=strider.run_id=" + rid)


@pytest.mark.parametrize("takeover", [False, True])
def test_docker_system_exit_has_no_invented_receipt(case, takeover):
    case.sup.spider_registry["demo"] = "tests.fixtures_worker_targets:exit_during_factory"
    case.service.create_run_once(case.rid, "demo", {}, "a" * 64)
    assert case.sup._handle_start(case.queue.consume())
    cid = case.get().execution_ref[7:]
    assert docker("wait", cid) == "2"
    assert case.get().worker_heartbeat_at and case.get().terminal_receipt is None
    if takeover:
        case.expire()
        assert case.observer(case.reopen()).reconcile_runs() == 1
    else:
        assert case.sup.reap_finished() == 1
    rec = case.get()
    assert rec.status == c.RunStatus.FAILED and rec.terminal_receipt is None
    assert rec.exit_proof.matches(rec) and rec.exit_proof.exit_code == 2
    assert not case.store.count_active_runs()
    assert not docker("ps", "-aq", "--filter", "label=strider.run_id=" + case.rid)
