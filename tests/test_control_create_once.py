"""Console F04 普通创建。通过原生 Redis 控制面验证真实发布、重入和 Worker 激活。"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Barrier
import time
from uuid import uuid4

import pytest
import redis

from test_review3_stage1_queue import queue_redis  # noqa: F401
from strider import control


DIGEST = "a" * 64
ROOT = Path(__file__).resolve().parents[1]


def service(client, namespace, *, ttl=None):
    return control.RunService(
        control.RedisRunStore(client, namespace, terminal_run_ttl_seconds=ttl),
        control.RedisCommandQueue(client, namespace),
        max_active_runs=1,
        allowed_spiders={"demo", "other"},
    )


@pytest.fixture
def runs(queue_redis):
    return service(queue_redis, "once_" + uuid4().hex)


@pytest.mark.parametrize("conflicting", [False, True])
def test_concurrent_creation_precedes_quota(runs, conflicting):
    params = {"ids": [2**60 + 1, [], {}], "enabled": True}
    gate = Barrier(8)

    def create(i):
        digest = "b" * 64 if conflicting and i % 2 else DIGEST
        gate.wait(timeout=10)
        try:
            return runs.create_run_once("same", "demo", params, digest)
        except control.RunIdentityConflictError:
            return None

    with ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(create, range(8)))
    accepted = [r for r in replies if r is not None]
    assert len(accepted) == (4 if conflicting else 8)
    assert sum(r.created for r in accepted) == 1
    stored = runs.get_run("same")
    assert runs.store.lookup_creation("same") == stored
    assert all(r.record == stored for r in accepted)
    assert stored.parameters == params and stored.created_at > 0
    assert control.AdminRunView(stored)["request_digest"] == stored.request_digest
    assert "request_digest" not in control.PublicRunView(stored)
    assert control.RunRecord.from_dict(json.loads(json.dumps(stored.to_internal_dict()))) == stored
    assert runs.list_runs() == [stored]
    assert runs.store.count_active_runs() == 1
    with pytest.raises(control.QuotaExceededError):
        runs.create_run_once("full", "demo", params, DIGEST)
    assert runs.get_run("full") is None
    assert runs.command_queue.stats() == control.CommandQueueStats(pending=1)
    cmd = runs.command_queue.consume()
    assert (cmd.run_id, cmd.action, cmd.command_id) == ("same", "start", "cmd_start_same")


def test_reentry_compares_canonical_parameters_and_spider(runs):
    first = runs.create_run_once("id", "demo", {"n": 1, "seq": [2, 3]}, DIGEST)
    second = runs.create_run_once("id", "demo", {"seq": [2, 3], "n": 1}, DIGEST)
    assert first.created and not second.created and first.record == second.record
    for spider, n, seq in [
        ("other", 1, [2, 3]), ("demo", True, [2, 3]), ("demo", 1.0, [2, 3]),
        ("demo", 1, [3, 2]),
    ]:
        with pytest.raises(control.RunIdentityConflictError):
            runs.create_run_once("id", spider, {"n": n, "seq": seq}, DIGEST)
    assert runs.get_run("id") == first.record
    assert runs.command_queue.stats() == control.CommandQueueStats(pending=1)


def test_lost_response_and_restarted_client(runs, monkeypatch):
    store = runs.store
    publish = store._script_create_and_publish

    def disconnect_after_execution(**kwargs):
        publish(**kwargs)
        store.redis_client.connection_pool.disconnect()
        raise redis.ConnectionError("丢弃已执行脚本的响应")

    monkeypatch.setattr(store, "_script_create_and_publish", disconnect_after_execution)
    with pytest.raises(control.RunCreationUnconfirmedError) as error:
        runs.create_run_once("response", "demo", {}, DIGEST)
    assert isinstance(error.value.__cause__, redis.ConnectionError)
    port = store.redis_client.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port, decode_responses=True) as client:
        retry = service(client, store.namespace)
        before = retry.get_run("response")
        assert before.request_digest == DIGEST
        result = retry.create_run_once("response", "demo", {}, DIGEST)
        assert not result.created and result.record == before
        assert retry.command_queue.stats() == control.CommandQueueStats(pending=1)


@pytest.mark.parametrize("run_id", ["job", "-job"])
def test_creator_exit_and_start_redelivery_activate_one_worker(runs, tmp_path, run_id):
    _execute_with_redelivery(runs, tmp_path, run_id)


def _execute_with_redelivery(runs, tmp_path, run_id):
    store, queue = runs.store, runs.command_queue
    output = tmp_path / "worker.json"
    params = {"output_file": str(output)}
    options = store.redis_client.connection_pool.connection_kwargs
    endpoint = {"unix_socket_path": options["path"]} if "path" in options else {
        "host": "127.0.0.1", "port": options["port"],
    }
    # 创建方在服务端完成后退出，不保留进程内对象或执行结果。
    code = """
import json, os, sys, redis
from strider.control import RedisCommandQueue, RedisRunStore, RunService
endpoint, namespace, params, digest, run_id = sys.argv[1:]
client = redis.Redis(**json.loads(endpoint))
service = RunService(RedisRunStore(client, namespace), RedisCommandQueue(client, namespace))
result = service.create_run_once(run_id, "demo", json.loads(params), digest)
os._exit(29 if result.created else 30)
"""
    proc = subprocess.run(
        [sys.executable, "-B", "-c", code, json.dumps(endpoint), store.namespace, json.dumps(params), DIGEST, run_id],
        cwd=ROOT, timeout=15,
    )
    assert proc.returncode == 29
    assert not runs.create_run_once(run_id, "demo", params, DIGEST).created
    first = queue.consume()
    assert first.run_id == run_id
    # 领取者在激活前中断，消息回收后由真实 Supervisor 接管。
    assert queue.reclaim_stale(visibility_timeout=0) == 1
    sup = control.WorkerSupervisor(
        store, queue, spider_registry={"demo": "tests.fixtures_worker_targets:counted_run_target"},
        python_executable=sys.executable, cwd=str(ROOT),
        env={"PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"},
    )
    try:
        assert sup.process_once()
        during = runs.create_run_once(run_id, "demo", params, DIGEST)
        assert not during.created and during.record.owner_epoch == 1
        assert not queue.ack(first.command_id, receipt_token=first.receipt_token)
        assert sup._handle_start(first)
        deadline = time.monotonic() + 10
        while not runs.get_run(run_id).status.is_terminal:
            assert time.monotonic() < deadline
            sup.process_once()
        terminal = runs.get_run(run_id)
        assert terminal.status == control.RunStatus.SUCCEEDED
        assert terminal.terminal_receipt["exit_code"] == 0
        assert terminal.owner_epoch == 1 and terminal.request_digest == DIGEST
        repeated = runs.create_run_once(run_id, "demo", params, DIGEST)
        assert not repeated.created and repeated.record == terminal
        assert not sup.process_once()
        [written] = [json.loads(line) for line in output.read_text().splitlines()]
        assert written["run_id"] == run_id and written["pid"] != os.getpid()
        assert store.count_active_runs() == 0 and queue.stats() == control.CommandQueueStats()
    finally:
        sup.stop()


def test_expired_record_cannot_be_recreated_after_index_and_ack_cleanup(queue_redis):
    namespace = "expire_" + uuid4().hex
    runs = service(queue_redis, namespace, ttl=0.04)
    runs.create_run_once("old", "demo", {}, DIGEST)
    cmd = runs.command_queue.consume()
    assert runs.command_queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
    _, changed = runs.store.transition(
        "old", expected_statuses=(control.RunStatus.QUEUED,),
        updater=lambda r: setattr(r, "status", control.RunStatus.STOPPED),
    )
    assert changed
    deadline = time.monotonic() + 3
    while runs.get_run("old") is not None:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert runs.list_runs() == []
    with pytest.raises(control.RunCreationUnconfirmedError):
        runs.store.lookup_creation("old")
    queue_redis.zrem(runs.command_queue._acked_key, cmd.command_id)
    with pytest.raises(control.RunCreationUnconfirmedError):
        service(queue_redis, namespace).create_run_once("old", "demo", {}, DIGEST)
    assert runs.get_run("old") is None and not runs.command_queue.stats().pending
    assert runs.create_run_once("fresh", "demo", {}, DIGEST).created


@pytest.mark.parametrize("history", ["legacy", "active_command", "acked_command", "wrong_queue_type"])
def test_unverifiable_creation_never_inserts_or_republishes(runs, history):
    queue, store = runs.command_queue, runs.store
    if history == "legacy":
        store.create_run_record(control.RunRecord("old", "demo"))
    elif history == "wrong_queue_type":
        # 如果只依赖 Lua 串行执行，最后一步 RPUSH 报错会留下无命令的记录。
        store.redis_client.set(queue._key, "invalid")
    else:
        queue.publish(control.RunCommand("old", "start", "cmd_start_old"))
        if history == "acked_command":
            cmd = queue.consume()
            assert queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
    before = runs.get_run("old")
    with pytest.raises(control.RunCreationUnconfirmedError):
        runs.create_run_once("old", "demo", {}, DIGEST)
    assert runs.get_run("old") == before
    assert store.count_active_runs() == (1 if history == "legacy" else 0)
    if history != "wrong_queue_type":
        assert queue.stats().pending == (1 if history == "active_command" else 0)


@pytest.mark.parametrize("write", [
    'redis.call("HSET", cmd_meta_key, command_id, cjson.encode(meta_obj))',
    'redis.call("RPUSH", cmd_ready_key, command_id)',
    'redis.call("SET", run_key, encoded)',
])
def test_script_write_error_never_confirms_a_queued_run(runs, monkeypatch, write):
    from strider.control.store import _RUN_CREATE_AND_PUBLISH_LUA

    # 注入服务端中断，保留先前写入以检查脚本的恢复行为。
    assert write in _RUN_CREATE_AND_PUBLISH_LUA
    script = _RUN_CREATE_AND_PUBLISH_LUA.replace(write, 'error("interrupted write")')
    client = runs.store.redis_client
    queue = runs.command_queue
    assert queue.publish(control.RunCommand("other", "stop", "prior"))
    with monkeypatch.context() as patch:
        patch.setattr(runs.store, "_script_create_and_publish", client.register_script(script))
        with pytest.raises(control.RunCreationUnconfirmedError):
            runs.create_run_once("pending", "demo", {}, DIGEST)
    with pytest.raises(control.RunCreationUnconfirmedError):
        runs.create_run_once("pending", "demo", {}, DIGEST)
    assert runs.get_run("pending") is None and runs.store.count_active_runs() == 0
    assert queue.stats() == control.CommandQueueStats(pending=1)
    assert queue.consume().command_id == "prior"
    assert queue.get_command_status("cmd_start_pending") is None
    assert not client.hexists(queue._payload_key, "cmd_start_pending")
    assert runs.create_run_once("next", "demo", {}, DIGEST).created


@pytest.mark.parametrize(("field", "bad"), [
    ("request_digest", None), ("parameters_json", None), ("parameters_json", True),
    ("parameters_json", {"n": 1}), ("parameters_json", "[]"),
])
def test_unverifiable_persisted_identity_is_not_repaired(runs, field, bad):
    runs.create_run_once("frozen", "demo", {}, DIGEST)
    key = runs.store._run_key("frozen")
    client = runs.store.redis_client
    row = json.loads(client.get(key))
    if bad is None:
        del row[field]
    else:
        row[field] = bad
    client.set(key, json.dumps(row))
    before = client.get(key)
    with pytest.raises(control.RunCreationUnconfirmedError):
        runs.create_run_once("frozen", "demo", {}, DIGEST)
    assert client.get(key) == before and runs.command_queue.stats().pending == 1


@pytest.mark.parametrize("options, error", [
    ({"previous_control_run_id": "unknown"}, control.RecoveryRejectedError),
    ({"recovery_plan": {}}, control.RecoveryRejectedError),
    ({"cooperation": {}}, ValueError),
    ({"spider_name": "not_registered"}, control.UnknownSpiderError),
    ({"run_id": "old_e1"}, ValueError),
    ({"run_id": " "}, ValueError),
    ({"run_id": "r" * 65}, ValueError),
    ({"request_digest": ""}, ValueError),
    ({"request_digest": None}, ValueError),
    ({"request_digest": "x" * 65}, ValueError),
    ({"parameters": {"x": float("nan")}}, ValueError),
])
def test_invalid_request_rejected_before_start(runs, options, error):
    inputs = dict(run_id="id", spider_name="demo", parameters={}, request_digest=DIGEST)
    with pytest.raises(error):
        runs.create_run_once(**{**inputs, **options})
    assert runs.list_runs() == [] and runs.command_queue.stats() == control.CommandQueueStats()


def test_no_nonatomic_fallback(runs):
    for store, queue in [
        (control.InMemoryRunStore(), control.InMemoryCommandQueue()),
        (runs.store, control.RedisCommandQueue(runs.store.redis_client, "different")),
    ]:
        with pytest.raises(ValueError):
            control.RunService(store, queue).create_run_once("id", "demo", {}, DIGEST)
        assert store.get("id") is None and queue.stats() == control.CommandQueueStats()


def test_empty_lookup_cannot_prove_unpublished_after_control_rollback(tmp_path):
    """执行后回档与调用前中断可见同一个空控制视图，外部输出已经发生。"""
    import shutil

    from test_diagnostics_inventory import local_redis

    before = tmp_path / "before"
    before.mkdir()
    namespace = "rollback_" + uuid4().hex
    with local_redis(tmp_path) as client:
        runs = service(client, namespace)
        assert client.save()
        shutil.copyfile(tmp_path / "dump.rdb", before / "dump.rdb")
        assert runs.get_run("job") is None and runs.command_queue.stats() == control.CommandQueueStats()
        _execute_with_redelivery(runs, tmp_path, "job")
        assert runs.get_run("job").status == control.RunStatus.SUCCEEDED
    with local_redis(before) as client:
        restored = service(client, namespace)
        assert restored.store.lookup_creation("job") is None
        assert restored.get_run("job") is None and restored.command_queue.stats() == control.CommandQueueStats()
        assert len((tmp_path / "worker.json").read_text().splitlines()) == 1
