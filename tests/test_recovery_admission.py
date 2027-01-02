"""首次报到中断、见证失联及回退时的跨库恢复。"""

import json
import multiprocessing
import os
import sqlite3
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from strider.queue.redis_lease import RedisLeaseQueue
from test_checkpoint_publication import files
from test_control_recovery import activate, fail_after_activation
from test_cross_redis_authority import business  # noqa: F401
from test_diagnostics_inventory import local_redis
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_floor import open_old_envelope, service
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import pinned
from test_redis_external_history import rewind_pair, start, stream_for, with_history
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


def interrupt_begin(store, rid, patch, phase):
    commit = store._commit_watched

    def crash(*args):
        if phase == "after":
            assert commit(*args)[0] in (b"ok", "ok")
        raise TimeoutError

    patch.setattr(store, "_commit_watched", crash)
    with pytest.raises(TimeoutError):
        store._begin_local_worker(rid, "current", 1, 123)


@pytest.mark.parametrize("phase", ["before", "after", "rollback"])
@pytest.mark.parametrize("event", ["heartbeat", "bind"])
def test_incomplete_admission_has_no_execution_rights(claimed, queue_redis, business, monkeypatch, phase, event):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    if phase == "rollback":
        restore = snapshot(queue_redis, store._prefix)
        assert store._begin_local_worker(rid, "current", 1, 123)
        restore()
    else:
        with monkeypatch.context() as patch:
            interrupt_begin(store, rid, patch, phase)
    assert not store._begin_local_worker(rid, "current", 1, 123)
    if event == "heartbeat":
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    else:
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(service(store), store.get(rid), [], business=business):
                pytest.fail("首次报到未完成便已允许业务绑定")


def unavailable(*args, **kwargs):
    raise redis.ConnectionError("见证不可达")


def test_missing_witness_cannot_prevent_supervision_and_exit(claimed, witness, monkeypatch):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    rec = store.get(rid)
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        current, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed and current.status == control.RunStatus.STOPPING
        proof = control.LocalExitProof(
            rid, 1, "host", "sup", rec.execution_ref, 1, "local_process.poll", store.server_time(), 123, 1.0,
        )
        with pytest.raises((redis.ConnectionError, control.RecoveryRejectedError)):
            store.record_exit_proof(proof)
        assert store.get(rid).exit_proof == proof
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)


@pytest.mark.parametrize("failover", [False, True])
@pytest.mark.parametrize("damage", ["missing", "conflict"])
def test_stop_missing_prepare_interrupts_last_bind(queue_redis, business, witness, monkeypatch, failover, damage):
    from test_redis_continuity import interrupted, repromote

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    prior, queue = interrupted(runs, business)
    if failover:
        repromote(business, queue_redis)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, rid, queue)
    active = activate(runs, pinned(runs, prior, rid, queue, token).record)
    q = RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=business)
    key = runs.store._run_key(active.run_id)
    before = business.get(q.key_seed_owner)
    assert before.startswith("!")
    execute = redis_lease._commit_queued
    calls = []

    def intercept(pipe, *args, **kwargs):
        if pipe.watching and pipe.connection_pool is business.connection_pool:
            calls.append(True)
            row = json.loads(queue_redis.get(key))
            assert row["seed_binding"][1]
            if damage == "missing":
                row.pop("seed_binding")
            else:
                row["seed_dataset"] = uuid4().hex
                prior = json.loads(row["seed_binding"][0])
                prior[1] = row["seed_dataset"]
                row["seed_binding"] = [json.dumps(prior), ""]
            queue_redis.set(key, json.dumps(row))
            with pytest.raises(control.RecoveryRejectedError):
                runs.stop_run(active.run_id, recovery_queue=q)
        return execute(pipe, *args, **kwargs)

    monkeypatch.setattr(redis_lease, "_commit_queued", intercept)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("STOP 后不能完成业务绑定")
    assert calls == [True]
    assert business.get(q.key_seed_owner) == before


@pytest.fixture(scope="module")
def registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("registry")) as client:
        yield client


@pytest.fixture(scope="module")
def guard(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("guard")) as client:
        yield client


@pytest.fixture(scope="module")
def fence(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("fence")) as client:
        yield client


@pytest.fixture(scope="module")
def root_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("receipt_root")) as client:
        yield client


@pytest.fixture(scope="module")
def commit_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("receipt_commit")) as client:
        yield client


@pytest.fixture(scope="module")
def decision_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("receipt_decision")) as client:
        yield client


@pytest.fixture(scope="module")
def decision_log_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("decision_log_registry")) as client:
        yield client


@pytest.fixture(scope="module")
def audit_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("audit_registry")) as client:
        yield client


@pytest.fixture(scope="module")
def publication_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("publication_registry")) as client:
        yield client


@pytest.fixture(scope="module")
def publication_log_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("publication_log_registry")) as client:
        yield client


@pytest.fixture(scope="module")
def trusted_position_log_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("trusted_position_log_registry")) as client:
        yield client


@pytest.fixture(scope="module")
def trusted_position_registry(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("trusted_position_registry")) as client:
        yield client


def logged(paths, *, create=False, minimum=None, registry=None, archive=None, guard=None, journal=None,
           fence=None, fence_log=None, root=None, root_log=None, commit=None, commit_log=None, decision=None, decision_log=None,
           decision_log_registry=None, audit_log=None, audit=None, audit_registry_log=None, publisher=None, publication_log=None,
           publication_log_registry=None, trusted_position=None, trusted_position_registry=None,
           trusted_position_log=None, trusted_position_log_registry=None):
    path, anchor, published, floor, receipts = paths
    options = dict(anchor_path=anchor, checkpoint_path=published, floor_path=floor,
                   receipt_log_path=receipts, receipt_registry=registry, receipt_archive_path=archive,
                   receipt_guard=guard, receipt_intent_log_path=journal, receipt_fence=fence,
                   receipt_fence_log_path=fence_log, receipt_root=root, receipt_root_log_path=root_log,
                   receipt_commit_registry=commit, receipt_commit_log_path=commit_log,
                   receipt_decision_registry=decision, receipt_decision_log_path=decision_log,
                   receipt_decision_log_registry=decision_log_registry, receipt_audit_log_path=audit_log,
                   receipt_audit_registry=audit, receipt_audit_registry_log_path=audit_registry_log,
                   receipt_publication_registry=publisher, receipt_publication_log_path=publication_log,
                   receipt_publication_log_registry=publication_log_registry, trusted_position_path=trusted_position,
                   trusted_position_registry=trusted_position_registry, trusted_position_log_path=trusted_position_log,
                   trusted_position_log_registry=trusted_position_log_registry)
    if create:
        return control.RecoveryHistory.create(path, **options)
    return control.RecoveryHistory(path, **options, minimum_checkpoint=minimum)


def locations(folder):
    return (*files(folder), folder / "floor.db", folder / "external.receipts")


def copy_files(paths, folder):
    folder.mkdir()
    target = locations(folder)
    for src, dst in zip(paths, target):
        dst.write_bytes(src.read_bytes())
    return target


@pytest.mark.parametrize("online", [False, True])
def test_unpublished_copy_only_advances_the_shared_floor_when_online(tmp_path, monkeypatch, online):
    paths = locations(tmp_path)
    current = logged(paths, create=True)
    current.bind_witness()
    current.advance("first", *step("", "start"))
    before = current.checkpoint()
    replica = copy_files(paths, tmp_path / "replica")
    other = logged(replica)
    if online:
        other.bind_witness()
    sync = os.fsync

    def fail_after_sync(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), replica[-1].stat()):
            raise OSError("副本回执同步结果未知")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail_after_sync)
        with pytest.raises(control.RecoveryRejectedError):
            other.advance("second", *step("", "update"))
    if online:
        with pytest.raises(control.RecoveryRejectedError):
            current.checkpoint()
    else:
        assert current.checkpoint() == before
    for src, dst in zip(paths, replica):
        dst.write_bytes(src.read_bytes())
    with pytest.raises(control.RecoveryRejectedError):
        logged(replica)


def crash_during_commit(paths, phase):
    from strider.control import history

    log = logged(paths)
    insert = log._insert
    append = history._append_receipt

    def exit_sql(db, *row):
        insert(db, *row)
        if phase == "rollback":
            db.set_authorizer(lambda action, arg, *_: sqlite3.SQLITE_DENY
                              if action == sqlite3.SQLITE_TRANSACTION and arg == "COMMIT" else sqlite3.SQLITE_OK)
        else:
            for schema in ("main", "guard", "published", "trusted"):
                db.execute(f"PRAGMA {schema}.cache_size=2")
                db.execute(f"CREATE TABLE {schema}.spill (data BLOB)")
                db.execute(f"INSERT INTO {schema}.spill VALUES (zeroblob(65536))")
            os._exit(80)

    def interrupted(stream, receipt):
        if phase == "submitted":
            os._exit(81)
        if phase == "partial":
            stream.write(bytes.fromhex(receipt)[:17])
            stream.flush()
            os._exit(82)
        append(stream, receipt)
        os._exit(83)

    if phase in ("uncommitted", "rollback"):
        log._insert = exit_sql
    history._append_receipt = interrupted
    if phase == "rollback":
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("next", *step("", "stop"))
        os._exit(84)
    log.advance("next", *step("", "stop"))


@pytest.mark.parametrize("phase,code", [
    ("uncommitted", 80), ("submitted", 81), ("partial", 82), ("durable", 83), ("rollback", 84),
])
def test_atomic_history_and_external_receipt_recovery(tmp_path, phase, code):
    paths = locations(tmp_path)
    log = logged(paths, create=True)
    log.advance("first", *step("", "start"))
    before = log.checkpoint()
    initial = paths[-1].read_bytes()
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=crash_during_commit, args=(paths, phase))], code)
    if phase == "partial":
        with pytest.raises(control.RecoveryRejectedError, match="回执日志"):
            logged(paths, minimum=before)
        assert len(paths[-1].read_bytes()) == len(initial) + 17
        return
    restarted = logged(paths, minimum=before)
    assert bool(restarted.head("next")) == (phase in ("submitted", "durable"))
    restarted.advance("next", *step("", "stop"))
    assert json.loads(restarted.checkpoint())[2][0] == 2
    assert len(paths[-1].read_bytes()) == len(initial) + 32


@pytest.mark.parametrize("fault", ["floor", "fork", "missing", "partial", "earlier", "mismatch", "omit"])
def test_independent_receipts_reject_a_fork_or_downgrade(tmp_path, fault):
    paths = locations(tmp_path)
    log = logged(paths, create=True)
    log.advance("a", *step("", "start"))
    old = log.checkpoint()
    other = copy_files(paths, tmp_path / "other")
    branch = logged(other)
    branch.advance("b", *step("", "other"))
    log.advance("b", *step("", "current"))
    if fault == "omit":
        with pytest.raises(control.RecoveryRejectedError):
            control.RecoveryHistory(paths[0], anchor_path=paths[1], checkpoint_path=paths[2], floor_path=paths[3])
        return
    if fault == "floor":
        paths[3].write_bytes(other[3].read_bytes())
    elif fault == "fork":
        paths = (*other[:-1], paths[-1])
    elif fault == "missing":
        paths[-1].unlink()
    elif fault == "partial":
        paths[-1].write_bytes(paths[-1].read_bytes()[:-1])
    elif fault == "earlier":
        paths[-1].write_bytes(paths[-1].read_bytes()[:-64])
    else:
        paths[-1].write_bytes(other[-1].read_bytes())
    before = paths[-1].read_bytes() if paths[-1].exists() else None
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, minimum=old)
    assert (paths[-1].read_bytes() if paths[-1].exists() else None) == before


def advance_position(paths, position):
    log = logged(paths, trusted_position=position)
    log.advance("second", *step("", "next"))


def position_history(paths, position, count):
    log = logged(paths, create=True, trusted_position=position)
    # 一次准备跨块的历史，避免为每个测试位置分别执行持久同步。
    with log._files.transaction(write=True) as db:
        for number in range(count):
            log._insert(db, str(number), 1, *step("", str(number)))
        prefix = b"".join(bytes.fromhex(row[0]) for row in db.execute("SELECT receipt FROM history ORDER BY serial"))
    for path in (position, paths[-1]):
        path.write_bytes(path.read_bytes() + prefix)
    return logged(paths, trusted_position=position)


@pytest.mark.parametrize("count", [1, 1024])
def test_verified_position_survives_interruption_in_next_log(tmp_path, monkeypatch, count):
    from strider.control.history import _ReceiptFile

    paths, position = locations(tmp_path), tmp_path / "position"
    log = position_history(paths, position, count)
    before = {path: path.read_bytes() for path in (*paths, position)}
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=advance_position, args=(paths, position))], 0)
    verify = _ReceiptFile.verify
    checked = []

    def interrupt(file, block):
        if file.path == paths[-1] and checked:
            raise KeyboardInterrupt
        verify(file, block)
        if file.path == position and file.stream.tell() == position.stat().st_size:
            checked.append(file.path)

    with monkeypatch.context() as patch:
        patch.setattr(_ReceiptFile, "verify", interrupt)
        with pytest.raises(KeyboardInterrupt):
            log.head("second")
    for path, data in before.items():
        path.write_bytes(data)
    with pytest.raises(control.RecoveryRejectedError):
        log.head("second")


def test_receipt_logs_compare_the_entire_prefix_across_blocks(tmp_path):
    paths = locations(tmp_path)
    position = tmp_path / "position"
    recovered = position_history(paths, position, 1025)
    recovered.advance("more", *step("", "next"))
    assert position.read_bytes()[-32:] == paths[-1].read_bytes()[-32:]
    for path, distance in ((position, 1026), (paths[-1], 2)):
        original = path.read_bytes()
        changed = bytearray(original)
        changed[-32 * distance] ^= 1
        path.write_bytes(changed)
        with pytest.raises(control.RecoveryRejectedError, match="分叉"):
            recovered.checkpoint()
        path.write_bytes(original)
    assert recovered.head("more") == step("", "next")[-1]


@pytest.mark.parametrize("damage", ["split", "invalid", "deleted"])
def test_changed_log_requires_complete_sqlite_receipts(tmp_path, damage):
    paths = locations(tmp_path)
    log = logged(paths, create=True)
    for name in "abcd":
        log.advance(name, *step("", name))
    # 边界和最后一项未变。等长重放日志使旧文件版本失效，不能把多条回执拼成一条比较。
    saved = paths[-1].read_bytes()
    paths[-1].write_bytes(saved)
    with sqlite3.connect(paths[0]) as db:
        if damage == "split":
            first, second = db.execute("SELECT receipt FROM history ORDER BY serial LIMIT 2").fetchall()
            db.execute("UPDATE history SET receipt=? WHERE serial=1", (first[0][:-2],))
            db.execute("UPDATE history SET receipt=? WHERE serial=2", (first[0][-2:] + second[0],))
        elif damage == "invalid":
            db.execute("UPDATE history SET receipt='invalid' WHERE serial=1")
        else:
            db.execute("DELETE FROM history WHERE serial=1")
    with pytest.raises(control.RecoveryRejectedError):
        log.head("d")
    assert paths[-1].read_bytes() == saved


def publish_branch(paths, name, barrier, result):
    log = logged(paths)
    barrier.wait(timeout=10)
    try:
        log.advance(name, *step("", name))
        result.put(name)
    except control.RecoveryRejectedError:
        result.put(None)


def test_two_processes_cannot_publish_branches_at_one_serial(tmp_path):
    paths = locations(tmp_path)
    logged(paths, create=True).advance("root", *step("", "root"))
    replica = (*copy_files(paths, tmp_path / "fork")[:-1], paths[-1])
    ctx = multiprocessing.get_context("spawn")
    gate, result = ctx.Barrier(2), ctx.Queue()
    run_children([ctx.Process(target=publish_branch, args=(p, name, gate, result))
                  for p, name in ((paths, "a"), (replica, "b"))], 0)
    successes = [result.get(timeout=5) for _ in range(2)]
    result.close()
    assert successes.count(None) == 1
    winner, = filter(None, successes)
    valid, invalid = (paths, replica) if winner == "a" else (replica, paths)
    assert logged(valid).head(winner)
    with pytest.raises(control.RecoveryRejectedError):
        logged(invalid)


# 从普通回执向外逐级配置，子进程必须独立地从本地环境取得相同配置。
RECEIPT_LAYERS = (
    ("registered", "registry", "registry", "REGISTRY_URL"),
    ("archived", "archive", None, "ARCHIVE_PATH"),
    ("guarded", "guard", "guard", "GUARD_URL"),
    ("journaled", "journal", None, "INTENT_LOG_PATH"),
    ("fenced", "fence", "fence", "FENCE_URL"),
    ("recorded", "fence_log", None, "FENCE_LOG_PATH"),
    ("rooted", "root", "root_registry", "ROOT_URL"),
    ("committed", "root_log", None, "ROOT_LOG_PATH"),
    ("indexed", "commit", "commit_registry", "COMMIT_URL"),
    ("attested", "commit_log", None, "COMMIT_LOG_PATH"),
    ("decided", "decision", "decision_registry", "DECISION_URL"),
    ("decisions", "decision_log", None, "DECISION_LOG_PATH"),
    ("arbitrated", "decision_log_registry", "decision_log_registry", "DECISION_LOG_REGISTRY_URL"),
    ("audited", "audit_log", None, "AUDIT_LOG_PATH"),
    ("certified", "audit", "audit_registry", "AUDIT_REGISTRY_URL"),
    ("audit_logged", "audit_registry_log", None, "AUDIT_REGISTRY_LOG_PATH"),
    ("published", "publisher", "publication_registry", "PUBLICATION_REGISTRY_URL"),
    ("publication_logged", "publication_log", None, "PUBLICATION_LOG_PATH"),
    ("publication_registered", "publication_log_registry", "publication_log_registry", "PUBLICATION_LOG_REGISTRY_URL"),
    ("positioned", "trusted_position", None, "TRUSTED_POSITION_PATH"),
    ("position_registered", "trusted_position_registry", "trusted_position_registry", "TRUSTED_POSITION_REGISTRY_URL"),
    ("position_logged", "trusted_position_log", None, "TRUSTED_POSITION_LOG_PATH"),
    ("position_log_registered", "trusted_position_log_registry", "trusted_position_log_registry",
     "TRUSTED_POSITION_LOG_REGISTRY_URL"),
)


def create_receipts(tmp_path, request, monkeypatch, mode):
    paths = locations(tmp_path)
    if mode in ("checkpoint_only", "position_only", "registered_position_only", "grouped_floors"):
        main, _, checkpoint, _, _ = paths
        config = {}
        if mode != "checkpoint_only":
            position = tmp_path / "position"
            config["trusted_position_path"] = position
            monkeypatch.setenv("STRIDER_RECOVERY_TRUSTED_POSITION_PATH", str(position))
        if mode == "grouped_floors":
            config["floor_path"] = tuple(tmp_path / f"floor-{i}.db" for i in range(3))
            monkeypatch.setenv("STRIDER_RECOVERY_FLOOR_PATHS", json.dumps(list(map(str, config["floor_path"]))))
        if mode in ("registered_position_only", "grouped_floors"):
            client = request.getfixturevalue("trusted_position_registry")
            config["trusted_position_registry"] = client
            monkeypatch.setenv("STRIDER_RECOVERY_TRUSTED_POSITION_REGISTRY_URL",
                               "unix://" + client.connection_pool.connection_kwargs["path"])
        return (main, None, checkpoint), control.RecoveryHistory.create(main, checkpoint_path=checkpoint, **config)
    options = {}
    if mode != "logged":
        for level, name, fixture, key in RECEIPT_LAYERS:
            if fixture:
                client = request.getfixturevalue(fixture)
                options[name] = client
                value = "unix://" + client.connection_pool.connection_kwargs["path"]
            else:
                options[name] = tmp_path / name
                value = str(options[name])
            prefix = "STRIDER_RECOVERY_" if key.startswith("TRUSTED_POSITION_") else "STRIDER_RECOVERY_RECEIPT_"
            monkeypatch.setenv(prefix + key, value)
            if level == mode:
                break
        else:
            raise AssertionError(mode)
    return paths, logged(paths, create=True, **options)


@pytest.mark.parametrize("action", ["admit", "stop", "dispute"])
@pytest.mark.parametrize("mode", [
    "checkpoint_only", "position_only", "registered_position_only", "grouped_floors",
    "logged", "registered", "archived", "guarded", "journaled", "fenced", "recorded", "rooted", "committed", "indexed",
    "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered", "positioned", "position_registered", "position_logged", "position_log_registered",
], ids=[
    "checkpoint_only", "position_only", "registered_position_only", "grouped_floors",
    "four_files", "five_files", "registry_and_five_files", "four_db_six_files", "five_db_six_files",
    "five_db_seven_files", "six_db_seven_files", "six_db_eight_files", "seven_db_eight_files", "seven_db_nine_files",
    "eight_db_nine_files", "eight_db_ten_files", "nine_db_ten_files", "nine_db_eleven_files", "ten_db_eleven_files", "ten_db_twelve_files",
    "eleven_db_twelve_files", "eleven_db_thirteen_files", "twelve_db_thirteen_files", "twelve_db_fourteen_files", "thirteen_db_fourteen_files", "thirteen_db_fifteen_files", "fourteen_db_fifteen_files", "fourteen_db_sixteen_files",
])
def test_cold_replay_in_a_fresh_worker(queue_redis, business, witness, tmp_path, monkeypatch, action, mode, request):
    from strider.control.worker_entry import connect_worker_store

    paths, log = create_receipts(tmp_path, request, monkeypatch, mode)
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    oldest = snapshot(witness, runs.store._prefix)
    if action == "dispute":
        for _ in range(2):
            with stream_for(runs, active, [], business=business) as (_, q):
                assert business.zcard(q.key_ready) == 1
            fail_after_activation(runs, active)
            successor = uuid4().hex
            token = runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
            active = activate(runs, pinned(runs, active.run_id, successor, q, token).record)
    rid = active.run_id
    cfg = dict(type="redis", namespace=runs.store.namespace, host="127.0.0.1",
               port=queue_redis.connection_pool.connection_kwargs["port"],
               recovery_history_checkpoint=log.worker_checkpoint())
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", "unix://" + witness.connection_pool.connection_kwargs["path"])
    for name, path in zip(("HISTORY", "ANCHOR", "CHECKPOINT", "FLOOR", "RECEIPT_LOG"), paths):
        if path is not None:
            monkeypatch.setenv(f"STRIDER_RECOVERY_{name}_PATH", str(path))
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_CHECKPOINT", log.checkpoint())
    with stream_for(runs, active, [], business=business) as (_, q):
        store, resources = connect_worker_store(cfg)
        with resources:
            assert store.get(rid) == runs.store.get(rid)
        # 只保留最外一份证据。旧信封、其余位置和文件全部恢复到同一时刻。
        files = [*paths, log._files.archive, log._files.journal, log._files.fence_log, log._files.root_log,
                 log._files.commit_log, log._files.decision_log, log._files.audit_log, log._files.audit_registry_log,
                 log._files.publication_log, log._files.trusted_position, log._files.trusted_position_log]
        if mode == "grouped_floors":
            files.extend(log._files.floor)
        before = {p: p.read_bytes() for p in files if p}
        positions = {step.registry: step.registry.client.get(step.registry.key) for step in log._steps if step.registry}
        survivor = (log._steps[0].registry if log._steps else None) or next(reversed(before))
        if mode == "grouped_floors":
            assert len(before) == 6 and len(positions) == 1
            # 连同唯一裁决库一起回退，仅独立保留中间这份下限。
            survivor = log._files.floor[1]
        if mode == "checkpoint_only":
            assert len(before) == 2 and not positions and survivor == log._files.published
        if mode == "position_only":
            assert len(before) == 3 and not positions and survivor == log._files.trusted_position
        if mode == "registered_position_only":
            assert len(before) == 3 and len(positions) == 1 and survivor is log._trusted_position_registry
        if mode == "decided":
            assert len(before) == 10 and len(positions) == 6 and survivor is log._decision
        if mode == "decisions":
            assert len(before) == 11 and len(positions) == 6 and survivor == log._files.decision_log
        if mode == "arbitrated":
            assert len(before) == 11 and len(positions) == 7 and survivor is log._decision_log_registry
        if mode == "audited":
            assert len(before) == 12 and len(positions) == 7 and survivor == log._files.audit_log
        if mode == "certified":
            assert len(before) == 12 and len(positions) == 8 and survivor is log._audit
        if mode == "audit_logged":
            assert len(before) == 13 and len(positions) == 8 and survivor == log._files.audit_registry_log
        if mode == "published":
            assert len(before) == 13 and len(positions) == 9 and survivor is log._publisher
        if mode == "publication_logged":
            assert len(before) == 14 and len(positions) == 9 and survivor == log._files.publication_log
        if mode == "publication_registered":
            assert len(before) == 14 and len(positions) == 10 and survivor is log._publication_log_registry
        if mode == "positioned":
            assert len(before) == 15 and len(positions) == 10 and survivor == log._files.trusted_position
        if mode == "position_registered":
            assert len(before) == 15 and len(positions) == 11 and survivor is log._trusted_position_registry
        if mode == "position_logged":
            assert len(before) == 16 and len(positions) == 11 and survivor == log._files.trusted_position_log
        if mode == "position_log_registered":
            assert len(before) == 16 and len(positions) == 12 and survivor is log._trusted_position_log_registry
        restore = snapshot(queue_redis, runs.store._prefix)
        rewind = rewind_pair(runs, q, business, witness)
        if action == "admit":
            assert runs.store._begin_local_worker(rid, "current", 1, 123)
        elif action == "dispute":
            oldest()
            with pytest.raises(control.RecoveryRejectedError, match="撤销证据"):
                runs.stop_run(rid, recovery_queue=q)
        else:
            assert runs.stop_run(rid, recovery_queue=q).status == control.RunStatus.STOPPING
        rewind()
        restore()
    for path, old in before.items():
        if path != survivor:
            path.write_bytes(old)
        else:
            assert path.read_bytes() != old
            before[path] = path.read_bytes()
    for reg, old in positions.items():
        latest = reg.client.get(reg.key)
        assert latest != old
        if reg != survivor:
            reg.client.set(reg.key, old)
        else:
            positions[reg] = latest
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=open_old_envelope, args=(cfg, rid))], 0)
    assert all(path.read_bytes() == saved for path, saved in before.items())
    assert all(reg.client.get(reg.key) == saved for reg, saved in positions.items())


@pytest.mark.parametrize("event", ["renew_before", "renew_after", "heartbeat_after"])
def test_admission_is_checked_at_control_commit(claimed, queue_redis, monkeypatch, event):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    rewind = snapshot(queue_redis, store._prefix)
    if event != "renew_before":
        assert store._begin_local_worker(rid, "current", 1, 123)
    verify = store._live_witness
    seen = []

    def race(rec, action, *args, **kwargs):
        if action not in ("check", "supervise"):
            return verify(rec, action, *args, **kwargs)
        seen.append(action)
        if len(seen) == 1 and event == "renew_before":
            assert store._begin_local_worker(rid, "current", 1, 123)
        result = verify(rec, action, *args, **kwargs)
        if len(seen) == 1 and event != "renew_before":
            rewind()
        return result

    monkeypatch.setattr(store, "_live_witness", race)
    if event == "heartbeat_after":
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at is None
    else:
        rec, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed
        assert rec.status == (control.RunStatus.RUNNING if event == "renew_before" else control.RunStatus.STOPPING)
    assert seen == (["check"] if event == "heartbeat_after" else ["supervise"]) * 2


@pytest.mark.parametrize("route", ["release", "reconcile", "transition"])
@pytest.mark.parametrize("fault", ["unavailable", "rewound"])
def test_unconfirmed_witness_cannot_publish_success(queue_redis, business, witness, monkeypatch, route, fault):
    from test_control_recovery import root_request
    from test_cross_redis_authority import expire
    from test_redis_failover import proof, terminal

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    assert store._begin_local_worker(rid, "current", 1, 123)
    before = snapshot(witness, store._prefix)
    assert store.renew_owner(rid, "sup", 1, 30)[1]
    with stream_for(service(store), store.get(rid), [], business=business) as (executor, queue):
        stream = executor.recovery_stream
        assert stream.enqueue(root_request("b"), 2)
        stream.finish()
        for lease in queue.claim("consumer", count=2):
            assert queue.ack(lease.request_id, lease.lease_token)
        stream.verify_completion()
        assert terminal(store, rid)[1]
    assert store.record_exit_proof(proof(store, rid))[1]
    if route == "reconcile":
        expire(store, rid)
    saved = store.get(rid)

    def finalize():
        if route == "transition":
            return store.transition(
                rid, expected_statuses=None, updater=lambda row: setattr(row, "status", control.RunStatus.SUCCEEDED),
            )
        if route == "release":
            return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        return store.reconcile_expired_run(rid, expected_owner_epoch=1)

    restore = snapshot(witness, store._prefix)
    with monkeypatch.context() as patch:
        if fault == "unavailable":
            patch.setattr(witness, "eval", unavailable)
        else:
            before()
        with pytest.raises((redis.ConnectionError, control.RecoveryRejectedError)):
            finalize()
    assert store.get(rid) == saved and store.count_active_runs() == 1
    restore()
    released, ok = finalize()
    assert ok and released.status == control.RunStatus.SUCCEEDED


def after_fork(log, signal):
    assert signal.wait(timeout=8)
    log.advance("child", *step("", "child"))


def fork_with_locked_receipts(paths):
    from strider.control.history import _locked_receipts

    log = logged(paths)
    ctx = multiprocessing.get_context("fork")
    ready = ctx.Event()
    child = ctx.Process(target=after_fork, args=(log, ready))
    with _locked_receipts(paths[-1]):
        child.start()
    try:
        ready.set()
        log.advance("parent", *step("", "parent"))
        child.join(timeout=12)
        assert child.exitcode == 0
    finally:
        if child.is_alive():
            child.terminate()
            child.join(5)
        child.close()


def test_fork_does_not_retain_another_threads_receipt_lock(tmp_path):
    paths = locations(tmp_path)
    log = logged(paths, create=True)
    log.advance("root", *step("", "root"))
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=fork_with_locked_receipts, args=(paths,))], 0)
    assert json.loads(log.checkpoint())[2][0] == 3


def test_fsync_failure_during_admission_never_returns_a_permit(queue_redis, business, witness, tmp_path, monkeypatch):
    paths = locations(tmp_path)
    log = logged(paths, create=True)
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    original = os.fsync
    attempts = []

    def fail_receipts(fd):
        if os.path.samestat(os.fstat(fd), paths[-1].stat()):
            attempts.append(True)
            raise OSError("receipt sync failed")
        return original(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail_receipts)
        assert not store._begin_local_worker(rid, "current", 1, 123)
        assert store.get(rid).worker_heartbeat_at is None
        assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    assert len(attempts) >= 2
    assert not store._begin_local_worker(rid, "current", 1, 123)
    before = store.get(rid).owner_lease_expires_at
    with pytest.raises(redis.WatchError):
        store.renew_owner(rid, "sup", 1, 60)
    assert store.get(rid).owner_lease_expires_at == before
    assert runs.stop_run(rid).status == control.RunStatus.STOPPING
    assert witness.hget(store._witness.prefix + active.seed_generation, "state") == "closed:" + active.recovery_checkpoint


@pytest.mark.parametrize("race", ["interrupted", "rewind", "run_only"])
def test_delayed_initial_heartbeat_cannot_replace_admission(claimed, queue_redis, monkeypatch, race):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    restore = snapshot(queue_redis, store._prefix)
    run_key = store._run_key(rid)
    early = queue_redis.get(run_key)
    verify = store._live_witness
    called = []

    def race_first_report(rec, action, *args, **kwargs):
        result = verify(rec, action, *args, **kwargs)
        if action == "check" and not called:
            called.append(True)
            if race == "interrupted":
                with monkeypatch.context() as patch:
                    interrupt_begin(store, rid, patch, "before")
            else:
                assert store._begin_local_worker(rid, "current", 1, 123)
                if race == "rewind":
                    restore()
                else:
                    queue_redis.set(run_key, early)
        return result

    monkeypatch.setattr(store, "_live_witness", race_first_report)
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    assert called and store.get(rid).worker_heartbeat_at is None
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
