"""独立登记、不同路径的并发发布、提交后中断及补记。"""

from contextlib import ExitStack, closing, contextmanager
from dataclasses import replace
import json
import multiprocessing
import os
import sqlite3
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.control.receipt_registry import REGISTRY_URLS, registry_from_environment
from test_cross_redis_authority import business  # noqa: F401
from test_recovery_admission import copy_files, create_receipts, locations, logged
from test_recovery_admission import audit_registry, commit_registry, decision_log_registry, decision_registry, fence, guard, publication_log_registry, publication_registry, registry, root_registry, trusted_position_log_registry, trusted_position_registry, unavailable  # noqa: F401
from test_recovery_history_crash import run_children
from test_redis_checkpoint_replay import witness  # noqa: F401
from test_redis_continuity import repromote
from test_redis_external_history import start, with_history
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture
def registered(tmp_path, monkeypatch, request):
    mode = getattr(request, "param", False)
    paths, log = create_receipts(tmp_path, request, monkeypatch, {True: "archived", False: "registered"}.get(mode, mode))
    log.advance("first", *step("", "start"))
    return paths, log


@pytest.mark.parametrize("damage", ["missing", "rollback", "truncated", "expiry", "moved", "outage", "omit"])
def test_registry_is_not_recreated_or_repaired_from_a_complete_log(registered, registry, business, monkeypatch, damage):
    paths, log = registered
    key = log._registry.key
    old = registry.get(key)
    log.advance("next", *step("", "next"))
    snapshot = [p.read_bytes() for p in paths]
    client = registry
    if damage == "missing":
        registry.delete(key)
    elif damage == "rollback":
        registry.set(key, old)
    elif damage == "truncated":
        registry.set(key, old.partition("/")[0] + "/")
    elif damage == "expiry":
        registry.expire(key, 60)
    elif damage == "moved":
        client = business
        business.set(key, registry.get(key))
    elif damage == "outage":
        monkeypatch.setattr(redis.client.Pipeline, "eval", unavailable)
    else:
        client = None
    saved = client and client.get(key)
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=client)
    if client is registry:
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("late", *step("", "late"))
    assert [p.read_bytes() for p in paths] == snapshot
    if client:
        assert client.get(key) == saved


@pytest.mark.parametrize("role", ["control", "witness", "business"])
def test_registry_requires_a_separate_server(queue_redis, business, witness, tmp_path, role):
    client = {"control": queue_redis, "witness": witness, "business": business}[role]
    log = logged(locations(tmp_path), create=True, registry=client)
    with pytest.raises(control.RecoveryRejectedError, match="回执登记须独立"):
        start(with_history(queue_redis, uuid4().hex, witness, log), business)


def relocated(files, paths, **changes):
    main, guard, checkpoint, floor, receipts = paths
    return replace(files, main=main, guard=guard, published=checkpoint, floor=floor, receipts=receipts, **changes)


@contextmanager
def reopen(files):
    with ExitStack() as resources:
        clients = {role: resources.enter_context(registry_from_environment(role)) for role in files.roles}
        yield control.RecoveryHistory._from_files(files, clients)


def interrupt_publication(files, after, role="registry"):
    with reopen(files) as log:
        target = getattr(log, "_" + role)
        confirm = target.confirm

        def crash(progress, prior=None):
            if prior is None or after:
                confirm(progress, prior)
            if prior is not None:
                os._exit(76)

        target.confirm = crash
        log.advance("second", *step("", "update"))


def recover_and_continue(files, barrier, name):
    barrier.wait(timeout=10)
    with reopen(files) as log:
        assert log.head("second") == step("", "update")[-1]
        log.advance(name, *step("", name))


@pytest.mark.parametrize("registered,role", [
    (False, "registry"), (True, "registry"), ("guarded", "intent"), ("guarded", "registry"),
    ("journaled", "intent"), ("fenced", "fence"), ("fenced", "intent"), ("recorded", "fence"),
    ("rooted", "root"), ("rooted", "fence"), ("committed", "root"), ("indexed", "commit"), ("indexed", "root"),
    ("attested", "commit"), ("attested", "root"), ("decided", "decision"), ("decided", "commit"),
    ("decisions", "decision"), ("decisions", "commit"),
    ("arbitrated", "decision_log_registry"), ("arbitrated", "decision"),
    ("audited", "decision_log_registry"), ("audited", "decision"),
    ("certified", "audit"), ("certified", "decision_log_registry"),
    ("audit_logged", "audit"), ("audit_logged", "decision_log_registry"),
    ("published", "publisher"), ("published", "audit"),
    ("publication_logged", "publisher"), ("publication_logged", "audit"),
    ("publication_registered", "publication_log_registry"), ("publication_registered", "publisher"),
    ("positioned", "publication_log_registry"), ("positioned", "publisher"),
    ("position_registered", "trusted_position_registry"), ("position_registered", "publication_log_registry"),
    ("position_logged", "trusted_position_registry"), ("position_logged", "publication_log_registry"),
    ("position_log_registered", "trusted_position_log_registry"), ("position_log_registered", "trusted_position_registry"),
], indirect=["registered"], ids=[
    "registered", "archived", "intent", "after_archive", "journaled", "fence", "journal", "recorded", "root", "after_root",
    "committed", "indexed", "after_commit", "attested", "after_commit_log", "decided", "after_decision",
    "decisions", "after_decision_log", "arbitrated", "arbitrated_after_log", "audited", "audited_after_log",
    "certified", "certified_after_log", "audit_logged", "audit_logged_after_log", "published", "published_after_log",
    "publication_logged", "publication_logged_after_log",
    "publication_registered", "publication_registered_after_log", "positioned", "positioned_after_log",
    "position_registered", "position_registered_after_sync", "position_logged", "position_logged_after_sync",
    "position_log_registered", "position_log_registered_after_sync",
])
@pytest.mark.parametrize("after", [False, True])
def test_crash_before_or_after_registry_commit_is_repaired_once(registered, after, role):
    paths, log = registered
    files = log._files
    # 逐一比对中断点左右的原值。只允许已完成的步骤变化。
    order = ["trusted_position_log_registry", "trusted_position_log", "trusted_position_registry", "trusted_position", "publication_log_registry", "publication_log", "publisher", "audit_registry_log", "audit", "audit_log", "decision_log_registry", "decision_log", "decision", "commit_log", "commit", "root_log", "root", "fence_log", "fence",
             "journal", "intent", "archive", "registry", "receipts"]
    completed = order[:order.index(role) + int(after)]
    logs = {name: path for name in order if (path := getattr(files, name, None))}
    registers = {name: reg for name in order if (reg := getattr(log, "_" + name, None))}
    original = {name: path.read_bytes() for name, path in logs.items()}
    prior = {name: reg.client.get(reg.key) for name, reg in registers.items()}
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication, args=(files, after, role))], 76)
    for name, path in logs.items():
        content = path.read_bytes()
        assert content.startswith(original[name])
        assert len(content) - len(original[name]) == (32 if name in completed else 0)
    for name, reg in registers.items():
        assert (reg.client.get(reg.key) != prior[name]) == (name in completed)
    gate = ctx.Barrier(2)
    run_children([ctx.Process(target=recover_and_continue, args=(files, gate, name)) for name in ("a", "b")], 0)
    assert log.head("a") and log.head("b")
    assert json.loads(log.checkpoint())[2][0] == 4
    suffix = paths[-1].read_bytes()[len(original["receipts"]):]
    assert len(suffix) == 96
    for name, path in logs.items():
        assert path.read_bytes() == original[name] + suffix


def race_branch(files, name, gate):
    with reopen(files) as log:
        insert = log._insert

        def pause(*args):
            insert(*args)
            gate.wait(timeout=10)

        if files.audit_registry_log and log._steps[0].registry is None:
            # 强制两个候选均已写入各自的日志，之后才允许登记选定胜者。
            authority = next(step.registry for step in log._steps if step.registry)
            confirm = authority.confirm

            def wait_before_commit(progress, prior=None):
                if prior is not None:
                    gate.wait(timeout=10)
                confirm(progress, prior)

            authority.confirm = wait_before_commit
        else:
            log._insert = pause
        try:
            log.advance(name, *step("", name))
        except control.RecoveryRejectedError as exc:
            assert "独立回执登记" in str(exc)


def copy_branch(registered, folder):
    paths, log = registered
    files = log._files
    second = copy_files(paths, folder)
    originals = {}
    copies = {}
    selectors = {"archive": log._intent, "journal": log._fence, "fence_log": log._root,
                 "root_log": log._commit, "commit_log": log._decision, "decision_log": log._decision_log_registry,
                 "audit_log": log._audit, "audit_registry_log": log._publisher, "publication_log": log._publication_log_registry,
                 "trusted_position": log._trusted_position_registry, "trusted_position_log": log._trusted_position_log_registry}
    for name in selectors:
        path = getattr(files, name)
        if path:
            originals[name] = path.read_bytes()
            copies[name] = second[0].parent / name
            copies[name].write_bytes(originals[name])
    other = relocated(files, second, **copies)
    return other, selectors, originals


def publish_other(files):
    with reopen(files) as log:
        log.advance("other", *step("", "other"))


@pytest.mark.parametrize("registered", ["audit_logged", "published", "publication_logged", "publication_registered"], indirect=True)
@pytest.mark.parametrize("phase", ["watch", "eval", "abort", "rejected"])
def test_registry_disconnect_before_sending_cannot_disqualify_winner(registered, tmp_path, monkeypatch, phase):
    paths, log = registered
    other, _, _ = copy_branch(registered, tmp_path / "other")
    authority = next(step.registry for step in log._steps if step.registry)
    before = authority.client.get(authority.key)
    original = authority.confirm
    prior_files = {path: path.read_bytes() for path in paths[:4]}

    def offline(*args):
        raise redis.ConnectionError("登记命令尚未发送")

    def disconnect(progress, prior=None):
        if prior is None:
            return original(progress)
        with monkeypatch.context() as patch:
            from strider.control import receipt_registry

            if phase == "rejected":
                # 登记脚本只有末尾一次写入。模拟 Redis 在这一步明确拒绝命令。
                script = receipt_registry._REGISTER.replace("redis.call('SET', key, value)", "redis.call('GET', key, value)")
                patch.setattr(receipt_registry, "_REGISTER", script)
            elif phase == "abort":
                send = receipt_registry._commit_queued

                def conflict(pipe, on_dispatch):
                    authority.client.set(authority.key, before)
                    return send(pipe, on_dispatch)

                patch.setattr(receipt_registry, "_commit_queued", conflict)
            elif phase == "watch":
                patch.setattr(receipt_registry.WatchedCommit, "extend", offline)
            else:
                patch.setattr(redis.client.Pipeline, phase, offline)
            original(progress, prior)

    with monkeypatch.context() as patch:
        patch.setattr(authority, "confirm", disconnect)
        error = "并发变更" if phase == "abort" else "无法确认"
        with pytest.raises(control.RecoveryRejectedError, match=error):
            log.advance("candidate", *step("", "candidate"))
    assert authority.client.get(authority.key) == before
    for path, content in prior_files.items():
        path.write_bytes(content)
    with pytest.raises(control.RecoveryRejectedError):
        log.checkpoint()
    with pytest.raises(control.RecoveryRejectedError, match="独立检查点回退"):
        with reopen(other):
            pytest.fail("登记前失联也不能通过另一份旧副本倒退提交序号")
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=publish_other, args=(other,))], 0)
    with reopen(other) as winner:
        assert winner.head("other") == step("", "other")[-1]


@pytest.mark.parametrize("registered", [
    False, "guarded", "journaled", "fenced", "recorded", "rooted", "committed", "indexed", "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered", "positioned", "position_registered", "position_logged", "position_log_registered",
], indirect=True)
def test_separate_logs_and_sqlite_copies_have_one_winner(registered, tmp_path):
    _, log = registered
    files = log._files
    other, selectors, originals = copy_branch(registered, tmp_path / "branch")
    before = files.receipts.read_bytes()
    ctx = multiprocessing.get_context("spawn")
    gate = ctx.Barrier(2)
    run_children([ctx.Process(target=race_branch, args=(branch, name, gate))
                  for branch, name in ((files, "a"), (other, "b"))], 0)
    valid, invalid = (files, other) if files.receipts.read_bytes() != before else (other, files)
    assert len(valid.receipts.read_bytes()) == len(before) + 32
    suffix = valid.receipts.read_bytes()[-32:]
    for name, initial in originals.items():
        assert getattr(valid, name).read_bytes() == initial + suffix
        # 最先写入的独立日志可在同一 Redis 核销前选中候选，后续文件只允许胜者追加。
        losing = getattr(invalid, name).read_bytes()
        if selectors[name] is None and losing != initial:
            assert losing.startswith(initial) and len(losing) == len(initial) + 32 and losing[-32:] != suffix
        else:
            assert losing == initial
    if files.audit_registry_log and log._steps[0].registry is None:
        name = next(field for field in selectors if getattr(files, field) == log._steps[0].path)
        assert getattr(invalid, name).read_bytes() != originals[name]
        with pytest.raises(control.RecoveryRejectedError):
            with reopen(invalid):
                pytest.fail("未获登记的候选不能发布")
    with reopen(valid) as winner:
        assert winner.head("a" if valid == files else "b")
        assert log.identity == winner.identity
    assert invalid.receipts.read_bytes() == before
    # 当前进程已见胜者。同身份的其他路径也必须遵守这一下限。
    with pytest.raises(control.RecoveryRejectedError, match="早于可信检查点或已分叉"):
        with reopen(invalid):
            pytest.fail("落败的分支不能重开")
    assert invalid.receipts.read_bytes() == before


def read_inherited(log):
    assert log.head("first") == step("", "start")[-1]


@pytest.mark.parametrize("registered", [
    False, "guarded", "journaled", "fenced", "recorded", "rooted", "committed", "indexed", "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered", "positioned", "position_registered", "position_logged", "position_log_registered",
], indirect=True)
def test_spawned_history_reconnects_without_serializing_connection(registered, monkeypatch):
    _, log = registered
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=read_inherited, args=(log,))], 0)
    reader, writer = ctx.Pipe(duplex=False)
    with reader, writer:
        writer.send(log)
        monkeypatch.delenv(REGISTRY_URLS[log._files.roles[-1]])
        with pytest.raises(control.RecoveryRejectedError, match="缺少独立回执登记"):
            reader.recv()


@pytest.mark.parametrize("registered", [False, "indexed", "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered", "position_logged", "position_log_registered"], indirect=True)
def test_lost_registry_reply_does_not_replay_sqlite_or_duplicate_receipts(registered, monkeypatch):
    paths, log = registered
    initial = paths[-1].read_bytes()
    from strider.control import receipt_registry

    commit = receipt_registry._commit_queued

    def lost(pipe, on_dispatch):
        commit(pipe, on_dispatch)
        raise redis.TimeoutError("reply lost")

    with monkeypatch.context() as patch:
        patch.setattr(receipt_registry, "_commit_queued", lost)
        with pytest.raises(control.RecoveryRejectedError, match="无法确认"):
            log.advance("second", *step("", "next"))
    assert paths[-1].read_bytes() == initial
    log.advance("second", *step("", "next"))
    assert json.loads(log.checkpoint())[2][0] == 2
    assert len(paths[-1].read_bytes()) == len(initial) + 32


def test_repromoted_registry_cannot_confirm_the_same_serial(registered, registry, queue_redis):
    paths, log = registered
    before = paths[-1].read_bytes()
    repromote(registry, queue_redis)
    with pytest.raises(control.RecoveryRejectedError, match="登记"):
        log.advance("late", *step("", "late"))
    assert paths[-1].read_bytes() == before
    with pytest.raises(control.RecoveryRejectedError, match="登记"):
        logged(paths, registry=registry)


@pytest.mark.parametrize("registered", ["certified", "publication_registered", "positioned"], indirect=True)
@pytest.mark.parametrize("action", ["admit", "prepare"])
@pytest.mark.parametrize("outage", ["registry", "log", "sqlite"])
def test_registry_disconnect_during_compensation_cannot_revive_late_request(
    registered, queue_redis, business, witness, monkeypatch, action, outage,
):
    _, log = registered
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    row = start(runs, business)
    store, rid = runs.store, row.run_id
    if action == "prepare":
        assert store._begin_local_worker(rid, "current", 1, 123)
        row = store.get(rid)
    key = store._witness.prefix + row.seed_generation
    cursor = witness.hget(key, "cursor")
    evaluate, check = witness.eval, redis.client.Pipeline.eval
    late, missing = [], []
    authority = next(item.registry for item in log._steps if item.registry)

    def delay(*args):
        if args[-1].startswith(action + ":"):
            late.append(args)
            raise redis.TimeoutError("原预留在途")
        return evaluate(*args)

    def disconnect(pipe, *args):
        if late and not missing and pipe.connection_pool is authority.client.connection_pool:
            missing.append(True)
            raise redis.ConnectionError("补偿读最外层登记时短暂断连")
        return check(pipe, *args)

    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", delay)
        if outage == "registry":
            patch.setattr(redis.client.Pipeline, "eval", disconnect)
        elif outage == "sqlite":
            connect = sqlite3.connect

            def busy(*args, **kwargs):
                if late and not missing:
                    missing.append(True)
                    with closing(connect(log._files.main)) as owner, closing(connect(log._files.main, timeout=0)) as reader:
                        owner.execute("BEGIN EXCLUSIVE")
                        reader.execute("SELECT id FROM identity")
                return connect(*args, **kwargs)

            patch.setattr(sqlite3, "connect", busy)
        else:
            original = os.open

            def missing_file(path, *args, **kwargs):
                if late and not missing and path == log._steps[0].path:
                    missing.append(True)
                    raise OSError("外层日志暂时不可读")
                return original(path, *args, **kwargs)

            patch.setattr(os, "open", missing_file)
        with pytest.raises(redis.TimeoutError, match="原预留在途"):
            if action == "admit":
                store._live_witness(row, "admit")
            else:
                store._live_witness(row, "prepare", cursor, uuid4().hex)
    assert missing and len(late) == 1
    evaluate(*late[0])
    assert witness.hmget(key, "cursor", "pending") == [cursor, ""]
    assert witness.hget(key, "state") == ("closed:" if action == "admit" else "admitted:") + row.recovery_checkpoint
    assert log.head(key) == witness.hget(key, "head")


@pytest.mark.parametrize("registered", ["audit_logged", "published", "publication_logged", "publication_registered"], indirect=True)
def test_sqlite_commit_cannot_be_forgotten_before_first_peer_check(registered, monkeypatch):
    paths, log = registered
    old = {path: path.read_bytes() for path in paths[:4]}
    insert, staged = log._insert, []
    check = log._confirm_receipts
    receipts = [step.path.read_bytes() for step in log._steps]

    def intercept(*args):
        insert(*args)
        staged.append(True)

    def offline(*args):
        if staged:
            raise redis.ConnectionError("首次登记确认中断")
        return check(*args)

    with monkeypatch.context() as patch:
        patch.setattr(log, "_insert", intercept)
        patch.setattr(log, "_confirm_receipts", offline)
        with pytest.raises(redis.ConnectionError, match="首次登记确认中断"):
            log.advance("second", *step("", "update"))
    assert [step.path.read_bytes() for step in log._steps] == receipts
    latest = {path: path.read_bytes() for path in old}
    assert latest != old
    for path, content in old.items():
        path.write_bytes(content)
    with pytest.raises(control.RecoveryRejectedError):
        with reopen(log._files):
            pytest.fail("已提交的 SQLite 位置不能在检查登记前被忘记")
    for path, content in latest.items():
        path.write_bytes(content)
    assert log.head("second") == step("", "update")[-1]


@pytest.mark.parametrize("registered", ["published", "audit_logged", "publication_logged", "publication_registered"], indirect=True)
def test_rejected_complete_copy_cannot_select_unregistered_digest(registered, tmp_path):
    _, log = registered
    other, _, _ = copy_branch(registered, tmp_path / "other")
    ctx = multiprocessing.get_context("spawn")
    saved = {item.registry: item.registry.client.get(item.registry.key) for item in log._steps if item.registry}
    run_children([ctx.Process(target=publish_other, args=(other,))], 0)
    for registry, prior in saved.items():
        registry.client.set(registry.key, prior)
    run_children([ctx.Process(target=publish_branch_winner, args=(log._files,))], 0)
    with pytest.raises(control.RecoveryRejectedError):
        with reopen(other):
            pytest.fail("已被登记排除的副本不能发布")
    assert log.head("winner") == step("", "winner")[-1]


@pytest.mark.parametrize("registered,stop,batch,same", [
    ("guarded", "registry", False, False),
    ("position_log_registered", "trusted_position_registry", False, False),
    ("position_log_registered", "publication_log_registry", True, False),
    ("position_log_registered", "publication_log_registry", True, True),
], indirect=["registered"])
def test_recovered_decision_survives_interrupted_next_registry(registered, tmp_path, monkeypatch, stop, batch, same):
    from strider.control.receipt_registry import ReceiptRegistry, ReceiptUnconfirmed

    _, log = registered
    other, _, _ = copy_branch(registered, tmp_path / "other")
    first, second = (item.registry for item in log._steps[:2])
    saved = {reg: reg.client.get(reg.key) for reg in (first, second)}

    def offline(*args):
        raise ReceiptUnconfirmed(dispatched=False)

    # B 仅提交本地候选。A 在独立进程取得首库裁决并同步一或两份文件，随后退出。
    with reopen(other) as candidate, monkeypatch.context() as patch:
        patch.setattr(candidate._steps[0].registry, "_write", offline)
        with pytest.raises(ReceiptUnconfirmed):
            if same:
                candidate.advance("second", *step("", "update"))
            else:
                candidate.advance("other", *step("", "other"))
    copies = {layer.path: layer.path.read_bytes() for layer in candidate._steps}
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication, args=(log._files, False, stop))], 76)
    selected = {reg: reg.client.get(reg.key) for reg in saved}
    assert selected[first] != saved[first] and (selected[second] != saved[second]) == batch
    seen = []
    verify = ReceiptRegistry.verify_all

    def observe(registries, progress):
        verify(registries, progress)
        if first in registries:
            seen.append(progress)

    # 接手进程核实首库，随后在下一库的写前或批量核验的最后一读失联。
    with monkeypatch.context() as patch:
        patch.setattr(ReceiptRegistry, "verify_all", staticmethod(observe))
        patch.setattr(second, "confirm" if batch else "_write", offline)
        with pytest.raises(ReceiptUnconfirmed):
            log.head("second")
    assert seen == [(2, log._steps[0].path.read_bytes()[-32:].hex())]
    for reg, value in saved.items():
        reg.client.set(reg.key, value)
    with pytest.raises(control.RecoveryRejectedError, match="已同步" if same else "早于可信检查点或已分叉"):
        with reopen(other):
            pytest.fail("接手已核实的裁决不能因下一库中断而被另一副本改写")
    assert all(path.read_bytes() == data for path, data in copies.items())
    for reg, value in selected.items():
        assert reg.client.get(reg.key) == saved[reg]
        reg.client.set(reg.key, value)
    assert log.head("second") == step("", "update")[-1]


def publish_branch_winner(files):
    with reopen(files) as log:
        log.advance("winner", *step("", "winner"))


def interrupt_publication_sync(files, leading):
    with reopen(files) as log:
        sync = os.fsync

        def crash(fd):
            if os.path.samestat(os.fstat(fd), leading.stat()):
                os._exit(78)
            sync(fd)

        os.fsync = crash
        log.advance("second", *step("", "update"))


@pytest.mark.parametrize("registered,target", [
    ("publication_logged", "publication_log"), ("publication_registered", "publication_log"),
    ("positioned", "publication_log"), ("positioned", "trusted_position"), ("position_registered", "trusted_position"),
    ("position_logged", "trusted_position_log"), ("position_log_registered", "trusted_position_log"),
], indirect=["registered"])
def test_parallel_repair_after_publication_flush_before_fsync(registered, target):
    paths, log = registered
    files = log._files
    leading = getattr(files, target)
    following = next(right for left, right in zip(log._steps, log._steps[1:]) if left.path == leading)
    downstream, registry = following.path, following.registry
    old = leading.read_bytes()
    prior = registry.client.get(registry.key)
    before = downstream.read_bytes()
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication_sync, args=(files, leading))], 78)
    flushed = leading.read_bytes()
    assert len(flushed) == len(old) + 32 and flushed.startswith(old)
    assert registry.client.get(registry.key) == prior and downstream.read_bytes() == before
    gate = ctx.Barrier(2)
    run_children([ctx.Process(target=recover_and_continue, args=(files, gate, name)) for name in ("a", "b")], 0)
    suffix = paths[-1].read_bytes()[-96:]
    assert suffix.startswith(flushed[-32:])
    assert leading.read_bytes() == old + suffix and downstream.read_bytes() == before + suffix
    assert log.head("a") and log.head("b") and json.loads(log.checkpoint())[2][0] == 4


@pytest.mark.parametrize("damage", ["missing", "fork", "short", "partial", "omit"])
def test_trusted_position_works_without_legacy_layers(tmp_path, damage):
    path, checkpoint, position = (tmp_path / name for name in ("history", "checkpoint", "position"))
    with pytest.raises(control.RecoveryRejectedError):
        control.RecoveryHistory.create(path, trusted_position_path=position)
    assert not path.exists() and not position.exists()
    options = dict(checkpoint_path=checkpoint, trusted_position_path=position)
    log = control.RecoveryHistory.create(path, **options)
    initial = position.read_bytes()
    log.advance("first", *step("", "first"))
    assert control.RecoveryHistory(path, **options).checkpoint() == log.checkpoint()
    assert position.stat().st_size == len(initial) + 32
    if damage == "missing":
        position.unlink()
    elif damage == "omit":
        options.pop("trusted_position_path")
    else:
        position.write_bytes(initial + {"fork": bytes(32), "short": b"", "partial": bytes(1)}[damage])
    saved = position.read_bytes() if position.exists() else None
    with pytest.raises(control.RecoveryRejectedError):
        control.RecoveryHistory(path, **options)
    assert (position.read_bytes() if position.exists() else None) == saved


def test_synced_trusted_position_cannot_be_recreated_after_rewind(tmp_path, monkeypatch):
    log = control.RecoveryHistory.create(
        tmp_path / "main", checkpoint_path=tmp_path / "checkpoint", trusted_position_path=tmp_path / "position",
    )
    log.advance("first", *step("", "one"))
    path = log._files.trusted_position
    original, sync = path.read_bytes(), os.fsync

    def rewind(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), path.stat()):
            path.write_bytes(original)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", rewind)
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("second", *step("", "two"))
    with pytest.raises(control.RecoveryRejectedError):
        log.checkpoint()
    assert path.read_bytes() == original


def test_independent_position_registry_needs_no_legacy_chain(tmp_path, trusted_position_registry, monkeypatch):
    url = "unix://" + trusted_position_registry.connection_pool.connection_kwargs["path"]
    monkeypatch.setenv("STRIDER_RECOVERY_TRUSTED_POSITION_REGISTRY_URL", url)
    files = dict(checkpoint_path=tmp_path / "checkpoint", trusted_position_registry=trusted_position_registry)
    with pytest.raises(control.RecoveryRejectedError, match="需要外部可信位置"):
        control.RecoveryHistory.create(tmp_path / "main", **files)
    files["trusted_position_path"] = tmp_path / "position"
    main = tmp_path / "main"
    log = control.RecoveryHistory.create(main, **files)
    log.advance("root", *step("", "start"))
    assert control.RecoveryHistory(main, **files).checkpoint() == log.checkpoint()
    saved = {p: p.read_bytes() for p in (main, files["checkpoint_path"], files["trusted_position_path"])}
    log.advance("other", *step("", "other"))
    for path, data in saved.items():
        path.write_bytes(data)
    # 新进程只收到原路径和登记地址，不能依赖同进程中保存的序号。
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=reject_position_replay, args=(log._files,))], 0)
    assert all(path.read_bytes() == data for path, data in saved.items())

def reject_position_replay(files):
    with pytest.raises(control.RecoveryRejectedError, match="登记"):
        with reopen(files):
            pytest.fail("登记领先时不能采用同步回退后的旧位置")


@pytest.mark.parametrize("registered", ["position_log_registered"], indirect=True)
def test_each_surviving_registry_vetoes_a_detached_candidate(registered, tmp_path):
    _, log = registered
    other, _, _ = copy_branch(registered, tmp_path / "other")
    before = {item.registry: item.registry.client.get(item.registry.key) for item in log._steps}
    ctx = multiprocessing.get_context("spawn")
    # B 提交 SQLite 后在首库登记前退出。A 随后完整发布了同一前驱的另一后继。
    run_children([ctx.Process(target=interrupt_publication, args=(other, False, "trusted_position_log_registry"))], 76)
    log.advance("winner", *step("", "winner"))
    selected = {reg: reg.client.get(reg.key) for reg in before}
    paths = [other.main, *other.attachments.values(), *(path for _, path in other.layers)]
    candidate = {path: path.read_bytes() for path in paths}
    assert len(before) == 12 and len(candidate) == 16
    # 冷启动接手 B，只能从唯一幸存的登记得知已经选定了另一摘要。
    for survivor in before:
        assert selected[survivor] != before[survivor]
        snapshot = dict(before)
        snapshot[survivor] = selected[survivor]
        for reg, value in snapshot.items():
            reg.client.set(reg.key, value)
        run_children([ctx.Process(target=reject_position_replay, args=(other,))], 0)
        assert all(reg.client.get(reg.key) == value for reg, value in snapshot.items())
        assert all(path.read_bytes() == data for path, data in candidate.items())
    for reg, value in selected.items():
        reg.client.set(reg.key, value)
    assert log.head("winner") == step("", "winner")[-1]


@pytest.mark.parametrize("registered", ["registered_position_only", "grouped_floors"], indirect=True)
@pytest.mark.parametrize("after", [False, True])
def test_single_position_registry_selects_one_branch_after_crash(registered, tmp_path, after):
    _, history = registered
    files = history._files
    other = replace(files, main=tmp_path / "copy.db", published=tmp_path / "copy.checkpoint",
                    trusted_position=tmp_path / "copy.position")
    for source, target in ((files.main, other.main), (files.published, other.published),
                           (files.trusted_position, other.trusted_position)):
        target.write_bytes(source.read_bytes())
    if files.floor:
        other = replace(other, floor=tuple(tmp_path / f"copy-{path.name}" for path in files.floor))
        for source, target in zip(files.floor, other.floor):
            target.write_bytes(source.read_bytes())
    original = files.trusted_position.read_bytes()
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication,
                              args=(files, after, "trusted_position_registry"))], 76)
    assert files.trusted_position.read_bytes() == original
    if after:
        # 已登记的直接后继可以补写文件，同一前驱的副本不能另选分支。
        with reopen(files) as winner:
            assert winner.head("second") == step("", "update")[-1]
        loser = other
    else:
        # 仅写入 SQLite 的候选不能阻止另一进程先取得唯一登记。
        run_children([ctx.Process(target=publish_other, args=(other,))], 0)
        with reopen(other) as winner:
            assert winner.head("other") == step("", "other")[-1]
        loser = files
    with pytest.raises(control.RecoveryRejectedError):
        with reopen(loser):
            pytest.fail("登记排除的分支不能补记")
    assert loser.trusted_position.read_bytes() == original
    assert len(winner._files.trusted_position.read_bytes()) == len(original) + 32


def test_position_logged_without_legacy_chain(tmp_path, trusted_position_registry):
    path = tmp_path / "history"
    options = dict(checkpoint_path=tmp_path / "checkpoint", trusted_position_path=tmp_path / "position",
                   trusted_position_log_path=tmp_path / "position-log")
    with pytest.raises(control.RecoveryRejectedError, match="需要独立可信位置登记库"):
        control.RecoveryHistory.create(path, **options)
    options["trusted_position_registry"] = trusted_position_registry
    history = control.RecoveryHistory.create(path, **options)
    history.advance("first", *step("", "first"))
    assert control.RecoveryHistory(path, **options).checkpoint() == history.checkpoint()
    assert [item.path for item in history._steps] == [tmp_path / "position-log", tmp_path / "position"]


@pytest.mark.parametrize("damage", ["short", "fork", "remove", "omit", "registry_rewind"])
def test_position_log_registered_minimal_chain(tmp_path, trusted_position_registry, trusted_position_log_registry, damage):
    path, log = tmp_path / "history", tmp_path / "position.log"
    options = dict(checkpoint_path=tmp_path / "checkpoint", trusted_position_path=tmp_path / "position",
                   trusted_position_registry=trusted_position_registry,
                   trusted_position_log_registry=trusted_position_log_registry)
    with pytest.raises(control.RecoveryRejectedError, match="需要可信位置登记日志"):
        control.RecoveryHistory.create(path, **options)
    options["trusted_position_log_path"] = log
    history = control.RecoveryHistory.create(path, **options)
    history.advance("first", *step("", "first"))
    assert control.RecoveryHistory(path, **options).checkpoint() == history.checkpoint()
    position = history._steps[0].registry
    before, original = position.client.get(position.key), log.read_bytes()
    history.advance("next", *step("", "next"))
    if damage == "short":
        log.write_bytes(original)
    elif damage == "fork":
        log.write_bytes(original + bytes(32))
    elif damage == "remove":
        log.unlink()
    elif damage == "omit":
        options.pop("trusted_position_log_registry")
    else:
        position.client.set(position.key, before)
    saved = position.client.get(position.key)
    with pytest.raises(control.RecoveryRejectedError):
        control.RecoveryHistory(path, **options)
    assert position.client.get(position.key) == saved


@pytest.mark.parametrize("registered", ["position_log_registered"], indirect=True)
@pytest.mark.parametrize("after,index,remote", [
    ("register", 0, -1), ("sync", 0, -1),  # 尚未开始的最远登记
    ("register", -2, 0), ("sync", -2, 0), ("sync", -1, 0),  # 已经同步的最远登记
])
def test_remote_registry_expiry_stops_the_next_write(registered, monkeypatch, after, index, remote):
    _, log = registered
    steps = log._steps
    current, peer = steps[index], steps[remote].registry
    before = [item.path.read_bytes() for item in steps]
    saved = [item.registry.client.get(item.registry.key) for item in steps]
    confirm, sync = current.registry.confirm, os.fsync

    def register(progress, prior=None):
        confirm(progress, prior)
        if prior is not None:
            assert peer.client.expire(peer.key, 60)

    def flush(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), current.path.stat()):
            assert peer.client.expire(peer.key, 60)

    with monkeypatch.context() as patch:
        if after == "register":
            patch.setattr(current.registry, "confirm", register)
        else:
            patch.setattr(os, "fsync", flush)
        with pytest.raises(control.RecoveryRejectedError, match="登记"):
            log.advance("next", *step("", "next"))
    assert peer.client.pttl(peer.key) > 0
    # 条件写和同步是不同的可见边界。任一中断后，后续位置都不能推进。
    selected = steps.index(current)
    for i, item in enumerate(steps):
        written = i < selected or (item is current and after == "sync")
        data = item.path.read_bytes()
        assert data.startswith(before[i]) and len(data) == len(before[i]) + (32 if written else 0)
        assert (item.registry.client.get(item.registry.key) != saved[i]) == (i <= selected)
    assert peer.client.persist(peer.key)
    assert log.head("next") == step("", "next")[-1]
    assert all(item.path.stat().st_size == len(old) + 32 for item, old in zip(steps, before))


@pytest.mark.parametrize("fault", ["restored", "multi", "disconnected", "reply"])
def test_registry_read_rejects_interrupted_transaction(registry, monkeypatch, fault):
    from strider.control.receipt_registry import ReceiptRegistry
    from strider.queue.redis_lease import WatchedCommit

    path = registry.connection_pool.connection_kwargs["path"]
    with redis.Redis(unix_socket_path=path, db=6, max_connections=1) as client:
        reg = ReceiptRegistry(client, uuid4().hex)
        reg.initialize()
        original = client.get(reg.key)
        accept = WatchedCommit._accept_watch
        injected = []

        def interrupt(watched, pipe):
            accept(watched, pipe)
            conn = pipe.connection
            send = conn.send_packed_command

            def on_send(buf, **kwargs):
                if injected:  # 重连握手本身也会发送命令。
                    return send(buf, **kwargs)
                injected.append(True)
                if fault == "restored":
                    with redis.Redis(unix_socket_path=path, db=6) as other:
                        assert other.expire(reg.key, 60) and other.persist(reg.key)
                elif fault == "multi":
                    # Redis 拒绝 MULTI，后续命令会直接执行。
                    buf = [part.replace(b"\r\nMULTI\r\n", b"\r\nWRONG\r\n") for part in buf]
                elif fault == "disconnected":
                    conn.disconnect()
                send(buf, **kwargs)
                if fault == "reply":
                    raise redis.TimeoutError("只读 EXEC 回包丢失")

            patch.setattr(conn, "send_packed_command", on_send)

        with monkeypatch.context() as patch:
            patch.setattr(WatchedCommit, "_accept_watch", interrupt)
            with pytest.raises(control.RecoveryRejectedError, match="并发变更" if fault == "restored" else "无法确认"):
                reg.confirm((0, ""))
        assert injected and client.get(reg.key) == original and client.pttl(reg.key) == -1
        reg.confirm((0, ""))
        reg.confirm((1, "a" * 64), (0, ""))


@pytest.mark.parametrize("registered", ["rooted"], indirect=True)
@pytest.mark.parametrize("fault", ["watch", "exec", "restored"])
def test_registry_batch_failure_releases_all_single_slot_pools(registered, monkeypatch, fault):
    _, log = registered
    steps = log._steps
    before = [step.path.read_bytes() for step in steps]
    saved = [step.registry.client.get(step.registry.key) for step in steps]
    remote = steps[-1].registry
    observer = remote.client
    first_pair = [step.registry for step in reversed(steps[-2:])]
    with ExitStack() as clients:
        for reg in first_pair:
            path = reg.client.connection_pool.connection_kwargs["path"]
            client = clients.enter_context(redis.Redis(unix_socket_path=path, max_connections=1, decode_responses=True))
            monkeypatch.setattr(reg, "client", client)
        cls = observer.connection_pool.connection_class
        send, read = cls.send_packed_command, cls.read_response
        insert, staged, pending, interrupted = log._insert, [], set(), []

        def stage(*args):
            insert(*args)
            staged.append(True)

        def dispatch(conn, data, **kwargs):
            if staged and not interrupted:
                packet = b"".join(data)
                if fault == "restored" and b"\r\nEXEC\r\n" in packet:
                    # 全部监视已确认，在任一 EXEC 发出前从另一连接修改再恢复。
                    assert observer.expire(remote.key, 60) and observer.persist(remote.key)
                    interrupted.append(True)
                elif (b"\r\nEXEC\r\n" if fault == "exec" else b"\r\nWATCH\r\n") in packet:
                    pending.add(conn)
            send(conn, data, **kwargs)

        def receive(conn, *args, **kwargs):
            if conn in pending and not interrupted:
                # 两库均已发出请求，任一回包中断都不能留下未读响应或占用池槽。
                assert len(pending) == 2
                if fault != "restored":
                    interrupted.append(True)
                    raise redis.TimeoutError("批量核对回包丢失")
            return read(conn, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(log, "_insert", stage)
            patch.setattr(cls, "send_packed_command", dispatch)
            patch.setattr(cls, "read_response", receive)
            with pytest.raises(control.RecoveryRejectedError, match="并发变更" if fault == "restored" else "无法确认"):
                log.advance("second", *step("", "second"))
        assert interrupted
        assert [step.registry.client.get(step.registry.key) for step in steps] == saved
        assert [step.path.read_bytes() for step in steps] == before
        assert log.head("second") == step("", "second")[-1]
        assert all(step.path.stat().st_size == len(old) + 32 for step, old in zip(steps, before))
