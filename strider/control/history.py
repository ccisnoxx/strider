"""独立于 Redis 快照的见证历史。只存变更类型和完整性摘要，不复制运行参数或授权。"""

from collections.abc import Iterator
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
import errno
from functools import cached_property
from hashlib import sha1, sha256
import json
import os
from pathlib import Path
import re
import sqlite3
from threading import Lock
import time
from typing import Any, BinaryIO
from uuid import uuid4
from weakref import WeakValueDictionary

from redis.exceptions import RedisError

from strider.control.receipt_registry import (
    LEGACY_RECEIPTS, RECEIPT_LAYERS, TRUSTED_POSITIONS, ReceiptLayer, ReceiptRegistry, ReceiptUnconfirmed,
    RegistryRole, registry_clients, registry_from_environment, registry_options,
)
from strider.core.exceptions import RecoveryRejectedError


_FloorPath = str | Path | tuple[str | Path, ...]


class HistoryUnavailable(RecoveryRejectedError):
    """库外历史读写中断，不能据此推断提交或分叉。"""


class HistoryConflict(RecoveryRejectedError):
    """并发推进或分支冲突，不能用后来到达的旧变更覆盖现有历史。"""


class HistoryDisputed(RecoveryRejectedError):
    """链已永久封闭，允许单独核实失联执行的退出事实。"""


class _Observations:
    """同一进程打开同一份历史时共享已见位置，最后一个句柄释放后不再驻留。"""

    def __init__(self) -> None:
        self.lock = Lock()
        self.tips: dict[str, tuple[int, str]] = {}
        self.recheck = False


class _Publication:
    """同一身份的在线见证共享下限。离线副本可以独立查证，但不能替在线见证推进。"""

    def __init__(self) -> None:
        self.lock = Lock()
        self.files: dict[Path, tuple[int, str]] = {}
        # SQLite 已提交但尚未完成外部发布。不同副本的候选可能不同，不能据此选定全局胜者。
        self.pending: dict[Path, tuple[tuple[int, str], int]] = {}
        self.minimum_serial = 0
        self.live = (0, "")
        self.stage = 0

    def candidate(self, path: Path, progress: tuple[int, str], *, online: bool, stage: int = 0) -> None:
        # 未登记的摘要只约束本路径。在线副本共享已见序号，离线副本不得提高共享下限。
        if online:
            self.minimum_serial = max(self.minimum_serial, progress[0])
        old, reached = self.pending.get(path, ((0, ""), 0))
        if old != progress or stage > reached:
            self.pending[path] = progress, stage

    def remember(self, progress: tuple[int, str], stage: int = 0) -> None:
        # 同一全局位置只能向前推进。完成前中断也不能退回上一个位置另选后继。
        if progress != self.live or stage > self.stage:
            self.live, self.stage = progress, stage


_handles: WeakValueDictionary[tuple[Path, str], _Observations] = WeakValueDictionary()
# 自动发布只需为每个文件身份保留一个进程内下限。逐链缓存仍随最后一个句柄释放。
_publications: dict[str, _Publication] = {}
_handles_lock = Lock()


def _after_fork() -> None:
    # 子进程继承已见位置，不能再等待只在父进程中存在的线程解锁。
    global _handles_lock
    _handles_lock = Lock()
    for state in list(_handles.values()):
        state.lock = Lock()
        state.recheck = True
    for publication in list(_publications.values()):
        publication.lock = Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


def _uri(file: Path) -> str:
    return file.absolute().as_uri() + "?mode=rw"


@contextmanager
def _locked_receipts(path: Path) -> Iterator[BinaryIO]:
    import fcntl

    # 所有进程先锁回执再开 SQLite 事务。两份独立恢复的副本共用回执时也不能各自发布分叉。
    try:
        with os.fdopen(os.open(path, os.O_RDWR | os.O_APPEND), "r+b") as stream:
            deadline = time.monotonic() + 3
            while True:
                try:
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN) or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.01)
            try:
                yield stream
            finally:
                # fork 出的子进程可能仍持有同一个打开文件描述，不能只依赖关闭时隐式解锁。
                fcntl.flock(stream, fcntl.LOCK_UN)
    except OSError as exc:
        raise HistoryUnavailable("无法独占读取或同步外部回执日志") from exc


def _receipt_version(stream: BinaryIO, path: Path | None = None) -> tuple[int, ...]:
    # flock 保护的是打开的文件。等待锁或持锁时路径被替换，旧描述符不能代表当前日志。
    info = os.fstat(stream.fileno())
    if path is not None and not os.path.samestat(info, path.stat()):
        raise HistoryConflict("持锁期间外部回执日志已被替换")
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns, info.st_size


def _append_receipt(stream: BinaryIO, digest: str) -> tuple[int, ...]:
    stream.seek(0, os.SEEK_END)
    if stream.write(bytes.fromhex(digest)) != 32:
        raise RecoveryRejectedError("外部回执日志写入不完整")
    stream.flush()
    written = _receipt_version(stream)
    os.fsync(stream.fileno())
    return written


@dataclass(frozen=True)
class _ReceiptStep:
    """进度只在进程内使用，按实际发布顺序编号。零表示选定摘要但还未完成第一步。"""

    path: Path
    header: bytes
    registry: ReceiptRegistry | None
    reserved: int
    synced: int


class _ReceiptFile:
    """一次持锁操作内的文件快照。"""

    def __init__(self, stream: BinaryIO, step: _ReceiptStep):
        self.step = step
        self.path = path = step.path
        header = step.header
        self.stream = stream
        self.version = _receipt_version(stream, path)
        self.digest = sha256(header)
        self.count, partial = divmod(self.version[-1] - len(header), 32)
        if stream.read(len(header)) != header or partial or self.count < 0:
            raise HistoryConflict("外部回执日志身份或长度无效")

    def verify(self, expected: bytes) -> None:
        if self.stream.read(len(expected)) != expected:
            raise HistoryConflict("外部回执日志与可信下限分叉")
        self.digest.update(expected)

    def require_unchanged(self) -> None:
        if _receipt_version(self.stream, self.path) != self.version:
            raise HistoryConflict("事务期间外部回执日志已改变")

    def append(self, digest: str) -> None:
        self.require_unchanged()
        written = _append_receipt(self.stream, digest)
        if written[-1] != self.version[-1] + 32:
            raise HistoryConflict("外部回执日志未按原位置追加")
        self.version = written
        self.count += 1
        self.digest.update(bytes.fromhex(digest))

    def verify_append(self) -> None:
        # 自己的追加会覆盖文件时间。只有复读才能发现写入和取得新版本之间的等长改写。
        self.require_unchanged()
        observed = sha256()
        self.stream.seek(0)
        remaining = self.version[-1]
        while remaining:
            block = self.stream.read(min(remaining, 256 * 1024))
            if not block:
                raise HistoryConflict("同步后的外部回执日志不完整")
            observed.update(block)
            remaining -= len(block)
        if observed.digest() != self.digest.digest():
            raise HistoryConflict("追加期间外部回执日志发生分叉")
        self.require_unchanged()


def receipt_paths_from_environment() -> dict[str, str]:
    return {layer.option: value for layer in RECEIPT_LAYERS
            if (value := os.environ.get("STRIDER_RECOVERY_" + layer.option.upper())) is not None}


@dataclass(frozen=True)
class _HistoryFiles:
    main: Path
    guard: Path | None
    published: Path | None
    floor: Path | tuple[Path, ...] | None
    receipts: Path | None
    archive: Path | None
    journal: Path | None
    fence_log: Path | None
    root_log: Path | None
    roles: tuple[RegistryRole, ...]
    commit_log: Path | None = None
    decision_log: Path | None = None
    audit_log: Path | None = None
    audit_registry_log: Path | None = None
    publication_log: Path | None = None
    trusted_position: Path | None = None
    trusted_position_log: Path | None = None

    @classmethod
    def resolve(cls, options: dict[str, Any]) -> tuple["_HistoryFiles", dict[RegistryRole, Any]]:
        # create 和重开共用公开参数名。按白名单取值，禁止把连接或检查点放入跨进程文件配置。
        def optional(name: str) -> Path | None:
            value = options[name]
            return Path(value).absolute() if value is not None else None

        raw = options["floor_path"]
        floor: Path | tuple[Path, ...] | None
        if isinstance(raw, tuple):
            if not raw or any(not isinstance(item, (str, Path)) or not item for item in raw):
                raise RecoveryRejectedError("可信下限路径组必须包含有效的文件路径")
            floors = tuple(Path(item).absolute() for item in raw)
            floor = floors[0] if len(floors) == 1 else floors
        else:
            floor = optional("floor_path")

        clients = registry_clients(options)
        roles = tuple(clients)
        paths: dict[str, Any] = {layer.field: optional(layer.option) for layer in RECEIPT_LAYERS}
        files = cls(
            Path(options["path"]).absolute(), optional("anchor_path"), optional("checkpoint_path"),
            floor, roles=roles, **paths,
        )
        if files.floor is not None and files.published is None:
            raise RecoveryRejectedError("独立可信下限需要全局提交检查点")
        if files.receipts is not None and (files.floor is None or os.name != "posix"):
            raise RecoveryRejectedError("外部回执日志需要独立可信下限及 POSIX 文件锁")
        if files.trusted_position is not None and (files.published is None or os.name != "posix"):
            raise RecoveryRejectedError("外部可信位置需要全局提交检查点及 POSIX 文件锁")
        for chain in (LEGACY_RECEIPTS, TRUSTED_POSITIONS):
            previous = None
            for layer in chain:
                path = getattr(files, layer.field)
                if path is not None and previous and previous.role not in roles:
                    raise RecoveryRejectedError(f"{layer.file_name}需要{previous.registry_name}")
                if layer.role in roles and path is None:
                    raise RecoveryRejectedError(f"{layer.registry_name}需要{layer.file_name}")
                previous = layer
        return files, clients

    @property
    def layers(self) -> Iterator[tuple[ReceiptLayer, Path]]:
        for layer in reversed(RECEIPT_LAYERS):
            if (path := getattr(self, layer.field)) is not None:
                yield layer, path

    @cached_property
    def prefix(self) -> str:
        tags = []
        for layer, _ in self.layers:
            if layer.role in self.roles:
                tags.append(layer.registry_tag)
            tags.append(layer.file_tag)
        if self.floor is not None:
            tags.append(f"pinned-{len(self.floor)}:" if isinstance(self.floor, tuple) else "pinned:")
        if self.published is not None:
            tags.append("tracked:")
        if self.guard is not None:
            tags.append("paired:")
        return "".join(tags)

    def logs(
        self, identity: str, registries: dict[RegistryRole, ReceiptRegistry],
    ) -> Iterator[_ReceiptStep]:
        header = (identity + "\n").encode("ascii")
        stage = 0
        for layer, path in self.layers:
            registry = registries.get(layer.role)
            if registry is not None:
                stage += 1
            yield _ReceiptStep(path, layer.header + header, registry, stage, stage + 1)
            stage += 1

    @cached_property
    def floors(self) -> dict[str, Path]:
        # 模式名只取内部序号。旧单文件的模式名、身份及表结构不变。
        if isinstance(self.floor, tuple):
            return {f"trusted_{index}": path for index, path in enumerate(self.floor, 1)}
        return {"trusted": self.floor} if self.floor else {}

    @cached_property
    def attachments(self) -> dict[str, Path]:
        attachments = {name: path for name, path in (
            ("guard", self.guard), ("published", self.published),
        ) if path is not None}
        return {**attachments, **self.floors}

    def positions(self, identity: str) -> Iterator[tuple[str, str]]:
        # 同一份下限的多个拷贝不能冒充不同位置。只绑定序号，整组搬迁不绑定绝对路径。
        yield "published.checkpoint", identity
        for name in self.floors:
            yield f"{name}.floor", identity if name == "trusted" else f"{name}:{identity}"

    def check_capacity(self) -> None:
        if len(self.floors) < 2:
            return
        # Python 3.10 没有 Connection.getlimit。先用空库探测实际 ATTACH 上限，避免留下半套文件。
        try:
            with closing(sqlite3.connect(":memory:")) as db:
                for name in self.attachments:
                    db.execute(f"ATTACH DATABASE ':memory:' AS {name}")
        except sqlite3.Error as exc:
            raise RecoveryRejectedError("SQLite 无法同时附加全部可信下限与检查点") from exc

    @contextmanager
    def transaction(self, *, write: bool) -> Iterator[sqlite3.Connection]:
        try:
            with closing(sqlite3.connect(_uri(self.main), uri=True, timeout=3)) as db, db:
                # schema 名只来自内部常量。重开时任何一份文件缺失都不可创建空库。
                schemas = ["main"]
                for name, path in self.attachments.items():
                    db.execute(f"ATTACH DATABASE ? AS {name}", (_uri(path),))
                    schemas.append(name)
                for name in schemas:
                    db.execute(f"PRAGMA {name}.synchronous=FULL")
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                if len(schemas) > 1 and any(
                    db.execute(f"PRAGMA {name}.journal_mode").fetchone() != ("delete",) for name in schemas
                ):
                    raise RecoveryRejectedError("多文件历史需要 SQLite DELETE 日志模式")
                yield db
        except sqlite3.Error as exc:
            # Python 3.10 尚无 sqlite_errorcode。仅补偿路径会重验同一事件一次。
            code = getattr(exc, "sqlite_errorcode", None)
            if (code is None and isinstance(exc, sqlite3.OperationalError)) or (
                code is not None and (code & 0xff) in (
                    sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CANTOPEN,
                )
            ):
                raise HistoryUnavailable("库外历史暂时不可用") from exc
            raise RecoveryRejectedError("库外历史不可用或格式无效") from exc


class RecoveryHistory:
    """同机进程共用的追加记录。可将每条链的最后确认位置另存于独立恢复的文件。"""

    @classmethod
    def create(
        cls, path: str | Path, *, anchor_path: str | Path | None = None,
        checkpoint_path: str | Path | None = None, floor_path: _FloorPath | None = None,
        receipt_log_path: str | Path | None = None, receipt_registry: Any = None,
        receipt_archive_path: str | Path | None = None, receipt_guard: Any = None,
        receipt_intent_log_path: str | Path | None = None, receipt_fence: Any = None,
        receipt_fence_log_path: str | Path | None = None, receipt_root: Any = None,
        receipt_root_log_path: str | Path | None = None, receipt_commit_registry: Any = None,
        receipt_commit_log_path: str | Path | None = None, receipt_decision_registry: Any = None,
        receipt_decision_log_path: str | Path | None = None, receipt_decision_log_registry: Any = None,
        receipt_audit_log_path: str | Path | None = None, receipt_audit_registry: Any = None,
        receipt_audit_registry_log_path: str | Path | None = None, receipt_publication_registry: Any = None,
        receipt_publication_log_path: str | Path | None = None, receipt_publication_log_registry: Any = None,
        trusted_position_path: str | Path | None = None, trusted_position_registry: Any = None,
        trusted_position_log_path: str | Path | None = None, trusted_position_log_registry: Any = None,
    ) -> "RecoveryHistory":
        files, clients = _HistoryFiles.resolve(locals())
        files.check_capacity()
        identity = files.prefix + uuid4().hex
        logs = list(files.logs(identity, {}))
        paths = [files.main, *files.attachments.values(), *(step.path for step in logs)]
        if len({p.resolve() for p in paths}) != len(paths) or any(p.exists() for p in paths):
            raise FileExistsError("库外历史、链头和检查点文件必须独立且尚未创建")
        headers = {step.path: step.header for step in logs}
        for target in paths:
            with target.open("xb") as created:
                if target in headers:
                    created.write(headers[target])
                    created.flush()
                    os.fsync(created.fileno())
        with files.transaction(write=True) as db:
            db.execute("CREATE TABLE main.identity (id TEXT PRIMARY KEY NOT NULL)")
            db.execute("INSERT INTO main.identity VALUES (?)", (identity,))
            fields = """chain TEXT NOT NULL, position INTEGER NOT NULL, previous TEXT NOT NULL,
                event TEXT NOT NULL, evidence TEXT NOT NULL, head TEXT NOT NULL,"""
            if files.published is None:
                db.execute(f"""CREATE TABLE main.history ({fields}
                    PRIMARY KEY (chain, position), UNIQUE (chain, previous)) WITHOUT ROWID""")
            else:
                # 已有记录同时保存全局追加顺序。独立文件只保留最后一次提交的位置与摘要。
                db.execute(f"""CREATE TABLE main.history ({fields}
                    serial INTEGER PRIMARY KEY, receipt TEXT NOT NULL,
                    UNIQUE (chain, position), UNIQUE (chain, previous))""")
                for table, owner in files.positions(identity):
                    db.execute(f"CREATE TABLE {table} (id TEXT PRIMARY KEY, serial INTEGER, receipt TEXT)")
                    db.execute(f"INSERT INTO {table} VALUES (?, 0, '')", (owner,))
            if files.guard is not None:
                db.execute("CREATE TABLE guard.identity (id TEXT PRIMARY KEY NOT NULL)")
                db.execute("INSERT INTO guard.identity VALUES (?)", (identity,))
                db.execute("""CREATE TABLE guard.tips (
                    chain TEXT PRIMARY KEY, position INTEGER NOT NULL, head TEXT NOT NULL
                ) WITHOUT ROWID""")
        sources: list[str] = []
        for role, client in clients.items():
            registry = ReceiptRegistry(client, identity, role)
            registry.initialize(exclude=",".join(sources))
            sources.append(registry.source)
        return cls._from_files(files, clients)

    @classmethod
    def _from_files(
        cls, files: _HistoryFiles, clients: dict[RegistryRole, Any], minimum: str | None = None,
    ) -> "RecoveryHistory":
        options = registry_options(clients)
        options.update((layer.option, path) for layer, path in files.layers)
        return cls(
            files.main, anchor_path=files.guard, checkpoint_path=files.published, floor_path=files.floor,
            minimum_checkpoint=minimum, **options,
        )

    def __init__(
        self, path: str | Path, *, anchor_path: str | Path | None = None,
        minimum_checkpoint: str | None = None, checkpoint_path: str | Path | None = None,
        inherited_checkpoint: str | None = None, floor_path: _FloorPath | None = None,
        receipt_log_path: str | Path | None = None, receipt_registry: Any = None,
        receipt_archive_path: str | Path | None = None, receipt_guard: Any = None,
        receipt_intent_log_path: str | Path | None = None, receipt_fence: Any = None,
        receipt_fence_log_path: str | Path | None = None, receipt_root: Any = None,
        receipt_root_log_path: str | Path | None = None, receipt_commit_registry: Any = None,
        receipt_commit_log_path: str | Path | None = None, receipt_decision_registry: Any = None,
        receipt_decision_log_path: str | Path | None = None, receipt_decision_log_registry: Any = None,
        receipt_audit_log_path: str | Path | None = None, receipt_audit_registry: Any = None,
        receipt_audit_registry_log_path: str | Path | None = None, receipt_publication_registry: Any = None,
        receipt_publication_log_path: str | Path | None = None, receipt_publication_log_registry: Any = None,
        trusted_position_path: str | Path | None = None, trusted_position_registry: Any = None,
        trusted_position_log_path: str | Path | None = None, trusted_position_log_registry: Any = None,
    ):
        self._files, clients = _HistoryFiles.resolve(locals())
        self._verified: set[str] = set()
        with self._files.transaction(write=False) as db:
            self.identity = self._identity(db)
        registries = {role: ReceiptRegistry(client, self.identity, role) for role, client in clients.items()}
        self._registry, self._intent = registries.get("receipts"), registries.get("intent")
        self._fence, self._root = registries.get("fence"), registries.get("root")
        self._commit, self._decision = registries.get("commit"), registries.get("decision")
        self._decision_log_registry, self._audit = registries.get("decision_log_registry"), registries.get("audit")
        self._publisher = registries.get("publisher")
        self._publication_log_registry = registries.get("publication_log_registry")
        self._trusted_position_registry = registries.get("trusted_position_registry")
        self._trusted_position_log_registry = registries.get("trusted_position_log_registry")
        self._steps = tuple(self._files.logs(self.identity, registries))
        self._registered_steps = {step.registry: step for step in self._steps if step.registry}
        self._verified_logs: dict[Path, tuple[tuple[int, ...], Any]] = {}
        self._location = self._files.main.resolve()
        self._online = bool(clients)
        with _handles_lock:
            self._state = _handles.setdefault((self._location, self.identity), _Observations())
            self._publication = _publications.setdefault(self.identity, _Publication()) if self._files.published else None
        self._guard = self._publication or self._state
        if self._publication:
            pins = [self._decode_checkpoint(value) for value in (minimum_checkpoint, inherited_checkpoint)
                    if value is not None]
            self._load_publication(pins)
        elif inherited_checkpoint is not None:
            raise RecoveryRejectedError("继承全局历史检查点需要自动发布")
        elif minimum_checkpoint is not None:
            self._check_minimum(self._decode_checkpoint(minimum_checkpoint))

    def __reduce__(self):
        # multiprocessing 的 spawn/forkserver 不继承进程缓存。只交接配置与已验证的前缀。
        return self._reopen, (self._files, self.checkpoint(), self._online)

    @classmethod
    def _reopen(cls, files: _HistoryFiles, minimum: str, online: bool) -> "RecoveryHistory":
        clients = {role: registry_from_environment(role) for role in files.roles}
        log = cls._from_files(files, clients, minimum)
        if online:
            log.bind_witness()
        return log

    def bind_witness(self) -> None:
        """启用在线校验前先验证原路径下限和同身份其他在线实例已见的提交。"""
        if self._publication:
            self._load_publication([], online=True)

    def check_registry_source(self, *sources: str) -> None:
        for step in self._steps:
            if step.registry and step.registry.source in sources:
                raise RecoveryRejectedError("回执登记须独立于控制、业务和见证 Redis")

    def worker_checkpoint(self) -> str | None:
        return self.checkpoint() if self._publication else None

    @staticmethod
    def _receipt(prior: str, serial: int, chain: str, position: int, head: str) -> str:
        data = json.dumps([prior, serial, chain, position, head], separators=(",", ":"))
        return sha256(data.encode()).hexdigest()

    def _check_publication(
        self, db: sqlite3.Connection, *, full: bool,
    ) -> tuple[tuple[int, str], dict[str, tuple[int, str]]]:
        assert self._publication is not None
        known, digest = self._publication.files.get(self._location, (0, ""))
        full = full or self._state.recheck
        if self._location in self._publication.pending:
            self._require_receipt(db, *self._publication.pending[self._location][0])
        if self._online and self._publication.live != (known, digest):
            self._require_receipt(db, *self._publication.live)
        # 增量核验也要重算已见边界，不能只看那一行保存的摘要。
        serial, receipt = 0, ""
        if not full and known > 1:
            serial = known - 1
            parent = db.execute("SELECT receipt FROM main.history WHERE serial=?", (serial,)).fetchone()
            if not parent or not isinstance(parent[0], str):
                raise RecoveryRejectedError("独立检查点缺少前驱")
            receipt = parent[0]
        tips: dict[str, tuple[int, str]] = {}
        disputed: set[str] = set()
        for number, chain, pos, previous, event, evidence, head, current in db.execute(
            "SELECT serial, chain, position, previous, event, evidence, head, receipt "
            "FROM main.history WHERE serial>=? ORDER BY serial", (serial + 1 if serial else -(2**63),),
        ):
            if (number != serial + 1 or type(pos) is not int or pos < 1
                    or not isinstance(chain, str) or not chain or not isinstance(head, str)
                    or self._receipt(receipt, number, chain, pos, head) != current):
                raise RecoveryRejectedError("独立检查点不连续")
            if number == known and current != digest:
                raise RecoveryRejectedError("独立检查点回退或分叉")
            self._validate(previous, event, evidence, head)
            if not full and number == known:
                if self._state.tips.get(chain) != (pos, head):
                    raise RecoveryRejectedError("已见提交与链头不符")
            else:
                prior = tips.get(chain)
                if prior is None and not full:
                    prior = self._state.tips.get(chain)
                if chain in disputed or (pos - 1, previous) != (prior or (0, "")):
                    raise RecoveryRejectedError("全局提交顺序与链内前驱不符")
            if event.startswith("disputed:"):
                disputed.add(chain)
            tips[chain] = pos, head
            serial, receipt = number, current

        if serial < known:
            raise RecoveryRejectedError("独立检查点回退或分叉")
        for table, owner in self._files.positions(self.identity):
            rows = db.execute(f"SELECT id, serial, receipt FROM {table} LIMIT 2").fetchall()
            if rows != [(owner, serial, receipt)]:
                if table == "published.checkpoint":
                    raise RecoveryRejectedError("独立检查点与历史不一致，须对账")
                raise RecoveryRejectedError("独立可信下限与全局提交不一致，须对账")
        if self._files.guard is not None:
            if full:
                saved = {key: (pos, head) for key, pos, head in db.execute("SELECT chain, position, head FROM guard.tips")}
                if saved != tips:
                    raise RecoveryRejectedError("库外历史与独立链头不一致，须对账")
            else:
                for key, tip in tips.items():
                    self._check_tip(db, key, tip)
        return (serial, receipt), tips

    def _observe(self, progress: tuple[int, str], tips: dict[str, tuple[int, str]]) -> None:
        assert self._publication is not None
        self._publication.pending.pop(self._location, None)
        self._publication.files[self._location] = progress
        if self._online:
            self._publication.remember(progress, self._steps[-1].synced if self._steps else 0)
        self._state.tips.update(tips)
        self._state.recheck = False

    def _remember_file(self, step: _ReceiptStep, progress: tuple[int, str], *, synced: bool) -> None:
        assert self._publication is not None
        stage = step.synced if synced else 0
        if not self._online or (self._files.roles and self._publication.live != progress):
            # 离线同步也约束本路径，但不能替在线副本选定摘要或抬高下限。
            self._publication.candidate(self._location, progress, online=self._online, stage=stage)
        else:
            self._publication.remember(progress, stage)

    def _check_receipts(
        self, db: sqlite3.Connection, logs: list[_ReceiptFile], progress: tuple[int, str], *, full: bool,
    ) -> None:
        assert self._publication is not None
        serial = progress[0]
        known = self._publication.files.get(self._location, (0, ""))[0]
        # 只有最后一条可能尚未完全发布，任何后写的文件都不能领先。
        count = logs[-1].count
        if (count < known or serial - count not in (0, 1) or logs[0].count > serial
                or any(a.count < b.count for a, b in zip(logs, logs[1:]))):
            raise HistoryConflict("外部回执日志与可信下限不连续")
        if not full and count != serial:
            self._check_publication(db, full=True)
        # 同一快照只有一个回执序列。所有文件共享最短前缀，领先的文件只多出已验证的最后一项。
        prior = ""
        if not full and count == serial == known and known:
            # 文件版本未变仍逐份复读边界，沿用包含文件头和完整前缀的摘要。
            tail = bytes.fromhex(progress[1])
            for log in logs:
                log.stream.seek(-32, os.SEEK_END)
                if log.stream.read(32) != tail:
                    raise HistoryConflict("外部回执日志与可信下限分叉")
                log.digest = self._verified_logs[log.path][1].copy()
                log.require_unchanged()
        else:
            prior = self._verify_prefixes(db, logs, count, progress, known)
        if count != serial:
            self._publish_receipt(logs, (count, prior), progress)
        else:
            self._confirm_receipts(list(reversed(self._registered_steps)), progress)

    def _verify_prefixes(
        self, db: sqlite3.Connection, logs: list[_ReceiptFile], count: int, progress: tuple[int, str], known: int,
    ) -> str:
        serial, head = progress
        prior = ""
        rows = db.execute(
            "SELECT receipt FROM main.history WHERE serial BETWEEN 1 AND ? ORDER BY serial", (count,),
        )
        # 按文件顺序处理最后一块。每核实一份完整日志立即记录位置，后续读操作中断也不能遗忘。
        remaining = count
        last = b""
        valid = len(logs)
        failure = None
        while block := rows.fetchmany(1024):
            expected = b"".join(bytes.fromhex(row[0]) for row in block)
            prior = block[-1][0]
            remaining -= len(block)
            if not remaining:
                last = expected
                break
            # 前缀损坏时只继续核实排在出错文件之前的日志。
            for index in range(valid):
                try:
                    logs[index].verify(expected)
                except (HistoryConflict, OSError) as exc:
                    valid, failure = index, exc
                    break
        for log in logs[:valid]:
            log.verify(last + bytes.fromhex(head) if log.count > count else last)
            if log.count > known:
                # 已读到并校验过完整后继。重同步或下一份文件的检查失败也不能另选分支。
                if log.count == serial:
                    self._remember_file(log.step, progress, synced=False)
                # 前一个进程可能在写入最后一条后、同步前退出。
                os.fsync(log.stream.fileno())
            if log.count == serial:
                self._remember_file(log.step, progress, synced=True)
            log.require_unchanged()
        if failure:
            raise failure
        return prior

    def _confirm_receipts(
        self, registries: list[ReceiptRegistry], progress: tuple[int, str], selected: bool = True,
    ) -> None:
        if not registries:
            return
        publication = self._publication
        assert publication is not None
        # 正向核对已选定的前缀时，首库可能在批次中。逆向全查则最后单独核实首库。
        # 接手其他进程的提交时，一旦核实裁决就约束同身份的所有在线副本，不能等到下一次写成功。
        if len(registries) > 1:
            ReceiptRegistry.verify_all(registries[:-1], progress)
            if selected and registries[0] is next(iter(self._registered_steps)):
                # 正向批次排除了本层，批内日志均已同步。只记至已查实的最后一层。
                publication.remember(progress, self._registered_steps[registries[-2]].synced)
        registries[-1].confirm(progress)
        if selected:
            pending, synced = publication.pending.get(self._location, (progress, 0))
            publication.remember(progress, synced if pending == progress else 0)

    def _publish_receipt(
        self, logs: list[_ReceiptFile], prior: tuple[int, str], progress: tuple[int, str],
    ) -> None:
        publication = self._publication
        assert publication is not None

        publication.candidate(self._location, progress, online=self._online)

        def reached(stage: int) -> bool:
            return (publication.live == progress and publication.stage >= stage
                    or publication.pending[self._location][1] >= stage)

        # 每越过一个登记，就把它从待核对的前驱移到已选定的前缀。文件本身不参与裁决。
        remaining = list(reversed(self._registered_steps))
        confirmed: list[ReceiptRegistry] = []

        def check_before_write() -> None:
            self._confirm_receipts(remaining, prior, False)
            self._confirm_receipts(confirmed, progress)
            for log in logs:
                log.require_unchanged()

        for log in logs:
            step = log.step
            registry = step.registry
            if registry:
                remaining.pop()
            if log.count == progress[0]:
                if registry:
                    confirmed.append(registry)
                continue
            if reached(step.synced):
                raise HistoryConflict("已同步的外部回执日志发生回退")
            if registry and not reached(step.reserved):
                check_before_write()
                try:
                    registry.confirm(progress, prior)
                except (ReceiptUnconfirmed, RedisError) as exc:
                    # 连接建立或选库中断时，本地候选还未参与裁决。结果未知仍须按原摘要追查。
                    if not isinstance(exc, ReceiptUnconfirmed) or exc.dispatched:
                        publication.remember(progress)
                    raise
                publication.remember(progress, step.reserved)
            if registry:
                confirmed.append(registry)
            check_before_write()
            # 同步异常不证明追加失败。允许重试相同摘要，不得另选分支。
            self._remember_file(step, progress, synced=False)
            log.append(progress[1])
            # fsync 已成功，即使随后的路径复验发现回退，也不能再当作尚未追加。
            self._remember_file(step, progress, synced=True)
            log.verify_append()
        self._confirm_receipts(list(reversed(self._registered_steps)), progress)

    @contextmanager
    def _open(
        self, *, write: bool, full: bool = False, pins: list[list[object]] | None = None, online: bool = False,
    ) -> Iterator[sqlite3.Connection]:
        with ExitStack() as stack:
            logs = []
            for step in self._steps:
                stream = stack.enter_context(_locked_receipts(step.path))
                logs.append(_ReceiptFile(stream, step))
            with self._files.transaction(write=write) as db:
                if self._identity(db) != self.identity:
                    raise RecoveryRejectedError("库外历史文件已被替换")
                if not self._publication:
                    yield db
                    return
                if pins is not None:
                    self._require_pins(db, pins, online)
                # 日志版本变化后不可沿用增量验证。先逐行验证序号、回执和链内前驱，再跨文件比较字节。
                full = full or self._state.recheck or any(
                    log.path not in self._verified_logs or self._verified_logs[log.path][0] != log.version
                    for log in logs
                )
                progress, tips = self._check_publication(db, full=full)
                if (online or self._online) and progress[0] < self._publication.minimum_serial:
                    raise RecoveryRejectedError("独立检查点回退或分叉")
                if logs:
                    self._check_receipts(db, logs, progress, full=full)
                if online:
                    self._online = True
                self._observe(progress, tips)
                yield db
                if write:
                    pending, tips = self._check_publication(db, full=False)
                for log in logs:
                    log.require_unchanged()
            if write:
                if logs and pending != progress:
                    self._publish_receipt(logs, progress, pending)
                    for log in logs:
                        log.require_unchanged()
                self._observe(pending, tips)
            self._verified_logs = {log.path: (log.version, log.digest) for log in logs}

    def _snapshot(self, db: sqlite3.Connection) -> dict[str, tuple[int, str]]:
        chains = {row[0] for row in db.execute("SELECT DISTINCT chain FROM main.history")}
        if self._files.guard is not None:
            chains.update(row[0] for row in db.execute("SELECT chain FROM guard.tips"))
        chains.update(key for key, tip in self._state.tips.items() if tip[0])
        return {key: self._read(db, key, full=True, inspecting=True) for key in sorted(chains)}

    def checkpoint(self) -> str:
        """导出供调用方独立保管的可信下限。启用自动发布时，提交序号和摘要覆盖所有链。"""
        with self._guard.lock:
            with self._open(write=False, full=True) as db:
                snapshot = self._snapshot(db) if self._files.published is None else None
            if snapshot is not None:
                if not snapshot:
                    raise RecoveryRejectedError("空历史没有可用的检查点")
                return json.dumps(["v1", self.identity, list(snapshot.items())], separators=(",", ":"))
            assert self._publication is not None
            progress = self._publication.files[self._location]
            if not progress[0]:
                raise RecoveryRejectedError("空历史没有可用的检查点")
            return json.dumps(["v2", self.identity, progress], separators=(",", ":"))

    @staticmethod
    def _require_receipt(db: sqlite3.Connection, serial: int, receipt: str) -> None:
        if serial and db.execute("SELECT receipt FROM main.history WHERE serial=?", (serial,)).fetchone() != (receipt,):
            raise RecoveryRejectedError("库外历史早于可信检查点或已分叉")

    def _require_pins(self, db: sqlite3.Connection, pins: list[list[object]], online: bool) -> None:
        # 在同一快照内逐个验证下限。即便位置不同，也不能仅选序号更高的一份。
        assert self._publication is not None
        for pin in pins:
            if (len(pin) != 2 or type(pin[0]) is not int or not 0 < pin[0] < 2**63
                    or not isinstance(pin[1], str) or not re.fullmatch("[0-9a-f]{64}", pin[1])):
                raise RecoveryRejectedError("库外历史检查点位置或摘要无效")
            self._require_receipt(db, pin[0], pin[1])
        if online:
            self._require_receipt(db, *self._publication.live)

    def _load_publication(self, pins: list[list[object]], *, online: bool = False) -> None:
        with self._guard.lock, self._open(write=False, full=True, pins=pins, online=online):
            pass

    def _decode_checkpoint(self, checkpoint: str) -> list[object]:
        try:
            data = json.loads(checkpoint)
        except (ValueError, TypeError, RecursionError) as exc:
            raise RecoveryRejectedError("库外历史检查点无效") from exc
        version = "v2" if self._files.published is not None else "v1"
        if (not isinstance(data, list) or len(data) != 3 or data[:2] != [version, self.identity]
                or not isinstance(data[2], list) or not data[2]):
            raise RecoveryRejectedError("库外历史检查点身份或格式不符")
        return data[2]

    def _check_minimum(self, rows: list[object]) -> None:
        seen: set[str] = set()
        with self._guard.lock:
            with self._open(write=False) as db:
                for row in rows:
                    if (not isinstance(row, list) or len(row) != 2 or not isinstance(row[0], str)
                            or not row[0] or row[0] in seen or not isinstance(row[1], list) or len(row[1]) != 2):
                        raise RecoveryRejectedError("库外历史检查点链标识无效")
                    key, (position, head) = row
                    if (type(position) is not int or not 0 < position < 2**63 or not isinstance(head, str)
                            or not re.fullmatch("[0-9a-f]{40}", head)
                            or not self._contains(db, key, (position, head))):
                        raise RecoveryRejectedError("库外历史早于可信检查点或已分叉")
                    self._read(db, key, full=True, inspecting=True)
                    seen.add(key)

    @staticmethod
    def _contains(db: sqlite3.Connection, chain: str, tip: tuple[int, str]) -> bool:
        return db.execute(
            "SELECT head FROM main.history WHERE chain=? AND position=?", (chain, tip[0]),
        ).fetchone() == (tip[1],)

    def _identity(self, db: sqlite3.Connection) -> str:
        rows = db.execute("SELECT id FROM main.identity LIMIT 2").fetchall()
        pattern = self._files.prefix + r"[0-9a-f]{32}"
        if len(rows) != 1 or not isinstance(rows[0][0], str) or not re.fullmatch(pattern, rows[0][0]):
            raise RecoveryRejectedError("库外历史身份或链头配置不符")
        if self._files.guard is not None and db.execute("SELECT id FROM guard.identity LIMIT 2").fetchall() != rows:
            raise RecoveryRejectedError("库外历史与独立链头身份不符")
        return rows[0][0]

    @staticmethod
    def _link(previous: str, event: str, evidence: str) -> str:
        # 与 Redis 脚本中的 sha1hex 一致，仅用来检测记录损坏与断链。
        return sha1(f"{previous}:{event}:{evidence}".encode(), usedforsecurity=False).hexdigest()

    def _validate(self, previous: str, event: str, evidence: str, head: str) -> None:
        if (not all(isinstance(value, str) for value in (previous, event, evidence))
                or self._link(previous, event, evidence) != head):
            raise RecoveryRejectedError("库外历史记录校验失败")

    @staticmethod
    def _check_tip(db: sqlite3.Connection, chain: str, expected: tuple[int, str] | None) -> None:
        tip = db.execute("SELECT position, head FROM guard.tips WHERE chain=?", (chain,)).fetchone()
        if expected != tip:
            raise RecoveryRejectedError("库外历史与独立链头不一致，须对账")

    def _read(
        self, db: sqlite3.Connection, chain: str, *, full: bool,
        origin: tuple[str, str] | None = None, inspecting: bool = False,
    ) -> tuple[int, str]:
        latest = db.execute(
            "SELECT position, head FROM main.history WHERE chain=? ORDER BY position DESC LIMIT 1", (chain,),
        ).fetchone()
        if self._files.guard is not None:
            self._check_tip(db, chain, latest)

        # 重新打开先校验全链，此后从已确认处检查其他进程的追加。不能接受同身份的旧副本或旁支。
        known = self._state.tips.get(chain, (0, ""))
        if known[0] and not self._contains(db, chain, known):
            raise RecoveryRejectedError("库外历史回退或分叉，须对账")
        same_execution = False
        # 共享已见位置只约束回退。每个新句柄仍要独立验证前缀是否完整。
        inspect_chain = origin is not None or (self._files.published is None and (full or chain not in self._verified))
        position, head = (0, "") if inspect_chain else known
        disputed = False
        for index, previous, event, evidence, current in db.execute(
            "SELECT position, previous, event, evidence, head FROM main.history "
            "WHERE chain=? AND position>=? ORDER BY position", (chain, position),
        ):
            if type(index) is not int or index < 1 or not isinstance(event, str):
                raise RecoveryRejectedError("库外历史记录无效")
            at_known_tip = index == position and current == head
            if not at_known_tip and (index != position + 1 or previous != head):
                raise RecoveryRejectedError("库外历史断链")
            self._validate(previous, event, evidence, current)
            disputed = event.startswith("disputed:")
            if disputed and (index, current) != latest:
                raise HistoryDisputed("断链撤销后存在额外记录，须独立对账")
            if origin is not None:
                # 必须找到确切的控制端证据，且自该位置以来一直是同一核销序号。
                if current == origin[0]:
                    same_execution = True
                suffix = ":" + origin[1]
                reserved = event.startswith("reserved:") and event.rpartition(":")[0].endswith(suffix)
                if event.startswith("close:") or not (event.endswith(suffix) or reserved):
                    same_execution = False
            position, head = index, current
        if (position, head) != (latest or (0, "")):
            raise RecoveryRejectedError("库外历史位置无效")
        self._remember_chain(chain, (position, head))
        if disputed and not inspecting:
            raise HistoryDisputed("库外历史已记录断链撤销，须独立对账")
        if origin is not None and not same_execution:
            raise RecoveryRejectedError("撤销位置不属于当前执行，保留已确认的历史")
        return position, head

    def _remember_chain(self, chain: str, tip: tuple[int, str]) -> None:
        # 自动发布已核实全局位置。旧格式读到的已提交链头即使导致本次拒绝，也约束后续回退。
        # 本事务插入的新位置则必须等 SQLite 提交后才能记住。
        if self._files.published is None:
            self._state.tips[chain] = tip
            self._verified.add(chain)

    def confirmed_tip(self, chain: str, head: str) -> bool:
        """仅供失联时决定能否撤销。已见位置不能替代读证、补记或退出确认。"""
        with self._guard.lock:
            return bool(head) and self._state.tips.get(chain, (0, ""))[1] == head

    def head(self, chain: str, *, full: bool = False) -> str:
        with self._guard.lock, self._open(write=False, full=full) as db:
            return self._read(db, chain, full=full)[1]

    def dispute(
        self, chain: str, origin: str, revision_digest: str, evidence: str, *, offline: bool = False,
    ) -> None:
        """仅撤销从控制库所证位置延续至今的同一次执行。未知分支不得写入。"""
        with self._guard.lock:
            with self._open(write=True, full=True) as db:
                position, previous = self._read(db, chain, full=True, origin=(origin, revision_digest))
                # 仅失联且控制与库外原本同头，才可能事后核实同一执行的关闭。永不续接该链。
                reason = "offline:" + revision_digest if offline and previous == origin else "close"
                event = f"disputed:{reason}:{uuid4().hex}"
                head = self._link(previous, event, evidence)
                self._insert(db, chain, position + 1, previous, event, evidence, head)
            self._remember_chain(chain, (position + 1, head))

    def confirm_offline(self, chain: str, origin: str, revision_digest: str) -> None:
        with self._guard.lock, self._open(write=False, full=True) as db:
            position, _ = self._read(db, chain, full=True, inspecting=True)
            row = db.execute(
                "SELECT previous, event FROM main.history WHERE chain=? AND position=?", (chain, position),
            ).fetchone()
            if not row or row[0] != origin or not row[1].startswith(f"disputed:offline:{revision_digest}:"):
                raise HistoryDisputed("断链撤销与本次失联前的位置不符，须独立对账")

    def advance(self, chain: str, previous: str, event: str, evidence: str, head: str) -> None:
        self._validate(previous, event, evidence, head)
        with self._guard.lock:
            with self._open(write=True) as db:
                position, current = self._read(db, chain, full=False)
                if current != head:
                    if current != previous:
                        raise HistoryConflict("库外历史已推进，禁止回写旧记录")
                    position += 1
                    self._insert(db, chain, position, previous, event, evidence, head)
            self._remember_chain(chain, (position, head))

    def _insert(
        self, db: sqlite3.Connection, chain: str, position: int, previous: str, event: str, evidence: str, head: str,
    ) -> None:
        row = (chain, position, previous, event, evidence, head)
        if self._files.published is None:
            inserted = db.execute("INSERT INTO main.history VALUES (?, ?, ?, ?, ?, ?)", row)
        else:
            serial, prior = db.execute("SELECT serial, receipt FROM published.checkpoint").fetchone()
            receipt = self._receipt(prior, serial + 1, chain, position, head)
            inserted = db.execute("INSERT INTO main.history VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (*row, serial + 1, receipt))
            for table, owner in self._files.positions(self.identity):
                advanced = db.execute(
                    f"UPDATE {table} SET serial=?, receipt=? WHERE id=? AND serial=? AND receipt=?",
                    (serial + 1, receipt, owner, serial, prior),
                )
                if advanced.rowcount != 1:
                    raise HistoryConflict("独立检查点或可信下限未按原位置推进")
        if inserted.rowcount != 1:
            raise RecoveryRejectedError("库外历史未写入")
        if self._files.guard is not None:
            saved = db.execute("INSERT OR REPLACE INTO guard.tips VALUES (?, ?, ?)", (chain, position, head))
            if saved.rowcount != 1:
                raise RecoveryRejectedError("独立链头未写入")
            if self._files.published is None:
                self._check_tip(db, chain, (position, head))
