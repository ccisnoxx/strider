"""原生只读库存。计数对应保留的物理状态，不能用于推断已清理的历史。"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import re
from typing import Any
from weakref import ReferenceType, ref

import redis
from redis.exceptions import RedisClusterException, RedisError

from strider.core.events import (
    EventOutboxStore,
    EventStatus,
    InMemoryEventOutboxStore,
    RedisEventOutboxStore,
    _RunOutboxView,
)
from strider.core.task_diagnostics import (
    batch_settlement as batch_settlement,
    dispatch_inventory as dispatch_inventory,
    run_settlement as run_settlement,
    task_inventory as task_inventory,
)
from strider.queue.base import InMemoryLeaseQueue, QueueBackend
from strider.queue.partition_coordinator import RedisPartitionCoordinator
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import READ_COOPERATIVE_ACKS_LUA, RedisLeaseQueue


class InventoryUnavailable(ValueError):
    """必要证据缺失，调用方应保留未决状态。"""

    def __init__(self, field: str, reason: str):
        self.field = field
        self.reason = reason
        super().__init__(f"库存不可核实 {field} ({reason})")


@dataclass(frozen=True)
class RedisSource:
    namespace: str
    db: int
    process_run_id: str


@dataclass(frozen=True)
class InventoryScope:
    backend: str
    namespace: str | None
    runtime_run_id: str | None = None
    sources: tuple[RedisSource, ...] = ()
    instance: ReferenceType[Any] | None = None
    index_generation: str | None = None
    cooperation_seal: str | None = None


class Inventory(dict[str, int]):
    """保留按键读取的计数合同。范围和缺证原因不混入计数字典。"""

    def __init__(self, counts: dict[str, int], scope: InventoryScope, missing: dict[str, str]):
        for field, value in counts.items():
            if type(value) is not int or value < 0:
                raise InventoryUnavailable(field, "invalid_count")
        super().__init__(counts)
        self.scope = scope
        self.missing = missing

    def __setitem__(self, key: str, value: int) -> None:
        # C05 旧适配器还会另读一次 SCARD。不得以第二个时刻的裸计数覆盖缺证或冲突。
        if key == "cooperative_acks" and (type(value) is not int or self.get(key) != value):
            raise InventoryUnavailable(key, "unverified_override")
        super().__setitem__(key, value)

    def require(self, field: str) -> int:
        if field not in self:
            raise InventoryUnavailable(field, self.missing.get(field, "unsupported"))
        return self[field]


def _primary(client: Any, key: str) -> Any:
    # 在键所属主节点使用原生 MULTI/EXEC，避免集群管线分发无键 INFO。
    if isinstance(client, redis.RedisCluster):
        node = client.get_node_from_key(key)
        if node is None:
            raise InventoryUnavailable("scope", "no_primary")
        client = client.get_redis_connection(node)
    return client


@contextmanager
def queue_inventory_guard(queue: RedisLeaseQueue):
    """跨读取核对队列、协作索引和 Redis 进程。仅正常退出后可采用区间内的库存。"""
    names = (
        "cooperation", "seed_proofs", "cooperative_ack_header", "cooperative_acks", "run_results",
        "ready", "delayed", "processing", "dead", "uncertain", "staged", "acknowledged_epochs",
        "delivery_receipts", "prior_failures", "completed", "pending_root_acks", "payload", "meta",
        "lease", "uncertain_meta", "staged_ts", "tombstone_evictions", "eviction_baseline",
    )
    client = _primary(queue.get_shared_redis_client(), queue.key_ready)
    with client.pipeline() as guard:
        guard.watch(*(getattr(queue, "key_" + name) for name in names))
        source = guard.info("server")["run_id"]
        yield
        guard.multi()
        guard.info("server")
        info, = guard.execute()
        if info["run_id"] != source:
            raise InventoryUnavailable("scope", "process_changed")


def _pipeline(client: Any, key: str) -> Any:
    pipe = _primary(client, key).pipeline(transaction=True)
    pipe.info("server")
    return pipe


def _read(pipe: Any, namespace: str) -> tuple[RedisSource, list[Any]]:
    rows = pipe.execute()
    server = rows.pop(0)
    identity = server.get("run_id")
    if not isinstance(identity, str) or not identity:
        raise InventoryUnavailable("scope", "process_identity_missing")
    db = int(pipe.connection_pool.connection_kwargs.get("db", 0))
    return RedisSource(namespace, db, identity), rows


_STATES = ("ready", "delayed", "processing", "dead", "uncertain")
_RECEIPTS = ("staged", "pending_acks", "failure_receipts", "prior_failures")
_PHYSICAL = (*_STATES, *_RECEIPTS)


def _evictions(value: Any, baseline: Any) -> int | None:
    # 老版指标在丢键后仍可能从 1 重新累计，缺少首次写入依据时拒绝采信。
    if value is None:
        return None
    if isinstance(value, bytes) and value.isascii():
        value = value.decode("ascii")
    if (not isinstance(value, str) or not value.isascii() or not value.isdecimal()
            or len(value) > 19 or str(int(value)) != value or int(value) > 2**63 - 1):
        raise InventoryUnavailable("tombstone_evictions", "invalid_counter")
    if baseline not in ("1", b"1", "1:output:v1", b"1:output:v1"):
        return None
    return int(value)


def _physical(queue: RedisLeaseQueue) -> tuple[RedisSource, dict[str, int], int | None, bool]:
    return _read_physical(queue, _pipeline(queue._redis, queue.key_ready))


def _read_physical(queue: RedisLeaseQueue, pipe: Any) -> tuple[RedisSource, dict[str, int], int | None, bool]:
    for command, name in _PHYSICAL_READS:
        pipe.execute_command(command, getattr(queue, "key_" + name))
    source, rows = _read(pipe, queue.queue_id)
    counts, evictions, cooperative = _physical_counts(queue, rows)
    return source, counts, evictions, cooperative


_PHYSICAL_READS = (
    *(("ZCARD", name) for name in _STATES),
    *(("HLEN", name) for name in ("staged", "acknowledged_epochs", "delivery_receipts", "prior_failures")),
    ("ZCARD", "completed"), ("HLEN", "pending_root_acks"), ("HLEN", "payload"), ("HLEN", "meta"),
    ("HLEN", "lease"), ("HLEN", "uncertain_meta"), ("ZCARD", "staged_ts"),
    ("GET", "tombstone_evictions"), ("GET", "eviction_baseline"),
    ("HLEN", "cooperation"), ("HLEN", "cooperative_ack_header"), ("SCARD", "cooperative_acks"),
)


def _physical_counts(queue: RedisLeaseQueue, rows: list[Any]) -> tuple[dict[str, int], int | None, bool]:
    *values, payload, meta, leases, uncertain, staged, evictions, baseline, group, header, acks = rows
    counts = dict(zip((*_PHYSICAL, "completed", "pending_root_acks"), values, strict=True))
    if (payload != sum(counts[name] for name in _STATES) or meta != payload
            or leases != counts["processing"] or uncertain != counts["uncertain"]
            or staged != counts["staged"]):
        raise InventoryUnavailable(queue.queue_id, "queue_index_mismatch")
    if queue.governance.completed_tombstone_ttl_seconds is None and (evictions is not None or baseline is not None):
        raise InventoryUnavailable(queue.queue_id, "unexpected_tombstone_counter")
    return counts, _evictions(evictions, baseline), bool(group or header or acks)


def _watched_recovery_inventory(queue: RedisLeaseQueue, pipe: Any, process_id: str) -> Inventory:
    """在独立恢复的已有 WATCH 内读取库存，不重复取连接或提前 EXEC。"""
    commands, names = zip(*_PHYSICAL_READS)
    keys = [getattr(queue, "key_" + name) for name in names]
    rows = pipe.eval("""
        local rows = {}
        for i, key in ipairs(KEYS) do rows[i] = redis.call(ARGV[i], key) end
        return rows
    """, len(keys), *keys, *commands)
    counts, evictions, cooperative = _physical_counts(queue, rows)
    if cooperative:
        raise InventoryUnavailable("queue", "unexpected_cooperation")
    if evictions is not None:
        counts["tombstone_evictions"] = evictions
    source = RedisSource(queue.queue_id, int(pipe.connection_pool.connection_kwargs.get("db", 0)), process_id)
    return Inventory(counts, InventoryScope("redis_queue", queue.queue_id, sources=(source,)), {})


def _coordinator(coord: RedisPartitionCoordinator) -> tuple[RedisSource, dict[str, int], int | None, str | bytes | None]:
    pipe = _pipeline(coord._redis, coord.key_active)
    pipe.scard(coord.key_active)
    pipe.zcard(coord.key_reserved)
    pipe.zcard(coord.key_completed)
    pipe.hlen(coord.key_pending_root_acks)
    pipe.get(coord.key_tombstone_evictions)
    pipe.get(coord.key_eviction_baseline)
    pipe.get(coord.key_epoch)
    pipe.hlen(coord.key_route)
    source, rows = _read(pipe, coord.queue_id)
    active, reserved, completed, pending, evictions, baseline, epoch, routes = rows
    if active > routes or (routes and not epoch):
        raise InventoryUnavailable(coord.queue_id, "coordinator_index_mismatch")
    return source, dict(coordinator_active=active, reserved=reserved, completed=completed,
                        pending_root_acks=pending), _evictions(evictions, baseline), epoch


def _partitioned(queue: PartitionedQueueBackend) -> tuple[InventoryScope, dict[str, int], int | None]:
    coord = queue.coordinator
    if not isinstance(coord, RedisPartitionCoordinator):
        raise InventoryUnavailable("coordinator", "unsupported_backend")
    bands = ("high", "normal") if queue.enable_priority_fairness else ("all",)
    parts = queue._partitions
    if (len(parts) != queue.num_partitions or any(tuple(part) != bands for part in parts)
            or queue._all_shards != [q for part in parts for q in part.values()]):
        raise InventoryUnavailable("queue", "incomplete_topology")
    before = _coordinator(coord)
    sources = [before[0]]
    counts = dict.fromkeys(_PHYSICAL, 0)
    for i, part in enumerate(parts):
        for band, shard in part.items():
            suffix = "" if band == "all" else ":" + band[0]
            if (not isinstance(shard, RedisLeaseQueue) or shard._redis is not coord._redis
                    or shard.queue_id != f"{coord.queue_id}:p{i}{suffix}"
                    or shard.governance.completed_tombstone_ttl_seconds is not None):
                raise InventoryUnavailable("queue", "shard_binding_mismatch")
            source, physical, evictions, cooperative = _physical(shard)
            if cooperative:
                raise InventoryUnavailable(shard.queue_id, "unexpected_cooperative_shard")
            if physical["completed"] or physical["pending_root_acks"] or evictions is not None:
                raise InventoryUnavailable(shard.queue_id, "unexpected_shard_evidence")
            sources.append(source)
            for name in _PHYSICAL:
                counts[name] += physical[name]
    if _coordinator(coord) != before:
        raise InventoryUnavailable("coordinator", "changed_during_read")
    counts.update(before[1])
    if counts["coordinator_active"] < counts["ready"] + counts["processing"] + counts["delayed"]:
        raise InventoryUnavailable("coordinator", "active_index_mismatch")
    scope = InventoryScope("partitioned_redis", coord.queue_id, sources=tuple(sources))
    return scope, counts, before[2]


def _memory_queue(queue: InMemoryLeaseQueue) -> dict[str, int]:
    with queue._lock:
        stats = queue.stats()
        return dict(ready=stats.ready, delayed=stats.delayed, processing=stats.processing,
                    dead=stats.dead, uncertain=stats.uncertain, completed=len(queue._completed),
                    staged=len(queue._staged), pending_acks=len(queue._acknowledged_epochs),
                    pending_root_acks=len(queue._pending_root_acks),
                    failure_receipts=len(queue._delivery_receipts), prior_failures=len(queue._prior_failures),
                    tombstone_evictions=stats.completed_tombstone_evictions)


def _cooperative_inventory(
    queue: RedisLeaseQueue, source: RedisSource, counts: dict[str, int], raw: int | None,
    missing: dict[str, str], expected: str | None,
) -> tuple[InventoryScope, dict[str, int], int | None]:
    keys = [queue.key_cooperation, queue.key_cooperative_ack_header, queue.key_cooperative_acks,
            queue.key_seed_proofs, queue.key_run_results]
    node = _primary(queue.get_shared_redis_client(), queue.key_ready)
    with node.pipeline(transaction=True) as pipe:
        pipe.watch(*keys)
        remaining: int | str = ""
        ref = digest = ""
        while True:
            page = pipe.eval(
                READ_COOPERATIVE_ACKS_LUA, len(keys), *keys, source.process_run_id, expected or "",
                remaining, ref, digest,
            )
            items = [v.decode() if isinstance(v, bytes) else v for v in page]
            if items[0] != "ok":
                missing["cooperative_acks"] = items[0]
                return InventoryScope("redis_queue", queue.queue_id, sources=(source,)), counts, raw
            _, count, runtime, generation, seal, left, ref, digest = items
            # 只接受 Redis 整数。空字符串不能表示末页，续页必须严格推进。
            if (type(count) is not int or type(left) is not int or not 0 <= left <= count
                    or (isinstance(remaining, int) and left >= remaining)):
                raise InventoryUnavailable("cooperative_acks", "invalid_ack_page")
            remaining = left
            if not remaining:
                break
        pipe.multi()
        pipe.info("server")
        final, counts, raw, _ = _read_physical(queue, pipe)
        if final != source:
            raise InventoryUnavailable("cooperative_acks", "process_changed")
    if any(counts[k] for k in (*_STATES, "staged", "pending_acks", "pending_root_acks")):
        missing["cooperative_acks"] = "ack_queue_not_drained"
        return InventoryScope("redis_queue", queue.queue_id, sources=(source,)), counts, raw
    counts["cooperative_acks"] = count
    del missing["cooperative_acks"]
    return InventoryScope("redis_queue", queue.queue_id, runtime, (source,),
                          index_generation=generation, cooperation_seal=seal), counts, raw


def queue_inventory(
    queue: QueueBackend, *, expected_scope: InventoryScope | None = None,
    expected_cooperation_seal: str | None = None,
) -> Inventory:
    """只读队列命名空间。共享命名空间的总数不能单独归属于某一运行。"""
    if expected_cooperation_seal is not None and (
        not isinstance(expected_cooperation_seal, str) or not expected_cooperation_seal
    ):
        raise InventoryUnavailable("cooperative_acks", "invalid_expected_seal")
    missing = {"cooperative_acks": "F02_unavailable"}
    try:
        if isinstance(queue, InMemoryLeaseQueue):
            scope = InventoryScope("memory_queue", None, instance=ref(queue))
            counts = _memory_queue(queue)
        elif isinstance(queue, RedisLeaseQueue):
            source, counts, raw, cooperative = _physical(queue)
            scope = InventoryScope("redis_queue", queue.queue_id, sources=(source,))
            if cooperative:
                scope, counts, raw = _cooperative_inventory(
                    queue, source, counts, raw, missing, expected_cooperation_seal,
                )
        elif isinstance(queue, PartitionedQueueBackend):
            scope, counts, raw = _partitioned(queue)
        else:
            raise InventoryUnavailable("queue", "unsupported_backend")
    except (RedisError, RedisClusterException, UnicodeError) as exc:
        raise InventoryUnavailable("queue", "redis_read_failed") from exc
    if expected_scope is not None and scope != expected_scope:
        raise InventoryUnavailable("queue", "scope_changed")
    if not isinstance(queue, InMemoryLeaseQueue):
        if raw is None:
            missing["tombstone_evictions"] = "counter_missing"
        else:
            counts["tombstone_evictions"] = raw
    return Inventory(counts, scope, missing)


def _redis_events(store: RedisEventOutboxStore, run: str | None) -> tuple[InventoryScope, dict[str, int]]:
    pipe = _pipeline(store._redis, store.key_ready)
    store._queue_stats(pipe, "")
    if run:
        # 使用已有运行视图，只发查询，不触发 for_run 的冷索引回填。
        store._queue_stats(pipe, run)
        pipe.zscore(store.key_run_index, "!ready")
        pipe.zscore(store.key_run_index, "!checked-v2")
        pipe.zscore(store.key_run_index, "!inventory-v1")
        pipe.zcard(store.key_run_index)
        pipe.zcount(store.key_run_index, 0, 0)
        pipe.zrangebylex(store.key_run_index, b"[!build:", b"[!build:\xff", start=0, num=2)
    pipe.hlen(store.key_meta)
    pipe.hlen(store.key_data)
    source, rows = _read(pipe, store.namespace)
    *values, meta, data = rows
    states = [s.value for s in EventStatus]
    counts = dict(zip(states, values[:len(states)], strict=True))
    if sum(counts.values()) != meta or meta != data:
        raise InventoryUnavailable("outbox", "event_index_mismatch")
    generation = None
    if run:
        *local, ready, checked, coverage, size, zero_scores, builds = values[len(states):]
        if (ready, checked, coverage) != (0, 0, 0) or len(builds) != 1:
            raise InventoryUnavailable("outbox", "run_index_unverified")
        build = builds[0].decode("ascii") if isinstance(builds[0], bytes) else builds[0]
        if not re.fullmatch(r"!build:[0-9a-f]{32}", build):
            raise InventoryUnavailable("outbox", "run_index_unverified")
        generation = build.removeprefix("!build:")
        # 三个已验证标记和一个构建代次，另有每条事件的状态、请求和活跃类型。
        expected = 4 + 2 * meta + counts["pending"] + counts["leased"]
        scoped = dict(zip(states, local, strict=True))
        if size != expected or zero_scores != size or any(scoped[key] > counts[key] for key in states):
            raise InventoryUnavailable("outbox", "run_index_mismatch")
        counts = scoped
    scope = InventoryScope("redis_outbox", store.namespace, run, (source,), index_generation=generation)
    return scope, counts


def event_inventory(outbox: EventOutboxStore, *, runtime_run_id: str | None = None,
                    expected_scope: InventoryScope | None = None) -> Inventory:
    """只读已绑定运行或显式指定的运行。未绑定的管理对象默认全命名空间。"""
    store = outbox._store if isinstance(outbox, _RunOutboxView) else outbox
    if not isinstance(store, (InMemoryEventOutboxStore, RedisEventOutboxStore)):
        raise InventoryUnavailable("outbox", "unsupported_backend")
    bound = outbox._run_id if isinstance(outbox, _RunOutboxView) else store._scope.get() or None
    run = bound if runtime_run_id is None else runtime_run_id
    if run is not None and (not isinstance(run, str) or not run.strip() or (bound and bound != run)):
        raise InventoryUnavailable("outbox", "invalid_run_binding")
    if isinstance(store, InMemoryEventOutboxStore):
        scope = InventoryScope("memory_outbox", None, run, instance=ref(store))
        counts = (store.for_run(run) if run else store).stats()
    else:
        try:
            scope, counts = _redis_events(store, run)
        except (RedisError, RedisClusterException, UnicodeError) as exc:
            raise InventoryUnavailable("outbox", "redis_read_failed") from exc
    if expected_scope is not None and scope != expected_scope:
        raise InventoryUnavailable("outbox", "scope_changed")
    return Inventory(counts, scope, {})
