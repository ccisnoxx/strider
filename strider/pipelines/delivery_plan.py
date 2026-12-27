"""按输入顺序规范化、去重和恢复交付分段。"""

import hashlib
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Mapping, NamedTuple, Optional, Set, Tuple

from strider.core.delivery_snapshot import compute_result_digest
from strider.core.exceptions import MigrationError
from strider.network.item import Item, UpdateItem
from strider.pipelines.identity import _route_label, compute_scoped_item_dedup_key, resolve_pipeline_id
from strider.utils.item_serialization import dumps_item_payload


@dataclass
class ItemDedupPlan:
    """Compact first-attempt selection, independent of mutable global dedup state."""

    raw_digest: str = ""
    decisions: str = ""


class _PendingRow(NamedTuple):
    item_index: int
    bucket_key: Tuple[Any, ...]
    route_label: str
    route_names: Tuple[str, ...]
    pipelines: List[Any]
    row: Dict[str, Any]
    fingerprint: Optional[str]


def normalize_items_into_buckets(
    items: List[Item],
    *,
    invoke_pre_to_db: bool = True,
    item_dedup: Optional[Any] = None,
    allow_legacy_item_pipelines: Optional[bool] = None,
    dedup_plan: Optional[ItemDedupPlan] = None,
    replay_decisions: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], bool]:
    """
    Group adjacent items only, using the 5-tuple:
      (operation, table, pipeline_route_id, update_keys, schema_version)
    so items targeting the same table never leak across default, static `pipeline_routes`,
    or legacy `item.pipelines` or overwrite each other's UpdateItem update_key.

    Returns `(buckets, serializable_item_events, has_custom_pipelines)`.
    Static `item.pipeline_routes` do NOT set `has_custom_pipelines` and remain
    fully replayable in persisted `TaskResult` snapshots.

    When requested, `dedup_plan` records the pre-filter content digest and one
    selection bit per parsed item. Replays reuse those choices, including rows
    excluded before the first write, rather than reconsulting mutable dedup state.
    """
    if replay_decisions is not None and (
        len(replay_decisions) != len(items) or set(replay_decisions) - {"0", "1"}
    ):
        raise ValueError("Item dedup replay decisions do not match the parsed item list")
    if invoke_pre_to_db:
        for item in items:
            pre_fn = getattr(item, "pre_to_db", None)
            if callable(pre_fn):
                pre_fn()

    buckets: List[Dict[str, Any]] = []
    previous_key: Optional[Tuple[Any, ...]] = None
    custom_route_labels: Dict[Tuple[str, ...], str] = {}
    custom_receipts: Dict[str, str] = {}
    seen_batch_fps: Set[str] = set()
    has_custom_pipelines = False
    raw_digest = hashlib.sha256() if dedup_plan is not None else None
    decisions = ["0"] * len(items) if dedup_plan is not None else []
    get_many = getattr(item_dedup, "get_many", None) if replay_decisions is None else None
    pending: List[_PendingRow] = []
    lookups: List[str] = []

    def append_row(entry: _PendingRow) -> None:
        nonlocal previous_key
        index, bucket_key, route_label, route_names, pipe_list, row, fp_to_record = entry
        operation, table, _, update_keys, schema_version = bucket_key
        # Reuniting separated segments can reverse two updates to the same row.
        if bucket_key != previous_key:
            previous_key = bucket_key
            bucket: Dict[str, Any] = {
                "operation": operation,
                "table": table,
                "route_label": route_label,
                "route_names": route_names,
                "update_keys": update_keys,
                "schema_version": schema_version,
                "rows": [],
                "fingerprints": [],
                "is_custom": bool(pipe_list),
                "custom_pipelines": pipe_list,
                "ordered": True,
                "native_key_version": 2,
            }
            buckets.append(bucket)

        bucket = buckets[-1]
        bucket["rows"].append(row)
        if fp_to_record is not None:
            bucket["fingerprints"].append(fp_to_record)

        if dedup_plan is not None:
            decisions[index] = "1"

    def flush_pending() -> None:
        assert get_many is not None
        hits = get_many(lookups.copy())
        if (not isinstance(hits, (list, tuple)) or len(hits) != len(lookups)
                or any(hit not in (0, 1) for hit in hits)):
            raise ValueError("Invalid item dedup batch response")
        results = iter(hits)
        for entry in pending:
            if entry.fingerprint is None or not next(results):
                append_row(entry)
        pending.clear()
        lookups.clear()

    for item_index, item in enumerate(items):
        table = str(item.table_name)
        is_update = isinstance(item, UpdateItem)
        operation = "update" if is_update else "save"
        update_keys: Tuple[str, ...] = (
            tuple(str(k) for k in (getattr(item, "update_key", None) or ()))
            if is_update
            else ()
        )
        schema_ver_raw = getattr(item, "__schema_version__", None)
        if schema_ver_raw is None:
            schema_ver_raw = getattr(item, "schema_version", 1)
        schema_version = str(schema_ver_raw)

        raw_custom = getattr(item, "pipelines", None)
        pipe_list = [p for p in raw_custom if p is not None] if raw_custom else []
        raw_routes = getattr(item, "pipeline_routes", None)
        route_names: Tuple[str, ...] = ()
        if raw_routes:
            if isinstance(raw_routes, str):
                cleaned_routes = [raw_routes.strip()] if raw_routes.strip() else []
            else:
                cleaned_routes = [
                    str(r).strip() for r in raw_routes if r is not None and str(r).strip()
                ]
            dedup_routes: List[str] = []
            seen_r: Set[str] = set()
            for rname in cleaned_routes:
                if rname not in seen_r:
                    seen_r.add(rname)
                    dedup_routes.append(rname)
            route_names = tuple(dedup_routes)

        if pipe_list and route_names:
            raise ValueError(
                f"Item {item.item_name!r} specifies both legacy item.pipelines and static "
                "item.pipeline_routes; use item.pipeline_routes only."
            )

        if pipe_list:
            if allow_legacy_item_pipelines is False:
                raise MigrationError(
                    "Dynamic item.pipelines is disabled by default in Runtime V2 to prevent "
                    "unbounded Sink thread and connection leaks. Register static routes via "
                    "RuntimeContext(pipeline_routes=...) and set item.pipeline_routes, or pass "
                    "PipelineConfig(allow_legacy_item_pipelines=True) temporarily during migration."
                )
            has_custom_pipelines = True
            instance_sig = tuple(
                str(
                    getattr(p, "pipeline_id", None)
                    or f"{p.__class__.__module__}.{p.__class__.__qualname__}@{id(p)}"
                )
                for p in pipe_list
            )
            # 同一逻辑目标可以交替使用裸实例和包装器。保留不同实例供绑定后核验，
            # 仅用作相邻段边界，不写入路由、快照、进度或收据标识。
            route_key: Any = ("custom", instance_sig, tuple(map(id, pipe_list)))
            if instance_sig not in custom_route_labels:
                explicit_ids: List[str] = [
                    pid_val.strip()
                    for p in pipe_list
                    for pid_val in (getattr(p, "pipeline_id", None),)
                    if isinstance(pid_val, str) and pid_val.strip()
                ]
                if len(explicit_ids) == len(pipe_list):
                    custom_route_labels[instance_sig] = (
                        _route_label("custom", explicit_ids)
                    )
                else:
                    custom_route_labels[instance_sig] = (
                        f"custom_r{len(custom_route_labels)}"
                    )
            route_label = custom_route_labels[instance_sig]
            ids = [resolve_pipeline_id(pipe, route_label) for pipe in pipe_list]
            if len(set(ids)) != len(ids):
                raise ValueError(f"Duplicate pipeline_id in custom route {route_label!r}")
            for pipe, pid in zip(pipe_list, ids):
                receipt = getattr(pipe, "_pipeline_name", pid)
                if custom_receipts.setdefault(receipt, pid) != pid:
                    raise ValueError(f"Conflicting custom receipt pipeline_name {receipt!r}")
        elif route_names:
            pipe_list = []
            route_key = ("routes", route_names)
            route_label = _route_label("routes", route_names)
        else:
            pipe_list = []
            route_key = "default"
            route_label = "default"

        row = None
        if raw_digest is not None:
            row = deepcopy(item.to_dict)
            raw = dumps_item_payload(
                {
                    "operation": operation,
                    "table": table,
                    "route_label": route_label,
                    "update_keys": update_keys,
                    "schema_version": schema_version,
                    "row": row,
                },
            ).encode("utf-8")
            raw_digest.update(str(len(raw)).encode("ascii") + b":" + raw)
        if replay_decisions is not None and replay_decisions[item_index] == "0":
            continue
        fp_to_record: Optional[str] = None
        if not is_update and item_dedup is not None:
            fp = item.fingerprint
            if fp is not None:
                scoped_fp = compute_scoped_item_dedup_key(
                    table=table,
                    route_label=route_label,
                    schema_version=schema_version,
                    item_fingerprint=fp,
                )
                if replay_decisions is None:
                    if scoped_fp in seen_batch_fps:
                        continue
                    seen_batch_fps.add(scoped_fp)
                    if callable(get_many):
                        lookups.append(scoped_fp)
                    elif item_dedup.get(scoped_fp):
                        continue
                fp_to_record = scoped_fp

        entry = _PendingRow(
            item_index, (operation, table, route_key, update_keys, schema_version),
            route_label, route_names, pipe_list, row if row is not None else deepcopy(item.to_dict),
            fp_to_record,
        )
        # 未决查询之后的更新和无指纹行也必须保持输入顺序。
        if lookups:
            pending.append(entry)
            if len(lookups) == 500:
                flush_pending()
        else:
            append_row(entry)

    if lookups:
        flush_pending()

    item_events = [
        {
            "operation": b["operation"],
            "table": b["table"],
            "route_label": b["route_label"],
            "route_names": list(b["route_names"]),
            "update_keys": list(b["update_keys"]),
            "schema_version": b["schema_version"],
            "rows": b["rows"],
            "fingerprints": b["fingerprints"],
            "ordered": True,
            "native_key_version": 2,
        }
        for b in buckets
    ]
    if dedup_plan is not None and raw_digest is not None:
        dedup_plan.raw_digest = raw_digest.hexdigest()
        dedup_plan.decisions = "".join(decisions)
    return buckets, item_events, has_custom_pipelines


def buckets_from_item_events(
    item_events: Iterable[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    buckets = _restore_rows(item_events)
    if any(bucket["is_custom"] and bucket["rows"] for bucket in buckets):
        raise MigrationError("A dynamic delivery requires the original pipeline targets")
    return buckets


def uses_current_native_keys(event: Mapping[str, Any]) -> bool:
    version = event.get("native_key_version")
    return type(version) is int and version == 2 and event.get("ordered") is True


def _restore_rows(item_events: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    buckets: List[Dict[str, Any]] = []
    for ev in item_events:
        raw_rnames = ev.get("route_names") or ()
        route_names = tuple(
            str(r).strip() for r in raw_rnames if r is not None and str(r).strip()
        )
        route_label = str(ev.get("route_label", "default"))
        if not route_names and route_label.startswith("routes:"):
            parsed = [p.strip() for p in route_label[len("routes:") :].split("+") if p.strip()]
            route_names = tuple(parsed)
        if ev.get("seed_empty"):
            continue
        buckets.append(
            {
                "operation": str(ev["operation"]),
                "ordered": ev.get("ordered", False),
                "native_key_version": ev.get("native_key_version", 1),
                "legacy_native_keys": not uses_current_native_keys(ev),
                "table": str(ev["table"]),
                "route_label": route_label,
                "route_names": route_names,
                "update_keys": tuple(str(k) for k in (ev.get("update_keys") or ())),
                "schema_version": str(ev.get("schema_version", "1")),
                "rows": deepcopy(list(ev.get("rows") or ())),
                "fingerprints": list(ev.get("fingerprints") or ()),
                "is_custom": bool(ev.get("seed_custom")) or route_label.startswith(("custom:", "custom2_", "custom_r")),
                "custom_pipelines": [],
            }
        )
    return buckets


def freeze_update_keys(bucket: Dict[str, Any]) -> Dict[str, Any]:
    """兼容外部预分桶的一次性迭代器，摘要、行身份和实际写入共享同一字段序列。"""
    keys = bucket["update_keys"]
    if isinstance(keys, tuple):
        return bucket
    return {**bucket, "update_keys": tuple(keys)}


def prepare_delivery(
    items: List[Item], buckets: Optional[List[Dict[str, Any]]], result_digest: Optional[str],
    *, invoke_pre_to_db: bool, item_dedup: Any, allow_legacy_item_pipelines: Optional[bool],
) -> Tuple[List[Dict[str, Any]], str]:
    """直写和路由写入使用相同的分段与摘要，保留预分桶调用的历史摘要格式。"""
    if buckets is None:
        if not items:
            return [], ""
        buckets, item_events, _ = normalize_items_into_buckets(
            items,
            invoke_pre_to_db=invoke_pre_to_db,
            item_dedup=item_dedup,
            allow_legacy_item_pipelines=allow_legacy_item_pipelines,
        )
        if not buckets:
            return [], ""
        effective_digest = result_digest or compute_result_digest([], item_events)
    else:
        if not buckets:
            return [], ""
        buckets = [freeze_update_keys(b) if b["rows"] else b for b in buckets]
        effective_digest = result_digest or compute_result_digest(
            [],
            [
                {
                    "operation": b["operation"],
                    "table": b["table"],
                    "route_label": b["route_label"],
                    "update_keys": list(b["update_keys"]),
                    "schema_version": b["schema_version"],
                    "rows": b["rows"],
                }
                for b in buckets
            ],
        )

    return buckets, effective_digest

class SeedTargetUnavailable(MigrationError):
    """任务保留原计划，等待提供可核验的动态写入目标。"""


@dataclass
class SeedProgress:
    completed: int
    checkpoint: Callable[[int], None]
    position: int = 0

    def advance(self) -> bool:
        self.position += 1
        return self.position <= self.completed

    def confirm(self) -> None:
        self.checkpoint(self.position)


def freeze_seed_plan(
    events: List[Dict[str, Any]], buckets: List[Dict[str, Any]], selection: ItemDedupPlan,
    batch_size: int, describe: Callable[[Dict[str, Any]], List[Dict[str, str]]],
) -> None:
    """只保存标量和行，不序列化动态实例。全过滤仍有一份可复用的选择记录。"""
    for event, bucket in zip(events, buckets):
        bucket["_sink_batch_size"] = batch_size
        event.update(seed_custom=bucket["is_custom"], seed_targets=describe(bucket), seed_batch_size=batch_size)
    if not events:
        events.append({"seed_empty": True, "rows": [], "operation": "save", "table": ""})
    events[0].update(seed_selection=selection.decisions, seed_input=selection.raw_digest)


def restore_seed_plan(
    events: Tuple[Dict[str, Any], ...], instances: Optional[List[Dict[str, Any]]],
    registered: Mapping[str, Any], describe: Callable[[Dict[str, Any]], List[Dict[str, str]]],
    progress: SeedProgress, *, allow_dynamic: bool,
) -> List[Dict[str, Any]]:
    buckets = _restore_rows(events)
    for index, bucket in enumerate(buckets):
        event = events[index]
        bucket["_restored_seed"] = instances is None
        targets = event.get("seed_targets")
        if targets is None and uses_current_native_keys(event):
            raise SeedTargetUnavailable(f"Missing seed key evidence for {bucket['route_label']!r}")
        if bucket["is_custom"]:
            if not allow_dynamic or not targets:
                raise SeedTargetUnavailable(f"Unverified dynamic seed route {bucket['route_label']!r}")
            if instances is not None:
                pipes = instances[index]["custom_pipelines"]
            else:
                names = [target["name"] for target in targets]
                if any(not name or name not in registered for name in names):
                    raise SeedTargetUnavailable(f"Missing dynamic seed targets {names!r}")
                pipes = [registered[name] for name in names]
            bucket["custom_pipelines"] = pipes
        if targets is not None:
            size = event.get("seed_batch_size")
            if type(size) is not int or size <= 0 or not targets:
                raise SeedTargetUnavailable(f"Missing seed layout for {bucket['route_label']!r}")
            bucket["_sink_batch_size"] = size
            if instances is not None:
                # 首次交付复用刚刚由原实例计算的键，接管则重新计算一次并与旧摘要比对。
                bucket["_seed_item_keys"] = instances[index].get("_seed_item_keys", {})
            try:
                current = describe(bucket)
            except Exception as exc:
                raise SeedTargetUnavailable(f"Cannot verify seed keys for {bucket['route_label']!r}") from exc
            if current != targets:
                raise SeedTargetUnavailable(f"Seed targets or operation keys changed for {bucket['route_label']!r}")
            bucket["_seed_progress"] = progress
    return buckets
