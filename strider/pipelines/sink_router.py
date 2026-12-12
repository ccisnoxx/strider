# -*- coding: utf-8 -*-
"""
Unified Sink Router, per-sink isolated workers, circuit breaker, cooperative
timeout/cancellation, and explicit SinkCommitStatus state machine.

Key guarantees:
- Every Sink execution path (`pipelines`, `pipeline_factory`, static `pipeline_routes`,
  and bounded legacy `item.pipelines`) flows through `_SinkRouter` + `_PerSinkWorker`
  with bounded queues, circuit breakers, cooperative deadline propagation, and safe shutdown.
- Progress persistence failures after a successful external write are NEVER swallowed:
  after bounded local retries, they surface as `SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN`.
- Timeouts distinguish queued timeouts (writer never invoked -> safe `SinkTimeoutError`)
  from in-flight write timeouts (writer already entered -> `SinkInFlightTimeoutError` /
  `COMMITTED_BUT_PROGRESS_UNKNOWN`), so Runtime routes transactional/native-idempotent sinks
  to safe NACK retry and parks non-idempotent sinks in the Queue Uncertainty store.
- Stable `pipeline_id` resolution removes positional `{idx}:` prefixes and rejects duplicate
  IDs within a route at startup.
"""

from collections import OrderedDict, deque
from concurrent.futures import (
    Future,
    InvalidStateError as FutureInvalidStateError,
    TimeoutError as FutureTimeoutError,
)
from dataclasses import dataclass
from enum import Enum
import hashlib
from itertools import chain, islice
import json
import threading
import time
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
)
import warnings

from strider.core.exceptions import MigrationError
from strider.core.schema_limits import (
    MAX_PIPELINE_ID_LENGTH,
    validate_bounded_identifier,
)
from strider.dedup.redis_item_dedup import RedisItemDedup
from strider.network.item import Item, UpdateItem
from strider.pipelines import (
    BasePipeline,
    DELIVERY_GUARANTEE_AT_LEAST_ONCE,
    resolve_delivery_guarantee,
)
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper,
    SinkReceiptStore,
    StaleFencingTokenError,
    is_ordered_write,
    native_idempotency_key,
    sink_item_key,
    sink_execution_context,
)
from strider.queue.base import Lease, QueueBackend, UncertaintyRecord
from strider.utils.item_serialization import dumps_item_payload
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_text

__all__ = [
    "SinkTimeoutError",
    "SinkCircuitOpenError",
    "SinkCommitStatus",
    "SinkCommitResult",
    "SinkCommitUncertaintyError",
    "SinkInFlightTimeoutError",
    "UncertaintyRecord",
    "has_explicit_pipeline_id",
    "resolve_pipeline_id",
    "compute_pipeline_config_version",
    "chunk_rows",
    "compute_chunk_digest",
    "compute_result_digest",
    "normalize_items_into_buckets",
    "buckets_from_item_events",
    "execute_buckets_for_pipelines",
    "execute_pipelines_for_items",
    "_SinkCircuitBreaker",
    "_PerSinkWorker",
    "_SinkRouter",
    "_SinkDispatcher",
]


class SinkTimeoutError(RuntimeError):
    """
    Raised when waiting for a downstream Sink exceeds `sink_timeout_seconds`.
    Note: `sink_timeout_seconds` enforces a caller wait deadline and signals
    cooperative cancellation via `SinkExecutionContext`; it cannot forcibly kill
    a Python thread blocked inside an external C/network syscall.
    """


class SinkCircuitOpenError(RuntimeError):
    """Raised fast when a downstream Sink's circuit breaker is OPEN."""


class SinkCommitStatus(str, Enum):
    COMMITTED_AND_RECORDED = "committed_and_recorded"
    COMMITTED_BUT_PROGRESS_UNKNOWN = "committed_but_progress_unknown"
    FAILED = "failed"
    STALE = "stale"


@dataclass(frozen=True)
class SinkCommitResult:
    status: SinkCommitStatus
    pipeline_id: str
    progress_key: str
    delivery_guarantee: str = DELIVERY_GUARANTEE_AT_LEAST_ONCE
    table: str = ""
    chunk_digest: str = ""
    error: Optional[str] = None
    in_flight_timeout: bool = False


class SinkCommitUncertaintyError(RuntimeError):
    """
    Raised when an external Sink write succeeded (or timed out while in-flight)
    and durable Queue progress could not be confirmed.
    """

    def __init__(self, result: SinkCommitResult, message: Optional[str] = None):
        self.result = result
        super().__init__(
            message
            or result.error
            or (
                f"Sink {result.pipeline_id} entered COMMITTED_BUT_PROGRESS_UNKNOWN "
                f"(guarantee={result.delivery_guarantee}, in_flight_timeout={result.in_flight_timeout})"
            )
        )


class SinkInFlightTimeoutError(SinkTimeoutError, SinkCommitUncertaintyError):
    """
    Raised when `sink_timeout_seconds` expires AFTER the Sink has already entered
    `save_items` / `update_items` / `write_with_idempotency_keys`. Subclasses both
    `SinkTimeoutError` (caller compatibility) and `SinkCommitUncertaintyError`
    (so Runtime routes by delivery guarantee).
    """

    def __init__(self, result: SinkCommitResult, message: Optional[str] = None):
        self.result = result
        RuntimeError.__init__(
            self,
            message
            or result.error
            or f"Sink {result.pipeline_id} timed out while write was in flight",
        )


def chunk_rows(rows: List[Dict[str, Any]], batch_size: int) -> Iterable[List[Dict[str, Any]]]:
    step = max(1, int(batch_size or 1))
    for i in range(0, len(rows), step):
        yield rows[i : i + step]


def has_explicit_pipeline_id(pipeline: BasePipeline) -> bool:
    inner = getattr(pipeline, "_inner", pipeline)
    explicit = getattr(pipeline, "pipeline_id", None) or getattr(
        inner, "pipeline_id", None
    )
    return isinstance(explicit, str) and bool(explicit.strip())


def resolve_pipeline_id(pipeline: BasePipeline, route_label: str = "default") -> str:
    """
    Resolve a stable, order-independent identifier for a pipeline within a route.
    Never embeds positional `{idx}:` prefixes so reordering pipelines does not
    invalidate receipts or progress keys.
    """
    inner = getattr(pipeline, "_inner", pipeline)
    explicit_id = getattr(pipeline, "pipeline_id", None) or getattr(
        inner, "pipeline_id", None
    )
    route = str(route_label or "default").strip() or "default"
    name = (
        explicit_id.strip() if isinstance(explicit_id, str) and explicit_id.strip()
        else f"{inner.__class__.__module__}.{inner.__class__.__qualname__}"
    )
    pid = validate_bounded_identifier(f"{route}:{name}", "pipeline_id", MAX_PIPELINE_ID_LENGTH)
    if ":" in route or ":" in name:
        # No colon in the framed ID: it cannot alias any ordinary route:name.
        return "pid2_" + hashlib.sha256(dumps_item_payload([route, name]).encode()).hexdigest()
    return pid


def _route_label(kind: str, names: Sequence[str]) -> str:
    if len(names) == 1 and "+" not in names[0]:
        return f"{kind}:{names[0]}"
    # Neither side of a legacy '+' collision may reuse the old dedup entry.
    return f"{kind}2:" + dumps_item_payload(list(names))


def compute_pipeline_config_version(
    route_pipeline_ids: Mapping[str, Sequence[str]],
) -> str:
    """
    Compute an order-independent fingerprint of the registered static Sink routes
    and their stable pipeline IDs for inclusion in persisted TaskResult snapshots.
    """
    canonical_map = {
        str(route): sorted({str(pid) for pid in pids})
        for route, pids in sorted(route_pipeline_ids.items())
    }
    raw = json.dumps(
        canonical_map,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return f"pcv_{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]}"


def compute_chunk_digest(
    op: str,
    table: str,
    update_keys: Tuple[str, ...],
    schema_version: str,
    chunk: List[Dict[str, Any]],
) -> str:
    canonical = dumps_item_payload(
        {
            "op": op,
            "table": table,
            "update_keys": list(update_keys),
            "schema_version": schema_version,
            "rows": chunk,
        },
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def _planned_chunks(
    bucket: Dict[str, Any], batch_size: int, result_digest: str, pipeline_id: str,
    *, ordered: bool,
) -> Iterable[Tuple[List[Dict[str, Any]], Optional[int], str, str]]:
    """Share position and progress identity across worker and direct execution."""
    size = bucket.get("_sink_batch_size", batch_size)
    start = bucket.get("item_start")
    op, table = bucket["operation"], bucket["table"]
    fields, schema = tuple(bucket["update_keys"]), bucket["schema_version"]
    if start is None:
        if ":" not in pipeline_id:
            raise MigrationError("Ambiguous legacy pipeline ID; verify prior writes before replay")
        if ordered and len(bucket["rows"]) > 1:
            rows = bucket["rows"]
            if len({dumps_item_payload(row) for row in rows}) != len(rows):
                raise MigrationError("Ambiguous legacy repeated updates; verify prior writes before replay")
    for index, chunk in enumerate(chunk_rows(bucket["rows"], size)):
        digest = compute_chunk_digest(op, table, fields, schema, chunk)
        if start is None:
            # A persisted pre-plan snapshot must consume its original progress.
            progress = (
                f"{result_digest}|{pipeline_id}|{op}|{table}|"
                f"{','.join(fields)}|v{schema}|{index}:{digest}"
            )
        else:
            identity = dumps_item_payload([result_digest, pipeline_id, start, digest])
            progress = "seg1:" + hashlib.sha256(identity.encode()).hexdigest()
        position = start
        if start is not None:
            start += len(chunk)
        yield chunk, position, digest, progress


def _canonical_payload_digest(raw_payload: Any) -> str:
    """Hash a serialized JSON payload canonically so dict key order never drifts across processes."""
    raw_str = str(raw_payload)
    try:
        parsed = json.loads(raw_str)
    except Exception:
        return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()
    canonical = json.dumps(
        parsed,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_children_digest(
    child_entries: List[Dict[str, Any]],
    *,
    child_payload_digests: Optional[List[str]] = None,
) -> str:
    """Compute a stable digest exclusively over child request entries."""
    canonical = json.dumps(
        [
            {
                "child_id": c["child_id"],
                "payload_digest": (
                    child_payload_digests[idx]
                    if child_payload_digests is not None
                    and idx < len(child_payload_digests)
                    else _canonical_payload_digest(c["payload_json"])
                ),
                "priority": c["priority"],
            }
            for idx, c in enumerate(child_entries)
        ],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def compute_result_digest(
    child_entries: List[Dict[str, Any]],
    item_events: List[Dict[str, Any]],
    *,
    child_payload_digests: Optional[List[str]] = None,
    post_commit_events: Optional[List[Dict[str, Any]]] = None,
    include_task_credentials: bool = False,
) -> str:
    payload_obj: Dict[str, Any] = {
        "children": [
            {
                "child_id": c["child_id"],
                "payload_digest": (
                    child_payload_digests[idx]
                    if child_payload_digests is not None
                    and idx < len(child_payload_digests)
                    else _canonical_payload_digest(c["payload_json"])
                ),
                "priority": c["priority"],
            }
            for idx, c in enumerate(child_entries)
        ],
        "item_events": [
            {
                "operation": ev["operation"],
                "table": ev["table"],
                "route_label": ev["route_label"],
                **(
                    {"item_start": ev["item_start"], "route_names": list(ev["route_names"])}
                    if "item_start" in ev else {}
                ),
                "update_keys": list(ev["update_keys"]),
                "schema_version": ev["schema_version"],
                "rows": ev["rows"],
            }
            for ev in item_events if "filtered_count" not in ev
        ],
    }
    if post_commit_events:
        payload_obj["post_commit_events"] = [
            {
                "event_type": ev.get("event_type", ""),
                "handler_name": ev.get("handler_name", ""),
                "idempotency_key": ev.get("idempotency_key", ""),
                "payload": (
                    {k: v for k, v in ev.get("payload", {}).items()
                     if k not in ("lease_token", "dispatch_id")}
                    if ev.get("event_type") == "task_state" and not include_task_credentials
                    else ev.get("payload", {})
                ),
                "max_attempts": int(ev.get("max_attempts", 3)),
            }
            for ev in post_commit_events
        ]
    canonical = dumps_item_payload(payload_obj)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def compute_scoped_item_dedup_key(
    *,
    table: str,
    route_label: str,
    schema_version: str,
    item_fingerprint: str,
) -> str:
    """
    Build a versioned, table+route+schema scoped dedup key shared by both batch-local
    and cross-batch `item_dedup` stores so distinct tables or routes never collide.
    """
    canonical = json.dumps(
        {
            "v": 2,
            "table": str(table or ""),
            "route": str(route_label or "default"),
            "schema_version": str(schema_version or "v1"),
            "fp": str(item_fingerprint),
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return f"it2:{hashlib.sha256(canonical.encode('utf-8')).hexdigest()[:32]}"


@dataclass
class ItemDedupPlan:
    """Compact first-attempt selection, independent of mutable global dedup state."""

    raw_digest: str = ""
    decisions: str = ""


@dataclass(slots=True)
class _ItemCandidate:
    key: Tuple[str, str, Any, Tuple[str, ...], str]
    route_label: str
    route_names: Tuple[str, ...]
    pipelines: List[Any]
    row: Optional[Dict[str, Any]]
    fingerprint: Optional[str]


def _item_candidates(
    items: List[Item], *, allow_legacy_item_pipelines: Optional[bool],
    deduplicate: bool, raw_digest: Any,
) -> Iterable[_ItemCandidate]:
    custom_route_labels: Dict[Tuple[str, ...], str] = {}
    for item in items:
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
            instance_sig = tuple(
                str(
                    getattr(p, "pipeline_id", None)
                    or f"{p.__class__.__module__}.{p.__class__.__qualname__}@{id(p)}"
                )
                for p in pipe_list
            )
            route_key: Any = ("custom", instance_sig)
            if instance_sig not in custom_route_labels:
                explicit_ids: List[str] = [
                    pid_val.strip()
                    for p in pipe_list
                    for pid_val in (getattr(p, "pipeline_id", None),)
                    if isinstance(pid_val, str) and pid_val.strip()
                ]
                if len(explicit_ids) == len(pipe_list):
                    custom_route_labels[instance_sig] = _route_label("custom", explicit_ids)
                else:
                    custom_route_labels[instance_sig] = (
                        f"custom_r{len(custom_route_labels)}"
                    )
            route_label = custom_route_labels[instance_sig]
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
            row = dict(item.to_dict)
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
        scoped_fp = None
        if deduplicate and not is_update:
            fp = item.fingerprint
            if fp is not None:
                scoped_fp = compute_scoped_item_dedup_key(
                    table=table, route_label=route_label, schema_version=schema_version,
                    item_fingerprint=fp,
                )
        yield _ItemCandidate(
            (operation, table, route_key, update_keys, schema_version),
            route_label, route_names, pipe_list, row, scoped_fp,
        )


def _prefetch_redis_hits(
    candidates: Iterable[_ItemCandidate], backend: RedisItemDedup, seen: Set[str],
) -> Iterable[_ItemCandidate]:
    """Keep at most one Redis read window alive, including rows later filtered out."""
    stream = iter(candidates)
    while window := list(islice(stream, backend.READ_BATCH_SIZE)):
        keys = list(dict.fromkeys(
            c.fingerprint for c in window if c.fingerprint is not None and c.fingerprint not in seen
        ))
        if keys:
            hits = backend.get(keys)
            if not isinstance(hits, list) or len(hits) != len(keys):
                raise ValueError("Redis Item dedup returned an incomplete batch")
            seen.update(key for key, hit in zip(keys, hits) if hit)
        # The consumer records accepted fingerprints before the next window.
        yield from window


def normalize_items_into_buckets(
    items: List[Item],
    *,
    invoke_pre_to_db: bool = True,
    item_dedup: Optional[Any] = None,
    allow_legacy_item_pipelines: Optional[bool] = None,
    dedup_plan: Optional[ItemDedupPlan] = None,
    replay_decisions: Optional[str] = None,
    check_targets: Optional[Callable[[Iterable[Dict[str, Any]]], None]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], bool]:
    """
    Coalesce only contiguous items with the same 5-tuple:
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
    seen_batch_fps: Set[str] = set()
    has_custom_pipelines = False
    raw_digest = hashlib.sha256() if dedup_plan is not None else None
    decisions: List[str] = []
    filtered_routes: Dict[Tuple[str, ...], int] = {}

    candidates = _item_candidates(
        items, allow_legacy_item_pipelines=allow_legacy_item_pipelines,
        deduplicate=item_dedup is not None, raw_digest=raw_digest,
    )
    # Only the Redis implementation promises a vector read. Scalar custom
    # backends stay streaming, and a replay must never read mutable state.
    scalar_backend = item_dedup
    if replay_decisions is None and isinstance(item_dedup, RedisItemDedup):
        candidates = _prefetch_redis_hits(candidates, item_dedup, seen_batch_fps)
        scalar_backend = None

    for item_index, candidate in enumerate(candidates):
        if candidate.pipelines:
            has_custom_pipelines = True
        fp = candidate.fingerprint
        accepted = replay_decisions is None or replay_decisions[item_index] == "1"
        if fp is not None and replay_decisions is None:
            accepted = fp not in seen_batch_fps and (
                scalar_backend is None or not scalar_backend.get(fp)
            )
            if accepted:
                seen_batch_fps.add(fp)
        if dedup_plan is not None:
            decisions.append("1" if accepted else "0")
        if not accepted:
            if not candidate.pipelines:
                names = candidate.route_names
                filtered_routes[names] = filtered_routes.get(names, 0) + 1
            # A segment's row offsets must remain original parser positions.
            previous_key = None
            continue

        if candidate.key != previous_key:
            previous_key = candidate.key
            operation, table, _, update_keys, schema_version = candidate.key
            buckets.append({
                "item_start": item_index,
                "operation": operation,
                "table": table,
                "route_label": candidate.route_label,
                "route_names": candidate.route_names,
                "update_keys": update_keys,
                "schema_version": schema_version,
                "rows": [],
                "fingerprints": [],
                "is_custom": bool(candidate.pipelines),
                "custom_pipelines": candidate.pipelines,
            })

        bucket = buckets[-1]
        bucket["rows"].append(candidate.row if candidate.row is not None else dict(items[item_index].to_dict))
        if fp is not None:
            bucket["fingerprints"].append(fp)

    # Keep route evidence even when no rows survived dedup. These events never
    # enter the write digest or become chunks, including on a legacy retry.
    filtered = [
        {"route_names": list(names), "filtered_count": count}
        for names, count in filtered_routes.items()
    ]
    if check_targets is not None:
        check_targets(chain(buckets, filtered))
    item_events = [
        {
            "item_start": b["item_start"],
            "operation": b["operation"],
            "table": b["table"],
            "route_label": b["route_label"],
            "route_names": list(b["route_names"]),
            "update_keys": list(b["update_keys"]),
            "schema_version": b["schema_version"],
            "rows": b["rows"],
            "fingerprints": b["fingerprints"],
        }
        for b in buckets
    ]
    item_events.extend(filtered)
    if dedup_plan is not None and raw_digest is not None:
        dedup_plan.raw_digest = raw_digest.hexdigest()
        dedup_plan.decisions = "".join(decisions)
    return buckets, item_events, has_custom_pipelines


def _check_legacy_order(buckets: List[Dict[str, Any]]) -> None:
    """Global grouping cannot prove whether a later write split an earlier group."""
    grouped = set()
    seen = set()
    for bucket in buckets:
        if "item_start" in bucket:
            continue
        routes = bucket.get("route_names") or ("default",)
        if any("+" in name or ":" in name for name in routes):
            raise MigrationError("Ambiguous legacy route; verify prior writes before replay")
        if bucket["operation"] != "update":
            continue
        for route in routes:
            target = (bucket["table"], route)
            key = (target, tuple(bucket["update_keys"]), bucket["schema_version"])
            if target in grouped or key in seen:
                raise MigrationError("Ambiguous legacy update order; verify prior writes before replay")
            seen.add(key)
            if len(bucket["rows"]) > 1:
                grouped.add(target)


def buckets_from_item_events(
    item_events: Iterable[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    buckets: List[Dict[str, Any]] = []
    for ev in item_events:
        if "filtered_count" in ev:
            continue
        raw_rnames = ev.get("route_names") or ()
        route_names = tuple(
            str(r).strip() for r in raw_rnames if r is not None and str(r).strip()
        )
        route_label = str(ev.get("route_label", "default"))
        if not route_names and route_label.startswith("routes:"):
            name = route_label[len("routes:") :]
            if "+" in name:
                raise MigrationError("Ambiguous legacy route label without route_names; verify prior writes")
            route_names = (name,)
        buckets.append(
            {
                **({"item_start": ev["item_start"]} if "item_start" in ev else {}),
                "operation": str(ev["operation"]),
                "table": str(ev["table"]),
                "route_label": route_label,
                "route_names": route_names,
                "update_keys": tuple(str(k) for k in (ev.get("update_keys") or ())),
                "schema_version": str(ev.get("schema_version", "1")),
                "rows": list(ev.get("rows") or ()),
                "fingerprints": list(ev.get("fingerprints") or ()),
                "is_custom": False,
                "custom_pipelines": [],
            }
        )
    return buckets


def _persist_pipeline_progress_with_retry(
    queue: QueueBackend,
    request_id: str,
    progress_key: str,
    *,
    lease_token: str,
    lease: Optional[Lease],
    retries: int,
    backoff_seconds: float,
    cancel_event: Optional[threading.Event] = None,
) -> Tuple[str, Optional[Exception]]:
    """
    Persist chunk commit progress to Queue V2 with bounded local retries.
    Returns:
      ("recorded", None) - durably recorded
      ("stale", None)    - lease rejected by queue or marked stale
      ("unknown", exc)   - persistence failed after retries (caller MUST NOT treat as success)
    """
    attempts = 1 + max(0, int(retries))
    last_exc: Optional[Exception] = None
    for idx in range(attempts):
        if lease is not None and lease.is_stale:
            return "stale", None
        try:
            recorded = queue.record_pipeline_committed(
                request_id, progress_key, lease_token=lease_token
            )
            if recorded is False:
                if lease is not None:
                    lease.is_stale = True
                return "stale", None
            return "recorded", None
        except Exception as exc:
            last_exc = exc
            if idx + 1 < attempts:
                if lease is not None and lease.is_stale:
                    return "stale", None
                delay = min(0.5, max(0.0, float(backoff_seconds)) * (3 ** idx))
                if delay > 0:
                    if cancel_event is not None:
                        if cancel_event.wait(timeout=delay):
                            break
                    else:
                        time.sleep(delay)
    return "unknown", last_exc


def _invoke_pipeline_chunk(
    pipeline: BasePipeline,
    *,
    op: str,
    table: str,
    chunk: List[Dict[str, Any]],
    update_keys: Tuple[str, ...],
    execution_context: Any,
) -> bool:
    """
    Invoke a pipeline for a chunk, automatically honoring native
    `write_with_idempotency_keys` even when no external `SinkReceiptStore` wrapper is attached.
    """
    if not isinstance(pipeline, IdempotentPipelineWrapper):
        native_hook = getattr(pipeline, "write_with_idempotency_keys", None)
        if callable(native_hook):
            idem_keys: List[str] = []
            for idx, row in enumerate(chunk):
                idem_keys.append(native_idempotency_key(
                    execution_context.run_id, execution_context.request_id,
                    sink_item_key(execution_context, pipeline, table, row, idx, op, update_keys),
                ))
            return bool(
                native_hook(
                    table,
                    chunk,
                    idempotency_keys=idem_keys,
                    execution_context=execution_context,
                    operation=op,
                    update_keys=tuple(update_keys or ()),
                )
            )
    if op == "update":
        return bool(pipeline.update_items(table, chunk, update_keys=update_keys))
    return bool(pipeline.save_items(table, chunk))


def execute_buckets_for_pipelines(
    default_pipelines: List[BasePipeline],
    buckets: List[Dict[str, Any]],
    *,
    request_id: str,
    lease_token: str,
    committed_pipelines: Set[str],
    queue: QueueBackend,
    batch_max_size: int,
    result_digest: str,
    lease: Optional[Lease] = None,
    run_id: str = "",
    item_dedup: Optional[Any] = None,
    receipt_store: Optional[SinkReceiptStore] = None,
    progress_persist_retries: int = 2,
    progress_persist_backoff_seconds: float = 0.05,
) -> bool:
    """
    Direct bucket execution helper retained for compatibility; never swallows
    progress persistence failures (raises SinkCommitUncertaintyError instead).
    """
    if not buckets:
        return True

    if "item_start" not in buckets[0]:
        _check_legacy_order(buckets)
    fencing_token = (
        int(getattr(lease, "fencing_token", 0) or 0) if lease is not None else 0
    )

    for bucket in buckets:
        rows: List[Dict[str, Any]] = bucket["rows"]
        if not rows:
            continue
        op: str = bucket["operation"]
        table: str = bucket["table"]
        route_label: str = bucket["route_label"]
        update_keys: Tuple[str, ...] = tuple(bucket["update_keys"])

        target_pipelines = bucket["custom_pipelines"] if bucket["is_custom"] else default_pipelines

        for pipeline in target_pipelines:
            if lease is not None and lease.is_stale:
                return False

            pipeline_id = resolve_pipeline_id(pipeline, route_label)
            if receipt_store is not None and not isinstance(pipeline, IdempotentPipelineWrapper):
                pipeline = IdempotentPipelineWrapper(pipeline, receipt_store, pipeline_name=pipeline_id)
            guarantee = resolve_delivery_guarantee(pipeline, receipt_store)
            ordered = is_ordered_write(pipeline, op)
            scope_keys = ordered or route_label != "default" or len(target_pipelines) > 1

            for chunk, item_start, chunk_digest, progress_key in _planned_chunks(
                bucket, batch_max_size, result_digest, pipeline_id, ordered=ordered
            ):
                if lease is not None and lease.is_stale:
                    return False
                if progress_key in committed_pipelines:
                    continue
                with sink_execution_context(
                    run_id=run_id,
                    request_id=request_id,
                    fencing_token=fencing_token,
                    item_start=item_start,
                    target_id=pipeline_id if scope_keys and item_start is not None else "",
                ) as exec_ctx:
                    ok = _invoke_pipeline_chunk(
                        pipeline,
                        op=op,
                        table=table,
                        chunk=chunk,
                        update_keys=update_keys,
                        execution_context=exec_ctx,
                    )
                if not ok:
                    return False

                if lease_token:
                    p_status, p_exc = _persist_pipeline_progress_with_retry(
                        queue,
                        request_id,
                        progress_key,
                        lease_token=lease_token,
                        lease=lease,
                        retries=progress_persist_retries,
                        backoff_seconds=progress_persist_backoff_seconds,
                    )
                    if p_status == "stale":
                        return False
                    if p_status == "unknown":
                        err_msg = (
                            f"Failed to persist pipeline commit progress after retries "
                            f"request_id={request_id} progress_key={progress_key}: "
                            f"{redact_exception(p_exc) if p_exc else 'unknown error'}"
                        )
                        log.error(err_msg)
                        raise SinkCommitUncertaintyError(
                            SinkCommitResult(
                                status=SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                                pipeline_id=pipeline_id,
                                progress_key=progress_key,
                                delivery_guarantee=guarantee,
                                table=table,
                                chunk_digest=chunk_digest,
                                error=err_msg,
                                in_flight_timeout=False,
                            )
                        )
                committed_pipelines.add(progress_key)

    if item_dedup is not None:
        all_fps = [fp for b in buckets for fp in b.get("fingerprints", ())]
        if all_fps:
            item_dedup.add(all_fps, skip_check=True)

    return True


def execute_pipelines_for_items(
    pipelines: List[BasePipeline],
    items: List[Item],
    *,
    request_id: str,
    lease_token: str,
    committed_pipelines: Set[str],
    queue: QueueBackend,
    batch_max_size: int,
    lease: Optional[Lease] = None,
    run_id: str = "",
    item_dedup: Optional[Any] = None,
    receipt_store: Optional[SinkReceiptStore] = None,
    buckets: Optional[List[Dict[str, Any]]] = None,
    result_digest: Optional[str] = None,
    invoke_pre_to_db: bool = True,
    allow_legacy_item_pipelines: Optional[bool] = None,
) -> bool:
    if buckets is None:
        if not items:
            return True
        buckets, item_events, _ = normalize_items_into_buckets(
            items,
            invoke_pre_to_db=invoke_pre_to_db,
            item_dedup=item_dedup,
            allow_legacy_item_pipelines=allow_legacy_item_pipelines,
        )
        if not buckets:
            return True
        effective_digest = result_digest or compute_result_digest([], item_events)
    else:
        if not buckets:
            return True
        effective_digest = result_digest or compute_result_digest([], buckets)

    return execute_buckets_for_pipelines(
        pipelines,
        buckets,
        request_id=request_id,
        lease_token=lease_token,
        committed_pipelines=committed_pipelines,
        queue=queue,
        batch_max_size=batch_max_size,
        result_digest=effective_digest,
        lease=lease,
        run_id=run_id,
        item_dedup=item_dedup,
        receipt_store=receipt_store,
    )


class _SinkCircuitBreaker:
    """Per-sink closed/open/half-open circuit breaker isolating failing downstream sinks."""

    def __init__(
        self,
        sink_id: str,
        *,
        failure_threshold: int = 5,
        recovery_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.sink_id = sink_id
        self._failure_threshold = max(0, int(failure_threshold))
        self._recovery_seconds = max(0.05, float(recovery_seconds))
        self._clock = clock
        self._lock = threading.Lock()
        self._state = "closed"  # "closed" | "open" | "half_open"
        self._consecutive_failures = 0
        self._opened_at: float = 0.0
        self._half_open_in_flight = False
        self._total_succeeded = 0
        self._total_failed = 0
        self._last_error: Optional[str] = None

    def allow_request(self) -> Tuple[bool, Optional[str], bool]:
        """Return (allowed, error_reason, is_half_open_probe)."""
        if self._failure_threshold <= 0:
            return True, None, False
        now = self._clock()
        with self._lock:
            if self._state == "closed":
                return True, None, False
            if self._state == "open":
                if (now - self._opened_at) >= self._recovery_seconds:
                    self._state = "half_open"
                    self._half_open_in_flight = True
                    return True, None, True
                retry_after = max(0.0, self._recovery_seconds - (now - self._opened_at))
                return (
                    False,
                    f"Sink {self.sink_id} circuit breaker OPEN (retry_after={retry_after:.2f}s, last_error={self._last_error})",
                    False,
                )
            # half_open: allow only one probe at a time
            if not self._half_open_in_flight:
                self._half_open_in_flight = True
                return True, None, True
            return (
                False,
                f"Sink {self.sink_id} circuit breaker HALF_OPEN probe already in flight",
                False,
            )

    def release_probe(self) -> None:
        """Release half-open probe slot without tripping breaker (e.g. stale lease / shutdown)."""
        with self._lock:
            if self._state == "half_open":
                self._half_open_in_flight = False

    def record_success(self) -> None:
        with self._lock:
            self._state = "closed"
            self._consecutive_failures = 0
            self._half_open_in_flight = False
            self._total_succeeded += 1
            self._last_error = None

    def record_failure(self, error: str = "") -> None:
        cleaned = redact_text(error, max_len=256) if error else None
        now = self._clock()
        with self._lock:
            self._consecutive_failures += 1
            self._total_failed += 1
            if cleaned:
                self._last_error = cleaned
            if self._failure_threshold <= 0:
                if self._state == "half_open":
                    self._half_open_in_flight = False
                return
            if self._state == "half_open":
                self._state = "open"
                self._opened_at = now
                self._half_open_in_flight = False
                return
            if self._consecutive_failures >= self._failure_threshold:
                self._state = "open"
                self._opened_at = now

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "sink_id": self.sink_id,
                "state": self._state,
                "consecutive_failures": self._consecutive_failures,
                "total_succeeded": self._total_succeeded,
                "total_failed": self._total_failed,
                "last_error": self._last_error,
            }


class _PerSinkWorker:
    """
    Dedicated single-threaded executor for ONE Sink worker slot.

    Guarantees:
    - All `save_items`, `update_items`, `write_with_idempotency_keys`, and `close` calls
      execute on one dedicated thread (preserving single-threaded DB connection affinity).
    - Bounded queue + cooperative deadline/cancel propagation + queued vs in-flight timeout
      separation + circuit breaker + bounded progress persistence retries.
    - Supports FIFO retirement of evicted legacy pipelines on the same worker thread.
    - Signals `on_exit` once the worker thread has truly exited so Queue.close() is never
      invoked underneath a live sink thread.
    """

    def __init__(
        self,
        pipeline: BasePipeline,
        *,
        sink_id: str,
        thread_name: str,
        delivery_guarantee: str = DELIVERY_GUARANTEE_AT_LEAST_ONCE,
        owns_pipeline: bool = True,
        maxsize: int = 256,
        timeout_seconds: float = 30.0,
        failure_threshold: int = 5,
        recovery_seconds: float = 30.0,
        retry_attempts: int = 0,
        retry_backoff_seconds: float = 0.2,
        progress_persist_retries: int = 2,
        progress_persist_backoff_seconds: float = 0.05,
        on_exit: Optional[Callable[["_PerSinkWorker"], None]] = None,
    ):
        self.pipeline = pipeline
        self.sink_id = sink_id
        self.delivery_guarantee = delivery_guarantee
        self._thread_name = thread_name
        self._owns_pipeline = owns_pipeline
        self._maxsize = max(1, int(maxsize))
        self._timeout_seconds = max(0.05, float(timeout_seconds))
        self._retry_attempts = max(0, int(retry_attempts))
        self._retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
        self._progress_persist_retries = max(0, int(progress_persist_retries))
        self._progress_persist_backoff_seconds = max(
            0.0, float(progress_persist_backoff_seconds)
        )
        self._on_exit = on_exit
        self._breaker = _SinkCircuitBreaker(
            sink_id,
            failure_threshold=failure_threshold,
            recovery_seconds=recovery_seconds,
        )
        self._cond = threading.Condition()
        self._pending: deque = deque()
        self._thread: Optional[threading.Thread] = None
        self._closed = False
        self._exited = False
        self._active_pipeline_closed = False

    def _ensure_started_locked(self) -> None:
        if self._closed:
            raise RuntimeError(f"SinkWorker {self.sink_id} is closed")
        if self._thread is None:
            self._thread = threading.Thread(
                target=self._run,
                name=self._thread_name,
                daemon=False,
            )
            self._thread.start()

    @staticmethod
    def _close_single_pipeline(pipe: Optional[BasePipeline]) -> None:
        if pipe is None:
            return
        try:
            pipe.close()
        except Exception:
            pass

    def _close_pipeline_once(self) -> None:
        if not self._owns_pipeline:
            return
        with self._cond:
            if self._active_pipeline_closed:
                return
            self._active_pipeline_closed = True
            pipe = self.pipeline
        self._close_single_pipeline(pipe)

    def replace_active_pipeline(
        self, new_pipeline: BasePipeline, *, delivery_guarantee: str
    ) -> None:
        """
        Atomically transfer ownership of the current active pipeline into a FIFO
        close sentinel on this worker thread and install `new_pipeline` as the active
        pipeline. Guarantees every evicted pipeline is closed exactly once without
        relying on GC-reusable `id()` caches.
        """
        close_now_pipe: Optional[BasePipeline] = None
        with self._cond:
            old_pipe = self.pipeline
            self.pipeline = new_pipeline
            self.delivery_guarantee = delivery_guarantee
            if old_pipe is not None and old_pipe is not new_pipeline:
                if self._closed or self._thread is None:
                    close_now_pipe = old_pipe
                else:
                    self._pending.append((None, {"_retire_pipeline": old_pipe}))
                    self._cond.notify()
        if close_now_pipe is not None:
            self._close_single_pipeline(close_now_pipe)

    def schedule_retire_override_pipeline(self, old_pipeline: BasePipeline) -> None:
        """
        Schedule `old_pipeline.close()` in FIFO order on this worker thread after all
        chunks already queued for an ephemeral overflow `pipeline_override` finish.
        """
        close_now = False
        with self._cond:
            if self._closed or self._thread is None:
                close_now = True
            else:
                self._pending.append((None, {"_retire_pipeline": old_pipeline}))
                self._cond.notify()
        if close_now:
            self._close_single_pipeline(old_pipeline)

    def _settle_breaker(self, job: Dict[str, Any], outcome: str, reason: str = "") -> None:
        """Atomically settle circuit-breaker state for a job at most once across caller & worker."""
        lock: threading.Lock = job["settle_lock"]
        with lock:
            if job["settled"]:
                return
            job["settled"] = True
        breaker: _SinkCircuitBreaker = job.get("breaker") or self._breaker
        if outcome == "success":
            breaker.record_success()
        elif outcome == "failure":
            breaker.record_failure(reason)
        elif job.get("is_probe"):
            breaker.release_probe()

    def _run_chunk_job(self, job: Dict[str, Any]) -> SinkCommitResult:
        abandoned: threading.Event = job["abandoned"]
        cancel_event: threading.Event = job["cancel_event"]
        state_lock: threading.Lock = job["state_lock"]
        lease: Optional[Lease] = job["lease"]
        effective_pid: str = job["logical_pipeline_id"]
        effective_guarantee: str = job["delivery_guarantee"]
        pipeline: BasePipeline = job["pipeline"]
        op: str = job["op"]
        table: str = job["table"]
        chunk: List[Dict[str, Any]] = job["chunk"]
        chunk_digest: str = job["chunk_digest"]
        update_keys: Tuple[str, ...] = job["update_keys"]
        request_id: str = job["request_id"]
        lease_token: str = job["lease_token"]
        progress_key: str = job["progress_key"]
        queue: QueueBackend = job["queue"]
        run_id: str = job["run_id"]
        fencing_token: int = job["fencing_token"]
        deadline: float = job["deadline"]

        def _mk_result(
            status: SinkCommitStatus,
            *,
            error: Optional[str] = None,
            in_flight_timeout: bool = False,
        ) -> SinkCommitResult:
            return SinkCommitResult(
                status=status,
                pipeline_id=effective_pid,
                progress_key=progress_key,
                delivery_guarantee=effective_guarantee,
                table=table,
                chunk_digest=chunk_digest,
                error=error,
                in_flight_timeout=in_flight_timeout,
            )

        if abandoned.is_set() or (lease is not None and lease.is_stale):
            self._settle_breaker(job, "release")
            return _mk_result(
                SinkCommitStatus.STALE
                if (lease is not None and lease.is_stale)
                else SinkCommitStatus.FAILED
            )

        attempts_total = 1 + self._retry_attempts
        last_exc: Optional[Exception] = None
        ok = False

        for attempt_idx in range(attempts_total):
            with state_lock:
                if (
                    abandoned.is_set()
                    or cancel_event.is_set()
                    or (lease is not None and lease.is_stale)
                ):
                    self._settle_breaker(job, "release")
                    return _mk_result(
                        SinkCommitStatus.STALE
                        if (lease is not None and lease.is_stale)
                        else SinkCommitStatus.FAILED
                    )
                if time.monotonic() >= deadline:
                    if attempt_idx == 0:
                        msg = f"Sink {effective_pid} timed out while queued before entering writer"
                        self._settle_breaker(job, "failure", msg)
                        raise SinkTimeoutError(msg)
                    break
                job["writing_started"] = True

            try:
                with sink_execution_context(
                    run_id=run_id,
                    request_id=request_id,
                    fencing_token=fencing_token,
                    deadline=deadline,
                    cancel_event=cancel_event,
                    item_start=job["item_start"],
                    target_id=effective_pid if job["item_start"] is not None else "",
                ) as exec_ctx:
                    ok = _invoke_pipeline_chunk(
                        pipeline,
                        op=op,
                        table=table,
                        chunk=chunk,
                        update_keys=update_keys,
                        execution_context=exec_ctx,
                    )
                last_exc = None
                if ok:
                    break
            except StaleFencingTokenError:
                self._settle_breaker(job, "release")
                raise
            except Exception as exc:
                last_exc = exc
                ok = False

            if attempt_idx + 1 < attempts_total:
                if (
                    abandoned.is_set()
                    or cancel_event.is_set()
                    or (lease is not None and lease.is_stale)
                ):
                    self._settle_breaker(job, "release")
                    return _mk_result(
                        SinkCommitStatus.STALE
                        if (lease is not None and lease.is_stale)
                        else SinkCommitStatus.FAILED
                    )
                sleep_for = self._retry_backoff_seconds * (2 ** attempt_idx)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if sleep_for > 0:
                    abandoned.wait(timeout=min(sleep_for, remaining))

        if abandoned.is_set():
            # Caller already timed out while write was in flight. If the external write
            # actually succeeded and lease is still valid, attempt best-effort progress
            # recording to aid subsequent reconciliation / idempotent replay.
            if ok and lease_token and not (lease is not None and lease.is_stale):
                try:
                    queue.record_pipeline_committed(
                        request_id, progress_key, lease_token=lease_token
                    )
                except Exception:
                    pass
            self._settle_breaker(job, "release")
            return _mk_result(
                SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN
                if ok
                else SinkCommitStatus.FAILED,
                error=redact_exception(last_exc) if last_exc is not None else None,
                in_flight_timeout=True,
            )

        if last_exc is not None:
            self._settle_breaker(job, "failure", redact_exception(last_exc))
            raise last_exc

        if not ok:
            reason = f"Sink {effective_pid} returned False for table={table}"
            self._settle_breaker(job, "failure", reason)
            return _mk_result(SinkCommitStatus.FAILED, error=reason)

        self._settle_breaker(job, "success")

        if lease is not None and lease.is_stale:
            return _mk_result(SinkCommitStatus.STALE)

        if lease_token:
            p_status, p_exc = _persist_pipeline_progress_with_retry(
                queue,
                request_id,
                progress_key,
                lease_token=lease_token,
                lease=lease,
                retries=self._progress_persist_retries,
                backoff_seconds=self._progress_persist_backoff_seconds,
                cancel_event=cancel_event,
            )
            if p_status == "stale":
                return _mk_result(SinkCommitStatus.STALE)
            if p_status == "unknown":
                err_msg = (
                    f"Failed to persist pipeline commit progress after retries "
                    f"request_id={request_id} progress_key={progress_key}: "
                    f"{redact_exception(p_exc) if p_exc else 'unknown error'}"
                )
                log.error(err_msg)
                return _mk_result(
                    SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                    error=err_msg,
                    in_flight_timeout=False,
                )

        return _mk_result(SinkCommitStatus.COMMITTED_AND_RECORDED)

    def _run(self) -> None:
        try:
            while True:
                with self._cond:
                    while not self._pending and not self._closed:
                        self._cond.wait(timeout=0.5)
                    if not self._pending and self._closed:
                        break
                    future, job = self._pending.popleft()
                    self._cond.notify_all()
                if "_retire_pipeline" in job:
                    self._close_single_pipeline(job["_retire_pipeline"])
                    continue
                if future is None or future.cancelled() or job["abandoned"].is_set():
                    self._settle_breaker(job, "release")
                    continue
                if not future.set_running_or_notify_cancel():
                    self._settle_breaker(job, "release")
                    continue
                try:
                    res = self._run_chunk_job(job)
                    if not future.done():
                        try:
                            future.set_result(res)
                        except FutureInvalidStateError:
                            pass
                except Exception as exc:
                    self._settle_breaker(job, "release")
                    if not future.done():
                        try:
                            future.set_exception(exc)
                        except FutureInvalidStateError:
                            pass
                except BaseException as exc:
                    self._settle_breaker(job, "release")
                    if not future.done():
                        try:
                            future.set_exception(exc)
                        except FutureInvalidStateError:
                            pass
                    raise
        finally:
            with self._cond:
                self._closed = True
                leftovers = list(self._pending)
                self._pending.clear()
                self._cond.notify_all()
            for future, job in leftovers:
                if "_retire_pipeline" in job:
                    self._close_single_pipeline(job["_retire_pipeline"])
                    continue
                self._settle_breaker(job, "release")
                if future is not None and not future.done():
                    try:
                        future.set_exception(
                            RuntimeError(f"SinkWorker {self.sink_id} closed")
                        )
                    except FutureInvalidStateError:
                        pass
            self._close_pipeline_once()
            if self._on_exit is not None:
                try:
                    self._on_exit(self)
                except Exception:
                    self._exited = True
            else:
                self._exited = True

    def execute_chunk_result(
        self,
        *,
        op: str,
        table: str,
        chunk: List[Dict[str, Any]],
        update_keys: Tuple[str, ...],
        request_id: str,
        lease_token: str,
        progress_key: str,
        queue: QueueBackend,
        lease: Optional[Lease] = None,
        run_id: str = "",
        fencing_token: int = 0,
        stop_event: Optional[threading.Event] = None,
        timeout_seconds: Optional[float] = None,
        chunk_digest: str = "",
        item_start: Optional[int] = None,
        logical_pipeline_id: Optional[str] = None,
        pipeline_override: Optional[BasePipeline] = None,
        delivery_guarantee_override: Optional[str] = None,
        breaker_override: Optional[_SinkCircuitBreaker] = None,
    ) -> SinkCommitResult:
        breaker = breaker_override or self._breaker
        allowed, reason, is_probe = breaker.allow_request()
        if not allowed:
            raise SinkCircuitOpenError(
                reason or f"Sink {logical_pipeline_id or self.sink_id} circuit open"
            )

        effective_timeout = (
            max(0.05, float(timeout_seconds))
            if timeout_seconds is not None
            else self._timeout_seconds
        )
        effective_pid = logical_pipeline_id or self.sink_id
        effective_guarantee = delivery_guarantee_override or self.delivery_guarantee
        effective_pipeline = (
            pipeline_override if pipeline_override is not None else self.pipeline
        )
        deadline = time.monotonic() + effective_timeout
        abandoned = threading.Event()
        cancel_event = threading.Event()
        state_lock = threading.Lock()
        future: Future = Future()
        job = {
            "op": op,
            "table": table,
            "chunk": chunk,
            "chunk_digest": chunk_digest,
            "update_keys": update_keys,
            "request_id": request_id,
            "lease_token": lease_token,
            "progress_key": progress_key,
            "queue": queue,
            "lease": lease,
            "run_id": run_id,
            "fencing_token": fencing_token,
            "deadline": deadline,
            "abandoned": abandoned,
            "cancel_event": cancel_event,
            "state_lock": state_lock,
            "writing_started": False,
            "is_probe": is_probe,
            "breaker": breaker,
            "settle_lock": threading.Lock(),
            "settled": False,
            "logical_pipeline_id": effective_pid,
            "item_start": item_start,
            "delivery_guarantee": effective_guarantee,
            "pipeline": effective_pipeline,
        }

        enqueued = False
        try:
            with self._cond:
                self._ensure_started_locked()
                while sum(1 for f, _ in self._pending if f is not None) >= self._maxsize:
                    if self._closed:
                        raise RuntimeError(
                            f"SinkWorker {self.sink_id} closed while submitting chunk"
                        )
                    if stop_event is not None and stop_event.is_set():
                        raise RuntimeError("Sink commit interrupted by shutdown")
                    if lease is not None and lease.is_stale:
                        return SinkCommitResult(
                            status=SinkCommitStatus.STALE,
                            pipeline_id=effective_pid,
                            progress_key=progress_key,
                            delivery_guarantee=effective_guarantee,
                            table=table,
                            chunk_digest=chunk_digest,
                        )
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._settle_breaker(
                            job,
                            "failure",
                            f"Sink {self.sink_id} queue saturated for {effective_timeout:.2f}s",
                        )
                        raise SinkTimeoutError(
                            f"Sink {self.sink_id} queue saturated past deadline ({effective_timeout:.2f}s)"
                        )
                    self._cond.wait(timeout=min(0.05, remaining))
                if self._closed:
                    raise RuntimeError(
                        f"SinkWorker {self.sink_id} closed while submitting chunk"
                    )
                if stop_event is not None and stop_event.is_set():
                    raise RuntimeError("Sink commit interrupted by shutdown")
                if lease is not None and lease.is_stale:
                    return SinkCommitResult(
                        status=SinkCommitStatus.STALE,
                        pipeline_id=effective_pid,
                        progress_key=progress_key,
                        delivery_guarantee=effective_guarantee,
                        table=table,
                        chunk_digest=chunk_digest,
                    )
                self._pending.append((future, job))
                enqueued = True
                self._cond.notify()

            while True:
                if future.done():
                    return future.result()
                if stop_event is not None and stop_event.is_set():
                    with state_lock:
                        cancel_event.set()
                        abandoned.set()
                        in_flight = bool(job["writing_started"])
                    future.cancel()
                    self._settle_breaker(job, "release")
                    if in_flight:
                        return SinkCommitResult(
                            status=SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                            pipeline_id=effective_pid,
                            progress_key=progress_key,
                            delivery_guarantee=effective_guarantee,
                            table=table,
                            chunk_digest=chunk_digest,
                            error=(
                                f"Sink {effective_pid} interrupted by shutdown while write was in flight "
                                "(external write may still commit)"
                            ),
                            in_flight_timeout=True,
                        )
                    raise RuntimeError("Sink commit interrupted by shutdown")
                if lease is not None and lease.is_stale:
                    with state_lock:
                        cancel_event.set()
                        abandoned.set()
                    future.cancel()
                    self._settle_breaker(job, "release")
                    return SinkCommitResult(
                        status=SinkCommitStatus.STALE,
                        pipeline_id=effective_pid,
                        progress_key=progress_key,
                        delivery_guarantee=effective_guarantee,
                        table=table,
                        chunk_digest=chunk_digest,
                    )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    with state_lock:
                        cancel_event.set()
                        abandoned.set()
                        in_flight = bool(job["writing_started"])
                    future.cancel()
                    self._settle_breaker(
                        job,
                        "failure",
                        f"Sink {self.sink_id} timed out after {effective_timeout:.2f}s",
                    )
                    if in_flight:
                        return SinkCommitResult(
                            status=SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                            pipeline_id=effective_pid,
                            progress_key=progress_key,
                            delivery_guarantee=effective_guarantee,
                            table=table,
                            chunk_digest=chunk_digest,
                            error=(
                                f"Sink {effective_pid} timed out while write was in flight "
                                f"after {effective_timeout:.2f}s (external write may still commit)"
                            ),
                            in_flight_timeout=True,
                        )
                    raise SinkTimeoutError(
                        f"Sink {self.sink_id} timed out while queued after {effective_timeout:.2f}s"
                    )
                try:
                    return future.result(timeout=min(0.05, remaining))
                except FutureTimeoutError:
                    continue
        finally:
            if not enqueued:
                self._settle_breaker(job, "release")

    def execute_chunk(
        self,
        *,
        op: str,
        table: str,
        chunk: List[Dict[str, Any]],
        update_keys: Tuple[str, ...],
        request_id: str,
        lease_token: str,
        progress_key: str,
        queue: QueueBackend,
        lease: Optional[Lease] = None,
        run_id: str = "",
        fencing_token: int = 0,
        stop_event: Optional[threading.Event] = None,
        timeout_seconds: Optional[float] = None,
        chunk_digest: str = "",
        logical_pipeline_id: Optional[str] = None,
        pipeline_override: Optional[BasePipeline] = None,
        delivery_guarantee_override: Optional[str] = None,
    ) -> bool:
        res = self.execute_chunk_result(
            op=op,
            table=table,
            chunk=chunk,
            update_keys=update_keys,
            request_id=request_id,
            lease_token=lease_token,
            progress_key=progress_key,
            queue=queue,
            lease=lease,
            run_id=run_id,
            fencing_token=fencing_token,
            stop_event=stop_event,
            timeout_seconds=timeout_seconds,
            chunk_digest=chunk_digest,
            logical_pipeline_id=logical_pipeline_id,
            pipeline_override=pipeline_override,
            delivery_guarantee_override=delivery_guarantee_override,
        )
        if res.status == SinkCommitStatus.COMMITTED_AND_RECORDED:
            return True
        if res.status == SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN:
            if res.in_flight_timeout:
                raise SinkInFlightTimeoutError(res)
            raise SinkCommitUncertaintyError(res)
        return False

    def begin_close(self) -> Optional[threading.Thread]:
        with self._cond:
            self._closed = True
            thread = self._thread
            pending_retire = [
                job["_retire_pipeline"]
                for _, job in self._pending
                if "_retire_pipeline" in job
            ]
            if thread is None:
                self._pending.clear()
            self._cond.notify_all()
        if thread is None:
            for old_p in pending_retire:
                self._close_single_pipeline(old_p)
            self._close_pipeline_once()
            self._exited = True
        return thread

    def is_live_thread(self) -> bool:
        return self._thread is not None and not self._exited

    def health(self) -> Dict[str, Any]:
        snap = self._breaker.snapshot()
        with self._cond:
            snap["queue_depth"] = sum(1 for f, _ in self._pending if f is not None)
            snap["closed"] = self._closed
            snap["thread_alive"] = self._thread is not None and self._thread.is_alive()
            snap["delivery_guarantee"] = self.delivery_guarantee
        return snap


class _SinkRouter:
    """
    Unified isolated per-sink executor router.

    Unifies ALL sink execution paths under `_PerSinkWorker`:
    1. Default `pipelines` list OR `pipeline_factory` (pooled into `sink_concurrency` slots).
    2. Static named `pipeline_routes` (selected via `item.pipeline_routes`).
    3. Legacy `item.pipelines` (disabled by default with `MigrationError`; when
       `allow_legacy_item_pipelines=True`, bounded to `max_legacy_custom_workers`
       threads with FIFO LRU pipeline retirement and close-on-exit).
    """

    def __init__(
        self,
        pipelines: Optional[Sequence[BasePipeline]] = None,
        *,
        spider_name: str,
        pipeline_config: Optional[Any] = None,
        pipeline_factory: Optional[Callable[[], Sequence[BasePipeline]]] = None,
        pipeline_routes: Optional[Mapping[str, Any]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        require_idempotent_sinks: bool = False,
        maxsize: Optional[int] = None,
    ):
        self._spider_name = spider_name
        self._cfg = pipeline_config
        self._receipt_store = receipt_store
        self._require_idempotent_sinks = bool(require_idempotent_sinks)
        self.check_item_targets = (
            self._check_item_targets if getattr(pipeline_config, "require_item_targets", False) else None
        )
        self.unrouted_items = 0

        self._maxsize = max(
            1,
            int(
                maxsize
                if maxsize is not None
                else getattr(pipeline_config, "sink_queue_maxsize", 256)
            ),
        )
        self._timeout_seconds = max(
            0.05, float(getattr(pipeline_config, "sink_timeout_seconds", 30.0))
        )
        self._failure_threshold = max(
            0, int(getattr(pipeline_config, "circuit_breaker_failure_threshold", 5))
        )
        self._recovery_seconds = max(
            0.05,
            float(getattr(pipeline_config, "circuit_breaker_recovery_seconds", 30.0)),
        )
        self._retry_attempts = max(
            0, int(getattr(pipeline_config, "sink_retry_attempts", 0))
        )
        self._retry_backoff_seconds = max(
            0.0, float(getattr(pipeline_config, "sink_retry_backoff_seconds", 0.2))
        )
        self._close_timeout_seconds = max(
            0.05, float(getattr(pipeline_config, "sink_close_timeout_seconds", 5.0))
        )
        self._sink_concurrency = max(
            1, int(getattr(pipeline_config, "sink_concurrency", 1))
        )
        self._max_pipeline_routes = max(
            1, int(getattr(pipeline_config, "max_pipeline_routes", 32))
        )
        self._max_sink_workers = max(
            1, int(getattr(pipeline_config, "max_sink_workers", 64))
        )
        self._allow_legacy_item_pipelines = bool(
            getattr(pipeline_config, "allow_legacy_item_pipelines", False)
        )
        self._max_legacy_custom_workers = max(
            1,
            min(
                int(getattr(pipeline_config, "max_legacy_custom_workers", 16)),
                self._max_sink_workers,
            ),
        )
        self._progress_persist_retries = max(
            0, int(getattr(pipeline_config, "progress_persist_retries", 2))
        )
        self._progress_persist_backoff_seconds = max(
            0.0,
            float(getattr(pipeline_config, "progress_persist_backoff_seconds", 0.05)),
        )

        self._lock = threading.Lock()
        self._closing = False
        self._alive_on_close: Set[_PerSinkWorker] = set()
        self._on_all_exited: Optional[Callable[[], None]] = None
        self._legacy_warned = False

        self._default_slots: List[List[Tuple[str, _PerSinkWorker]]] = []
        self._named_route_slots: Dict[str, List[List[Tuple[str, _PerSinkWorker]]]] = {}
        self._custom_workers: "OrderedDict[int, _PerSinkWorker]" = OrderedDict()
        self._custom_slot_pipes: Dict[int, BasePipeline] = {}
        self._custom_pins: Dict[int, int] = {}
        self._legacy_breakers: "OrderedDict[str, _SinkCircuitBreaker]" = OrderedDict()

        created_workers: List[_PerSinkWorker] = []
        owned_factory_pipes: List[BasePipeline] = []
        at_least_once_sinks: List[str] = []
        route_pid_map: Dict[str, List[str]] = {}

        try:
            # 1. Build default route slots (either pipeline_factory or explicit pipelines)
            if pipeline_factory is not None:
                slot_count = self._sink_concurrency
                for slot_idx in range(slot_count):
                    raw_created = pipeline_factory()
                    self._track_factory_pipes(raw_created, owned_factory_pipes)
                    raw_slot = self._coerce_pipeline_list(
                        raw_created, label="pipeline_factory"
                    )
                    slot_entries = self._build_route_slot(
                        raw_slot,
                        route_name="default",
                        slot_idx=slot_idx,
                        total_slots=slot_count,
                        created_workers=created_workers,
                        at_least_once_sinks=at_least_once_sinks,
                    )
                    self._default_slots.append(slot_entries)
                if self._default_slots:
                    route_pid_map["default"] = [pid for pid, _ in self._default_slots[0]]
            elif pipelines:
                slot_entries = self._build_route_slot(
                    list(pipelines),
                    route_name="default",
                    slot_idx=0,
                    total_slots=1,
                    created_workers=created_workers,
                    at_least_once_sinks=at_least_once_sinks,
                )
                self._default_slots.append(slot_entries)
                route_pid_map["default"] = [pid for pid, _ in slot_entries]

            # 2. Build static named pipeline_routes
            if pipeline_routes:
                if len(pipeline_routes) > self._max_pipeline_routes:
                    raise ValueError(
                        f"Number of static pipeline_routes ({len(pipeline_routes)}) exceeds "
                        f"max_pipeline_routes={self._max_pipeline_routes}"
                    )
                for raw_rname, spec in pipeline_routes.items():
                    if not isinstance(raw_rname, str) or not raw_rname.strip():
                        raise ValueError(
                            f"pipeline_routes key must be a non-empty string, got {raw_rname!r}"
                        )
                    rname = raw_rname.strip()
                    if rname in self._named_route_slots:
                        raise ValueError(f"Duplicate normalized pipeline route {rname!r}")
                    if rname == "default" and self._default_slots:
                        raise ValueError(
                            "pipeline_routes cannot redefine 'default' when default pipelines "
                            "or pipeline_factory are also configured."
                        )
                    slots: List[List[Tuple[str, _PerSinkWorker]]] = []
                    if callable(spec) and not isinstance(spec, BasePipeline):
                        slot_count = self._sink_concurrency
                        for slot_idx in range(slot_count):
                            raw_created = spec()
                            self._track_factory_pipes(raw_created, owned_factory_pipes)
                            raw_slot = self._coerce_pipeline_list(
                                raw_created, label=f"pipeline_routes[{rname!r}]"
                            )
                            slot_entries = self._build_route_slot(
                                raw_slot,
                                route_name=rname,
                                slot_idx=slot_idx,
                                total_slots=slot_count,
                                created_workers=created_workers,
                                at_least_once_sinks=at_least_once_sinks,
                            )
                            slots.append(slot_entries)
                    else:
                        raw_slot = self._coerce_pipeline_list(
                            spec, label=f"pipeline_routes[{rname!r}]"
                        )
                        slot_entries = self._build_route_slot(
                            raw_slot,
                            route_name=rname,
                            slot_idx=0,
                            total_slots=1,
                            created_workers=created_workers,
                            at_least_once_sinks=at_least_once_sinks,
                        )
                        slots.append(slot_entries)

                    if rname == "default":
                        self._default_slots = slots
                    else:
                        self._named_route_slots[rname] = slots
                    if slots:
                        route_pid_map[rname] = [pid for pid, _ in slots[0]]
        except Exception:
            worker_owned_ids: Set[int] = set()
            for w in created_workers:
                worker_owned_ids.add(id(w.pipeline))
                inner = getattr(w.pipeline, "_inner", None)
                if inner is not None:
                    worker_owned_ids.add(id(inner))
                w.begin_close()
            for pipe in owned_factory_pipes:
                if id(pipe) not in worker_owned_ids:
                    try:
                        pipe.close()
                    except Exception:
                        pass
            raise

        self._default_workers: List[Tuple[str, _PerSinkWorker]] = (
            list(self._default_slots[0]) if self._default_slots else []
        )
        self.pipeline_config_version: str = compute_pipeline_config_version(route_pid_map)

        if at_least_once_sinks:
            unique_sinks = sorted(set(at_least_once_sinks))
            log.warning(
                "Runtime %s configured non-idempotent (at_least_once) sink(s): %s. "
                "These sinks cannot guarantee exactly-once delivery across crashes/timeouts; "
                "set require_idempotent_sinks=True to enforce transactional or native-idempotent sinks.",
                spider_name,
                unique_sinks,
            )

    @staticmethod
    def _track_factory_pipes(raw: Any, out: List[BasePipeline]) -> None:
        if isinstance(raw, BasePipeline):
            out.append(raw)
        elif isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
            for item in raw:
                if isinstance(item, BasePipeline):
                    out.append(item)

    @staticmethod
    def _coerce_pipeline_list(spec: Any, *, label: str) -> List[BasePipeline]:
        if isinstance(spec, BasePipeline):
            return [spec]
        if isinstance(spec, Sequence) and not isinstance(spec, (str, bytes)):
            out = list(spec)
            for item in out:
                if not isinstance(item, BasePipeline):
                    raise ValueError(
                        f"{label} must yield BasePipeline instances, got {type(item).__name__}"
                    )
            return out
        raise ValueError(
            f"{label} must be a BasePipeline, Sequence[BasePipeline], or factory callable, "
            f"got {type(spec).__name__}"
        )

    def _validate_and_wrap_pipeline(
        self,
        pipe: BasePipeline,
        *,
        route_name: str,
    ) -> Tuple[str, BasePipeline, str]:
        pid = resolve_pipeline_id(pipe, route_name)
        wrapper_store = (
            getattr(pipe, "_store", None)
            if isinstance(pipe, IdempotentPipelineWrapper)
            else None
        )
        if (
            wrapper_store is not None
            and self._receipt_store is not None
            and wrapper_store is not self._receipt_store
        ):
            raise ValueError(
                f"Pre-wrapped IdempotentPipelineWrapper {pid!r} uses a different receipt_store "
                "than RuntimeContext.receipt_store."
            )
        effective_store = wrapper_store if wrapper_store is not None else self._receipt_store
        if effective_store is not None and not has_explicit_pipeline_id(pipe):
            if self._require_idempotent_sinks:
                raise ValueError(
                    f"Sink {pid!r} must declare an explicit stable `pipeline_id` when "
                    "receipt_store and require_idempotent_sinks=True are enabled."
                )
            warnings.warn(
                f"Sink {pid!r} has no explicit `pipeline_id` with receipt_store enabled; "
                "set a stable `pipeline_id` attribute to keep receipts immutable across refactors "
                "(planned enforcement in 1.0.0).",
                DeprecationWarning,
                stacklevel=4,
            )

        effective: BasePipeline
        if self._receipt_store is not None and not isinstance(
            pipe, IdempotentPipelineWrapper
        ):
            effective = IdempotentPipelineWrapper(
                pipe, self._receipt_store, pipeline_name=pid
            )
        else:
            effective = pipe

        guarantee = resolve_delivery_guarantee(effective, effective_store)
        if self._require_idempotent_sinks and guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE:
            raise ValueError(
                f"Sink {pid!r} has delivery_guarantee='at_least_once', rejected by "
                "require_idempotent_sinks=True. Use a TransactionalPipeline paired with a "
                "matching receipt_store or implement write_with_idempotency_keys(...)."
            )
        return pid, effective, guarantee

    def _build_route_slot(
        self,
        raw_pipelines: Sequence[BasePipeline],
        *,
        route_name: str,
        slot_idx: int,
        total_slots: int,
        created_workers: List[_PerSinkWorker],
        at_least_once_sinks: List[str],
    ) -> List[Tuple[str, _PerSinkWorker]]:
        slot_entries: List[Tuple[str, _PerSinkWorker]] = []
        seen_pids: Set[str] = set()
        for pipe_idx, raw_pipe in enumerate(raw_pipelines):
            pid, effective, guarantee = self._validate_and_wrap_pipeline(
                raw_pipe, route_name=route_name
            )
            if pid in seen_pids:
                raise ValueError(
                    f"Duplicate pipeline_id {pid!r} in route {route_name!r}; "
                    "assign distinct explicit `pipeline_id` values to multiple pipelines of the same class."
                )
            seen_pids.add(pid)
            if len(created_workers) >= self._max_sink_workers:
                raise ValueError(
                    f"Total Sink workers would exceed max_sink_workers={self._max_sink_workers} "
                    f"while registering {pid!r}"
                )
            if guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE:
                at_least_once_sinks.append(pid)
            worker_sink_id = f"{pid}#slot{slot_idx}" if total_slots > 1 else pid
            thread_name = (
                f"{self._spider_name}-sink-{route_name}-s{slot_idx}-{pipe_idx}"
                if total_slots > 1 or route_name != "default"
                else f"{self._spider_name}-sink-{pipe_idx}"
            )
            worker = self._make_worker(
                effective,
                sink_id=worker_sink_id,
                thread_name=thread_name,
                delivery_guarantee=guarantee,
                owns_pipeline=True,
            )
            created_workers.append(worker)
            slot_entries.append((pid, worker))
        return slot_entries

    def _make_worker(
        self,
        pipeline: BasePipeline,
        *,
        sink_id: str,
        thread_name: str,
        delivery_guarantee: str,
        owns_pipeline: bool,
    ) -> _PerSinkWorker:
        return _PerSinkWorker(
            pipeline,
            sink_id=sink_id,
            thread_name=thread_name,
            delivery_guarantee=delivery_guarantee,
            owns_pipeline=owns_pipeline,
            maxsize=self._maxsize,
            timeout_seconds=self._timeout_seconds,
            failure_threshold=self._failure_threshold,
            recovery_seconds=self._recovery_seconds,
            retry_attempts=self._retry_attempts,
            retry_backoff_seconds=self._retry_backoff_seconds,
            progress_persist_retries=self._progress_persist_retries,
            progress_persist_backoff_seconds=self._progress_persist_backoff_seconds,
            on_exit=self._handle_worker_exited,
        )

    @property
    def registered_routes(self) -> Tuple[str, ...]:
        return tuple(sorted(self._named_route_slots.keys()))

    @property
    def default_pipelines(self) -> List[BasePipeline]:
        """Public read-only snapshot of default-route pipeline instances."""
        return [w.pipeline for _, w in self._default_workers]

    def has_route(self, route_name: str) -> bool:
        if route_name == "default":
            return True
        return route_name in self._named_route_slots

    def _route_slots(self, name: str) -> Optional[List[List[Tuple[str, _PerSinkWorker]]]]:
        return self._default_slots if name == "default" else self._named_route_slots.get(name)

    def _check_item_targets(self, events: Iterable[Dict[str, Any]]) -> None:
        missing: Set[str] = set()
        unrouted = 0
        for event in events:
            if event.get("is_custom"):
                continue
            # A factory must provide a target for every concurrency slot: hashing
            # a different request to an empty slot must never turn into success.
            invalid = False
            for name in event.get("route_names") or ("default",):
                slots = self._route_slots(name)
                if not slots or not all(slots):
                    missing.add(name)
                    invalid = True
            if invalid:
                unrouted += event["filtered_count"] if "filtered_count" in event else len(event["rows"])
        if unrouted:
            with self._lock:
                self.unrouted_items += unrouted
            raise MigrationError(
                f"require_item_targets=True: {unrouted} Item(s) missing a Pipeline for "
                f"route(s) {sorted(missing)!r}. Configure the target or set item.pipeline_routes."
            )

    @staticmethod
    def _select_slot(
        slots: List[List[Tuple[str, _PerSinkWorker]]],
        request_id: str,
    ) -> List[Tuple[str, _PerSinkWorker]]:
        if not slots:
            return []
        if len(slots) == 1:
            return slots[0]
        digest = hashlib.blake2b(
            str(request_id or "").encode("utf-8"), digest_size=4
        ).digest()
        idx = int.from_bytes(digest, "big") % len(slots)
        return slots[idx]

    def _get_legacy_breaker_locked(self, pid: str) -> _SinkCircuitBreaker:
        breaker = self._legacy_breakers.get(pid)
        if breaker is not None:
            self._legacy_breakers.move_to_end(pid)
            return breaker
        breaker = _SinkCircuitBreaker(
            pid,
            failure_threshold=self._failure_threshold,
            recovery_seconds=self._recovery_seconds,
        )
        self._legacy_breakers[pid] = breaker
        while len(self._legacy_breakers) > 256:
            self._legacy_breakers.popitem(last=False)
        return breaker

    def _acquire_custom_worker(
        self,
        raw_pipe: BasePipeline,
        route_label: str,
        receipt_store: Optional[SinkReceiptStore],
    ) -> Tuple[
        str,
        _PerSinkWorker,
        BasePipeline,
        str,
        _SinkCircuitBreaker,
        Tuple[str, Any],
    ]:
        if not self._allow_legacy_item_pipelines:
            raise MigrationError(
                "Dynamic item.pipelines is disabled by default in Runtime V2 to prevent "
                "unbounded Sink thread and connection leaks. Register static routes via "
                "RuntimeContext(pipeline_routes=...) and set item.pipeline_routes, or pass "
                "PipelineConfig(allow_legacy_item_pipelines=True) temporarily during migration."
            )
        pid = resolve_pipeline_id(raw_pipe, route_label)
        wrapper_store = (
            getattr(raw_pipe, "_store", None)
            if isinstance(raw_pipe, IdempotentPipelineWrapper)
            else None
        )
        caller_store = receipt_store if receipt_store is not None else self._receipt_store
        if (
            wrapper_store is not None
            and caller_store is not None
            and wrapper_store is not caller_store
        ):
            raise ValueError(
                f"Pre-wrapped legacy IdempotentPipelineWrapper {pid!r} uses a different "
                "receipt_store than RuntimeContext.receipt_store."
            )
        effective_store = wrapper_store if wrapper_store is not None else caller_store
        if effective_store is not None and not has_explicit_pipeline_id(raw_pipe):
            if self._require_idempotent_sinks:
                raise ValueError(
                    f"Legacy custom Sink {pid!r} must declare an explicit stable `pipeline_id` "
                    "when receipt_store and require_idempotent_sinks=True are enabled."
                )

        cache_key = id(raw_pipe)
        with self._lock:
            if self._closing:
                raise RuntimeError("SinkRouter is closed")
            if not self._legacy_warned:
                self._legacy_warned = True
                warnings.warn(
                    "Legacy dynamic item.pipelines is deprecated and scheduled for removal in 1.0.0; "
                    "migrate to static RuntimeContext(pipeline_routes=...) + item.pipeline_routes.",
                    DeprecationWarning,
                    stacklevel=3,
                )
            breaker = self._get_legacy_breaker_locked(pid)
            existing = self._custom_workers.get(cache_key)
            if existing is not None:
                self._custom_workers.move_to_end(cache_key)
                self._custom_pins[cache_key] = self._custom_pins.get(cache_key, 0) + 1
                active_pipe = self._custom_slot_pipes.get(id(existing), existing.pipeline)
                guarantee = resolve_delivery_guarantee(active_pipe, effective_store)
                return pid, existing, active_pipe, guarantee, breaker, ("pinned", cache_key)

            effective_pipe = (
                raw_pipe
                if (
                    effective_store is None
                    or isinstance(raw_pipe, IdempotentPipelineWrapper)
                )
                else IdempotentPipelineWrapper(
                    raw_pipe, effective_store, pipeline_name=pid
                )
            )
            guarantee = resolve_delivery_guarantee(effective_pipe, effective_store)
            if (
                self._require_idempotent_sinks
                and guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE
            ):
                raise ValueError(
                    f"Legacy custom Sink {pid!r} has delivery_guarantee='at_least_once', "
                    "rejected by require_idempotent_sinks=True."
                )

            if len(self._custom_workers) < self._max_legacy_custom_workers:
                worker = self._make_worker(
                    effective_pipe,
                    sink_id=pid,
                    thread_name=f"{self._spider_name}-custom-sink-{len(self._custom_workers)}",
                    delivery_guarantee=guarantee,
                    owns_pipeline=True,
                )
                self._custom_workers[cache_key] = worker
                self._custom_slot_pipes[id(worker)] = effective_pipe
                self._custom_pins[cache_key] = 1
                return pid, worker, effective_pipe, guarantee, breaker, ("pinned", cache_key)

            # Bounded LRU pool full: evict ONLY an unpinned LRU slot so no concurrent
            # caller can experience use-after-close on an in-flight/unsubmitted pipeline!
            evict_key: Optional[int] = None
            for cand_key in list(self._custom_workers.keys()):
                if self._custom_pins.get(cand_key, 0) == 0:
                    evict_key = cand_key
                    break

            if evict_key is not None:
                worker = self._custom_workers.pop(evict_key)
                self._custom_pins.pop(evict_key, None)
                worker.replace_active_pipeline(
                    effective_pipe, delivery_guarantee=guarantee
                )
                self._custom_workers[cache_key] = worker
                self._custom_slot_pipes[id(worker)] = effective_pipe
                self._custom_pins[cache_key] = 1
                return pid, worker, effective_pipe, guarantee, breaker, ("pinned", cache_key)

            # Every pooled worker slot is actively pinned by concurrent threads:
            # run on the least-queued worker as an isolated override and close on release.
            worker = min(
                self._custom_workers.values(),
                key=lambda w: len(w._pending),
            )
            return (
                pid,
                worker,
                effective_pipe,
                guarantee,
                breaker,
                ("ephemeral", (worker, effective_pipe)),
            )

    def _release_custom_worker(self, handle: Tuple[str, Any]) -> None:
        kind, payload = handle
        if kind == "pinned":
            with self._lock:
                cur = self._custom_pins.get(payload, 0)
                if cur <= 1:
                    self._custom_pins.pop(payload, None)
                else:
                    self._custom_pins[payload] = cur - 1
        elif kind == "ephemeral":
            worker, ephem_pipe = payload
            worker.schedule_retire_override_pipeline(ephem_pipe)

    def _all_workers_locked(self) -> List[_PerSinkWorker]:
        out: List[_PerSinkWorker] = []
        seen: Set[int] = set()
        for slot in self._default_slots:
            for _, w in slot:
                if id(w) not in seen:
                    seen.add(id(w))
                    out.append(w)
        for slots in self._named_route_slots.values():
            for slot in slots:
                for _, w in slot:
                    if id(w) not in seen:
                        seen.add(id(w))
                        out.append(w)
        for w in self._custom_workers.values():
            if id(w) not in seen:
                seen.add(id(w))
                out.append(w)
        return out

    def _handle_worker_exited(self, worker: _PerSinkWorker) -> None:
        callback: Optional[Callable[[], None]] = None
        with self._lock:
            worker._exited = True
            if worker in self._alive_on_close:
                self._alive_on_close.discard(worker)
                if not self._alive_on_close and self._on_all_exited is not None:
                    callback = self._on_all_exited
                    self._on_all_exited = None
        if callback is not None:
            try:
                callback()
            except Exception:
                pass

    def sink_health(self) -> List[Dict[str, Any]]:
        with self._lock:
            workers = self._all_workers_locked()
        return [w.health() for w in workers]

    def commit_result(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        queue: QueueBackend,
        batch_max_size: int,
        lease: Optional[Lease] = None,
        run_id: str = "",
        item_dedup: Optional[Any] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        stop_event: Optional[threading.Event] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        invoke_pre_to_db: bool = True,
    ) -> SinkCommitResult:
        if buckets is None:
            if not items:
                return SinkCommitResult(
                    status=SinkCommitStatus.COMMITTED_AND_RECORDED,
                    pipeline_id="",
                    progress_key="",
                )
            buckets, item_events, _ = normalize_items_into_buckets(
                items,
                invoke_pre_to_db=invoke_pre_to_db,
                item_dedup=item_dedup,
                allow_legacy_item_pipelines=self._allow_legacy_item_pipelines,
                check_targets=self.check_item_targets,
            )
            if not buckets:
                return SinkCommitResult(
                    status=SinkCommitStatus.COMMITTED_AND_RECORDED,
                    pipeline_id="",
                    progress_key="",
                )
            effective_digest = result_digest or compute_result_digest([], item_events)
        else:
            if not buckets:
                return SinkCommitResult(
                    status=SinkCommitStatus.COMMITTED_AND_RECORDED,
                    pipeline_id="",
                    progress_key="",
                )
            # Persisted TaskResult / TaskDispatch plans bypass normalization.
            if self.check_item_targets is not None:
                self.check_item_targets(buckets)
            effective_digest = result_digest or compute_result_digest([], buckets)

        if "item_start" not in buckets[0]:
            _check_legacy_order(buckets)
        fencing_token = (
            int(getattr(lease, "fencing_token", 0) or 0) if lease is not None else 0
        )

        for bucket in buckets:
            rows: List[Dict[str, Any]] = bucket["rows"]
            if not rows:
                continue
            op: str = bucket["operation"]
            table: str = bucket["table"]
            route_label: str = bucket["route_label"]
            route_names: Tuple[str, ...] = tuple(bucket.get("route_names") or ())
            update_keys: Tuple[str, ...] = tuple(bucket["update_keys"])

            def _run_target_chunks(
                pipeline_id: str,
                worker: _PerSinkWorker,
                pipe_override: Optional[BasePipeline],
                guarantee_override: Optional[str],
                breaker_override: Optional[_SinkCircuitBreaker],
            ) -> Optional[SinkCommitResult]:
                if lease is not None and lease.is_stale:
                    return SinkCommitResult(
                        status=SinkCommitStatus.STALE,
                        pipeline_id=pipeline_id,
                        progress_key="",
                        delivery_guarantee=guarantee_override or worker.delivery_guarantee,
                        table=table,
                    )
                ordered = is_ordered_write(pipe_override if pipe_override is not None else worker.pipeline, op)
                # Keep the unambiguous legacy single-default save key. Routed
                # targets may share a receipt store or native key namespace.
                scope_keys = ordered or route_label != "default" or len(self._default_workers) > 1
                target_request_id = bucket.get("_seed_request_id", request_id) if ordered else request_id
                for chunk, item_start, chunk_digest, progress_key in _planned_chunks(
                    bucket, batch_max_size, effective_digest, pipeline_id, ordered=ordered
                ):
                    if lease is not None and lease.is_stale:
                        return SinkCommitResult(
                            status=SinkCommitStatus.STALE,
                            pipeline_id=pipeline_id,
                            progress_key="",
                            delivery_guarantee=guarantee_override
                            or worker.delivery_guarantee,
                            table=table,
                        )
                    if progress_key in committed_pipelines:
                        continue
                    res = worker.execute_chunk_result(
                        op=op,
                        table=table,
                        chunk=chunk,
                        update_keys=update_keys,
                        request_id=target_request_id,
                        lease_token=lease_token,
                        progress_key=progress_key,
                        queue=queue,
                        lease=lease,
                        run_id=run_id,
                        fencing_token=fencing_token,
                        stop_event=stop_event,
                        chunk_digest=chunk_digest,
                        logical_pipeline_id=pipeline_id,
                        item_start=item_start if scope_keys else None,
                        pipeline_override=pipe_override,
                        delivery_guarantee_override=guarantee_override,
                        breaker_override=breaker_override,
                    )
                    if res.status != SinkCommitStatus.COMMITTED_AND_RECORDED:
                        return res
                    committed_pipelines.add(progress_key)
                return None

            if bucket["is_custom"]:
                # Acquire/pin and release ONE legacy pipeline at a time so even
                # len(item.pipelines) > max_legacy_custom_workers never evicts a pipe pre-use.
                for raw_pipe in bucket["custom_pipelines"]:
                    (
                        pid,
                        worker,
                        active_pipe,
                        guarantee,
                        breaker,
                        handle,
                    ) = self._acquire_custom_worker(raw_pipe, route_label, receipt_store)
                    try:
                        non_ok = _run_target_chunks(
                            pid, worker, active_pipe, guarantee, breaker
                        )
                    finally:
                        self._release_custom_worker(handle)
                    if non_ok is not None:
                        return non_ok
            else:
                targets: List[Tuple[str, _PerSinkWorker]] = []
                for rname in route_names or ("default",):
                    slots = self._route_slots(rname)
                    if slots is None:
                        raise KeyError(
                            f"Unknown pipeline route {rname!r}; registered routes: "
                            f"{sorted(self._named_route_slots.keys())}"
                        )
                    targets.extend(self._select_slot(slots, request_id))

                for pipeline_id, worker in targets:
                    non_ok = _run_target_chunks(pipeline_id, worker, None, None, None)
                    if non_ok is not None:
                        return non_ok

        if item_dedup is not None:
            all_fps = [fp for b in buckets for fp in b.get("fingerprints", ())]
            if all_fps:
                item_dedup.add(all_fps, skip_check=True)

        return SinkCommitResult(
            status=SinkCommitStatus.COMMITTED_AND_RECORDED,
            pipeline_id="",
            progress_key="",
        )

    def commit(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        queue: QueueBackend,
        batch_max_size: int,
        lease: Optional[Lease] = None,
        run_id: str = "",
        item_dedup: Optional[Any] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        stop_event: Optional[threading.Event] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        invoke_pre_to_db: bool = True,
    ) -> bool:
        res = self.commit_result(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            queue=queue,
            batch_max_size=batch_max_size,
            lease=lease,
            run_id=run_id,
            item_dedup=item_dedup,
            receipt_store=receipt_store,
            stop_event=stop_event,
            buckets=buckets,
            result_digest=result_digest,
            invoke_pre_to_db=invoke_pre_to_db,
        )
        if res.status == SinkCommitStatus.COMMITTED_AND_RECORDED:
            return True
        if res.status == SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN:
            if res.in_flight_timeout:
                raise SinkInFlightTimeoutError(res)
            raise SinkCommitUncertaintyError(res)
        return False

    def close(
        self,
        timeout: Optional[float] = None,
        *,
        on_all_exited: Optional[Callable[[], None]] = None,
    ) -> bool:
        """
        Gracefully stop and drain all sink workers.
        Returns True iff every sink thread has exited; returns False when one or more sink
        threads remain hung past `timeout` (in which case `on_all_exited` will be invoked
        once the final hung sink thread exits).
        """
        close_timeout = (
            max(0.05, float(timeout))
            if timeout is not None
            else self._close_timeout_seconds
        )
        with self._lock:
            self._closing = True
            workers = self._all_workers_locked()

        threads: List[Tuple[_PerSinkWorker, Optional[threading.Thread]]] = [
            (w, w.begin_close()) for w in workers
        ]
        deadline = time.monotonic() + close_timeout
        for _, thread in threads:
            if thread is not None and thread.is_alive():
                remaining = max(0.0, deadline - time.monotonic())
                if remaining > 0:
                    thread.join(timeout=remaining)

        with self._lock:
            still_alive = {w for w in workers if w.is_live_thread()}
            if not still_alive:
                return True
            self._alive_on_close = still_alive
            self._on_all_exited = on_all_exited
            return False


_SinkDispatcher = _SinkRouter
