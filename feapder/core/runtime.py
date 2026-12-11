# -*- coding: utf-8 -*-
"""
Feapder 2.0 isolated runtime: immutable RuntimeConfig, RuntimeContext,
dependency-injected ParserWorker, single-threaded SinkDispatcher, and RuntimeExecutor.

Key invariants:
- Never mutates global `feapder.setting`; multiple RuntimeContexts stay isolated.
- Every ParserWorker thread owns its own Downloader (and curl_cffi Session pool),
  and optionally its own Parser (via factory) and Pipelines (via pipeline_factory).
- By default, BasePipeline runs strictly on a single dedicated SinkDispatcher thread,
  honoring BasePipeline's single-threaded contract.
- Strict Queue V2 lifecycle: claim -> renew -> download -> parse -> stale check
  -> deterministic child enqueue (tracked) -> per-pipeline commit (tracked) -> ack/nack.
- Clean graceful stop: never closes shared Queue/Pipelines underneath hung live workers.
"""

from collections import deque
from collections.abc import Iterable
from concurrent.futures import (
    Future,
    InvalidStateError as FutureInvalidStateError,
    TimeoutError as FutureTimeoutError,
)
from contextlib import nullcontext
import copy
from dataclasses import dataclass, field
from enum import Enum
import hashlib
import inspect
import json
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union
import uuid

from feapder.core.base_parser import RunParser, WorkerParser
from feapder.core.exceptions import MigrationError
from feapder.core.serialization import (
    DeserializationError,
    ParserRegistry,
    SerializationError,
    compute_deterministic_child_request_id,
    deserialize_request_v2,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
from feapder.network.downloader import CurlCffiDownloader, CurlCffiSessionDownloader
from feapder.network.downloader.base import Downloader, RenderDownloader
from feapder.network.downloader.errors import InvalidRequestError
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.pipelines import BasePipeline
from feapder.pipelines.receipt import (
    IdempotentPipelineWrapper,
    SinkReceiptStore,
    StaleFencingTokenError,
    sink_execution_context,
)
from feapder.queue.base import (
    InMemoryLeaseQueue,
    Lease,
    LeaseRenewer,
    QueueBackend,
    QueueConnectionError,
    QueueGovernanceConfig,
    TaskResult,
)
from feapder.utils.log import log
from feapder.utils.redact import (
    QueueFieldEncryptor,
    redact_exception,
    redact_text,
    redact_value,
)
import feapder.utils.tools as tools

_MAX_REQUEST_SYNC_DEPTH = 32

_SINK_STOP_SENTINEL = object()


class QueueBackendType(str, Enum):
    """Explicitly supported Queue V2 backend types (rejects typos fail-fast)."""

    MEMORY = "memory"
    REDIS = "redis"


class TaskResultConflictError(RuntimeError):
    """Raised when a retried parse produces a different result digest after partial sink commit."""


class RunIdMismatchError(RuntimeError):
    """Raised when a worker claims a task belonging to a different run_id."""


class SinkTimeoutError(RuntimeError):
    """Raised when a dedicated sink worker fails to commit a chunk before deadline."""


class SinkCircuitOpenError(RuntimeError):
    """Raised when a sink's circuit breaker is OPEN and rejecting new writes."""


@dataclass(frozen=True)
class HookEvent:
    """Structured, JSON-safe audit event for callback / error-hook executions."""

    event_id: str
    run_id: str
    request_id: str
    parser_name: str
    hook_type: str
    status: str
    timestamp: float
    error: Optional[str] = None
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "run_id": self.run_id,
            "request_id": self.request_id,
            "parser_name": self.parser_name,
            "hook_type": self.hook_type,
            "status": self.status,
            "timestamp": self.timestamp,
            "error": self.error,
            "details": redact_value(self.details),
        }


def _parse_redis_host_port(ip_ports: Any) -> Tuple[str, int]:
    """Parse feapder.setting.REDISDB_IP_PORTS into (host, port) with safe defaults."""
    if not ip_ports:
        return "127.0.0.1", 6379
    if isinstance(ip_ports, (list, tuple)):
        first = str(ip_ports[0]).strip() if ip_ports else ""
    else:
        first = str(ip_ports).split(",")[0].strip()
    if not first:
        return "127.0.0.1", 6379
    if ":" in first:
        host_part, port_part = first.rsplit(":", 1)
        host = host_part.strip() or "127.0.0.1"
        try:
            port = int(port_part.strip())
        except ValueError:
            port = 6379
        return host, port
    return first, 6379


def _chunk_rows(rows: List[Dict[str, Any]], batch_max_size: int) -> Iterable[List[Dict[str, Any]]]:
    step = max(1, int(batch_max_size or 100))
    for i in range(0, len(rows), step):
        yield rows[i : i + step]


class _InMemoryItemDedup:
    """Thread-safe in-memory item fingerprint deduplicator for RuntimeContext."""

    def __init__(self):
        self._lock = threading.Lock()
        self._seen: Set[str] = set()

    def get(self, keys):
        with self._lock:
            if isinstance(keys, list):
                return [1 if k in self._seen else 0 for k in keys]
            return 1 if keys in self._seen else 0

    def add(self, keys, skip_check: bool = False):
        with self._lock:
            if isinstance(keys, list):
                for k in keys:
                    if k is not None:
                        self._seen.add(k)
                return True
            if keys is not None:
                self._seen.add(keys)
            return True


def _invoke_error_hook(parser: Any, hook_name: str, request: Request, response: Any, exc: Exception):
    hook = getattr(parser, hook_name, None)
    if not callable(hook):
        return None
    try:
        sig = inspect.signature(hook)
        params = [
            p
            for p in sig.parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(p.kind == p.VAR_POSITIONAL for p in sig.parameters.values())
        if not has_varargs and len(params) == 2:
            return hook(request, response)
    except (TypeError, ValueError):
        pass
    return hook(request, response, exc)


def _materialize_hook_results(raw: Any) -> List[Any]:
    if raw is None:
        return []
    if isinstance(raw, (Request, Item)) or callable(raw):
        return [raw]
    return list(raw)


def _pipeline_stable_id(pipeline: BasePipeline, route_label: str, idx: int) -> str:
    """Resolve an explicit, stable identifier for a pipeline within a route."""
    inner = getattr(pipeline, "_inner", pipeline)
    explicit_id = getattr(pipeline, "pipeline_id", None) or getattr(
        inner, "pipeline_id", None
    )
    if isinstance(explicit_id, str) and explicit_id.strip():
        return f"{route_label}:{explicit_id.strip()}"
    return f"{route_label}:{idx}:{inner.__class__.__module__}.{inner.__class__.__qualname__}"


def _compute_chunk_digest(
    op: str,
    table: str,
    update_keys: Tuple[str, ...],
    schema_version: str,
    chunk: List[Dict[str, Any]],
) -> str:
    canonical = json.dumps(
        {
            "op": op,
            "table": table,
            "update_keys": list(update_keys),
            "schema_version": schema_version,
            "rows": chunk,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def _compute_result_digest(
    child_entries: List[Dict[str, Any]],
    item_events: List[Dict[str, Any]],
    *,
    child_payload_digests: Optional[List[str]] = None,
) -> str:
    canonical = json.dumps(
        {
            "children": [
                {
                    "child_id": c["child_id"],
                    "payload_digest": (
                        child_payload_digests[idx]
                        if child_payload_digests is not None
                        and idx < len(child_payload_digests)
                        else hashlib.sha256(
                            str(c["payload_json"]).encode("utf-8")
                        ).hexdigest()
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
                    "update_keys": ev["update_keys"],
                    "schema_version": ev["schema_version"],
                    "rows": ev["rows"],
                }
                for ev in item_events
            ],
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def _normalize_items_into_buckets(
    items: List[Item],
    *,
    invoke_pre_to_db: bool = True,
    item_dedup: Optional[Any] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], bool]:
    """
    Aggregate items strictly by the 5-tuple:
      (operation, table, pipeline_route_id, update_keys, schema_version)
    so items targeting the same table never leak across default/custom pipelines
    or overwrite each other's UpdateItem update_key.

    Returns (buckets, serializable_item_events, has_custom_pipelines).
    """
    if invoke_pre_to_db:
        for item in items:
            pre_fn = getattr(item, "pre_to_db", None)
            if callable(pre_fn):
                pre_fn()

    buckets_by_key: Dict[Tuple[Any, ...], Dict[str, Any]] = {}
    custom_route_labels: Dict[Tuple[str, ...], str] = {}
    seen_batch_fps: Set[Tuple[Any, str]] = set()
    has_custom_pipelines = False

    for item in items:
        table = str(item.table_name)
        is_update = isinstance(item, UpdateItem)
        operation = "update" if is_update else "save"
        update_keys: Tuple[str, ...] = (
            tuple(str(k) for k in (item.update_key or ())) if is_update else ()
        )
        schema_ver_raw = getattr(item, "__schema_version__", None)
        if schema_ver_raw is None:
            schema_ver_raw = getattr(item, "schema_version", 1)
        schema_version = str(schema_ver_raw)

        raw_custom = getattr(item, "pipelines", None)
        pipe_list = [p for p in raw_custom if p is not None] if raw_custom else []
        if pipe_list:
            has_custom_pipelines = True
            instance_sig = tuple(
                str(getattr(p, "pipeline_id", None) or f"{p.__class__.__module__}.{p.__class__.__qualname__}@{id(p)}")
                for p in pipe_list
            )
            route_key: Any = ("custom", instance_sig)
            if instance_sig not in custom_route_labels:
                explicit_ids = [
                    getattr(p, "pipeline_id", None)
                    for p in pipe_list
                    if isinstance(getattr(p, "pipeline_id", None), str)
                    and getattr(p, "pipeline_id", "").strip()
                ]
                if len(explicit_ids) == len(pipe_list):
                    custom_route_labels[instance_sig] = (
                        "custom:" + "+".join(eid.strip() for eid in explicit_ids)
                    )
                else:
                    custom_route_labels[instance_sig] = (
                        f"custom_r{len(custom_route_labels)}"
                    )
            route_label = custom_route_labels[instance_sig]
            is_custom = True
        else:
            pipe_list = []
            route_key = "default"
            route_label = "default"
            is_custom = False

        fp_to_record: Optional[str] = None
        if not is_update and item_dedup is not None:
            fp = item.fingerprint
            if fp is not None:
                if (route_key, fp) in seen_batch_fps or item_dedup.get(fp):
                    continue
                seen_batch_fps.add((route_key, fp))
                fp_to_record = fp

        bucket_key = (operation, table, route_key, update_keys, schema_version)
        bucket = buckets_by_key.get(bucket_key)
        if bucket is None:
            bucket = {
                "operation": operation,
                "table": table,
                "route_label": route_label,
                "update_keys": update_keys,
                "schema_version": schema_version,
                "rows": [],
                "fingerprints": [],
                "is_custom": is_custom,
                "custom_pipelines": pipe_list,
            }
            buckets_by_key[bucket_key] = bucket

        bucket["rows"].append(dict(item.to_dict))
        if fp_to_record is not None:
            bucket["fingerprints"].append(fp_to_record)

    buckets = list(buckets_by_key.values())
    item_events = [
        {
            "operation": b["operation"],
            "table": b["table"],
            "route_label": b["route_label"],
            "update_keys": list(b["update_keys"]),
            "schema_version": b["schema_version"],
            "rows": b["rows"],
            "fingerprints": b["fingerprints"],
        }
        for b in buckets
    ]
    return buckets, item_events, has_custom_pipelines


def _buckets_from_item_events(
    item_events: Iterable[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    buckets: List[Dict[str, Any]] = []
    for ev in item_events:
        buckets.append(
            {
                "operation": str(ev["operation"]),
                "table": str(ev["table"]),
                "route_label": str(ev.get("route_label", "default")),
                "update_keys": tuple(str(k) for k in (ev.get("update_keys") or ())),
                "schema_version": str(ev.get("schema_version", "1")),
                "rows": list(ev.get("rows") or ()),
                "fingerprints": list(ev.get("fingerprints") or ()),
                "is_custom": False,
                "custom_pipelines": [],
            }
        )
    return buckets


def _execute_buckets_for_pipelines(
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
) -> bool:
    if not buckets:
        return True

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
        schema_version: str = bucket["schema_version"]

        if bucket["is_custom"]:
            raw_custom = bucket["custom_pipelines"]
            if receipt_store is not None:
                target_pipelines = [
                    pipe
                    if isinstance(pipe, IdempotentPipelineWrapper)
                    else IdempotentPipelineWrapper(
                        pipe,
                        receipt_store,
                        pipeline_name=_pipeline_stable_id(pipe, route_label, idx),
                    )
                    for idx, pipe in enumerate(raw_custom)
                ]
            else:
                target_pipelines = raw_custom
        else:
            target_pipelines = default_pipelines

        if not target_pipelines:
            continue

        keys_sig = ",".join(update_keys)
        for idx, pipeline in enumerate(target_pipelines):
            if lease is not None and lease.is_stale:
                return False

            pipeline_id = _pipeline_stable_id(pipeline, route_label, idx)

            with sink_execution_context(
                run_id=run_id,
                request_id=request_id,
                fencing_token=fencing_token,
            ):
                for chunk_idx, chunk in enumerate(_chunk_rows(rows, batch_max_size)):
                    if lease is not None and lease.is_stale:
                        return False

                    chunk_digest = _compute_chunk_digest(
                        op, table, update_keys, schema_version, chunk
                    )
                    progress_key = (
                        f"{result_digest}|{pipeline_id}|{op}|{table}|"
                        f"{keys_sig}|v{schema_version}|{chunk_idx}:{chunk_digest}"
                    )
                    if progress_key in committed_pipelines:
                        continue

                    if op == "update":
                        ok = pipeline.update_items(
                            table, chunk, update_keys=update_keys
                        )
                    else:
                        ok = pipeline.save_items(table, chunk)
                    if not ok:
                        return False

                    committed_pipelines.add(progress_key)
                    if lease_token:
                        try:
                            recorded = queue.record_pipeline_committed(
                                request_id, progress_key, lease_token=lease_token
                            )
                            if recorded is False:
                                if lease is not None:
                                    lease.is_stale = True
                                return False
                        except Exception as exc:
                            log.warning(
                                "Failed to persist pipeline commit receipt request_id=%s progress_key=%s: %s",
                                request_id,
                                progress_key,
                                redact_exception(exc),
                            )

    # Commit item deduplication fingerprints ONLY after all routes & chunks succeeded
    if item_dedup is not None:
        all_fps = [fp for b in buckets for fp in b.get("fingerprints", ())]
        if all_fps:
            item_dedup.add(all_fps, skip_check=True)

    return True


def _execute_pipelines_for_items(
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
) -> bool:
    if buckets is None:
        if not items:
            return True
        buckets, item_events, _ = _normalize_items_into_buckets(
            items,
            invoke_pre_to_db=invoke_pre_to_db,
            item_dedup=item_dedup,
        )
        if not buckets:
            return True
        effective_digest = result_digest or _compute_result_digest([], item_events)
    else:
        if not buckets:
            return True
        effective_digest = result_digest or _compute_result_digest(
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

    return _execute_buckets_for_pipelines(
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
    ):
        self.sink_id = sink_id
        self._failure_threshold = max(0, int(failure_threshold))
        self._recovery_seconds = max(0.05, float(recovery_seconds))
        self._lock = threading.Lock()
        self._state = "closed"
        self._consecutive_failures = 0
        self._opened_at = 0.0
        self._probe_in_flight = False
        self._total_succeeded = 0
        self._total_failed = 0
        self._last_error: Optional[str] = None

    def allow_request(self) -> Tuple[bool, Optional[str], bool]:
        if self._failure_threshold <= 0:
            return True, None, False
        now = time.monotonic()
        with self._lock:
            if self._state == "closed":
                return True, None, False
            if self._state == "open":
                if now >= self._opened_at + self._recovery_seconds:
                    self._state = "half_open"
                    self._probe_in_flight = True
                    return True, None, True
                remaining = max(0.0, self._opened_at + self._recovery_seconds - now)
                return (
                    False,
                    f"Sink {self.sink_id} circuit breaker OPEN ({remaining:.2f}s until recovery probe)",
                    False,
                )
            # half_open
            if self._probe_in_flight:
                return (
                    False,
                    f"Sink {self.sink_id} circuit breaker HALF_OPEN probe already in flight",
                    False,
                )
            self._probe_in_flight = True
            return True, None, True

    def release_probe(self) -> None:
        """Release an unsettled HALF_OPEN probe so cancelled/stale/shutdown paths never wedge the sink."""
        with self._lock:
            if self._state == "half_open" and self._probe_in_flight:
                self._probe_in_flight = False

    def record_success(self) -> None:
        with self._lock:
            self._state = "closed"
            self._consecutive_failures = 0
            self._probe_in_flight = False
            self._total_succeeded += 1
            self._last_error = None

    def record_failure(self, reason: str) -> None:
        cleaned = redact_text(reason, max_len=256)
        now = time.monotonic()
        with self._lock:
            self._consecutive_failures += 1
            self._total_failed += 1
            self._last_error = cleaned
            if self._failure_threshold > 0 and (
                self._state == "half_open"
                or self._consecutive_failures >= self._failure_threshold
            ):
                self._state = "open"
                self._opened_at = now
                self._probe_in_flight = False
            elif self._state == "half_open":
                self._probe_in_flight = False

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
    Dedicated single-threaded executor for ONE BasePipeline instance.

    Guarantees:
    - All `save_items`, `update_items`, and `close` calls on `pipeline` execute on one
      dedicated thread (preserving single-threaded DB connection affinity).
    - Bounded queue + deadline + stop_event/stale-lease interruption + circuit breaker +
      optional per-chunk retry/backoff isolate a hung or failing sink from all other sinks.
    - Signals `on_exit` once the worker thread has truly exited so Queue.close() is never
      invoked underneath a live sink thread.
    """

    def __init__(
        self,
        pipeline: BasePipeline,
        *,
        sink_id: str,
        thread_name: str,
        owns_pipeline: bool = True,
        maxsize: int = 256,
        timeout_seconds: float = 30.0,
        failure_threshold: int = 5,
        recovery_seconds: float = 30.0,
        retry_attempts: int = 0,
        retry_backoff_seconds: float = 0.2,
        on_exit: Optional[Callable[["_PerSinkWorker"], None]] = None,
    ):
        self.pipeline = pipeline
        self.sink_id = sink_id
        self._thread_name = thread_name
        self._owns_pipeline = owns_pipeline
        self._maxsize = max(1, int(maxsize))
        self._timeout_seconds = max(0.05, float(timeout_seconds))
        self._retry_attempts = max(0, int(retry_attempts))
        self._retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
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
        self._pipeline_closed = False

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

    def _close_pipeline_once(self) -> None:
        if not self._owns_pipeline or self._pipeline_closed:
            return
        self._pipeline_closed = True
        try:
            self.pipeline.close()
        except Exception:
            pass

    def _settle_breaker(self, job: Dict[str, Any], outcome: str, reason: str = "") -> None:
        """Atomically settle circuit-breaker state for a job at most once across caller & worker."""
        lock: threading.Lock = job["settle_lock"]
        with lock:
            if job["settled"]:
                return
            job["settled"] = True
        if outcome == "success":
            self._breaker.record_success()
        elif outcome == "failure":
            self._breaker.record_failure(reason)
        elif job.get("is_probe"):
            self._breaker.release_probe()

    def _run_chunk_job(self, job: Dict[str, Any]) -> bool:
        abandoned: threading.Event = job["abandoned"]
        lease: Optional[Lease] = job["lease"]
        if abandoned.is_set() or (lease is not None and lease.is_stale):
            self._settle_breaker(job, "release")
            return False

        op: str = job["op"]
        table: str = job["table"]
        chunk: List[Dict[str, Any]] = job["chunk"]
        update_keys: Tuple[str, ...] = job["update_keys"]
        request_id: str = job["request_id"]
        lease_token: str = job["lease_token"]
        progress_key: str = job["progress_key"]
        queue: QueueBackend = job["queue"]
        run_id: str = job["run_id"]
        fencing_token: int = job["fencing_token"]
        deadline: float = job["deadline"]

        attempts_total = 1 + self._retry_attempts
        last_exc: Optional[Exception] = None
        ok = False

        for attempt_idx in range(attempts_total):
            if abandoned.is_set() or (lease is not None and lease.is_stale):
                self._settle_breaker(job, "release")
                return False
            try:
                with sink_execution_context(
                    run_id=run_id,
                    request_id=request_id,
                    fencing_token=fencing_token,
                ):
                    if op == "update":
                        ok = bool(
                            self.pipeline.update_items(
                                table, chunk, update_keys=update_keys
                            )
                        )
                    else:
                        ok = bool(self.pipeline.save_items(table, chunk))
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
                if abandoned.is_set() or (lease is not None and lease.is_stale):
                    self._settle_breaker(job, "release")
                    return False
                sleep_for = self._retry_backoff_seconds * (2 ** attempt_idx)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if sleep_for > 0:
                    abandoned.wait(timeout=min(sleep_for, remaining))

        if abandoned.is_set():
            self._settle_breaker(job, "release")
            return False

        if last_exc is not None:
            self._settle_breaker(job, "failure", redact_exception(last_exc))
            raise last_exc

        if not ok:
            self._settle_breaker(
                job, "failure", f"Sink {self.sink_id} returned False for table={table}"
            )
            return False

        self._settle_breaker(job, "success")

        if lease is not None and lease.is_stale:
            return False

        if lease_token:
            try:
                recorded = queue.record_pipeline_committed(
                    request_id, progress_key, lease_token=lease_token
                )
                if recorded is False:
                    if lease is not None:
                        lease.is_stale = True
                    return False
            except Exception as exc:
                log.warning(
                    "Failed to persist pipeline commit receipt request_id=%s progress_key=%s: %s",
                    request_id,
                    progress_key,
                    redact_exception(exc),
                )
        return True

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
                if future.cancelled() or job["abandoned"].is_set():
                    self._settle_breaker(job, "release")
                    continue
                if not future.set_running_or_notify_cancel():
                    self._settle_breaker(job, "release")
                    continue
                try:
                    ok = self._run_chunk_job(job)
                    if not future.done():
                        try:
                            future.set_result(ok)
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
                self._settle_breaker(job, "release")
                if not future.done():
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
    ) -> bool:
        allowed, reason, is_probe = self._breaker.allow_request()
        if not allowed:
            raise SinkCircuitOpenError(reason or f"Sink {self.sink_id} circuit open")

        effective_timeout = (
            max(0.05, float(timeout_seconds))
            if timeout_seconds is not None
            else self._timeout_seconds
        )
        deadline = time.monotonic() + effective_timeout
        abandoned = threading.Event()
        future: Future = Future()
        job = {
            "op": op,
            "table": table,
            "chunk": chunk,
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
            "is_probe": is_probe,
            "settle_lock": threading.Lock(),
            "settled": False,
        }

        enqueued = False
        try:
            with self._cond:
                self._ensure_started_locked()
                while len(self._pending) >= self._maxsize:
                    if self._closed:
                        raise RuntimeError(
                            f"SinkWorker {self.sink_id} closed while submitting chunk"
                        )
                    if stop_event is not None and stop_event.is_set():
                        raise RuntimeError("Sink commit interrupted by shutdown")
                    if lease is not None and lease.is_stale:
                        return False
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
                    return False
                self._pending.append((future, job))
                enqueued = True
                self._cond.notify()

            while True:
                if future.done():
                    return bool(future.result())
                if stop_event is not None and stop_event.is_set():
                    abandoned.set()
                    future.cancel()
                    self._settle_breaker(job, "release")
                    raise RuntimeError("Sink commit interrupted by shutdown")
                if lease is not None and lease.is_stale:
                    abandoned.set()
                    future.cancel()
                    self._settle_breaker(job, "release")
                    return False
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    abandoned.set()
                    future.cancel()
                    self._settle_breaker(
                        job,
                        "failure",
                        f"Sink {self.sink_id} timed out after {effective_timeout:.2f}s",
                    )
                    raise SinkTimeoutError(
                        f"Sink {self.sink_id} timed out after {effective_timeout:.2f}s"
                    )
                try:
                    return bool(future.result(timeout=min(0.05, remaining)))
                except FutureTimeoutError:
                    continue
        finally:
            if not enqueued:
                self._settle_breaker(job, "release")

    def begin_close(self) -> Optional[threading.Thread]:
        with self._cond:
            self._closed = True
            thread = self._thread
            self._cond.notify_all()
        if thread is None:
            self._close_pipeline_once()
            self._exited = True
        return thread

    def is_live_thread(self) -> bool:
        return self._thread is not None and not self._exited

    def health(self) -> Dict[str, Any]:
        snap = self._breaker.snapshot()
        with self._cond:
            snap["queue_depth"] = len(self._pending)
            snap["closed"] = self._closed
            snap["thread_alive"] = self._thread is not None and self._thread.is_alive()
        return snap


class _SinkRouter:
    """
    Isolated per-sink executor router replacing the legacy single-thread SinkDispatcher.

    Each default BasePipeline and each custom item-level BasePipeline executes on its own
    dedicated `_PerSinkWorker` (bounded queue, deadline, circuit breaker, health snapshot)
    so one hung or failing Sink cannot stall unrelated Sinks or ParserWorkers.
    """

    def __init__(
        self,
        pipelines: List[BasePipeline],
        *,
        spider_name: str,
        pipeline_config: Optional["PipelineConfig"] = None,
        maxsize: Optional[int] = None,
    ):
        self._pipelines = list(pipelines)
        self._spider_name = spider_name
        self._cfg = pipeline_config or PipelineConfig()
        self._maxsize = max(
            1, int(maxsize if maxsize is not None else self._cfg.sink_queue_maxsize)
        )
        self._lock = threading.Lock()
        self._closing = False
        self._alive_on_close: Set[_PerSinkWorker] = set()
        self._on_all_exited: Optional[Callable[[], None]] = None

        self._default_workers: List[Tuple[str, _PerSinkWorker]] = []
        for idx, pipe in enumerate(self._pipelines):
            pid = _pipeline_stable_id(pipe, "default", idx)
            worker = self._make_worker(
                pipe,
                sink_id=pid,
                thread_name=f"{spider_name}-sink-{idx}",
                owns_pipeline=True,
            )
            self._default_workers.append((pid, worker))

        # Keyed strictly by id(raw_pipeline) so every BasePipeline instance runs on ONE
        # dedicated worker thread regardless of per-task bucket order or list position.
        self._custom_workers: Dict[int, _PerSinkWorker] = {}

    def _make_worker(
        self,
        pipeline: BasePipeline,
        *,
        sink_id: str,
        thread_name: str,
        owns_pipeline: bool,
    ) -> _PerSinkWorker:
        return _PerSinkWorker(
            pipeline,
            sink_id=sink_id,
            thread_name=thread_name,
            owns_pipeline=owns_pipeline,
            maxsize=self._maxsize,
            timeout_seconds=self._cfg.sink_timeout_seconds,
            failure_threshold=self._cfg.circuit_breaker_failure_threshold,
            recovery_seconds=self._cfg.circuit_breaker_recovery_seconds,
            retry_attempts=self._cfg.sink_retry_attempts,
            retry_backoff_seconds=self._cfg.sink_retry_backoff_seconds,
            on_exit=self._handle_worker_exited,
        )

    def _get_custom_worker(
        self,
        raw_pipe: BasePipeline,
        route_label: str,
        idx: int,
        receipt_store: Optional[SinkReceiptStore],
    ) -> Tuple[str, _PerSinkWorker]:
        pid = _pipeline_stable_id(raw_pipe, route_label, idx)
        cache_key = id(raw_pipe)
        with self._lock:
            if self._closing:
                raise RuntimeError("SinkRouter is closed")
            existing = self._custom_workers.get(cache_key)
            if existing is not None:
                return pid, existing
            effective_pipe = (
                raw_pipe
                if (receipt_store is None or isinstance(raw_pipe, IdempotentPipelineWrapper))
                else IdempotentPipelineWrapper(
                    raw_pipe, receipt_store, pipeline_name=pid
                )
            )
            worker = self._make_worker(
                effective_pipe,
                sink_id=pid,
                thread_name=f"{self._spider_name}-custom-sink-{len(self._custom_workers)}",
                owns_pipeline=False,
            )
            self._custom_workers[cache_key] = worker
            return pid, worker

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
            workers = [w for _, w in self._default_workers] + list(
                self._custom_workers.values()
            )
        return [w.health() for w in workers]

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
        if buckets is None:
            if not items:
                return True
            buckets, item_events, _ = _normalize_items_into_buckets(
                items,
                invoke_pre_to_db=invoke_pre_to_db,
                item_dedup=item_dedup,
            )
            if not buckets:
                return True
            effective_digest = result_digest or _compute_result_digest([], item_events)
        else:
            if not buckets:
                return True
            effective_digest = result_digest or _compute_result_digest(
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
            schema_version: str = bucket["schema_version"]

            if bucket["is_custom"]:
                targets = [
                    self._get_custom_worker(raw_pipe, route_label, idx, receipt_store)
                    for idx, raw_pipe in enumerate(bucket["custom_pipelines"])
                ]
            else:
                targets = list(self._default_workers)

            if not targets:
                continue

            keys_sig = ",".join(update_keys)
            for pipeline_id, worker in targets:
                if lease is not None and lease.is_stale:
                    return False

                for chunk_idx, chunk in enumerate(_chunk_rows(rows, batch_max_size)):
                    if lease is not None and lease.is_stale:
                        return False

                    chunk_digest = _compute_chunk_digest(
                        op, table, update_keys, schema_version, chunk
                    )
                    progress_key = (
                        f"{effective_digest}|{pipeline_id}|{op}|{table}|"
                        f"{keys_sig}|v{schema_version}|{chunk_idx}:{chunk_digest}"
                    )
                    if progress_key in committed_pipelines:
                        continue

                    ok = worker.execute_chunk(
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
                    )
                    if not ok:
                        return False
                    committed_pipelines.add(progress_key)

        if item_dedup is not None:
            all_fps = [fp for b in buckets for fp in b.get("fingerprints", ())]
            if all_fps:
                item_dedup.add(all_fps, skip_check=True)

        return True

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
            else max(0.05, float(self._cfg.sink_close_timeout_seconds))
        )
        with self._lock:
            self._closing = True
            workers = [w for _, w in self._default_workers] + list(
                self._custom_workers.values()
            )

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


@dataclass(frozen=True)
class RedisConfig:
    url: Optional[str] = None
    host: str = "127.0.0.1"
    port: int = 6379
    db: int = 0
    password: Optional[str] = None


@dataclass(frozen=True)
class MysqlConfig:
    host: Optional[str] = None
    port: int = 3306
    database: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    charset: str = "utf8mb4"
    connect_timeout: int = 10
    read_timeout: int = 30
    write_timeout: int = 30
    max_retries: int = 3


_DEFAULT_USERAGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_14_2) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/73.0.3683.103 Safari/537.36"
)
_DEFAULT_RENDER_DOWNLOADER = "feapder.network.downloader.SeleniumDownloader"


@dataclass(frozen=True)
class TransportConfig:
    downloader: str = "feapder.network.downloader.CurlCffiDownloader"
    session_downloader: str = "feapder.network.downloader.CurlCffiSessionDownloader"
    use_session: bool = False
    impersonate: Optional[str] = None
    verify: Any = True
    trust_env: bool = False
    default_headers: bool = True
    stream: bool = False
    timeout: Any = 22
    max_sessions: int = 64
    allow_floating_impersonate: bool = False
    random_headers: bool = True
    user_agent_type: str = "chrome"
    default_useragent: str = _DEFAULT_USERAGENT
    render_downloader: str = _DEFAULT_RENDER_DOWNLOADER


@dataclass(frozen=True)
class RetryConfig:
    max_retries: int = 3
    retry_delay_seconds: float = 0.5
    lease_seconds: float = 60.0
    renew_interval_seconds: float = 20.0
    reap_interval_seconds: float = 2.0


@dataclass(frozen=True)
class PipelineConfig:
    pipelines: Tuple[str, ...] = ()
    batch_max_size: int = 100
    enable_item_dedup: bool = False
    sink_timeout_seconds: float = 30.0
    sink_queue_maxsize: int = 256
    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_recovery_seconds: float = 30.0
    sink_retry_attempts: int = 0
    sink_retry_backoff_seconds: float = 0.2
    sink_close_timeout_seconds: float = 5.0


@dataclass(frozen=True)
class RuntimeConfig:
    spider_name: str
    queue_id: Optional[str] = None
    thread_count: int = 1
    keep_alive: bool = False
    grace_period_seconds: float = 10.0
    redis: RedisConfig = field(default_factory=RedisConfig)
    mysql: MysqlConfig = field(default_factory=MysqlConfig)
    transport: TransportConfig = field(default_factory=TransportConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)
    pipeline: PipelineConfig = field(default_factory=PipelineConfig)
    parameters: Tuple[Tuple[str, Any], ...] = ()
    queue_backend: Union[QueueBackendType, str] = QueueBackendType.MEMORY
    queue_governance: QueueGovernanceConfig = field(default_factory=QueueGovernanceConfig)
    worker_group_id: Optional[str] = None
    strict_run_id: bool = True
    result_conflict_policy: str = "dead_letter"  # "dead_letter" | "reset_progress"
    persist_task_result: bool = True
    fail_on_start_callback_error: bool = True
    queue_partitions: int = 1
    enable_priority_fairness: bool = False
    high_priority_threshold: int = 100
    high_priority_burst_limit: int = 4

    def __post_init__(self) -> None:
        if isinstance(self.queue_backend, QueueBackendType):
            backend = self.queue_backend
        elif isinstance(self.queue_backend, str):
            try:
                backend = QueueBackendType(self.queue_backend)
            except ValueError as exc:
                allowed = [b.value for b in QueueBackendType]
                raise ValueError(
                    f"Invalid queue_backend {self.queue_backend!r}; expected one of {allowed}"
                ) from exc
        else:
            raise ValueError(
                f"Invalid queue_backend type {type(self.queue_backend).__name__}; expected QueueBackendType or str"
            )
        object.__setattr__(self, "queue_backend", backend)

        if self.result_conflict_policy not in ("dead_letter", "reset_progress"):
            raise ValueError(
                f"Invalid result_conflict_policy {self.result_conflict_policy!r}; "
                "expected 'dead_letter' or 'reset_progress'"
            )

        if (
            isinstance(self.queue_partitions, bool)
            or not isinstance(self.queue_partitions, int)
            or self.queue_partitions < 1
        ):
            raise ValueError(
                f"queue_partitions must be an integer >= 1, got {self.queue_partitions!r}"
            )

    @property
    def effective_queue_id(self) -> str:
        if self.queue_id:
            return self.queue_id
        if self.worker_group_id:
            return f"{self.spider_name}:{self.worker_group_id}"
        return self.spider_name

    def resolve_queue_namespace(self, run_id: str) -> str:
        """
        Compute the isolated Queue namespace for a Run:
        - Explicit `queue_id` takes precedence when intentionally shared/pinned.
        - Otherwise `worker_group_id` groups multiple workers sharing one logical Run.
        - By default, isolates per Run via `<spider_name>:<run_id>` so concurrent runs
          of the same spider never steal each other's tasks.
        """
        if self.queue_id:
            return self.queue_id
        if self.worker_group_id:
            return f"{self.spider_name}:{self.worker_group_id}"
        return f"{self.spider_name}:{run_id}"

    @property
    def parameters_dict(self) -> Dict[str, Any]:
        return dict(self.parameters)

    def sanitized_dict(self) -> Dict[str, Any]:
        """Return a safe-to-log effective config summary with credentials masked."""
        return {
            "spider_name": self.spider_name,
            "queue_id": self.effective_queue_id,
            "worker_group_id": self.worker_group_id,
            "queue_backend": self.queue_backend.value,
            "strict_run_id": self.strict_run_id,
            "result_conflict_policy": self.result_conflict_policy,
            "persist_task_result": self.persist_task_result,
            "thread_count": self.thread_count,
            "keep_alive": self.keep_alive,
            "grace_period_seconds": self.grace_period_seconds,
            "redis": {
                "url": "***" if self.redis.url else None,
                "host": self.redis.host,
                "port": self.redis.port,
                "db": self.redis.db,
                "password": "***" if self.redis.password else None,
            },
            "mysql": {
                "host": self.mysql.host,
                "port": self.mysql.port,
                "database": self.mysql.database,
                "username": self.mysql.username,
                "password": "***" if self.mysql.password else None,
                "charset": self.mysql.charset,
                "max_retries": self.mysql.max_retries,
            },
            "transport": {
                "downloader": self.transport.downloader,
                "session_downloader": self.transport.session_downloader,
                "use_session": self.transport.use_session,
                "impersonate": self.transport.impersonate,
                "verify": self.transport.verify,
                "timeout": self.transport.timeout,
                "max_sessions": self.transport.max_sessions,
                "random_headers": self.transport.random_headers,
                "user_agent_type": self.transport.user_agent_type,
            },
            "retry": {
                "max_retries": self.retry.max_retries,
                "retry_delay_seconds": self.retry.retry_delay_seconds,
                "lease_seconds": self.retry.lease_seconds,
                "renew_interval_seconds": self.retry.renew_interval_seconds,
                "reap_interval_seconds": self.retry.reap_interval_seconds,
            },
            "pipeline": {
                "pipelines": list(self.pipeline.pipelines),
                "batch_max_size": self.pipeline.batch_max_size,
            },
        }

    @classmethod
    def from_setting(
        cls,
        spider_name: str,
        *,
        queue_id: Optional[str] = None,
        queue_backend: str = "memory",
        thread_count: Optional[int] = None,
        keep_alive: Optional[bool] = None,
        transport: Optional[TransportConfig] = None,
        retry: Optional[RetryConfig] = None,
        pipeline: Optional[PipelineConfig] = None,
        redis_cfg: Optional[RedisConfig] = None,
        mysql_cfg: Optional[MysqlConfig] = None,
        parameters: Optional[Dict[str, Any]] = None,
        worker_group_id: Optional[str] = None,
        strict_run_id: bool = True,
        result_conflict_policy: str = "dead_letter",
        persist_task_result: bool = True,
    ) -> "RuntimeConfig":
        """Build an immutable snapshot from feapder.setting without mutating globals."""
        import feapder.setting as setting

        curl_cfg = dict(getattr(setting, "CURL_CFFI", {}) or {})
        resolved_transport = transport or TransportConfig(
            downloader=setting.DOWNLOADER,
            session_downloader=setting.SESSION_DOWNLOADER,
            use_session=bool(setting.USE_SESSION),
            impersonate=curl_cfg.get("impersonate"),
            verify=curl_cfg.get("verify", True),
            trust_env=bool(curl_cfg.get("trust_env", False)),
            default_headers=bool(curl_cfg.get("default_headers", True)),
            timeout=setting.REQUEST_TIMEOUT,
            max_sessions=int(curl_cfg.get("max_sessions", 64)),
            allow_floating_impersonate=bool(
                curl_cfg.get("allow_floating_impersonate", False)
            ),
            random_headers=bool(setting.RANDOM_HEADERS),
            user_agent_type=str(setting.USER_AGENT_TYPE),
            default_useragent=str(setting.DEFAULT_USERAGENT),
            render_downloader=str(
                getattr(
                    setting,
                    "RENDER_DOWNLOADER",
                    "feapder.network.downloader.SeleniumDownloader",
                )
            ),
        )
        lease_seconds = float(setting.REQUEST_LOST_TIMEOUT)
        resolved_retry = retry or RetryConfig(
            max_retries=int(setting.SPIDER_MAX_RETRY_TIMES),
            lease_seconds=lease_seconds,
            renew_interval_seconds=min(20.0, max(0.05, lease_seconds / 3.0)),
        )
        resolved_pipeline = pipeline or PipelineConfig(
            pipelines=tuple(setting.ITEM_PIPELINES or ()),
            batch_max_size=int(setting.ITEM_UPLOAD_BATCH_MAX_SIZE),
            enable_item_dedup=bool(getattr(setting, "ITEM_FILTER_ENABLE", False)),
        )
        resolved_mysql = mysql_cfg or MysqlConfig(
            host=setting.MYSQL_IP,
            port=int(setting.MYSQL_PORT or 3306),
            database=setting.MYSQL_DB,
            username=setting.MYSQL_USER_NAME,
            password=setting.MYSQL_USER_PASS,
        )
        redis_host, redis_port = _parse_redis_host_port(
            getattr(setting, "REDISDB_IP_PORTS", None)
        )
        resolved_redis = redis_cfg or RedisConfig(
            host=redis_host,
            port=redis_port,
            db=int(setting.REDISDB_DB or 0),
            password=setting.REDISDB_USER_PASS,
        )
        return cls(
            spider_name=spider_name,
            queue_id=queue_id,
            queue_backend=queue_backend,
            thread_count=int(
                thread_count if thread_count is not None else setting.SPIDER_THREAD_COUNT
            ),
            keep_alive=bool(keep_alive if keep_alive is not None else setting.KEEP_ALIVE),
            redis=resolved_redis,
            mysql=resolved_mysql,
            transport=resolved_transport,
            retry=resolved_retry,
            pipeline=resolved_pipeline,
            parameters=tuple(sorted((parameters or {}).items())),
            worker_group_id=worker_group_id,
            strict_run_id=strict_run_id,
            result_conflict_policy=result_conflict_policy,
            persist_task_result=persist_task_result,
        )


class RuntimeContext:
    """Isolated runtime container holding per-run config, queue, registry, and sink/pipelines."""

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        queue: Optional[QueueBackend] = None,
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]] = None,
        parser_registry: Optional[ParserRegistry] = None,
        pipelines: Optional[List[BasePipeline]] = None,
        pipeline_factory: Optional[Callable[[], List[BasePipeline]]] = None,
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        render_downloader_factory: Optional[Callable[[], Downloader]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        item_dedup: Optional[Any] = None,
        run_id: Optional[str] = None,
        sink_queue_maxsize: Optional[int] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        hook_event_sink: Optional[Callable[[HookEvent], None]] = None,
        max_hook_events: int = 1000,
        on_child_enqueuing: Optional[Callable[[str, str], None]] = None,
        on_child_enqueue_aborted: Optional[Callable[[str, str], None]] = None,
        on_child_enqueued: Optional[Callable[[str, str], None]] = None,
        on_task_finished: Optional[Callable[[str, str, Optional[str]], None]] = None,
    ):
        self.config = config
        self.run_id = run_id or f"run_{uuid.uuid4().hex}"
        self.queue_namespace = config.resolve_queue_namespace(self.run_id)
        self.queue: QueueBackend = self._init_queue(
            config,
            queue_namespace=self.queue_namespace,
            queue=queue,
            queue_factory=queue_factory,
            field_encryptor=field_encryptor,
        )
        if field_encryptor is not None and getattr(self.queue, "field_encryptor", None) is None:
            self.queue.field_encryptor = field_encryptor
        self.field_encryptor: Optional[QueueFieldEncryptor] = (
            field_encryptor or getattr(self.queue, "field_encryptor", None)
        )
        self.parser_registry: ParserRegistry = parser_registry or ParserRegistry()
        self._downloader_factory = downloader_factory
        self._render_downloader_factory = render_downloader_factory
        self._receipt_store = receipt_store
        self._item_dedup = (
            item_dedup
            if item_dedup is not None
            else (_InMemoryItemDedup() if config.pipeline.enable_item_dedup else None)
        )
        self._pipeline_factory = pipeline_factory
        if pipeline_factory is not None:
            self._pipelines: List[BasePipeline] = []
            self._sink_router: Optional[_SinkRouter] = None
            self._sink_dispatcher: Optional[_SinkRouter] = None
        else:
            raw_pipelines = (
                list(pipelines) if pipelines is not None else self._load_pipelines()
            )
            self._pipelines = self._wrap_pipelines_with_receipts(raw_pipelines)
            self._sink_router = _SinkRouter(
                self._pipelines,
                spider_name=config.spider_name,
                pipeline_config=config.pipeline,
                maxsize=sink_queue_maxsize,
            )
            self._sink_dispatcher = self._sink_router
        self._closed = False
        self._queue_closed = False
        self._stats_lock = threading.Lock()
        self._render_downloaders_lock = threading.Lock()
        self._created_render_downloaders: List[Downloader] = []
        self._run_states: Dict[str, Any] = {}
        self._hook_event_sink = hook_event_sink
        self._hook_events_lock = threading.Lock()
        self._hook_events: deque = deque(maxlen=max(1, int(max_hook_events)))
        self._on_child_enqueuing = on_child_enqueuing
        self._on_child_enqueue_aborted = on_child_enqueue_aborted
        self._on_child_enqueued = on_child_enqueued
        self._on_task_finished = on_task_finished
        self.succeeded_count = 0
        self.failed_count = 0
        self.stale_count = 0
        self.sink_shutdown_incomplete = False

    def _wrap_pipelines_with_receipts(
        self, pipelines: List[BasePipeline]
    ) -> List[BasePipeline]:
        if self._receipt_store is None:
            return pipelines
        wrapped: List[BasePipeline] = []
        for idx, pipe in enumerate(pipelines):
            if isinstance(pipe, IdempotentPipelineWrapper):
                wrapped.append(pipe)
            else:
                explicit_id = getattr(pipe, "pipeline_id", None)
                if isinstance(explicit_id, str) and explicit_id.strip():
                    name = f"default:{explicit_id.strip()}"
                else:
                    name = f"{idx}:{pipe.__class__.__module__}.{pipe.__class__.__qualname__}"
                wrapped.append(
                    IdempotentPipelineWrapper(
                        pipe, self._receipt_store, pipeline_name=name
                    )
                )
        return wrapped

    @staticmethod
    def _init_queue(
        config: RuntimeConfig,
        *,
        queue_namespace: Optional[str] = None,
        queue: Optional[QueueBackend],
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]],
        field_encryptor: Optional[QueueFieldEncryptor] = None,
    ) -> QueueBackend:
        if queue is not None:
            return queue
        if queue_factory is not None:
            return queue_factory(config)
        if config.queue_partitions > 1 or config.enable_priority_fairness:
            from feapder.queue.partitioned import PartitionedQueueBackend

            if config.queue_backend == QueueBackendType.REDIS:
                ns = queue_namespace or config.effective_queue_id
                return PartitionedQueueBackend.redis(
                    ns,
                    num_partitions=config.queue_partitions,
                    url=config.redis.url,
                    host=config.redis.host,
                    port=config.redis.port,
                    db=config.redis.db,
                    password=config.redis.password,
                    governance=config.queue_governance,
                    field_encryptor=field_encryptor,
                    enable_priority_fairness=config.enable_priority_fairness,
                    high_priority_threshold=config.high_priority_threshold,
                    high_priority_burst_limit=config.high_priority_burst_limit,
                )
            return PartitionedQueueBackend.in_memory(
                num_partitions=config.queue_partitions,
                governance=config.queue_governance,
                field_encryptor=field_encryptor,
                enable_priority_fairness=config.enable_priority_fairness,
                high_priority_threshold=config.high_priority_threshold,
                high_priority_burst_limit=config.high_priority_burst_limit,
            )
        if config.queue_backend == QueueBackendType.REDIS:
            from feapder.queue.redis_lease import RedisLeaseQueue

            ns = queue_namespace or config.effective_queue_id
            return RedisLeaseQueue(
                ns,
                url=config.redis.url,
                host=config.redis.host,
                port=config.redis.port,
                db=config.redis.db,
                password=config.redis.password,
                governance=config.queue_governance,
                field_encryptor=field_encryptor,
            )
        return InMemoryLeaseQueue(
            governance=config.queue_governance,
            field_encryptor=field_encryptor,
        )

    def _load_pipelines(self) -> List[BasePipeline]:
        loaded: List[BasePipeline] = []
        for path in self.config.pipeline.pipelines:
            cls = tools.import_cls(path)
            if hasattr(cls, "from_runtime_config") and callable(cls.from_runtime_config):
                instance = cls.from_runtime_config(self.config)
            else:
                instance = cls()
            if not isinstance(instance, BasePipeline):
                raise ValueError(f"{path} must inherit feapder.pipelines.BasePipeline")
            loaded.append(instance)
        return loaded

    @property
    def has_pipeline_factory(self) -> bool:
        return self._pipeline_factory is not None

    def create_worker_pipelines(self) -> List[BasePipeline]:
        if self._pipeline_factory is None:
            return []
        created = list(self._pipeline_factory())
        for inst in created:
            if not isinstance(inst, BasePipeline):
                raise ValueError("pipeline_factory must return BasePipeline instances")
        return self._wrap_pipelines_with_receipts(created)

    def create_render_downloader(self) -> Downloader:
        if self._render_downloader_factory is not None:
            dl = self._render_downloader_factory()
        else:
            cls_path = self.config.transport.render_downloader
            try:
                cls = tools.import_cls(cls_path)
            except (AttributeError, ImportError, ModuleNotFoundError) as exc:
                raise ImportError(
                    'Render mode requires browser extras: pip install "feapder[render]"'
                ) from exc
            try:
                sig = inspect.signature(cls.__init__)
                accepts_no_global = "use_global_setting" in sig.parameters
            except (TypeError, ValueError):
                accepts_no_global = False
            dl = cls(use_global_setting=False) if accepts_no_global else cls()
        with self._render_downloaders_lock:
            self._created_render_downloaders.append(dl)
        return dl

    def close_render_downloaders(self) -> None:
        with self._render_downloaders_lock:
            downloaders = list(self._created_render_downloaders)
            self._created_render_downloaders.clear()
        closed_pool_ids: Set[int] = set()
        closed_dl_ids: Set[int] = set()
        for dl in downloaders:
            if id(dl) in closed_dl_ids:
                continue
            closed_dl_ids.add(id(dl))
            try:
                pool = (
                    dl.__dict__.get("_inst_pool")
                    or dl.__dict__.get("webdriver_pool")
                    or getattr(dl.__class__, "webdriver_pool", None)
                )
                if pool is not None:
                    if getattr(pool, "thread_safe", False):
                        # Thread-local drivers are closed on each exiting worker thread
                        continue
                    if id(pool) in closed_pool_ids:
                        continue
                    closed_pool_ids.add(id(pool))
                    if hasattr(dl, "close_all"):
                        dl.close_all()
                elif hasattr(dl, "close_all"):
                    dl.close_all()
                elif hasattr(dl, "close"):
                    sig = inspect.signature(dl.close)
                    req_params = [
                        p
                        for p in sig.parameters.values()
                        if p.default is inspect.Parameter.empty
                        and p.kind
                        in (
                            inspect.Parameter.POSITIONAL_ONLY,
                            inspect.Parameter.POSITIONAL_OR_KEYWORD,
                        )
                    ]
                    if not req_params:
                        dl.close()
            except Exception:
                pass

    @property
    def receipt_store(self) -> Optional[SinkReceiptStore]:
        return self._receipt_store

    @property
    def item_dedup(self) -> Optional[Any]:
        return self._item_dedup

    @property
    def pipelines(self) -> List[BasePipeline]:
        return self._pipelines

    def commit_items(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        lease: Optional[Lease] = None,
        stop_event: Optional[threading.Event] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        invoke_pre_to_db: bool = True,
    ) -> bool:
        if (not items and not buckets) or self._sink_dispatcher is None:
            return True
        return self._sink_dispatcher.commit(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            queue=self.queue,
            batch_max_size=self.config.pipeline.batch_max_size,
            lease=lease,
            run_id=self.run_id,
            item_dedup=self._item_dedup,
            receipt_store=self._receipt_store,
            stop_event=stop_event,
            buckets=buckets,
            result_digest=result_digest,
            invoke_pre_to_db=invoke_pre_to_db,
        )

    def create_downloader(self, *, use_session: bool = False) -> Downloader:
        if self._downloader_factory is not None:
            return self._downloader_factory(use_session)

        tcfg = self.config.transport
        cls_path = tcfg.session_downloader if use_session else tcfg.downloader
        cls = tools.import_cls(cls_path)
        if issubclass(cls, CurlCffiDownloader):
            dl_cfg = {
                "impersonate": tcfg.impersonate,
                "verify": tcfg.verify,
                "trust_env": tcfg.trust_env,
                "default_headers": tcfg.default_headers,
                "retry": 0,
                "max_sessions": tcfg.max_sessions,
                "allow_floating_impersonate": tcfg.allow_floating_impersonate,
                "timeout": tcfg.timeout,
                "random_headers": tcfg.random_headers,
                "user_agent_type": tcfg.user_agent_type,
                "default_useragent": tcfg.default_useragent,
            }
            return cls(config=dl_cfg, use_global_setting=False)
        return cls()

    def notify_child_enqueuing(self, parent_request_id: str, child_request_id: str) -> None:
        if self._on_child_enqueuing is not None:
            try:
                self._on_child_enqueuing(parent_request_id, child_request_id)
            except Exception as exc:
                log.warning(
                    "on_child_enqueuing callback error parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )

    def notify_child_enqueue_aborted(
        self, parent_request_id: str, child_request_id: str
    ) -> None:
        if self._on_child_enqueue_aborted is not None:
            try:
                self._on_child_enqueue_aborted(parent_request_id, child_request_id)
            except Exception as exc:
                log.warning(
                    "on_child_enqueue_aborted callback error parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )

    def notify_child_enqueued(self, parent_request_id: str, child_request_id: str) -> None:
        if self._on_child_enqueued is not None:
            try:
                self._on_child_enqueued(parent_request_id, child_request_id)
            except Exception as exc:
                log.warning(
                    "on_child_enqueued callback error parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )

    def notify_task_finished(
        self, request_id: str, outcome: str, error: Optional[str] = None
    ) -> None:
        if self._on_task_finished is not None:
            try:
                self._on_task_finished(request_id, outcome, error)
            except Exception as exc:
                log.warning(
                    "on_task_finished callback error request_id=%s outcome=%s: %s",
                    request_id,
                    outcome,
                    redact_exception(exc),
                )

    def record_success(self) -> None:
        with self._stats_lock:
            self.succeeded_count += 1

    def record_failure(self) -> None:
        with self._stats_lock:
            self.failed_count += 1

    def record_stale(self) -> None:
        with self._stats_lock:
            self.stale_count += 1

    def set_run_state(self, parser_name: str, state: Any) -> None:
        self._run_states[parser_name] = state

    def get_run_state(self, parser_name: str) -> Any:
        return self._run_states.get(parser_name)

    def sink_health(self) -> List[Dict[str, Any]]:
        if self._sink_router is None:
            return []
        return self._sink_router.sink_health()

    def record_hook_event(
        self,
        *,
        request_id: str,
        parser_name: str,
        hook_type: str,
        status: str,
        error: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> HookEvent:
        event = HookEvent(
            event_id=f"evt_{uuid.uuid4().hex}",
            run_id=self.run_id,
            request_id=request_id,
            parser_name=parser_name,
            hook_type=hook_type,
            status=status,
            timestamp=time.time(),
            error=redact_text(error, max_len=512) if error else None,
            details=dict(details) if details else {},
        )
        with self._hook_events_lock:
            self._hook_events.append(event)
        if self._hook_event_sink is not None:
            try:
                self._hook_event_sink(event)
            except Exception as sink_exc:
                log.warning(
                    "hook_event_sink failed for event_id=%s: %s",
                    event.event_id,
                    redact_exception(sink_exc),
                )
        return event

    def get_hook_events(self) -> List[HookEvent]:
        with self._hook_events_lock:
            return list(self._hook_events)

    def _close_queue_once(self) -> None:
        with self._stats_lock:
            if self._queue_closed:
                return
            self._queue_closed = True
        try:
            self.queue.close()
        except Exception:
            pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.close_render_downloaders()
        if self._sink_router is not None:
            try:
                all_sinks_exited = self._sink_router.close(
                    timeout=self.config.pipeline.sink_close_timeout_seconds,
                    on_all_exited=self._close_queue_once,
                )
            except Exception:
                all_sinks_exited = True
            if all_sinks_exited:
                self._close_queue_once()
            else:
                self.sink_shutdown_incomplete = True
                log.error(
                    "RuntimeContext close timeout with live sink worker threads; "
                    "deferring queue.close() until hung sink threads exit"
                )
        else:
            for pipeline in self._pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass
            self._close_queue_once()


class ParserWorker(threading.Thread):
    """Dependency-injected Queue V2 worker with thread-exclusive Downloader & LeaseRenewer."""

    def __init__(
        self,
        worker_id: str,
        context: RuntimeContext,
        stop_event: threading.Event,
        *,
        poll_interval: float = 0.05,
        on_exit: Optional[Callable[[], None]] = None,
    ):
        super().__init__(name=worker_id, daemon=False)
        self.worker_id = worker_id
        self.context = context
        self._stop_event = stop_event
        self._poll_interval = poll_interval
        self._on_exit = on_exit
        self._downloader: Optional[Downloader] = None
        self._session_downloader: Optional[Downloader] = None
        self._render_downloader: Optional[Downloader] = None
        self._owned_parsers: Dict[str, Any] = {}
        self._worker_pipelines: Optional[List[BasePipeline]] = None
        self.is_idle = True

    def _get_parser(self, parser_name: str) -> Tuple[Any, Optional[threading.Lock]]:
        if parser_name in self._owned_parsers:
            return self._owned_parsers[parser_name], None
        registry = self.context.parser_registry
        parser, owned = registry.create_worker_instance(
            parser_name,
            worker_id=self.worker_id,
            run_state=self.context.get_run_state(parser_name),
        )
        if owned:
            open_fn = getattr(parser, "open", None)
            if callable(open_fn):
                try:
                    open_fn()
                except Exception:
                    if hasattr(parser, "close"):
                        try:
                            parser.close()
                        except Exception:
                            pass
                    raise
            self._owned_parsers[parser_name] = parser
            return parser, None
        return parser, registry.get_shared_lock(parser_name)

    def _get_worker_pipelines(self) -> List[BasePipeline]:
        if self._worker_pipelines is None:
            self._worker_pipelines = self.context.create_worker_pipelines()
        return self._worker_pipelines

    def _get_downloader(self, request: Request) -> Downloader:
        if getattr(request, "render", False):
            if self._render_downloader is None:
                self._render_downloader = self.context.create_render_downloader()
                if hasattr(self._render_downloader, "open"):
                    self._render_downloader.open(self)
            return self._render_downloader
        use_session = (
            self.context.config.transport.use_session
            if request.use_session is None
            else bool(request.use_session)
        )
        if use_session:
            if self._session_downloader is None:
                self._session_downloader = self.context.create_downloader(use_session=True)
                self._session_downloader.open(self)
            return self._session_downloader
        if self._downloader is None:
            self._downloader = self.context.create_downloader(use_session=False)
            self._downloader.open(self)
        return self._downloader

    def _close_owned_resources(self) -> None:
        for attr in ("_downloader", "_session_downloader"):
            dl = getattr(self, attr, None)
            if dl is not None:
                try:
                    dl.close()
                except Exception:
                    pass
                setattr(self, attr, None)
        if self._render_downloader is not None:
            try:
                pool = (
                    self._render_downloader.__dict__.get("_inst_pool")
                    or self._render_downloader.__dict__.get("webdriver_pool")
                    or getattr(self._render_downloader.__class__, "webdriver_pool", None)
                )
                if pool is not None and getattr(pool, "thread_safe", False):
                    # Release thread-local browser (e.g., PlaywrightDriver) on this exiting thread
                    thread_driver = getattr(pool, "driver", None)
                    if thread_driver is not None and hasattr(
                        self._render_downloader, "close"
                    ):
                        self._render_downloader.close(thread_driver)
                elif pool is None and not hasattr(self._render_downloader, "close_all"):
                    close_fn = getattr(self._render_downloader, "close", None)
                    if callable(close_fn):
                        sig = inspect.signature(close_fn)
                        req_params = [
                            p
                            for p in sig.parameters.values()
                            if p.default is inspect.Parameter.empty
                            and p.kind
                            in (
                                inspect.Parameter.POSITIONAL_ONLY,
                                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                            )
                        ]
                        if not req_params:
                            close_fn()
                # Shared pool / close_all() is closed once by RuntimeContext after all workers exit
            except Exception:
                pass
            self._render_downloader = None
        for parser in list(self._owned_parsers.values()):
            if hasattr(parser, "close"):
                try:
                    parser.close()
                except Exception:
                    pass
        self._owned_parsers.clear()
        if self._worker_pipelines is not None:
            for pipeline in self._worker_pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass
            self._worker_pipelines = None

    def _commit_items(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        lease: Optional[Lease] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        invoke_pre_to_db: bool = True,
    ) -> bool:
        if not items and not buckets:
            return True
        if self.context.has_pipeline_factory:
            pipelines = self._get_worker_pipelines()
            return _execute_pipelines_for_items(
                pipelines,
                items,
                request_id=request_id,
                lease_token=lease_token,
                committed_pipelines=committed_pipelines,
                queue=self.context.queue,
                batch_max_size=self.context.config.pipeline.batch_max_size,
                lease=lease,
                run_id=self.context.run_id,
                item_dedup=self.context.item_dedup,
                receipt_store=self.context.receipt_store,
                buckets=buckets,
                result_digest=result_digest,
                invoke_pre_to_db=invoke_pre_to_db,
            )
        return self.context.commit_items(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            lease=lease,
            stop_event=self._stop_event,
            buckets=buckets,
            result_digest=result_digest,
            invoke_pre_to_db=invoke_pre_to_db,
        )

    def _release_response(self, response: Any, downloader: Optional[Downloader] = None) -> None:
        if response is None:
            return
        browser = getattr(response, "browser", None)
        if browser is not None:
            render_dl = downloader or self._render_downloader or Request.render_downloader
            if render_dl is not None and hasattr(render_dl, "put_back"):
                try:
                    render_dl.put_back(browser)
                except Exception:
                    pass
                return
        if hasattr(response, "close"):
            try:
                response.close()
            except Exception:
                pass

    def _execute_request_pipeline(
        self,
        request: Request,
        parser_name: str,
        *,
        sync_depth: int = 0,
    ) -> Tuple[bool, List[Request], List[Item], List[Callable], Any]:
        """
        Execute download_midware -> download -> validate -> callback (including recursive
        inline execution for child requests with `request_sync=True`).
        Returns (validated_ok, async_child_requests, items, callbacks, last_response).
        """
        if sync_depth > _MAX_REQUEST_SYNC_DEPTH:
            raise RecursionError(
                f"Exceeded max request_sync depth ({_MAX_REQUEST_SYNC_DEPTH}) for {request.url}"
            )
        cfg = self.context.config
        registry = self.context.parser_registry
        parser, parser_lock = self._get_parser(parser_name)
        lock_ctx = parser_lock if parser_lock is not None else nullcontext()
        response = None
        used_downloader = None

        try:
            if request.auto_request:
                req_to_send = request
                with lock_ctx:
                    if request.download_midware:
                        mws = (
                            request.download_midware
                            if isinstance(request.download_midware, (list, tuple))
                            else [request.download_midware]
                        )
                        for mw_name in mws:
                            if callable(mw_name):
                                maybe_req = mw_name(req_to_send)
                            else:
                                mw = registry.resolve_method(
                                    parser_name, mw_name, parser=parser
                                )
                                maybe_req = mw(req_to_send)
                            if maybe_req is not None:
                                req_to_send = maybe_req
                    elif request.download_midware is not False:
                        maybe_req = parser.download_midware(request)
                        if maybe_req is not None:
                            req_to_send = maybe_req

                if isinstance(req_to_send, (tuple, list)) and len(req_to_send) == 2:
                    req_to_send, response = req_to_send

                if response is None:
                    used_downloader = self._get_downloader(req_to_send)
                    if (
                        not getattr(req_to_send, "render", False)
                        and "timeout" not in req_to_send.requests_kwargs
                    ):
                        req_to_send.requests_kwargs["timeout"] = cfg.transport.timeout
                    response = req_to_send.get_response(
                        downloader=used_downloader, stop_event=self._stop_event
                    )

                with lock_ctx:
                    valid = parser.validate(request, response)
                if valid is False:
                    return False, [], [], [], response

            child_requests: List[Request] = []
            items: List[Item] = []
            callbacks: List[Callable] = []
            sync_children: List[Request] = []

            with lock_ctx:
                if callable(request.callback):
                    cb_fn = request.callback
                else:
                    cb_fn = registry.resolve_callback(
                        parser_name, request.callback, parser=parser
                    )
                results = cb_fn(request, response)
                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.{request.callback or 'parse'} must return an iterable"
                    )

                for result in results or []:
                    if isinstance(result, Request):
                        result.parser_name = result.parser_name or parser_name
                        if getattr(result, "request_sync", False):
                            sync_children.append(result)
                        else:
                            child_requests.append(result)
                    elif isinstance(result, Item):
                        items.append(result)
                    elif callable(result):
                        callbacks.append(result)
                    elif result is not None:
                        raise TypeError(
                            f"Unsupported yielded result type: {type(result).__name__}"
                        )

            # Release parent response promptly before recursing into request_sync children
            if sync_children:
                self._release_response(response, used_downloader)
                response = None
                for sync_req in sync_children:
                    _, sub_children, sub_items, sub_cbs, sub_resp = (
                        self._execute_request_pipeline(
                            sync_req,
                            sync_req.parser_name or parser_name,
                            sync_depth=sync_depth + 1,
                        )
                    )
                    self._release_response(sub_resp)
                    child_requests.extend(sub_children)
                    items.extend(sub_items)
                    callbacks.extend(sub_cbs)

            return True, child_requests, items, callbacks, response
        except Exception as exc:
            # Preserve innermost response/downloader (e.g., from request_sync child) so
            # browser/stream handles are released and error hooks see the failing response.
            if getattr(exc, "_feapder_response", None) is None and response is not None:
                exc._feapder_response = response
                exc._feapder_downloader = used_downloader
            raise

    def process_lease(self, lease: Lease) -> None:
        cfg = self.context.config
        queue = self.context.queue
        registry = self.context.parser_registry
        response = None
        response_dl = None

        try:
            request = deserialize_request_v2(
                lease.payload,
                parser_registry=registry,
                field_encryptor=self.context.field_encryptor,
            )
        except (DeserializationError, ValueError, TypeError) as exc:
            redacted_err = redact_exception(exc)
            log.error("Invalid Request V2 payload %s: %s", lease.request_id, redacted_err)
            try:
                queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    error=redacted_err,
                    force_dead=True,
                )
            except QueueConnectionError as nack_exc:
                log.warning(
                    "Worker %s failed to dead-letter invalid payload %s: %s",
                    self.worker_id,
                    lease.request_id,
                    redact_exception(nack_exc),
                )
            self.context.record_failure()
            self.context.notify_task_finished(lease.request_id, "dead", redacted_err)
            return

        # Enforce strict Run ownership on every claimed task so different Runs never
        # consume each other's tasks or misattribute children/receipts/stats.
        if cfg.strict_run_id:
            payload_run_id = getattr(request, "run_id", None)
            if payload_run_id != self.context.run_id:
                err_msg = (
                    f"RunIdMismatchError: task request_id={lease.request_id} belongs to "
                    f"run_id={payload_run_id!r}, rejected by run_id={self.context.run_id!r}"
                )
                log.error("Worker %s %s", self.worker_id, err_msg)
                try:
                    queue.nack(
                        lease.request_id,
                        lease.lease_token,
                        error=err_msg,
                        force_dead=True,
                    )
                except QueueConnectionError as nack_exc:
                    log.warning(
                        "Worker %s failed to nack cross-run task %s: %s",
                        self.worker_id,
                        lease.request_id,
                        redact_exception(nack_exc),
                    )
                self.context.record_failure()
                self.context.notify_task_finished(lease.request_id, "dead", err_msg)
                return

        parser_name = request.parser_name
        if not parser_name:
            names = registry.names()
            if len(names) == 1:
                parser_name = names[0]
                request.parser_name = parser_name
            else:
                queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    error="Missing parser_name",
                    force_dead=True,
                )
                self.context.record_failure()
                self.context.notify_task_finished(
                    lease.request_id, "dead", "Missing parser_name"
                )
                return

        renewer = LeaseRenewer(
            queue,
            lease,
            lease_seconds=cfg.retry.lease_seconds,
            interval_seconds=cfg.retry.renew_interval_seconds,
        )
        try:
            with renewer:
                existing_task_result: Optional[TaskResult] = None
                existing_tr_raw = queue.get_task_result(lease.request_id)
                if existing_tr_raw:
                    try:
                        existing_task_result = TaskResult.from_dict(
                            safe_loads(
                                existing_tr_raw,
                                allow_legacy_literal=False,
                                restore_bytes=True,
                            )
                        )
                    except Exception as tr_exc:
                        log.warning(
                            "Ignoring unreadable TaskResult for request_id=%s: %s",
                            lease.request_id,
                            redact_exception(tr_exc),
                        )
                        existing_task_result = None

                progress = queue.get_task_progress(lease.request_id)
                enqueued_children: Set[str] = set(progress.get("children", ()))
                committed_pipelines: Set[str] = set(progress.get("pipelines", ()))

                child_entries: List[Dict[str, Any]] = []
                buckets: List[Dict[str, Any]] = []
                callbacks: List[Callable] = []
                result_digest: str = ""

                if (
                    existing_task_result is not None
                    and existing_task_result.replayable
                    and cfg.persist_task_result
                ):
                    # Immutable TaskResult replay: all sinks consume the exact same first-attempt
                    # parse output without re-fetching or splitting across live page changes.
                    result_digest = existing_task_result.payload_digest
                    child_entries = list(existing_task_result.children)
                    buckets = _buckets_from_item_events(
                        existing_task_result.item_events
                    )
                else:
                    validated, child_requests, items, callbacks, response = (
                        self._execute_request_pipeline(request, parser_name, sync_depth=0)
                    )
                    if not validated:
                        if queue.ack(lease.request_id, lease.lease_token):
                            self.context.record_success()
                            self.context.notify_task_finished(
                                lease.request_id, "succeeded"
                            )
                        else:
                            lease.is_stale = True
                            self.context.record_stale()
                        return

                    if lease.is_stale:
                        self.context.record_stale()
                        return

                    child_payload_digests: List[str] = []
                    for child_idx, child in enumerate(child_requests):
                        explicit_id = getattr(child, "request_id", None)
                        if not explicit_id or explicit_id == lease.request_id:
                            child_id = compute_deterministic_child_request_id(
                                self.context.run_id,
                                lease.request_id,
                                child,
                                child_idx,
                            )
                            child.request_id = child_id
                        else:
                            child_id = explicit_id
                        plain_child_payload = serialize_request_v2(
                            child,
                            request_id=child_id,
                            run_id=self.context.run_id,
                            field_encryptor=None,
                        )
                        child_payload_digests.append(
                            hashlib.sha256(plain_child_payload.encode("utf-8")).hexdigest()
                        )
                        if self.context.field_encryptor is not None:
                            child_payload_json = serialize_request_v2(
                                child,
                                request_id=child_id,
                                run_id=self.context.run_id,
                                field_encryptor=self.context.field_encryptor,
                            )
                        else:
                            child_payload_json = plain_child_payload
                        child_entries.append(
                            {
                                "child_id": child_id,
                                "payload_json": child_payload_json,
                                "priority": int(getattr(child, "priority", 300)),
                            }
                        )

                    buckets, item_events, has_custom_pipelines = (
                        _normalize_items_into_buckets(
                            items,
                            invoke_pre_to_db=True,
                            item_dedup=self.context.item_dedup,
                        )
                    )
                    result_digest = _compute_result_digest(
                        child_entries,
                        item_events,
                        child_payload_digests=child_payload_digests,
                    )

                    should_overwrite_result = False
                    if (
                        existing_task_result is not None
                        and existing_task_result.payload_digest != result_digest
                    ):
                        if committed_pipelines:
                            if cfg.result_conflict_policy == "reset_progress":
                                reset_ok = queue.reset_task_progress(
                                    lease.request_id, lease_token=lease.lease_token
                                )
                                if not reset_ok:
                                    lease.is_stale = True
                                    self.context.record_stale()
                                    return
                                committed_pipelines.clear()
                                should_overwrite_result = True
                            else:
                                raise TaskResultConflictError(
                                    f"Parse result digest changed on retry for request_id={lease.request_id}: "
                                    f"previous={existing_task_result.payload_digest} current={result_digest} "
                                    f"with {len(committed_pipelines)} already-committed sink chunks"
                                )
                        else:
                            should_overwrite_result = True

                    if (
                        (child_entries or buckets)
                        and (existing_task_result is None or should_overwrite_result)
                    ):
                        tr_json: Optional[str] = None
                        can_try_full = (
                            cfg.persist_task_result
                            and not has_custom_pipelines
                            and not callbacks
                        )
                        if can_try_full:
                            full_tr = TaskResult(
                                result_id=f"res_{result_digest}",
                                request_id=lease.request_id,
                                payload_digest=result_digest,
                                children=tuple(child_entries),
                                item_events=tuple(item_events),
                                replayable=True,
                            )
                            try:
                                candidate = safe_dumps(
                                    full_tr.to_dict(), allow_bytes_envelope=True
                                )
                                max_prog = queue.governance.max_progress_bytes
                                if not max_prog or len(candidate.encode("utf-8")) <= max_prog:
                                    tr_json = candidate
                            except SerializationError:
                                tr_json = None

                        if tr_json is None:
                            digest_only_tr = TaskResult(
                                result_id=f"res_{result_digest}",
                                request_id=lease.request_id,
                                payload_digest=result_digest,
                                children=(),
                                item_events=(),
                                replayable=False,
                            )
                            tr_json = safe_dumps(digest_only_tr.to_dict())

                        save_status, stored_raw = queue.save_task_result(
                            lease.request_id,
                            tr_json,
                            lease_token=lease.lease_token,
                            overwrite=should_overwrite_result,
                        )
                        if save_status == "stale":
                            lease.is_stale = True
                            self.context.record_stale()
                            return
                        if save_status == "exists" and stored_raw:
                            stored_tr = TaskResult.from_dict(
                                safe_loads(
                                    stored_raw,
                                    allow_legacy_literal=False,
                                    restore_bytes=True,
                                )
                            )
                            if stored_tr.replayable and stored_tr.payload_digest != result_digest:
                                result_digest = stored_tr.payload_digest
                                child_entries = list(stored_tr.children)
                                buckets = _buckets_from_item_events(stored_tr.item_events)
                                callbacks = []

                if lease.is_stale:
                    self.context.record_stale()
                    return

                # Commit order:
                # 1. single-Lua atomic child enqueue + parent progress
                # 2. chunk/result-digest tracked per-item pipeline commit
                # 3. ack parent (+ completed tombstone)
                for child_entry in child_entries:
                    if lease.is_stale:
                        self.context.record_stale()
                        return
                    child_id = child_entry["child_id"]
                    if child_id in enqueued_children:
                        continue
                    self.context.notify_child_enqueuing(lease.request_id, child_id)
                    try:
                        enqueue_status = queue.enqueue_child_with_progress(
                            lease.request_id,
                            child_id,
                            child_entry["payload_json"],
                            lease_token=lease.lease_token,
                            priority=int(child_entry.get("priority", 300)),
                            max_retries=cfg.retry.max_retries,
                        )
                    except Exception:
                        self.context.notify_child_enqueue_aborted(
                            lease.request_id, child_id
                        )
                        raise
                    if enqueue_status == 0:
                        self.context.notify_child_enqueue_aborted(
                            lease.request_id, child_id
                        )
                        lease.is_stale = True
                        self.context.record_stale()
                        return
                    if enqueue_status != 1:
                        self.context.notify_child_enqueue_aborted(
                            lease.request_id, child_id
                        )
                    enqueued_children.add(child_id)
                    if enqueue_status == 1:
                        self.context.notify_child_enqueued(lease.request_id, child_id)

                if lease.is_stale:
                    self.context.record_stale()
                    return

                committed = self._commit_items(
                    [],
                    request_id=lease.request_id,
                    lease_token=lease.lease_token,
                    committed_pipelines=committed_pipelines,
                    lease=lease,
                    buckets=buckets,
                    result_digest=result_digest,
                    invoke_pre_to_db=False,
                )
                if lease.is_stale:
                    self.context.record_stale()
                    return
                if not committed:
                    raise RuntimeError("Pipeline commit returned False")

                acked = queue.ack(lease.request_id, lease.lease_token)
                if not acked:
                    lease.is_stale = True
                    self.context.record_stale()
                else:
                    for cb in callbacks:
                        cb_name = getattr(cb, "__name__", type(cb).__name__)
                        try:
                            cb()
                            self.context.record_hook_event(
                                request_id=lease.request_id,
                                parser_name=parser_name,
                                hook_type="post_commit_callback",
                                status="succeeded",
                                details={"callback": cb_name},
                            )
                        except Exception as cb_exc:
                            redacted_cb = redact_exception(cb_exc)
                            log.error(
                                "Post-commit callback %s failed for request_id=%s: %s",
                                cb_name,
                                lease.request_id,
                                redacted_cb,
                            )
                            self.context.record_hook_event(
                                request_id=lease.request_id,
                                parser_name=parser_name,
                                hook_type="post_commit_callback",
                                status="failed",
                                error=redacted_cb,
                                details={"callback": cb_name},
                            )
                    self.context.record_success()
                    self.context.notify_task_finished(lease.request_id, "succeeded")

        except StaleFencingTokenError as stale_exc:
            lease.is_stale = True
            log.warning(
                "Worker %s aborted stale sink write request_id=%s: %s",
                self.worker_id,
                lease.request_id,
                redact_exception(stale_exc),
            )
            self.context.record_stale()
        except Exception as exc:
            response = getattr(exc, "_feapder_response", response)
            response_dl = getattr(exc, "_feapder_downloader", None)
            redacted_exc = redact_exception(exc)
            if lease.is_stale:
                log.warning(
                    "Worker %s suppressed error handling for stale lease request_id=%s: %s",
                    self.worker_id,
                    lease.request_id,
                    redacted_exc,
                )
                self.context.record_stale()
                return

            log.error(
                "Worker %s failed request_id=%s attempt=%s: %s",
                self.worker_id,
                lease.request_id,
                lease.attempt,
                redacted_exc,
            )

            # Invoke BaseParser.exception_request hook (guarded so parser init/open failures
            # still execute queue.nack() instead of leaking the lease until timeout).
            parser_obj = None
            lock_ctx = nullcontext()
            abandoned = bool(getattr(request, "is_abandoned", False))
            try:
                parser_obj, parser_lock = self._get_parser(parser_name)
                lock_ctx = parser_lock if parser_lock is not None else nullcontext()
                with lock_ctx:
                    exc_results = _materialize_hook_results(
                        _invoke_error_hook(
                            parser_obj, "exception_request", request, response, exc
                        )
                    )
                for res in exc_results:
                    if isinstance(res, Request):
                        if getattr(res, "is_abandoned", False):
                            abandoned = True
                        if res is not request:
                            res.parser_name = res.parser_name or parser_name
                            queue.enqueue_request(
                                res,
                                run_id=self.context.run_id,
                                max_retries=cfg.retry.max_retries,
                            )
                    elif callable(res):
                        res()
                self.context.record_hook_event(
                    request_id=lease.request_id,
                    parser_name=parser_name,
                    hook_type="exception_request",
                    status="succeeded",
                    error=redacted_exc,
                    details={"abandoned": abandoned, "yielded": len(exc_results)},
                )
            except Exception as hook_exc:
                redacted_hook = redact_exception(hook_exc)
                log.warning("exception_request hook error: %s", redacted_hook)
                self.context.record_hook_event(
                    request_id=lease.request_id,
                    parser_name=parser_name,
                    hook_type="exception_request",
                    status="failed",
                    error=redacted_hook,
                )

            force_dead = abandoned or isinstance(
                exc,
                (
                    InvalidRequestError,
                    SerializationError,
                    DeserializationError,
                    TaskResultConflictError,
                    RunIdMismatchError,
                ),
            )
            nack_code = 0
            nack_conn_failed = False
            try:
                nack_code = queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    delay_seconds=cfg.retry.retry_delay_seconds,
                    error=redacted_exc,
                    force_dead=force_dead,
                )
            except QueueConnectionError as nack_exc:
                nack_conn_failed = True
                log.warning(
                    "Worker %s failed to nack request_id=%s: %s",
                    self.worker_id,
                    lease.request_id,
                    redact_exception(nack_exc),
                )

            # Invoke BaseParser.failed_request hook when task moves to DEAD (nack_code == 2).
            # Per legacy BaseParser contract, yielded Request is for failed-table recording
            # (already in Queue V2 dead letter), never re-enqueued into the active retry loop.
            if nack_code == 2:
                if parser_obj is not None:
                    try:
                        with lock_ctx:
                            failed_results = _materialize_hook_results(
                                _invoke_error_hook(
                                    parser_obj, "failed_request", request, response, exc
                                )
                            )
                        fallback_items: List[Item] = []
                        fallback_cbs: List[Callable] = []
                        for res in failed_results:
                            if isinstance(res, Item):
                                fallback_items.append(res)
                            elif callable(res):
                                fallback_cbs.append(res)
                        if fallback_items:
                            fb_ok = self._commit_items(
                                fallback_items,
                                request_id=f"{lease.request_id}:failed_hook",
                                lease_token="",
                                committed_pipelines=set(),
                                lease=None,
                            )
                            if not fb_ok:
                                raise RuntimeError(
                                    f"failed_request fallback item commit returned False for request_id={lease.request_id}"
                                )
                        for cb in fallback_cbs:
                            cb()
                        self.context.record_hook_event(
                            request_id=lease.request_id,
                            parser_name=parser_name,
                            hook_type="failed_request",
                            status="succeeded",
                            error=redacted_exc,
                            details={
                                "fallback_items": len(fallback_items),
                                "fallback_callbacks": len(fallback_cbs),
                            },
                        )
                    except Exception as fhook_exc:
                        redacted_fhook = redact_exception(fhook_exc)
                        log.warning("failed_request hook error: %s", redacted_fhook)
                        self.context.record_hook_event(
                            request_id=lease.request_id,
                            parser_name=parser_name,
                            hook_type="failed_request",
                            status="failed",
                            error=redacted_fhook,
                        )
                self.context.notify_task_finished(
                    lease.request_id, "dead", redacted_exc
                )

            if nack_code == 0 and not nack_conn_failed:
                self.context.record_stale()
            else:
                self.context.record_failure()
        finally:
            self._release_response(response, response_dl)

    def run(self) -> None:
        cfg = self.context.config
        try:
            while not self._stop_event.is_set():
                try:
                    leases = self.context.queue.claim(
                        self.worker_id,
                        lease_seconds=cfg.retry.lease_seconds,
                        count=1,
                    )
                except QueueConnectionError as exc:
                    log.warning(
                        "Worker %s queue claim connection error: %s",
                        self.worker_id,
                        redact_exception(exc),
                    )
                    self.is_idle = True
                    self._stop_event.wait(min(1.0, max(0.1, self._poll_interval * 4)))
                    continue
                except Exception as exc:
                    log.error(
                        "Worker %s unexpected claim error: %s",
                        self.worker_id,
                        redact_exception(exc),
                    )
                    self.is_idle = True
                    self._stop_event.wait(min(1.0, max(0.1, self._poll_interval * 4)))
                    continue

                if not leases:
                    self.is_idle = True
                    self._stop_event.wait(self._poll_interval)
                    continue

                self.is_idle = False
                for lease in leases:
                    try:
                        self.process_lease(lease)
                    except Exception as exc:
                        log.error(
                            "Worker %s unexpected error processing lease %s: %s",
                            self.worker_id,
                            lease.request_id,
                            redact_exception(exc),
                        )
                self.is_idle = True
        finally:
            self.is_idle = True
            self._close_owned_resources()
            if self._on_exit is not None:
                try:
                    self._on_exit()
                except Exception:
                    pass


class RuntimeExecutor:
    """Runs a RuntimeContext with owned ParserWorker + Reaper threads and clean shutdown."""

    def __init__(self, context: RuntimeContext):
        self.context = context
        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self._workers: List[ParserWorker] = []
        self._reaper_thread: Optional[threading.Thread] = None
        self._main_thread: Optional[threading.Thread] = None
        self._status = "created"
        self._graceful_stop = True
        self._stop_requested = False
        self._remaining_workers = 0
        self._deferred_close_armed = False
        self._finalized = False
        self._started_parsers: List[str] = []
        self._run_primary_parsers: Dict[str, Any] = {}
        self.shutdown_incomplete = False
        self.error: Optional[Exception] = None

    @property
    def status(self) -> str:
        with self._state_lock:
            if self._stop_requested and self._status in ("created", "running"):
                return "stopping"
            return self._status

    @staticmethod
    def _invoke_optional_arg_hook(hook: Callable, run_state: Any) -> Any:
        try:
            sig = inspect.signature(hook)
            params = [
                p
                for p in sig.parameters.values()
                if p.kind
                in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    inspect.Parameter.VAR_POSITIONAL,
                )
            ]
        except (TypeError, ValueError):
            params = []
        if params:
            return hook(run_state)
        return hook()

    @staticmethod
    def _capture_attr_snapshots(attrs: Dict[str, Any]) -> Dict[str, Tuple[bool, Any]]:
        snaps: Dict[str, Tuple[bool, Any]] = {}
        for k, v in attrs.items():
            if k.startswith("__") and k.endswith("__"):
                continue
            try:
                snaps[k] = (True, copy.deepcopy(v))
            except Exception:
                snaps[k] = (False, None)
        return snaps

    @staticmethod
    def _snapshot_factory_run_state(
        before_dict: Dict[str, Any],
        after_dict: Dict[str, Any],
        before_snapshots: Optional[Dict[str, Tuple[bool, Any]]] = None,
    ) -> Dict[str, Any]:
        diff: Dict[str, Any] = {}
        snaps = before_snapshots or {}
        for k, v in after_dict.items():
            if k.startswith("__") and k.endswith("__"):
                continue
            if k not in before_dict or before_dict[k] is not v:
                diff[k] = v
                continue
            has_snap, snap_val = snaps.get(k, (False, None))
            if has_snap:
                try:
                    changed = bool(snap_val != v)
                except Exception:
                    changed = False
                if changed:
                    diff[k] = v
        return diff

    def _start_parsers(self) -> None:
        """
        Execute run-level startup hooks (`RunParser.start()` or `BaseParser.start_callback()`).
        - For factory parsers, runs `start_callback()` on a single run-scoped primary instance
          and snapshots mutated attributes into `run_state` so all worker instances inherit them.
        - Fails the Run by default when `fail_on_start_callback_error=True`.
        """
        cfg = self.context.config
        registry = self.context.parser_registry
        for parser_name in registry.names():
            try:
                if registry.is_run_parser(parser_name):
                    rp = registry.get_run_parser(parser_name)
                    run_state = rp.start()
                    self.context.set_run_state(parser_name, run_state)
                elif registry.has_factory(parser_name):
                    primary, _ = registry.create_worker_instance(
                        parser_name, worker_id=f"{cfg.spider_name}-run-primary"
                    )
                    self._run_primary_parsers[parser_name] = primary
                    before_dict = dict(getattr(primary, "__dict__", {}))
                    before_snaps = self._capture_attr_snapshots(before_dict)
                    hook = getattr(primary, "start_callback", None)
                    if callable(hook):
                        hook()
                    after_dict = dict(getattr(primary, "__dict__", {}))
                    run_state = self._snapshot_factory_run_state(
                        before_dict, after_dict, before_snapshots=before_snaps
                    )
                    self.context.set_run_state(parser_name, run_state)
                else:
                    parser = registry.get(parser_name)
                    hook = getattr(parser, "start_callback", None)
                    if callable(hook):
                        hook()
                self._started_parsers.append(parser_name)
            except Exception as exc:
                redacted = redact_exception(exc)
                if cfg.fail_on_start_callback_error:
                    log.error("Parser %s start failed (aborting run): %s", parser_name, redacted)
                    raise
                log.warning("Parser %s start error (continuing per config): %s", parser_name, redacted)

    def _finish_and_close_parsers(self) -> None:
        """Run finish()/end_callback() for started parsers and close all run/shared parsers."""
        registry = self.context.parser_registry
        for parser_name in list(self._started_parsers):
            try:
                if registry.is_run_parser(parser_name):
                    rp = registry.get_run_parser(parser_name)
                    run_state = self.context.get_run_state(parser_name)
                    self._invoke_optional_arg_hook(rp.finish, run_state)
                elif parser_name in self._run_primary_parsers:
                    primary = self._run_primary_parsers[parser_name]
                    hook = getattr(primary, "end_callback", None)
                    if callable(hook):
                        hook()
                elif parser_name in registry:
                    parser = registry.get(parser_name)
                    hook = getattr(parser, "end_callback", None)
                    if callable(hook):
                        hook()
            except Exception as exc:
                log.warning(
                    "Parser %s finish/end_callback error: %s",
                    parser_name,
                    redact_exception(exc),
                )

        # Close primary factory instances (even if start_callback failed partway)
        for parser_name, primary in list(self._run_primary_parsers.items()):
            if hasattr(primary, "close") and callable(primary.close):
                try:
                    primary.close()
                except Exception as exc:
                    log.warning(
                        "Primary factory parser %s.close() error: %s",
                        parser_name,
                        redact_exception(exc),
                    )
        self._run_primary_parsers.clear()

        # Close RunParsers
        for parser_name in registry.names():
            if registry.is_run_parser(parser_name):
                rp = registry.get_run_parser(parser_name)
                if hasattr(rp, "close") and callable(rp.close):
                    try:
                        rp.close()
                    except Exception as exc:
                        log.warning(
                            "RunParser %s.close() error: %s",
                            parser_name,
                            redact_exception(exc),
                        )

        # Close shared instance-registered parsers uniformly after all workers exited
        for parser_name, shared_parser in registry.shared_parsers():
            if hasattr(shared_parser, "close") and callable(shared_parser.close):
                try:
                    shared_parser.close()
                except Exception as exc:
                    log.warning(
                        "Shared parser %s.close() error: %s",
                        parser_name,
                        redact_exception(exc),
                    )

    def _finalize_run_resources(self) -> None:
        """
        Idempotent teardown invoked strictly AFTER all ParserWorker threads have exited.
        Order: close render downloaders -> end_callback/finish & close parsers -> close context.
        """
        with self._state_lock:
            if self._finalized:
                return
            self._finalized = True
        try:
            self.context.close_render_downloaders()
        except Exception as exc:
            log.warning("close_render_downloaders error: %s", redact_exception(exc))
        try:
            self._finish_and_close_parsers()
        finally:
            self.context.close()

    def seed_start_requests(self) -> int:
        seeded = 0
        cfg = self.context.config
        registry = self.context.parser_registry
        for parser_name in registry.names():
            owned_temp = False
            parser: Any = None
            seed_items: List[Item] = []
            seed_callbacks: List[Callable] = []
            try:
                if registry.is_run_parser(parser_name):
                    rp = registry.get_run_parser(parser_name)
                    results = self._invoke_optional_arg_hook(
                        rp.seed, self.context.get_run_state(parser_name)
                    )
                elif parser_name in self._run_primary_parsers:
                    parser = self._run_primary_parsers[parser_name]
                    results = parser.start_requests()
                else:
                    parser, owned_temp = registry.create_worker_instance(
                        parser_name,
                        worker_id=f"{cfg.spider_name}-seed",
                        run_state=self.context.get_run_state(parser_name),
                    )
                    results = parser.start_requests()

                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.start_requests/seed must return an iterable"
                    )
                for res in results or []:
                    if isinstance(res, Request):
                        res.parser_name = res.parser_name or parser_name
                        self.context.queue.enqueue_request(
                            res,
                            run_id=self.context.run_id,
                            max_retries=cfg.retry.max_retries,
                        )
                        seeded += 1
                    elif isinstance(res, Item):
                        seed_items.append(res)
                    elif callable(res):
                        seed_callbacks.append(res)
                    elif res is not None:
                        raise TypeError(
                            f"start_requests must yield Request, Item, or callable, got {type(res).__name__}"
                        )

                if seed_items:
                    seed_req_id = f"{self.context.run_id}:seed:{parser_name}"
                    if self.context.has_pipeline_factory:
                        pipes = self.context.create_worker_pipelines()
                        try:
                            ok = _execute_pipelines_for_items(
                                pipes,
                                seed_items,
                                request_id=seed_req_id,
                                lease_token="",
                                committed_pipelines=set(),
                                queue=self.context.queue,
                                batch_max_size=cfg.pipeline.batch_max_size,
                                run_id=self.context.run_id,
                                item_dedup=self.context.item_dedup,
                                receipt_store=self.context.receipt_store,
                            )
                        finally:
                            for p in pipes:
                                try:
                                    p.close()
                                except Exception:
                                    pass
                    else:
                        ok = self.context.commit_items(
                            seed_items,
                            request_id=seed_req_id,
                            lease_token="",
                            committed_pipelines=set(),
                            stop_event=self._stop_event,
                        )
                    if not ok:
                        raise RuntimeError(
                            f"Failed to commit seed items from {parser_name}.start_requests"
                        )

                for cb in seed_callbacks:
                    cb_name = getattr(cb, "__name__", type(cb).__name__)
                    try:
                        cb()
                        self.context.record_hook_event(
                            request_id=f"{self.context.run_id}:seed:{parser_name}",
                            parser_name=parser_name,
                            hook_type="seed_callback",
                            status="succeeded",
                            details={"callback": cb_name},
                        )
                    except Exception as cb_exc:
                        redacted_cb = redact_exception(cb_exc)
                        self.context.record_hook_event(
                            request_id=f"{self.context.run_id}:seed:{parser_name}",
                            parser_name=parser_name,
                            hook_type="seed_callback",
                            status="failed",
                            error=redacted_cb,
                            details={"callback": cb_name},
                        )
                        raise
            finally:
                if owned_temp and parser is not None and hasattr(parser, "close"):
                    try:
                        parser.close()
                    except Exception:
                        pass
        return seeded

    def _reaper_loop(self) -> None:
        cfg = self.context.config
        while not self._stop_event.wait(cfg.retry.reap_interval_seconds):
            try:
                _, dead_n = self.context.queue.reap_expired(
                    retry_delay_seconds=cfg.retry.retry_delay_seconds
                )
                if dead_n > 0 and self.context._on_task_finished is not None:
                    q_gov = getattr(self.context.queue, "governance", None)
                    max_lim = int(
                        getattr(q_gov, "max_reap_limit", None)
                        or cfg.queue_governance.max_reap_limit
                        or 1000
                    )
                    stats_now = self.context.queue.stats()
                    fetch_lim = min(max_lim, max(100, int(stats_now.dead or dead_n)))
                    for dl_entry in self.context.queue.get_dead_letters(limit=fetch_lim):
                        self.context.notify_task_finished(
                            dl_entry.request_id,
                            "dead",
                            dl_entry.last_error
                            or "lease expired and max_retries exhausted",
                        )
                ttl = cfg.queue_governance.dead_letter_ttl_seconds
                if ttl is None:
                    q_gov = getattr(self.context.queue, "governance", None)
                    ttl = getattr(q_gov, "dead_letter_ttl_seconds", None)
                if ttl is not None:
                    self.context.queue.purge_expired_dead_letters(max_age_seconds=ttl)
            except Exception as exc:
                log.warning("Queue V2 reaper transient error: %s", redact_exception(exc))

    def stop(self, *, graceful: bool = True) -> None:
        """Async-signal-safe stop (lock-free so signal handlers can never self-deadlock)."""
        if not graceful:
            self._graceful_stop = False
        self._stop_requested = True
        self._stop_event.set()

    def _on_worker_exit(self) -> None:
        should_finalize = False
        with self._state_lock:
            self._remaining_workers = max(0, self._remaining_workers - 1)
            if self._deferred_close_armed and self._remaining_workers == 0:
                self._deferred_close_armed = False
                should_finalize = True
        if should_finalize:
            self._finalize_run_resources()

    def run_blocking(self, *, seed: bool = True) -> None:
        cfg = self.context.config
        with self._state_lock:
            if self._stop_event.is_set() or self._stop_requested:
                self._status = "stopped"
                self.context.close()
                return
            self._status = "running"

        all_workers_exited = True
        try:
            log.info(
                "Starting RuntimeExecutor run_id=%s config=%s",
                self.context.run_id,
                cfg.sanitized_dict(),
            )
            self._start_parsers()
            if seed:
                self.seed_start_requests()

            worker_count = max(1, cfg.thread_count)
            with self._state_lock:
                self._remaining_workers = worker_count
            self._workers = [
                ParserWorker(
                    worker_id=f"{cfg.spider_name}-worker-{idx}",
                    context=self.context,
                    stop_event=self._stop_event,
                    on_exit=self._on_worker_exit,
                )
                for idx in range(worker_count)
            ]
            for worker in self._workers:
                worker.start()
            all_workers_exited = False

            self._reaper_thread = threading.Thread(
                target=self._reaper_loop,
                name=f"{cfg.spider_name}-reaper",
                daemon=True,
            )
            self._reaper_thread.start()

            while not self._stop_event.is_set():
                if not cfg.keep_alive:
                    try:
                        stats = self.context.queue.stats()
                    except QueueConnectionError as exc:
                        log.warning(
                            "RuntimeExecutor stats transient error: %s",
                            redact_exception(exc),
                        )
                        self._stop_event.wait(0.2)
                        continue
                    if stats.active == 0 and all(w.is_idle for w in self._workers):
                        break
                    if (
                        stats.active > 0
                        and self._workers
                        and all(not w.is_alive() for w in self._workers)
                    ):
                        raise RuntimeError(
                            f"All {len(self._workers)} ParserWorker threads exited while "
                            f"{stats.active} tasks remain active"
                        )
                self._stop_event.wait(0.05)

            with self._state_lock:
                final_status = (
                    "stopped"
                    if (self._stop_event.is_set() or self._stop_requested)
                    else "succeeded"
                )
                graceful = self._graceful_stop
                self._stop_event.set()
            join_timeout = (
                cfg.grace_period_seconds
                if graceful
                else min(0.1, max(0.01, cfg.grace_period_seconds))
            )
            all_workers_exited = self._join_owned_threads(timeout=join_timeout)
            with self._state_lock:
                self._status = final_status
        except BaseException as exc:
            if isinstance(exc, Exception):
                self.error = exc
            with self._state_lock:
                graceful = self._graceful_stop
                self._status = "failed" if isinstance(exc, Exception) else "stopped"
                self._stop_event.set()
            join_timeout = (
                cfg.grace_period_seconds
                if graceful
                else min(0.1, max(0.01, cfg.grace_period_seconds))
            )
            all_workers_exited = self._join_owned_threads(timeout=join_timeout)
            raise
        finally:
            if all_workers_exited:
                self._finalize_run_resources()
            else:
                finalize_now = False
                with self._state_lock:
                    if self._remaining_workers == 0:
                        finalize_now = True
                    else:
                        self._deferred_close_armed = True
                        self.shutdown_incomplete = True
                if finalize_now:
                    self._finalize_run_resources()
                else:
                    still_alive = [w.worker_id for w in self._workers if w.is_alive()]
                    log.error(
                        "RuntimeExecutor shutdown grace period expired with live workers %s; "
                        "deferring end_callback and close of shared parsers/pipelines/queue until workers exit",
                        still_alive,
                    )

    def _join_owned_threads(self, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + max(0.01, timeout)
        for worker in self._workers:
            remaining = max(0.0, deadline - time.monotonic())
            if worker.is_alive():
                worker.join(timeout=remaining)
        if self._reaper_thread is not None and self._reaper_thread.is_alive():
            self._reaper_thread.join(timeout=min(1.0, max(0.05, timeout)))
        return all(not w.is_alive() for w in self._workers)

    def start_run(self, *, seed: bool = True):
        from feapder.control.models import RunHandle

        self._main_thread = threading.Thread(
            target=self.run_blocking,
            kwargs={"seed": seed},
            name=f"{self.context.config.spider_name}-runtime",
            daemon=False,
        )
        self._main_thread.start()
        return RunHandle(self, self._main_thread)
