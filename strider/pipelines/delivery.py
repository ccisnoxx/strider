"""Sink 提交结果、原生与包装目标调用及同步交付协议。"""

import inspect
from contextlib import nullcontext
from copy import deepcopy
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

from strider.core.exceptions import MigrationError
from strider.network.item import Item
from strider.pipelines import BasePipeline, DELIVERY_GUARANTEE_AT_LEAST_ONCE, resolve_delivery_guarantee
from strider.pipelines.delivery_plan import freeze_update_keys, prepare_delivery, uses_current_native_keys
from strider.pipelines.identity import (
    LegacyNativeKeyError,
    _receipt_key,
    default_item_key,
    item_operation_key,
    native_idempotency_key,
    resolve_pipeline_id,
)
from strider.pipelines.progress import _DeliveryOrder, _persist_pipeline_progress_with_retry
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper, ReceiptWriteUnconfirmed, SinkReceiptStore, TransactionalPipeline,
    _sink_success, pending_receipt_indices, sink_execution_context,
)
from strider.queue.base import Lease, QueueBackend
from strider.utils.log import log
from strider.utils.redact import redact_exception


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


def _check_operation(pipe: BasePipeline, pid: str, bucket: Dict[str, Any], location: str) -> None:
    """校验实际分派的入口。整个输出完成预绑定后才允许发布子请求或写入。"""
    op = bucket["operation"]
    where = f"{location}, route={bucket['route_label']!r}, target={pid!r}, operation={op!r}"
    wrapper = pipe if isinstance(pipe, IdempotentPipelineWrapper) else None
    inner = wrapper._inner if wrapper else pipe
    if isinstance(inner, (type, IdempotentPipelineWrapper)) or op not in ("save", "update"):
        raise MigrationError(f"{where}: invalid instance, nested wrapper or operation")

    keywords: Tuple[str, ...]
    if wrapper and wrapper._uses_transaction:
        entry = "commit_with_receipts"
        keywords = ("operation", "update_keys", "execution_context", "receipt_store", "pipeline_name", "item_keys")
    elif callable(getattr(inner, "write_with_idempotency_keys", None)):
        entry = "write_with_idempotency_keys"
        keywords = ("idempotency_keys", "operation", "update_keys", "execution_context")
    else:
        entry = "update_items" if op == "update" else "save_items"
        keywords = ("update_keys",) if op == "update" else ()

    method = getattr(inner, entry, None)
    if (not callable(method) or getattr(method, "__func__", None) in (BasePipeline.update_items, BasePipeline.save_items)
            or any(inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)
                   or inspect.isgeneratorfunction(fn) for fn in (method, getattr(method, "__call__", None)))):
        raise MigrationError(f"{where}: missing synchronous {entry} implementation")
    try:
        signature = inspect.signature(method)
    except (ValueError, TypeError):
        # 部分原生扩展不暴露签名，保留既有可调用入口。
        return
    try:
        signature.bind(None, None, **dict.fromkeys(keywords))
    except TypeError as exc:
        raise MigrationError(f"{where}: invalid {entry} signature ({exc})") from exc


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
    # 每次实际调用独占行副本。重试、其他目标和进度摘要继续使用规范化原值。
    chunk = deepcopy(chunk)
    inner = pipeline._inner if isinstance(pipeline, IdempotentPipelineWrapper) else pipeline
    with inner._writing() if isinstance(inner, TransactionalPipeline) else nullcontext():
        if not isinstance(pipeline, IdempotentPipelineWrapper):
            native_hook = getattr(pipeline, "write_with_idempotency_keys", None)
            if callable(native_hook):
                idem_keys: List[str] = []
                for idx, row in enumerate(chunk):
                    if execution_context.seed_item_keys:
                        operation_key = execution_context.seed_item_keys[idx]
                    else:
                        ordered_keys = execution_context.ordered_keys
                        raw_k = ordered_keys[idx] if ordered_keys else default_item_key(table, row, idx)
                        operation_key = item_operation_key(raw_k, op, update_keys)
                    idem_keys.append(native_idempotency_key(
                        execution_context.run_id, execution_context.request_id,
                        operation_key, target=execution_context.target,
                        legacy_native_keys=execution_context.legacy_native_keys,
                    ))
                return _sink_success(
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
            return _sink_success(pipeline.update_items(table, chunk, update_keys=update_keys))
        return _sink_success(pipeline.save_items(table, chunk))


class _LegacyReceipts:
    """收集整份旧输出要读取的收据。一次核对每个存储及包装名，包括已改为直通的目标。"""

    def __init__(self) -> None:
        self.owners: Dict[Tuple[str, str], str] = {}
        self.reads: Dict[Tuple[int, str], Tuple[SinkReceiptStore, str, Dict[str, bool]]] = {}

    def add(self, pid: str, location: str, proof: Mapping[str, Any], key: str,
            wrapper: Optional[IdempotentPipelineWrapper]) -> None:
        accepted = proof["status"] == "accepted"
        declared = set()
        for prefix in ("", "current_"):
            name, store = proof.get(prefix + "receipt_name"), proof.get(prefix + "receipt_store")
            if name is None and store is None:
                continue
            if (not isinstance(name, str) or not name or not isinstance(store, SinkReceiptStore)
                    or (not prefix and proof["mode"] != "wrapped")):
                raise LegacyNativeKeyError(f"{location}. Verify historical receipt name and store.")
            binding = (store.receipt_scope, name)
            declared.add(binding)
            self._expect(binding, store, pid, location, key, accepted)
        if wrapper:
            binding = (wrapper._store.receipt_scope, wrapper._pipeline_name)
            self._expect(binding, wrapper._store, pid, location, key, accepted and binding in declared)

    def _expect(self, binding: Tuple[str, str], store: SinkReceiptStore, pid: str,
                location: str, key: str, verified: bool) -> None:
        if self.owners.setdefault(binding, pid) != pid:
            raise LegacyNativeKeyError(f"{location}. Historical receipt name {binding[1]!r} reassigned.")
        # 逻辑作用域约束归属，但不同客户端可能看到不同的记录，逐个查询实际读者。
        _, _, checks = self.reads.setdefault((id(store), binding[1]), (store, location, {}))
        checks[key] = checks.get(key, True) and verified

    def verify(self, run_id: str, request_id: str) -> None:
        for (_, name), (store, location, checks) in self.reads.items():
            keys = list(checks)
            pending = set(pending_receipt_indices(store, run_id, request_id, keys, name))
            if any(i not in pending and not checks[k] for i, k in enumerate(keys)):
                raise LegacyNativeKeyError(
                    f"{location}. Receipt {name!r} conflicts with external confirmation "
                    "or lacks proven ownership. Verify original wrapper, receipt store and target records."
                )


def _check_native_replay(
    segments: List[Tuple[Dict[str, Any], List[Tuple[str, BasePipeline]]]],
    run_id: str, request_id: str, result_digest: str, batch_max_size: int, committed: Set[str],
) -> None:
    """旧格式未记录默认目标清单。当前仅剩一个目标，也不能据此认定原来就是单目标。"""
    owners: Dict[str, str] = {}
    namespaces: Dict[str, str] = {}
    receipts = _LegacyReceipts()
    for index, (bucket, targets) in enumerate(segments, 1):
        if not bucket["rows"] or not bucket["legacy_native_keys"]:
            continue
        prefix = f"Unconfirmed legacy native key for request_id={request_id!r}, segment={index}"
        target_ids = [pid for pid, _ in targets]
        version = bucket.get("native_key_version", 1)
        if (type(version) is not int or version != 1 or not targets
                or type(bucket.get("ordered", False)) is not bool):
            raise LegacyNativeKeyError(f"{prefix}. Verify version and original targets {target_ids!r}.")
        for pid, pipe in targets:
            location = f"{prefix}, target={pid!r}"
            inner = pipe._inner if isinstance(pipe, IdempotentPipelineWrapper) else pipe
            if not callable(getattr(inner, "write_with_idempotency_keys", None)):
                # 仅承认原目标的精确分块进度。旧有序重复段沿用已确认的首块身份，
                # 真正提交时仍由共享的 _DeliveryOrder 区分后续重复位置。
                if committed and all(
                    key in committed for _, key, _, _ in _DeliveryOrder(None).chunks(
                        bucket, pid, result_digest, batch_max_size
                    )
                ):
                    continue
                raise LegacyNativeKeyError(f"{location}. Verify the previous writer and committed chunks.")
            if isinstance(pipe, IdempotentPipelineWrapper) and pipe._uses_transaction:
                # 事务入口只接收内部收据键，无法证明它沿用旧原生目标的外部判重。
                raise LegacyNativeKeyError(f"{location}. Transactional entry bypasses the legacy native key.")
            if (bucket.get("ordered", False) is not False or bucket["operation"] not in ("save", "update")
                    or isinstance(pipe, IdempotentPipelineWrapper) and pipe._item_key_fn is not default_item_key):
                raise LegacyNativeKeyError(f"{location}. Verify the original version, operation and key function.")
            evidence = getattr(inner, "legacy_native_key_evidence", None)
            confirmed = {
                id(row) for chunk, progress, _, _ in _DeliveryOrder(None).chunks(
                    bucket, pid, result_digest, batch_max_size
                ) if progress in committed for row in chunk
            } if committed else set()
            wrapper = pipe if isinstance(pipe, IdempotentPipelineWrapper) else None
            for row in bucket["rows"]:
                scoped = item_operation_key(default_item_key(bucket["table"], row),
                                            bucket["operation"], tuple(bucket["update_keys"]))
                try:
                    key = native_idempotency_key(run_id, request_id, scoped, legacy_native_keys=True)
                except LegacyNativeKeyError as exc:
                    raise LegacyNativeKeyError(f"{location}. Verify the original wrapper and long key.") from exc
                proof = evidence.get((pid, key)) if isinstance(evidence, Mapping) else None
                namespace = proof.get("namespace") if isinstance(proof, Mapping) else None
                if (not isinstance(proof, Mapping) or not isinstance(namespace, str) or not namespace.strip()
                        or proof.get("targets") != target_ids
                        or proof.get("mode") not in ("direct", "wrapped")
                        or proof.get("status") not in ("accepted", "absent")):
                    raise LegacyNativeKeyError(
                        f"{location}. Verify original target, wrapper, external write and deduplication namespace."
                    )
                namespace = namespace.strip()
                if (owners.setdefault(namespace, pid) != pid
                        or namespaces.setdefault(pid, namespace) != namespace):
                    raise LegacyNativeKeyError(f"{location}. Shared or inconsistent external deduplication namespace.")

                if id(row) in confirmed and proof["status"] != "accepted":
                    raise LegacyNativeKeyError(f"{location}. Committed progress conflicts with external absence.")
                receipts.add(pid, location, proof, _receipt_key(scoped, bucket["operation"]), wrapper)
    receipts.verify(run_id, request_id)


def _versioned_bucket(bucket: Dict[str, Any]) -> Dict[str, Any]:
    # 旧版预分桶既没有版本也没有 legacy_native_keys。原始输入不能被当作新版重算。
    return dict(bucket, legacy_native_keys=not uses_current_native_keys(bucket))


class _ReceiptBindings:
    """双向核对同一输出中目标与实际收据配置，包含调用方提供的预分桶。"""

    def __init__(self) -> None:
        self.owners: Dict[str, str] = {}
        self.bindings: Dict[str, Tuple[str, int, int]] = {}

    def check(self, pid: str, pipe: BasePipeline, location: str) -> None:
        if isinstance(pipe, IdempotentPipelineWrapper):
            name = pipe._pipeline_name
            binding = (name, id(pipe._store), id(pipe._item_key_fn))
        else:
            name, binding = pid, (pid, 0, 0)
        if self.owners.setdefault(name, pid) != pid or self.bindings.setdefault(pid, binding) != binding:
            raise ValueError(f"{location}: Conflicting custom receipt binding {name!r} for target {pid!r}")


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

    fencing_token = (
        int(getattr(lease, "fencing_token", 0) or 0) if lease is not None else 0
    )

    segments = []
    bindings = _ReceiptBindings()
    for index, bucket in enumerate(buckets, 1):
        if not bucket["rows"]:
            continue
        bucket = _versioned_bucket(freeze_update_keys(bucket))
        label = bucket["route_label"] if bucket["is_custom"] else "default"
        location = f"request_id={request_id!r}, segment={index}"
        for name in bucket.get("route_names") or ():
            if name != "default" or not default_pipelines:
                if bucket["legacy_native_keys"]:
                    raise LegacyNativeKeyError(f"{location}: unresolved legacy native key target {name!r}")
                raise KeyError(f"{location}: Unknown pipeline route {name!r}")
        custom = bucket["is_custom"]
        raw = bucket["custom_pipelines"] if custom else default_pipelines
        if custom and (not raw or bucket.get("route_names")):
            raise MigrationError(f"{location}: unresolved custom route {label!r}")
        targets = []
        for pipe in raw:
            pid = resolve_pipeline_id(pipe, label)
            if isinstance(pipe, IdempotentPipelineWrapper):
                if receipt_store is not None and pipe._store is not receipt_store:
                    raise ValueError(f"{location}: target {pid!r} uses a different receipt_store")
            elif receipt_store is not None:
                pipe = IdempotentPipelineWrapper(pipe, receipt_store, pipeline_name=pid)
            _check_operation(pipe, pid, bucket, location)
            bindings.check(pid, pipe, location)
            targets.append((pid, pipe))
        segments.append((bucket, targets))

    _check_native_replay(segments, run_id, request_id, result_digest, batch_max_size, committed_pipelines)
    order = _DeliveryOrder(lease)
    for bucket, target_pipelines in segments:
        op: str = bucket["operation"]
        table: str = bucket["table"]
        update_keys: Tuple[str, ...] = bucket["update_keys"]

        if not target_pipelines:
            continue

        for pipeline_id, pipeline in target_pipelines:
            if lease is not None and lease.is_stale:
                return False

            guarantee = resolve_delivery_guarantee(pipeline, receipt_store)

            for chunk, progress_key, chunk_digest, ordered_keys in order.chunks(
                bucket, pipeline_id, result_digest, batch_max_size
            ):
                if lease is not None and lease.is_stale:
                    return False

                if progress_key in committed_pipelines:
                    continue
                try:
                    with sink_execution_context(
                        run_id=run_id, request_id=request_id,
                        fencing_token=fencing_token, ordered_keys=ordered_keys,
                        legacy_native_keys=bucket.get("legacy_native_keys", False),
                        target="" if bucket["legacy_native_keys"] or (
                            not bucket["is_custom"] and len(target_pipelines) == 1
                        ) else pipeline_id,
                    ) as exec_ctx:
                        ok = _invoke_pipeline_chunk(
                            pipeline,
                            op=op,
                            table=table,
                            chunk=chunk,
                            update_keys=update_keys,
                            execution_context=exec_ctx,
                        )
                except ReceiptWriteUnconfirmed as exc:
                    raise SinkCommitUncertaintyError(SinkCommitResult(
                        status=SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                        pipeline_id=pipeline_id, progress_key=progress_key,
                        delivery_guarantee=guarantee, table=table, chunk_digest=chunk_digest,
                        error=redact_exception(exc),
                    )) from exc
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

    register_fingerprints(buckets, item_dedup)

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
    buckets, effective_digest = prepare_delivery(
        items, buckets, result_digest, invoke_pre_to_db=invoke_pre_to_db,
        item_dedup=item_dedup, allow_legacy_item_pipelines=allow_legacy_item_pipelines,
    )
    if not buckets:
        return True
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


def register_fingerprints(buckets: List[Dict[str, Any]], item_dedup: Any) -> None:
    """仅在所有必要目标都确认成功后调用，包括仅重试登记的恢复路径。"""
    if item_dedup is not None:
        all_fps = [fp for b in buckets for fp in b.get("fingerprints", ())]
        if all_fps:
            item_dedup.add(all_fps, skip_check=True)
