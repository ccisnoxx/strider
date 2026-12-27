"""交付进度的分块身份、重复次数和持租写回。"""

import hashlib
import threading
import time
from typing import Any, Dict, Iterable, List, Optional, Tuple

from strider.pipelines.identity import compute_chunk_digest, default_item_key, item_operation_key
from strider.queue.base import Lease, QueueBackend


def chunk_rows(rows: List[Dict[str, Any]], batch_size: int) -> Iterable[List[Dict[str, Any]]]:
    step = max(1, int(batch_size or 1))
    for i in range(0, len(rows), step):
        yield rows[i : i + step]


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


class _DeliveryOrder:
    """Track occurrences per logical target, including chunks skipped during replay."""

    def __init__(self, lease: Optional[Lease]) -> None:
        self._generation = getattr(lease, "generation", "")
        self._rows: Dict[Tuple[str, str], int] = {}
        self._chunks: Dict[str, int] = {}

    def identify(self, bucket: Dict[str, Any], pipeline_id: str, progress_key: str,
                 chunk: List[Dict[str, Any]]) -> Tuple[str, Tuple[str, ...]]:
        if not bucket.get("ordered"):
            return progress_key, ()
        occurrence = self._chunks.get(progress_key, 0)
        self._chunks[progress_key] = occurrence + 1
        if occurrence:
            progress_key += f":repeat{occurrence}"
        keys = []
        for row in chunk:
            raw = default_item_key(bucket["table"], row)
            op_key = item_operation_key(raw, bucket["operation"], bucket["update_keys"])
            identity = (pipeline_id, op_key)
            index = self._rows.get(identity, 0)
            self._rows[identity] = index + 1
            # A new admission can legitimately repeat a previous write. Legacy
            # leases and seeds have no generation and retain the first row key.
            if self._generation or index:
                raw = hashlib.sha256(f"{self._generation}:{raw}:{index}".encode()).hexdigest()[:32]
            keys.append(raw)
        return progress_key, tuple(keys)

    def chunks(
        self, bucket: Dict[str, Any], pipeline_id: str, result_digest: str,
        batch_max_size: int,
    ) -> Iterable[Tuple[List[Dict[str, Any]], str, str, Tuple[str, ...]]]:
        """跳过已写分块前推进出现次数，重放才能复用同一进度键和行键。"""
        op, table = bucket["operation"], bucket["table"]
        keys = bucket["update_keys"]
        version = bucket["schema_version"]
        size = bucket.get("_sink_batch_size", batch_max_size)
        for index, chunk in enumerate(chunk_rows(bucket["rows"], size)):
            digest = compute_chunk_digest(op, table, keys, version, chunk)
            key = f"{result_digest}|{pipeline_id}|{op}|{table}|{','.join(keys)}|v{version}|{index}:{digest}"
            key, row_keys = self.identify(bucket, pipeline_id, key, chunk)
            yield chunk, key, digest, row_keys
