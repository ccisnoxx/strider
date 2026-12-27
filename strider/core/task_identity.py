"""任务、派发和请求树的业务身份。显式重排与租约接管使用不同维度。"""

import hashlib
import json
import re
from typing import Any, Dict, Optional

from strider.core.schema_limits import MAX_TASK_ID_LENGTH
from strider.core.serialization import canonical_request_payload, safe_dumps


def make_bounded_stable_key(prefix: str, *parts: Any) -> str:
    """
    Build a deterministic task_stable_key guaranteed to fit within MAX_TASK_ID_LENGTH (128).
    """
    raw = ":".join([str(prefix), *(str(p) for p in parts)])
    if len(raw) <= MAX_TASK_ID_LENGTH and not any(ch in raw for ch in ("\r", "\n", "\x00")):
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]
    safe_prefix = re.sub(r"[^A-Za-z0-9_-]", "_", str(prefix))[:24] or "task"
    return f"{safe_prefix}:h:{digest}"


def task_root_identity(run_id: str, task_id: str, epoch: Optional[int], canonical_id: str) -> str:
    """Bind the canonical request to the source row, even after dispatch retention."""
    return "root1:" + safe_dumps([run_id, task_id, epoch, canonical_id])


def compute_deterministic_task_request_id(
    run_id: str,
    batch_id: Optional[str],
    task_stable_key: str,
    parser_name: str,
    request: Any,
    logical_index: int = 0,
    requeue_epoch: int = 0,
) -> str:
    """
    Compute a deterministic, collision-resistant root request_id derived from the
    source task's stable key, parser, canonical request payload, logical index,
    and explicit-requeue epoch (which stays constant across crash/lease-expiry recovery).
    """
    payload_obj = canonical_request_payload(request)
    canonical_obj: Dict[str, Any] = {
        "run_id": run_id or "",
        "batch_id": "" if batch_id is None else str(batch_id),
        "task_stable_key": str(task_stable_key or ""),
        "parser_name": str(parser_name or ""),
        "logical_index": int(logical_index),
        "payload": payload_obj,
    }
    if int(requeue_epoch or 0) > 0:
        canonical_obj["requeue_epoch"] = int(requeue_epoch)
    canonical = json.dumps(
        canonical_obj,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"req_{digest}"


def compute_deterministic_seed_request_id(
    run_id: str,
    batch_id: Optional[str],
    task_stable_key: str,
    *,
    requeue_epoch: int = 0,
) -> str:
    """
    Compute a deterministic seed Item commit request_id independent of claim_token,
    so lease takeover after crash after seed-item commit never double-writes items.
    """
    canonical = json.dumps(
        {
            "run_id": run_id or "",
            "batch_id": "" if batch_id is None else str(batch_id),
            "task_stable_key": str(task_stable_key or ""),
            # Preserve round-zero IDs for pre-existing receipts.
            **({"requeue_epoch": int(requeue_epoch)} if requeue_epoch else {}),
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"seed_{digest}"


def compute_scoped_filtered_child_request_id(
    run_id: str,
    batch_id: Optional[str],
    task_stable_key: str,
    requeue_epoch: int,
    fingerprint: str,
    *,
    batch_epoch: Optional[int] = None,
) -> str:
    """
    Compute a deterministic, task-scoped filtered child request_id independent of
    `claim_token` so duplicate child requests deduplicate within a single business
    task (and survive lease takeover idempotently) without silently dropping
    dependencies across independent business tasks.
    """
    canonical = json.dumps(
        {
            "run_id": str(run_id or ""),
            "batch_id": "" if batch_id is None else str(batch_id),
            "batch_epoch": int(batch_epoch) if batch_epoch is not None else 0,
            "task_stable_key": str(task_stable_key or ""),
            "requeue_epoch": int(requeue_epoch or 0),
            "fingerprint": str(fingerprint or ""),
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"fp_{digest}"


def compute_deterministic_dispatch_id(
    run_id: str,
    batch_id: Optional[str],
    task_stable_key: str,
    claim_token: str,
) -> str:
    canonical = json.dumps(
        {
            "run_id": run_id or "",
            "batch_id": "" if batch_id is None else str(batch_id),
            "task_stable_key": str(task_stable_key or ""),
            "claim_token": str(claim_token or ""),
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"dsp_{digest}"


def redis_task_key(payload: str, *, stable: bool) -> str:
    """源行缺省 ID 与跨领取稳定键使用同一份原始正文，保留原有前缀。"""
    digest = hashlib.blake2b(payload.encode("utf-8"), digest_size=12).hexdigest()
    return ("redis:" if stable else "rt_") + digest
