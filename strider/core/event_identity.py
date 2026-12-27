"""事件幂等键、事件 ID 与收据签名。"""

import hashlib
from typing import Any, Dict, Tuple

from strider.core.serialization import safe_dumps


def compute_deterministic_event_id(idempotency_key: str) -> str:
    digest = hashlib.sha256(str(idempotency_key).encode("utf-8")).hexdigest()[:32]
    return f"evt_{digest}"


def event_receipt_signature(event_data: Dict[str, Any]) -> str:
    """Exact event identity and authority, independent of its creation timestamp."""
    content = {k: v for k, v in event_data.items() if k != "created_at"}
    return hashlib.sha1(safe_dumps(content).encode("utf-8")).hexdigest()


def compute_deterministic_event_key(
    *,
    run_id: str,
    request_id: str,
    scope: str,
    logical_index: int,
    event_type: str,
    handler_name: str,
    payload: Dict[str, Any],
) -> str:
    canonical = safe_dumps(
        {
            "run_id": str(run_id or ""),
            "request_id": str(request_id or ""),
            "scope": str(scope or ""),
            "logical_index": int(logical_index),
            "event_type": str(event_type or ""),
            "handler_name": str(handler_name or ""),
            "payload": payload,
        }
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:40]
    return f"ek_{digest}"


def deferred_child_identity(run_id: str, child_id: str, publication: str = "") -> Tuple[str, str]:
    """延后发布、恢复与死信核对必须引用同一个持久事件。"""
    key = f"{run_id}:deferred_child:{child_id}"
    if publication:
        key = "deferred2_" + hashlib.sha256(publication.encode("utf-8")).hexdigest()
    return key, "ev_def_" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]
