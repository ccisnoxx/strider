"""解析结果的持久格式与摘要。兼容旧版缺少版本、输入代次和分块布局的快照。"""

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from strider.utils.item_serialization import dumps_item_payload


@dataclass(frozen=True)
class TaskResult:
    """Immutable persisted parse output snapshot shared across all downstream sinks."""

    result_id: str
    request_id: str
    payload_digest: str
    children: Tuple[Dict[str, Any], ...] = ()
    item_events: Tuple[Dict[str, Any], ...] = ()
    replayable: bool = True
    pipeline_config_version: str = ""
    children_digest: str = ""
    children_replayable: bool = False
    post_commit_events: Tuple[Dict[str, Any], ...] = ()
    digest_version: int = 2
    raw_item_digest: str = ""
    item_dedup_decisions: str = ""
    sink_batch_size: int = 0
    input_digest: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "result_id": self.result_id,
            "request_id": self.request_id,
            "payload_digest": self.payload_digest,
            "children": list(self.children),
            "item_events": list(self.item_events),
            "replayable": self.replayable,
            "pipeline_config_version": self.pipeline_config_version,
            "children_digest": self.children_digest,
            "children_replayable": bool(self.children_replayable),
            "post_commit_events": list(self.post_commit_events),
            "digest_version": int(self.digest_version),
            "raw_item_digest": self.raw_item_digest,
            "item_dedup_decisions": self.item_dedup_decisions,
            "sink_batch_size": int(self.sink_batch_size),
            "input_digest": self.input_digest,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TaskResult":
        children = tuple(data.get("children") or ())
        replayable = bool(data.get("replayable", False))
        raw_children_replayable = data.get("children_replayable")
        if raw_children_replayable is None:
            children_replayable = bool(replayable or children)
        else:
            children_replayable = bool(raw_children_replayable)
        raw_dv = data.get("digest_version")
        digest_version = int(raw_dv) if raw_dv is not None else 1
        return cls(
            result_id=str(data["result_id"]),
            request_id=str(data["request_id"]),
            payload_digest=str(data["payload_digest"]),
            children=children,
            item_events=tuple(data.get("item_events") or ()),
            replayable=replayable,
            pipeline_config_version=str(data.get("pipeline_config_version") or ""),
            children_digest=str(data.get("children_digest") or ""),
            children_replayable=children_replayable,
            post_commit_events=tuple(data.get("post_commit_events") or ()),
            digest_version=digest_version,
            raw_item_digest=str(data.get("raw_item_digest") or ""),
            item_dedup_decisions=str(data.get("item_dedup_decisions") or ""),
            sink_batch_size=int(data.get("sink_batch_size") or 0),
            input_digest=str(data.get("input_digest") or ""),
        )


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
                "update_keys": ev["update_keys"],
                "schema_version": ev["schema_version"],
                "rows": ev["rows"],
            }
            for ev in item_events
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
