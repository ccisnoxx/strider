"""目标、行操作、分块与收据的稳定身份。长键压缩仅用于收据列。"""

import hashlib
import json
import re
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from strider.core.exceptions import MigrationError
from strider.core.schema_limits import (
    MAX_ITEM_KEY_LENGTH,
    MAX_PIPELINE_ID_LENGTH,
    validate_bounded_identifier,
)
from strider.pipelines import BasePipeline
from strider.utils.item_serialization import dumps_item_payload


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
    if isinstance(explicit_id, str) and explicit_id.strip():
        name = explicit_id.strip()
    else:
        name = f"{inner.__class__.__module__}.{inner.__class__.__qualname__}"
    validate_bounded_identifier(name, "pipeline_id", MAX_PIPELINE_ID_LENGTH)
    validate_bounded_identifier(route, "route_label", MAX_PIPELINE_ID_LENGTH)
    legacy = f"{route}:{name}"
    if len(legacy) <= MAX_PIPELINE_ID_LENGTH and legacy.count(":") == 1 and "|" not in legacy:
        return legacy
    # Versioned identities contain no colon, disjoint from every legacy pair.
    return "pid2_" + hashlib.sha256(dumps_item_payload([route, name]).encode()).hexdigest()


def _route_label(kind: str, names: Sequence[str]) -> str:
    if any("+" in name for name in names):
        return kind + "2_" + hashlib.sha256(dumps_item_payload(list(names)).encode()).hexdigest()
    return kind + ":" + "+".join(names)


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


def default_item_key(table: str, row: Dict[str, Any], index: int = 0) -> str:
    """Use the same typed JSON as TaskResult; ordinary JSON retains its old key.

    Old receipts for bytes (or escaped envelope dictionaries) are ambiguous and
    must be drained before switching versions, rather than treated as aliases.
    """
    raw = dumps_item_payload({"table": table, "row": row})
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def item_operation_key(raw_key: str, operation: str, update_keys: Tuple[str, ...] = ()) -> str:
    """Retain legacy scopes unless update field delimiters lose their identity."""
    if operation != "update":
        return f"save:{raw_key}"
    fields = sorted(str(key) for key in update_keys)
    if any("," in key or ":" in key for key in fields):
        payload = dumps_item_payload(["update", fields, raw_key])
        return "upd2:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()[:48]
    return f"update:{','.join(fields)}:{raw_key}"


def _receipt_key(scoped: str, operation: str) -> str:
    if re.fullmatch(r"save:[0-9a-f]{48}", scoped):
        # Before sav2, this was indistinguishable from a compressed long key.
        return "sav1:" + scoped[5:]
    if len(scoped) <= MAX_ITEM_KEY_LENGTH:
        return scoped
    digest = hashlib.sha256(scoped.encode("utf-8")).hexdigest()[:48]
    prefix = "upd" if operation == "update" else "sav2"
    return f"{prefix}:{digest}"


class LegacyNativeKeyError(MigrationError):
    """外部操作仍需核对。接管时保留原派发和输入。"""


def native_idempotency_key(
    run_id: str, request_id: str, item_key: str, *, target: str = "", legacy_native_keys: bool = False,
) -> str:
    """Frame ambiguous identities; retain legacy keys for unambiguous fields.

    Delimiter-containing run/item fields or request operation-tag components
    require a drained external-key cutover: an old ambiguous key cannot prove
    which business identity wrote it.
    """
    if legacy_native_keys and (target or len(item_key) > MAX_ITEM_KEY_LENGTH):
        raise LegacyNativeKeyError(
            f"Unconfirmed legacy native key for request_id={request_id!r}, target={target!r}. "
            "Verify the previous wrapper and external write before replay."
        )
    if target:
        raw = dumps_item_payload(["strider-target-v2", run_id, request_id, target, item_key])
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:48]
    # Standard scopes are save:<key>, update:<columns>:<key>, or upd:<digest>.
    # A scope tag inside a request could be reinterpreted as the operation's
    # boundary (including the wrapper's compressed save/upd scopes).
    request_has_scope_tag = any(
        part in ("save", "update", "upd", "upd2") for part in request_id.split(":")
    )
    scope_separators = 2 if item_key.startswith("update:") else 1
    ambiguous = (
        ":" in run_id or request_has_scope_tag or item_key.startswith("upd2:")
        or item_key.count(":") > scope_separators
    )
    raw = (
        "\x00strider-sink-v2\x00" + dumps_item_payload([run_id, request_id, item_key])
        if ambiguous else f"{run_id}:{request_id}:{item_key}"
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:48]
