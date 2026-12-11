# -*- coding: utf-8 -*-
"""
Shared schema identifier length constants and boundary validators.

Single source of truth shared across Queue V2 governance, MysqlReceiptStore,
TaskSource lease columns, TaskDispatchStore, MysqlBatchCoordinator, and
RuntimeContext startup checks so storage layers never drift into runtime
`Data too long` errors.
"""

from typing import Optional

MAX_RUN_ID_LENGTH: int = 64
MAX_REQUEST_ID_LENGTH: int = 128
MAX_PIPELINE_ID_LENGTH: int = 255
MAX_ITEM_KEY_LENGTH: int = 64
MAX_BATCH_NAME_LENGTH: int = 128
MAX_TASK_ID_LENGTH: int = 128
MAX_DISPATCH_ID_LENGTH: int = 64
MAX_CLAIM_TOKEN_LENGTH: int = 64
MAX_CLAIM_OWNER_LENGTH: int = 128
MAX_ERROR_MESSAGE_LENGTH: int = 512


def validate_bounded_identifier(
    value: Optional[str],
    field_name: str,
    max_length: int,
    *,
    allow_empty: bool = False,
) -> str:
    """Validate identifier type, control characters, and maximum character length."""
    if value is None:
        if allow_empty:
            return ""
        raise ValueError(f"{field_name} must be a non-empty string")
    if not isinstance(value, str):
        raise ValueError(
            f"{field_name} must be str, got {type(value).__name__}"
        )
    if not value and not allow_empty:
        raise ValueError(f"{field_name} must be a non-empty string")
    if any(ch in value for ch in ("\r", "\n", "\x00")):
        raise ValueError(f"{field_name} must not contain control characters")
    if max_length > 0 and len(value) > max_length:
        raise ValueError(
            f"{field_name} length {len(value)} exceeds schema limit {max_length}"
        )
    return value
