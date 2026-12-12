"""Canonical business values, independent of persisted TaskResult size budgets."""

import sys
from typing import Any

from strider.core.serialization import safe_dumps


def dumps_item_payload(value: Any) -> str:
    # Digest-only TaskResults can represent outputs exceeding snapshot budgets.
    # Canonical hashing must cover those outputs rather than impose a second
    # 100,000-node/64-depth storage limit before the snapshot fallback is chosen.
    return safe_dumps(
        value,
        allow_bytes_envelope=True,
        max_nodes=sys.maxsize,
        max_depth=sys.getrecursionlimit(),
    )
