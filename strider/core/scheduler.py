# -*- coding: utf-8 -*-
"""
Backwards-compatibility alias for `strider.legacy.scheduler`.

Legacy Scheduler has been moved into `strider.legacy.scheduler`. Aliasing the
module object preserves existing imports and monkeypatch targets without
duplicating implementation code.
"""

import sys as _sys

from strider.legacy import scheduler as _legacy_scheduler

_sys.modules[__name__] = _legacy_scheduler
