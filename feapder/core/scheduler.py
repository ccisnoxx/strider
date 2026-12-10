# -*- coding: utf-8 -*-
"""
Backwards-compatibility alias for `feapder.legacy.scheduler`.

Legacy Scheduler has been moved into `feapder.legacy.scheduler`. Aliasing the
module object preserves existing imports and monkeypatch targets without
duplicating implementation code.
"""

import sys as _sys

from feapder.legacy import scheduler as _legacy_scheduler

_sys.modules[__name__] = _legacy_scheduler
