# -*- coding: utf-8 -*-
"""
Isolated child worker process entrypoint (`python -m feapder.control.worker_entry`).

Each OS process runs strictly one Spider Run, handles SIGTERM/SIGINT gracefully,
releases resources in `finally:`, and exits via `sys.exit(exit_code)` (never `os._exit`).
"""

import argparse
import importlib
import json
import signal
import sys
import threading
from typing import Any, Callable, Dict, Optional

from feapder.core.exceptions import SpiderRuntimeError
from feapder.core.runtime import RuntimeExecutor
from feapder.utils.log import log


def _load_target(target_spec: str) -> Callable:
    if ":" not in target_spec:
        raise ValueError(f"Invalid target spec {target_spec!r}; expected 'module.path:callable'")
    module_name, attr_name = target_spec.split(":", 1)
    if not module_name or not attr_name or attr_name.startswith("_"):
        raise ValueError(f"Disallowed target spec: {target_spec!r}")
    module = importlib.import_module(module_name)
    target = getattr(module, attr_name)
    if not callable(target):
        raise TypeError(f"Target {target_spec!r} is not callable")
    return target


def execute_worker(
    target_spec: str,
    run_id: str,
    parameters: Dict[str, Any],
) -> int:
    stop_event = threading.Event()
    active_executor: Dict[str, Optional[Any]] = {"obj": None}

    def _handle_signal(signum, frame):
        # Keep signal handlers async-signal-safe (no logging I/O or lock re-entry)
        stop_event.set()
        obj = active_executor["obj"]
        if obj is not None and hasattr(obj, "stop"):
            obj.stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    exit_code = 0
    obj = None
    try:
        if stop_event.is_set():
            return 0
        target = _load_target(target_spec)
        obj = target(run_id=run_id, parameters=parameters, stop_event=stop_event)
        active_executor["obj"] = obj

        if stop_event.is_set():
            if obj is not None and hasattr(obj, "stop"):
                obj.stop()
            return 0

        if isinstance(obj, RuntimeExecutor):
            obj.run_blocking()
        elif obj is not None and hasattr(obj, "run_blocking"):
            obj.run_blocking()
        elif obj is not None and hasattr(obj, "run"):
            obj.run()
    except SpiderRuntimeError as exc:
        log.error("Worker SpiderRuntimeError for run_id=%s: %s", run_id, exc)
        exit_code = exc.exit_code
    except Exception as exc:
        log.exception("Worker fatal error for run_id=%s: %s", run_id, exc)
        exit_code = 1
    finally:
        if obj is not None and hasattr(obj, "close"):
            try:
                obj.close()
            except Exception:
                pass
    return exit_code


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Feapder isolated worker entrypoint")
    parser.add_argument("--target", required=True, help="Allowlisted module:callable target")
    parser.add_argument("--run-id", required=True, help="Run identifier")
    parser.add_argument("--params-json", default="{}", help="JSON-encoded run parameters")
    parser.add_argument(
        "--params-stdin",
        action="store_true",
        help="Read JSON-encoded run parameters from stdin (avoids ARG_MAX and argv exposure)",
    )
    args = parser.parse_args(argv)

    raw_params = sys.stdin.read() if args.params_stdin else args.params_json
    parameters = json.loads(raw_params or "{}")
    if not isinstance(parameters, dict):
        raise ValueError("Worker parameters must be a JSON object")
    exit_code = execute_worker(args.target, args.run_id, parameters)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
