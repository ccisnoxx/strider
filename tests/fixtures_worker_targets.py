# -*- coding: utf-8 -*-
"""Importable worker targets used by P2-1 isolated subprocess tests."""

import json
import os
from pathlib import Path


def quick_run_target(*, run_id, parameters, stop_event):
    """Writes PID and run metadata into parameters['output_file'] and exits cleanly."""
    output_file = Path(parameters["output_file"])
    payload = {
        "run_id": run_id,
        "pid": os.getpid(),
        "tag": parameters.get("tag"),
    }
    output_file.write_text(json.dumps(payload), encoding="utf-8")
    return None


def counted_run_target(*, run_id, parameters, stop_event):
    """每次真实执行追加一行，使重复激活不会被覆盖。"""
    with Path(parameters["output_file"]).open("a", encoding="utf-8") as output:
        output.write(json.dumps({"run_id": run_id, "pid": os.getpid()}) + "\n")


class _GracefulLongRunner:
    def __init__(self, *, run_id, parameters, stop_event):
        self.run_id = run_id
        self.ready_file = Path(parameters["ready_file"])
        self.cleanup_file = Path(parameters["cleanup_file"])
        self.stop_event = stop_event

    def stop(self):
        self.stop_event.set()

    def run_blocking(self):
        self.ready_file.write_text(str(os.getpid()), encoding="utf-8")
        # Wait until SIGTERM triggers stop_event (bounded to avoid orphan hang)
        self.stop_event.wait(timeout=15.0)

    def close(self):
        self.cleanup_file.write_text(
            json.dumps({"run_id": self.run_id, "pid": os.getpid(), "cleaned": True}),
            encoding="utf-8",
        )


def graceful_sigterm_target(*, run_id, parameters, stop_event):
    return _GracefulLongRunner(
        run_id=run_id, parameters=parameters, stop_event=stop_event
    )
