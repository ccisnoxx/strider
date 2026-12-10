# -*- coding: utf-8 -*-
"""RunService: control-plane facade used by Flask/HTTP APIs (never runs spiders in-process)."""

from collections.abc import Mapping
import threading
import time
from typing import Any, Dict, Iterable, List, Optional, Set
import uuid

from feapder.control.models import RunCommand, RunRecord, RunStatus
from feapder.control.store import RunCommandQueue, RunStore
from feapder.core.serialization import ensure_json_safe


class UnknownSpiderError(ValueError):
    """Raised when a client requests a spider name not present in the allowlist."""


class QuotaExceededError(RuntimeError):
    """Raised when creating a run would exceed the configured active-run concurrency quota."""


class RunService:
    def __init__(
        self,
        store: RunStore,
        command_queue: RunCommandQueue,
        *,
        allowed_spiders: Optional[Iterable[str]] = None,
        max_active_runs: Optional[int] = None,
    ):
        self.store = store
        self.command_queue = command_queue
        self._allowed_spiders: Optional[Set[str]] = (
            set(allowed_spiders) if allowed_spiders is not None else None
        )
        self.max_active_runs = (
            int(max_active_runs) if max_active_runs is not None else None
        )
        self._quota_lock = threading.Lock()

    def _check_active_quota(self) -> None:
        if self.max_active_runs is None:
            return
        scan_limit = max(1000, self.max_active_runs * 4)
        runs = self.store.list_runs(limit=scan_limit)
        active = sum(
            1
            for rec in runs
            if rec.status in (RunStatus.QUEUED, RunStatus.RUNNING, RunStatus.STOPPING)
        )
        if active >= self.max_active_runs:
            raise QuotaExceededError(
                f"Active run quota exceeded ({active}/{self.max_active_runs})"
            )

    def create_run(
        self,
        spider_name: str,
        parameters: Optional[Dict[str, Any]] = None,
    ) -> RunRecord:
        if not isinstance(spider_name, str) or not spider_name.strip():
            raise ValueError("spider_name must be a non-empty string")
        spider_name = spider_name.strip()

        if self._allowed_spiders is not None and spider_name not in self._allowed_spiders:
            raise UnknownSpiderError(f"Unknown spider_name: {spider_name!r}")

        if parameters is None:
            raw_params: Dict[str, Any] = {}
        elif not isinstance(parameters, Mapping):
            raise ValueError("parameters must be a JSON object")
        else:
            raw_params = dict(parameters)

        safe_params = ensure_json_safe(raw_params, path="parameters")

        with self._quota_lock:
            self._check_active_quota()
            record = RunRecord(
                run_id=f"run_{uuid.uuid4().hex[:12]}",
                spider_name=spider_name,
                status=RunStatus.QUEUED,
                parameters=safe_params,
            )
            self.store.save(record)

        try:
            self.command_queue.publish(RunCommand(run_id=record.run_id, action="start"))
        except Exception as exc:
            # Compensate so failed command publish never leaves a zombie QUEUED record
            def _mark_publish_failed(rec: RunRecord) -> None:
                rec.status = RunStatus.FAILED
                rec.error = f"Failed to publish start command: {exc}"
                rec.finished_at = time.time()

            try:
                self.store.transition(
                    record.run_id,
                    expected_statuses=(RunStatus.QUEUED,),
                    updater=_mark_publish_failed,
                )
            except Exception:
                pass
            raise

        return record

    def get_run(self, run_id: str) -> Optional[RunRecord]:
        return self.store.get(run_id)

    def list_runs(self, limit: int = 50) -> List[RunRecord]:
        return self.store.list_runs(limit=limit)

    def stop_run(self, run_id: str) -> Optional[RunRecord]:
        def _mark_stopping(rec: RunRecord) -> None:
            rec.status = RunStatus.STOPPING

        record, transitioned = self.store.transition(
            run_id,
            expected_statuses=(
                RunStatus.QUEUED,
                RunStatus.RUNNING,
                RunStatus.STOPPING,
            ),
            updater=_mark_stopping,
        )
        if record is None:
            return None
        if transitioned:
            self.command_queue.publish(RunCommand(run_id=run_id, action="stop"))
        return record
