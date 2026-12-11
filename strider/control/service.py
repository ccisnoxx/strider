# -*- coding: utf-8 -*-
"""RunService: control-plane facade used by Flask/HTTP APIs (never runs spiders in-process)."""

from collections.abc import Mapping
from typing import Any, Dict, Iterable, List, Optional, Set
import uuid

from strider.control.models import RunCommand, RunRecord, RunStatus
from strider.control.store import (
    QuotaExceededError,  # noqa: F401
    RedisCommandQueue,
    RedisRunStore,
    RunAlreadyExistsError,  # noqa: F401
    RunCommandQueue,
    RunStore,
)
from strider.core.serialization import ensure_json_safe
from strider.utils.redact import redact_exception


class UnknownSpiderError(ValueError):
    """Raised when a client requests a spider name not present in the allowlist."""


class RunService:
    def __init__(
        self,
        store: RunStore,
        command_queue: RunCommandQueue,
        *,
        allowed_spiders: Optional[Iterable[str]] = None,
        max_active_runs: Optional[int] = None,
        command_max_attempts: int = 5,
    ):
        self.store = store
        self.command_queue = command_queue
        self._allowed_spiders: Optional[Set[str]] = (
            set(allowed_spiders) if allowed_spiders is not None else None
        )
        self.max_active_runs = (
            int(max_active_runs) if max_active_runs is not None else None
        )
        self.command_max_attempts = max(1, int(command_max_attempts))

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

        # Full 128-bit UUID avoids birthday collisions; store enforces SET NX + atomic quota
        record = RunRecord(
            run_id=f"run_{uuid.uuid4().hex}",
            spider_name=spider_name,
            status=RunStatus.QUEUED,
            parameters=safe_params,
            created_at=self.store.server_time(),
        )
        start_cmd = RunCommand(
            run_id=record.run_id,
            action="start",
            command_id=f"cmd_start_{record.run_id}",
            max_attempts=self.command_max_attempts,
        )

        # Single-slot atomic Lua fast path when RunStore and CommandQueue share the same
        # Redis client & namespace hash tag (zero crash window between record and start command).
        if (
            isinstance(self.store, RedisRunStore)
            and isinstance(self.command_queue, RedisCommandQueue)
            and self.store.redis_client is self.command_queue.redis_client
            and self.store.namespace == self.command_queue.namespace
            and type(self.command_queue).publish is RedisCommandQueue.publish
            and "publish" not in self.command_queue.__dict__
        ):
            self.store.create_run_and_publish_start(
                record,
                start_cmd,
                self.command_queue,
                max_active_runs=self.max_active_runs,
            )
            return record

        self.store.create_run_record(record, max_active_runs=self.max_active_runs)
        try:
            self.command_queue.publish(start_cmd)
        except Exception as exc:
            # Compensate so failed command publish never leaves a zombie QUEUED record
            finished_at = self.store.server_time()
            err_text = redact_exception(exc)

            def _mark_publish_failed(rec: RunRecord) -> None:
                rec.status = RunStatus.FAILED
                rec.error = f"Failed to publish start command: {err_text}"
                rec.finished_at = finished_at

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

    def list_runs(
        self,
        limit: int = 50,
        *,
        offset: int = 0,
        status: Optional[RunStatus] = None,
    ) -> List[RunRecord]:
        return self.store.list_runs(limit=limit, offset=offset, status=status)

    def stop_run(self, run_id: str) -> Optional[RunRecord]:
        previous_status: List[Optional[RunStatus]] = [None]

        def _mark_stopping(rec: RunRecord) -> None:
            previous_status[0] = rec.status
            rec.status = RunStatus.STOPPING

        # Only transition from QUEUED/RUNNING -> STOPPING; repeated stop_run() on an
        # already-STOPPING run returns immediately without publishing duplicate stop commands.
        record, transitioned = self.store.transition(
            run_id,
            expected_statuses=(RunStatus.QUEUED, RunStatus.RUNNING),
            updater=_mark_stopping,
        )
        if record is None:
            return None
        if not transitioned:
            return record

        stop_cmd = RunCommand(
            run_id=run_id,
            action="stop",
            command_id=f"cmd_stop_{run_id}",
            max_attempts=self.command_max_attempts,
        )
        try:
            self.command_queue.publish(stop_cmd)
        except Exception:
            # Compensate so a stop publish failure never wedges an unstarted/running run in STOPPING
            prev = previous_status[0]
            if prev in (RunStatus.QUEUED, RunStatus.RUNNING):
                def _restore_prev(rec: RunRecord) -> None:
                    rec.status = prev

                try:
                    self.store.transition(
                        run_id,
                        expected_statuses=(RunStatus.STOPPING,),
                        updater=_restore_prev,
                    )
                except Exception:
                    pass
            raise
        return record
