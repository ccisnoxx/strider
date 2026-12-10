# -*- coding: utf-8 -*-
"""WorkerSupervisor: consumes RunCommands and launches each run in an isolated subprocess."""

import os
import signal
import subprocess
import sys
import threading
import time
from typing import Dict, Optional

from feapder.control.models import RunCommand, RunStatus
from feapder.control.store import RunCommandQueue, RunStore
from feapder.core.serialization import safe_dumps
from feapder.utils.log import log


class WorkerSupervisor:
    """
    Independent supervisor process/thread that bridges the Flask control plane
    and isolated Feapder worker subprocesses (1 OS process = 1 Spider Run).
    """

    def __init__(
        self,
        store: RunStore,
        command_queue: RunCommandQueue,
        spider_registry: Dict[str, str],
        *,
        python_executable: Optional[str] = None,
        grace_period_seconds: float = 5.0,
        env: Optional[Dict[str, str]] = None,
        cwd: Optional[str] = None,
    ):
        self.store = store
        self.command_queue = command_queue
        self.spider_registry = dict(spider_registry)
        self.python_executable = python_executable or sys.executable
        self.grace_period_seconds = float(grace_period_seconds)
        self.env = env
        self.cwd = cwd

        self._lock = threading.Lock()
        self._processes: Dict[str, subprocess.Popen] = {}
        self._stop_requested: Dict[str, bool] = {}
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def _handle_start(self, cmd: RunCommand) -> None:
        if self._stop_event.is_set():
            return

        with self._lock:
            existing = self._processes.get(cmd.run_id)
            if existing is not None and existing.poll() is None:
                log.warning(
                    "Supervisor skipping duplicate start for active run_id=%s",
                    cmd.run_id,
                )
                return

        record = self.store.get(cmd.run_id)
        if record is None:
            log.warning("Supervisor received start for unknown run_id=%s", cmd.run_id)
            return

        if record.status == RunStatus.STOPPING:
            def _mark_stopped(rec):
                rec.status = RunStatus.STOPPED
                rec.finished_at = time.time()

            self.store.transition(
                cmd.run_id,
                expected_statuses=(RunStatus.STOPPING,),
                updater=_mark_stopped,
            )
            return

        if record.status != RunStatus.QUEUED:
            return

        target = self.spider_registry.get(record.spider_name)
        if not target:
            def _mark_unregistered(rec):
                rec.status = RunStatus.FAILED
                rec.error = f"Unregistered spider: {rec.spider_name!r}"
                rec.finished_at = time.time()

            self.store.transition(
                cmd.run_id,
                expected_statuses=(RunStatus.QUEUED,),
                updater=_mark_unregistered,
            )
            return

        def _claim_running(rec):
            rec.status = RunStatus.RUNNING
            rec.started_at = time.time()

        claimed_record, claimed = self.store.transition(
            cmd.run_id,
            expected_statuses=(RunStatus.QUEUED,),
            updater=_claim_running,
        )
        if not claimed or claimed_record is None:
            if claimed_record is not None and claimed_record.status == RunStatus.STOPPING:
                def _finalize_stopped(rec):
                    rec.status = RunStatus.STOPPED
                    rec.finished_at = time.time()

                self.store.transition(
                    cmd.run_id,
                    expected_statuses=(RunStatus.STOPPING,),
                    updater=_finalize_stopped,
                )
            return

        proc_env = dict(os.environ)
        if self.env:
            proc_env.update(self.env)

        popen_kwargs = {
            "env": proc_env,
            "cwd": self.cwd,
            "stdin": subprocess.PIPE,
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = getattr(
                subprocess, "CREATE_NEW_PROCESS_GROUP", 0
            )
        else:
            popen_kwargs["start_new_session"] = True

        params_bytes = safe_dumps(claimed_record.parameters).encode("utf-8")
        try:
            proc = subprocess.Popen(
                [
                    self.python_executable,
                    "-m",
                    "feapder.control.worker_entry",
                    "--target",
                    target,
                    "--run-id",
                    claimed_record.run_id,
                    "--params-stdin",
                ],
                **popen_kwargs,
            )
        except Exception as exc:
            log.error(
                "Failed to spawn worker subprocess for run_id=%s: %s",
                claimed_record.run_id,
                exc,
            )

            def _mark_spawn_failed(rec):
                rec.status = RunStatus.FAILED
                rec.error = f"Spawn failed: {exc}"
                rec.finished_at = time.time()

            self.store.transition(
                claimed_record.run_id,
                expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
                updater=_mark_spawn_failed,
            )
            return

        if proc.stdin is not None:
            try:
                proc.stdin.write(params_bytes)
            except BrokenPipeError:
                pass
            finally:
                try:
                    proc.stdin.close()
                except Exception:
                    pass

        with self._lock:
            self._processes[claimed_record.run_id] = proc
            self._stop_requested[claimed_record.run_id] = False

        def _attach_pid(rec):
            rec.pid = proc.pid

        updated, _ = self.store.transition(
            claimed_record.run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_attach_pid,
        )
        if updated is not None and updated.status == RunStatus.STOPPING:
            self._handle_stop(RunCommand(run_id=claimed_record.run_id, action="stop"))

    def _terminate_process(self, proc: subprocess.Popen, run_id: str) -> None:
        if proc.poll() is not None:
            return
        try:
            if os.name == "nt":
                proc.send_signal(getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM))
            else:
                os.killpg(proc.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.send_signal(signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass

        try:
            proc.wait(timeout=self.grace_period_seconds)
            return
        except subprocess.TimeoutExpired:
            log.warning(
                "Worker pid=%s for run_id=%s exceeded grace period; sending SIGKILL",
                proc.pid,
                run_id,
            )

        try:
            if os.name == "nt":
                proc.kill()
            else:
                os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except (ProcessLookupError, OSError):
                pass

        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            log.error(
                "Worker pid=%s for run_id=%s did not terminate after SIGKILL",
                proc.pid,
                run_id,
            )

    def _handle_stop(self, cmd: RunCommand) -> None:
        with self._lock:
            proc = self._processes.get(cmd.run_id)
            if proc is not None:
                self._stop_requested[cmd.run_id] = True

        if proc is None:
            def _mark_stopped(rec):
                rec.status = RunStatus.STOPPED
                rec.finished_at = time.time()

            self.store.transition(
                cmd.run_id,
                expected_statuses=(
                    RunStatus.QUEUED,
                    RunStatus.RUNNING,
                    RunStatus.STOPPING,
                ),
                updater=_mark_stopped,
            )
            return

        self._terminate_process(proc, cmd.run_id)
        self.reap_finished()

    def reap_finished(self) -> int:
        finished_ids = []
        with self._lock:
            for run_id, proc in list(self._processes.items()):
                rc = proc.poll()
                if rc is not None:
                    finished_ids.append((run_id, rc, self._stop_requested.pop(run_id, False)))
                    self._processes.pop(run_id, None)

        for run_id, rc, was_stopped in finished_ids:
            def _finalize(rec, _rc=rc, _was_stopped=was_stopped):
                rec.exit_code = _rc
                rec.finished_at = time.time()
                if _was_stopped or rec.status == RunStatus.STOPPING:
                    rec.status = RunStatus.STOPPED
                elif _rc == 0:
                    rec.status = RunStatus.SUCCEEDED
                else:
                    rec.status = RunStatus.FAILED
                    rec.error = f"Worker exited with code {_rc}"

            self.store.transition(
                run_id,
                expected_statuses=(
                    RunStatus.QUEUED,
                    RunStatus.RUNNING,
                    RunStatus.STOPPING,
                ),
                updater=_finalize,
            )

        return len(finished_ids)

    def process_once(self, timeout: float = 0.05) -> bool:
        self.reap_finished()
        cmd = self.command_queue.consume(timeout=timeout)
        if cmd is None:
            self.reap_finished()
            return False

        if cmd.action == "start":
            self._handle_start(cmd)
        elif cmd.action == "stop":
            self._handle_stop(cmd)
        else:
            log.warning("Unknown RunCommand action: %s", cmd.action)
        self.reap_finished()
        return True

    def start(self) -> "WorkerSupervisor":
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop, name="feapder-worker-supervisor", daemon=True
        )
        self._thread.start()
        return self

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.process_once(timeout=0.1)
            except Exception as exc:
                log.exception("WorkerSupervisor loop error: %s", exc)
                self._stop_event.wait(0.2)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        # Gracefully terminate any remaining child workers
        with self._lock:
            remaining = list(self._processes.keys())
        for run_id in remaining:
            try:
                self._handle_stop(RunCommand(run_id=run_id, action="stop"))
            except Exception as exc:
                log.exception(
                    "WorkerSupervisor error stopping run_id=%s during shutdown: %s",
                    run_id,
                    exc,
                )
