# -*- coding: utf-8 -*-
"""WorkerSupervisor: consumes reliable RunCommands with persistent ownership leases."""

import os
import signal
import socket
import subprocess
import sys
import threading
import time
from typing import Collection, Dict, Optional, Set
import uuid

from feapder.control.models import RunCommand, RunStatus
from feapder.control.store import RunCommandQueue, RunStore
from feapder.core.serialization import safe_dumps
from feapder.utils.log import log


def _pid_is_alive(pid: int) -> bool:
    if pid is None or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


class WorkerSupervisor:
    """
    Independent supervisor process/thread that bridges the Flask control plane
    and isolated Feapder worker subprocesses (1 OS process = 1 Spider Run).

    Ownership guarantees:
    - Each active run records persistent (supervisor_id, host_id, pid, owner_lease_expires_at).
    - A non-owner supervisor NEVER marks another live supervisor's running process as STOPPED.
    - Every supervisor polls store status for its locally owned runs and honors STOPPING.
    - Commands are explicitly acked only after handling, or nacked/reclaimed on failure.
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
        env_allowlist: Optional[Collection[str]] = None,
        cwd: Optional[str] = None,
        supervisor_id: Optional[str] = None,
        host_id: Optional[str] = None,
        owner_lease_seconds: float = 30.0,
        command_visibility_timeout: float = 30.0,
        max_concurrent_runs: Optional[int] = None,
    ):
        self.store = store
        self.command_queue = command_queue
        self.spider_registry = dict(spider_registry)
        self.python_executable = python_executable or sys.executable
        self.grace_period_seconds = float(grace_period_seconds)
        self.env = env
        self.env_allowlist: Optional[Set[str]] = (
            set(env_allowlist) if env_allowlist is not None else None
        )
        self.cwd = cwd
        self.host_id = host_id or socket.gethostname()
        self.supervisor_id = (
            supervisor_id or f"sup_{self.host_id}_{os.getpid()}_{uuid.uuid4().hex[:8]}"
        )
        self.owner_lease_seconds = max(1.0, float(owner_lease_seconds))
        self.command_visibility_timeout = max(1.0, float(command_visibility_timeout))
        self.max_concurrent_runs = (
            int(max_concurrent_runs) if max_concurrent_runs is not None else None
        )

        self._lock = threading.Lock()
        self._processes: Dict[str, subprocess.Popen] = {}
        self._stop_requested: Dict[str, bool] = {}
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._last_lease_renew = 0.0
        self._last_reclaim = 0.0
        self._last_reconcile = 0.0

    def _build_proc_env(self) -> Dict[str, str]:
        if self.env_allowlist is not None:
            proc_env = {
                k: v for k, v in os.environ.items() if k in self.env_allowlist
            }
        else:
            proc_env = dict(os.environ)
        if self.env:
            proc_env.update(self.env)
        return proc_env

    def _handle_start(self, cmd: RunCommand) -> bool:
        if self._stop_event.is_set():
            return False

        with self._lock:
            existing = self._processes.get(cmd.run_id)
            if existing is not None and existing.poll() is None:
                log.warning(
                    "Supervisor %s skipping duplicate start for active run_id=%s",
                    self.supervisor_id,
                    cmd.run_id,
                )
                return True
            if self.max_concurrent_runs is not None:
                active_local = sum(
                    1 for p in self._processes.values() if p.poll() is None
                )
                if active_local >= self.max_concurrent_runs:
                    log.debug(
                        "Supervisor %s at max_concurrent_runs=%s; deferring run_id=%s",
                        self.supervisor_id,
                        self.max_concurrent_runs,
                        cmd.run_id,
                    )
                    return False

        record = self.store.get(cmd.run_id)
        if record is None:
            log.warning("Supervisor received start for unknown run_id=%s", cmd.run_id)
            return True

        if record.status == RunStatus.STOPPING:
            def _mark_stopped(rec):
                rec.status = RunStatus.STOPPED
                rec.finished_at = time.time()

            self.store.transition(
                cmd.run_id,
                expected_statuses=(RunStatus.STOPPING,),
                updater=_mark_stopped,
            )
            return True

        if record.status != RunStatus.QUEUED:
            return True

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
            return True

        now = time.time()

        def _claim_running(rec):
            rec.status = RunStatus.RUNNING
            rec.started_at = now
            rec.supervisor_id = self.supervisor_id
            rec.host_id = self.host_id
            rec.owner_lease_expires_at = now + self.owner_lease_seconds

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
            return True

        proc_env = self._build_proc_env()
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
            return True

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

        proc_started = time.time()
        with self._lock:
            self._processes[claimed_record.run_id] = proc
            self._stop_requested[claimed_record.run_id] = False

        def _attach_pid(rec):
            rec.pid = proc.pid
            rec.process_started_at = proc_started
            rec.supervisor_id = self.supervisor_id
            rec.host_id = self.host_id
            rec.owner_lease_expires_at = proc_started + self.owner_lease_seconds

        updated, _ = self.store.transition(
            claimed_record.run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_attach_pid,
        )
        if updated is not None and updated.status == RunStatus.STOPPING:
            self._handle_stop(RunCommand(run_id=claimed_record.run_id, action="stop"))
        return True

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

    def _terminate_orphaned_pid(self, pid: int, run_id: str) -> bool:
        """Terminate an orphaned same-host worker process after owner lease expiry."""
        if not _pid_is_alive(pid):
            return True
        try:
            if os.name == "nt":
                os.kill(pid, signal.SIGTERM)
            else:
                os.killpg(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                os.kill(pid, signal.SIGTERM)
            except (ProcessLookupError, OSError):
                return not _pid_is_alive(pid)

        deadline = time.monotonic() + self.grace_period_seconds
        while time.monotonic() < deadline:
            if not _pid_is_alive(pid):
                return True
            time.sleep(0.05)

        try:
            if os.name == "nt":
                os.kill(pid, signal.SIGTERM)
            else:
                os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, OSError):
                pass

        kill_deadline = time.monotonic() + 2.0
        while time.monotonic() < kill_deadline:
            if not _pid_is_alive(pid):
                return True
            time.sleep(0.05)
        log.error(
            "Orphaned worker pid=%s for run_id=%s did not terminate", pid, run_id
        )
        return not _pid_is_alive(pid)

    def _handle_stop(self, cmd: RunCommand) -> bool:
        with self._lock:
            proc = self._processes.get(cmd.run_id)
            if proc is not None:
                self._stop_requested[cmd.run_id] = True

        if proc is not None:
            self._terminate_process(proc, cmd.run_id)
            self.reap_finished()
            return True

        record = self.store.get(cmd.run_id)
        if record is None or record.status.is_terminal:
            return True

        # Never spawned yet (QUEUED or no supervisor/pid ownership) -> safe to mark STOPPED
        if record.status == RunStatus.QUEUED or (
            record.supervisor_id is None and record.pid is None
        ):
            def _mark_stopped_unspawned(rec):
                rec.status = RunStatus.STOPPED
                rec.finished_at = time.time()

            self.store.transition(
                cmd.run_id,
                expected_statuses=(RunStatus.QUEUED, RunStatus.STOPPING),
                updater=_mark_stopped_unspawned,
            )
            return True

        # Owned by another supervisor or restarted after crash -> verify ownership lease & PID
        now = time.time()
        lease_active = (
            record.owner_lease_expires_at is not None
            and record.owner_lease_expires_at > now
        )
        if record.supervisor_id and record.supervisor_id != self.supervisor_id and lease_active:
            # Ensure status is STOPPING so the real owner terminates its local child
            if record.status == RunStatus.RUNNING:
                def _mark_stopping(rec):
                    rec.status = RunStatus.STOPPING

                self.store.transition(
                    cmd.run_id,
                    expected_statuses=(RunStatus.RUNNING,),
                    updater=_mark_stopping,
                )
            log.info(
                "Supervisor %s refusing to fake-stop run_id=%s owned by live supervisor %s",
                self.supervisor_id,
                cmd.run_id,
                record.supervisor_id,
            )
            return True

        # Lease expired or same supervisor restarted without in-memory handle:
        # only finalize STOPPED if same-host PID is verified dead (or terminated here).
        if record.host_id == self.host_id and record.pid is not None:
            terminated = self._terminate_orphaned_pid(record.pid, cmd.run_id)
            if terminated:
                def _mark_reconciled_stopped(rec):
                    rec.status = RunStatus.STOPPED
                    rec.finished_at = time.time()

                self.store.transition(
                    cmd.run_id,
                    expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
                    updater=_mark_reconciled_stopped,
                )
            return True

        log.warning(
            "Supervisor %s cannot verify remote/unowned process for run_id=%s "
            "(owner=%s host=%s pid=%s); keeping STOPPING",
            self.supervisor_id,
            cmd.run_id,
            record.supervisor_id,
            record.host_id,
            record.pid,
        )
        return True

    def _poll_owned_runs(self) -> None:
        """Renew ownership leases and honor externally requested STOPPING state for owned runs."""
        with self._lock:
            owned_ids = list(self._processes.keys())
        if not owned_ids:
            return

        now = time.time()
        should_renew = (now - self._last_lease_renew) >= max(
            0.5, self.owner_lease_seconds / 3.0
        )
        if should_renew:
            self._last_lease_renew = now

        to_stop = []
        for run_id in owned_ids:
            rec = self.store.get(run_id)
            if rec is None:
                continue
            if rec.status == RunStatus.STOPPING:
                to_stop.append(run_id)
            elif should_renew and rec.status == RunStatus.RUNNING:
                def _renew_lease(r, _exp=now + self.owner_lease_seconds):
                    if r.supervisor_id == self.supervisor_id:
                        r.owner_lease_expires_at = _exp

                self.store.transition(
                    run_id,
                    expected_statuses=(RunStatus.RUNNING,),
                    updater=_renew_lease,
                )

        for run_id in to_stop:
            self._handle_stop(RunCommand(run_id=run_id, action="stop"))

    def reconcile_runs(self, limit: int = 200) -> int:
        """
        Reconcile RUNNING/STOPPING runs on this host whose owner lease expired
        (e.g. after a supervisor restart) without falsely marking live processes as stopped.
        """
        reconciled = 0
        now = time.time()
        with self._lock:
            local_ids = set(self._processes.keys())

        for rec in self.store.list_runs(limit=limit):
            if rec.run_id in local_ids:
                continue
            if rec.status not in (RunStatus.RUNNING, RunStatus.STOPPING):
                continue
            if rec.host_id != self.host_id:
                continue
            lease_expired = (
                rec.owner_lease_expires_at is None or rec.owner_lease_expires_at <= now
            )
            if not lease_expired:
                continue

            if rec.pid is None or not _pid_is_alive(rec.pid):
                def _mark_orphaned(r):
                    r.finished_at = time.time()
                    if r.status == RunStatus.STOPPING:
                        r.status = RunStatus.STOPPED
                    else:
                        r.status = RunStatus.FAILED
                        r.error = "Orphaned worker process no longer running"

                _, changed = self.store.transition(
                    rec.run_id,
                    expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
                    updater=_mark_orphaned,
                )
                if changed:
                    reconciled += 1
            elif rec.status == RunStatus.STOPPING:
                if self._terminate_orphaned_pid(rec.pid, rec.run_id):
                    def _mark_stopped(r):
                        r.status = RunStatus.STOPPED
                        r.finished_at = time.time()

                    _, changed = self.store.transition(
                        rec.run_id,
                        expected_statuses=(RunStatus.STOPPING,),
                        updater=_mark_stopped,
                    )
                    if changed:
                        reconciled += 1
        return reconciled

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
        self._poll_owned_runs()

        now = time.monotonic()
        if (now - self._last_reclaim) >= max(0.5, self.command_visibility_timeout / 4.0):
            self._last_reclaim = now
            try:
                self.command_queue.reclaim_stale(
                    visibility_timeout=self.command_visibility_timeout
                )
            except Exception as exc:
                log.warning("Supervisor failed to reclaim stale commands: %s", exc)

        if (now - self._last_reconcile) >= max(1.0, self.owner_lease_seconds / 2.0):
            self._last_reconcile = now
            try:
                self.reconcile_runs()
            except Exception as exc:
                log.warning("Supervisor periodic reconciliation error: %s", exc)

        cmd = self.command_queue.consume(timeout=timeout)
        if cmd is None:
            self.reap_finished()
            self._poll_owned_runs()
            return False

        should_ack = True
        try:
            if cmd.action == "start":
                should_ack = self._handle_start(cmd)
            elif cmd.action == "stop":
                should_ack = self._handle_stop(cmd)
            else:
                log.warning("Unknown RunCommand action: %s", cmd.action)
        except Exception:
            try:
                self.command_queue.nack(
                    cmd.command_id,
                    requeue=True,
                    receipt_token=cmd.receipt_token,
                )
            except Exception:
                pass
            raise
        else:
            if should_ack:
                self.command_queue.ack(
                    cmd.command_id, receipt_token=cmd.receipt_token
                )
            else:
                self.command_queue.nack(
                    cmd.command_id,
                    requeue=True,
                    receipt_token=cmd.receipt_token,
                )
                # Back off briefly when deferring due to max_concurrent_runs / shutdown
                self._stop_event.wait(0.1)

        self.reap_finished()
        return should_ack

    def start(self) -> "WorkerSupervisor":
        self._stop_event.clear()
        try:
            self.reconcile_runs()
        except Exception as exc:
            log.warning("Supervisor startup reconciliation error: %s", exc)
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
