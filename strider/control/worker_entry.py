# -*- coding: utf-8 -*-
"""
Isolated child worker process entrypoint (`python -m strider.control.worker_entry`).

Each OS process runs strictly one Spider Run:
- Supports two-phase activation handshake (`--activation-handshake`) so a supervisor
  crash between Popen and RunStore PID persistence NEVER produces an orphan execution.
- Reports OS process birth time back to the supervisor for PID-reuse-safe supervision.
- Emits periodic worker heartbeats and persists a terminal receipt (exit code & status)
  to RunStore / receipt file before exiting so reconciliation recovers the true outcome
  even if the supervisor crashed mid-run.
- Handles SIGTERM/SIGINT async-signal-safely, releases resources in `finally:`, and exits
  via `sys.exit(exit_code)` (never `os._exit`).
"""

import argparse
import importlib
import json
import os
from queue import Empty, Queue
import signal
import sys
import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple

from strider.control.models import RunStatus
from strider.control.process_identity import get_process_birth_time
from strider.core.exceptions import SpiderRuntimeError
from strider.core.runtime import RunResult, RuntimeExecutor
from strider.utils.log import log
from strider.utils.redact import redact_exception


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


def _atomic_write_json(path: str, payload: Dict[str, Any]) -> None:
    tmp_path = f"{path}.tmp.{os.getpid()}"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, separators=(",", ":"))
        fh.flush()
    os.replace(tmp_path, path)


def _readline_with_timeout(stream: Any, timeout: float) -> Optional[str]:
    result_q: Queue = Queue(maxsize=1)

    def _reader() -> None:
        try:
            line = stream.readline()
        except Exception:
            line = ""
        result_q.put(line)

    t = threading.Thread(target=_reader, name="strider-activation-reader", daemon=True)
    t.start()
    try:
        return result_q.get(timeout=max(0.1, float(timeout)))
    except Empty:
        return None


def _connect_worker_store(store_config: Optional[Dict[str, Any]]):
    """Local bootstrap uses stdin. Containers opt in via a mounted Redis secret."""
    if not isinstance(store_config, dict) or store_config.get("type") != "redis":
        return None, None
    if store_config.get("container"):
        raw = os.environ.get("STRIDER_WORKER_REDIS_CONFIG")
        if not raw:
            return None, None
        config = json.loads(raw)
        if not isinstance(config, dict) or not any(
            config.get(key) for key in ("host", "url", "cluster_nodes", "unix_socket_path")
        ):
            raise ValueError("Invalid STRIDER_WORKER_REDIS_CONFIG endpoint")
        store_config = dict(config, namespace=store_config["namespace"])
    try:
        import redis
        from strider.control.store import RedisRunStore

        conn_kwargs: Dict[str, Any] = {
            "decode_responses": True,
            "socket_timeout": 3.0,
            "socket_connect_timeout": 3.0,
        }
        for key in (
            "host",
            "port",
            "db",
            "password",
            "username",
            "unix_socket_path",
            "ssl",
            "ssl_ca_certs",
            "ssl_certfile",
            "ssl_keyfile",
            "ssl_cert_reqs",
        ):
            if key in store_config and store_config[key] is not None:
                conn_kwargs[key] = store_config[key]
        client: Any
        if store_config.get("cluster_nodes"):
            from redis.cluster import ClusterNode, RedisCluster

            startup_nodes = [
                ClusterNode(str(node["host"]), int(node["port"]))
                for node in store_config["cluster_nodes"]
                if isinstance(node, dict) and node.get("host") and node.get("port")
            ]
            cluster_kwargs = {
                k: v
                for k, v in conn_kwargs.items()
                if k not in ("host", "port", "db", "unix_socket_path")
            }
            client = RedisCluster(startup_nodes=startup_nodes, **cluster_kwargs)
        elif store_config.get("url"):
            client = redis.Redis.from_url(
                store_config["url"],
                decode_responses=True,
                socket_timeout=3.0,
                socket_connect_timeout=3.0,
            )
        else:
            client = redis.Redis(**conn_kwargs)
        namespace = str(store_config.get("namespace") or "sc")
        return RedisRunStore(client, namespace=namespace), client
    except Exception as exc:
        log.warning(
            "Worker failed to connect to RunStore for heartbeat/receipt: %s",
            redact_exception(exc),
        )
        return None, None


def _try_extract_run_result_dict(val: Any) -> Optional[Dict[str, Any]]:
    if val is None:
        return None
    if isinstance(val, RunResult):
        return val.to_dict()
    to_dict_fn = getattr(val, "to_dict", None)
    if not callable(to_dict_fn):
        return None
    try:
        parsed = to_dict_fn()
    except Exception:
        return None
    if (
        isinstance(parsed, dict)
        and isinstance(parsed.get("delivery_status"), str)
        and isinstance(parsed.get("execution_status"), str)
    ):
        return dict(parsed)
    return None


def _extract_result_and_executor(obj: Any) -> Tuple[Optional[Dict[str, Any]], Any]:
    if obj is None:
        return None, None
    run_result_dict: Optional[Dict[str, Any]] = None
    exec_ref: Any = None

    def _has_config_holder(cand: Any) -> bool:
        if cand is None:
            return False
        if isinstance(cand, RuntimeExecutor):
            return True
        ctx = getattr(cand, "context", None)
        return ctx is not None and getattr(ctx, "config", None) is not None

    # 1. Target itself returned a RunResult (or duck-typed object with to_dict())
    if not hasattr(obj, "run_blocking") and not hasattr(obj, "run"):
        run_result_dict = _try_extract_run_result_dict(obj)

    # 2. obj.result (only accept valid to_dict() results so arbitrary attrs never shadow inner executor)
    if run_result_dict is None:
        run_result_dict = _try_extract_run_result_dict(getattr(obj, "result", None))

    if _has_config_holder(obj):
        exec_ref = obj

    for attr_name in ("executor", "_runtime_adapter", "_task_runner"):
        candidate = getattr(obj, attr_name, None)
        if candidate is None:
            continue
        if run_result_dict is None:
            run_result_dict = _try_extract_run_result_dict(
                getattr(candidate, "result", None)
            )
        if exec_ref is None and _has_config_holder(candidate):
            exec_ref = candidate
        nested_exec = getattr(candidate, "executor", None)
        if nested_exec is not None:
            if exec_ref is None and _has_config_holder(nested_exec):
                exec_ref = nested_exec
            if run_result_dict is None:
                run_result_dict = _try_extract_run_result_dict(
                    getattr(nested_exec, "result", None)
                )

    return run_result_dict, exec_ref


def _delivery_severity(result: Dict[str, Any]) -> int:
    """Keep failures even when an adapter clears or replaces its result on close."""
    if (result.get("execution_status") != "succeeded" or result.get("pending_events")
            or result.get("missing_evidence") or result.get("shutdown_incomplete")):
        return 2
    return {"complete": 0, "partial_failure": 1}.get(result["delivery_status"], 2)


def _allows_partial(obj: Any, executor: Any) -> bool:
    config = getattr(getattr(executor, "context", None), "config", None)
    return bool(
        getattr(config, "allow_partial_success", False)
        or getattr(getattr(obj, "config", None), "allow_partial_success", False)
    )


def _execute_worker_detailed(
    target_spec: str,
    run_id: str,
    parameters: Dict[str, Any],
) -> Tuple[int, RunStatus, Optional[str], Optional[Dict[str, Any]]]:
    stop_event = threading.Event()
    signal_received = [False]
    active_executor: Dict[str, Optional[Any]] = {"obj": None}
    relay_done = threading.Event()

    def _handle_signal(signum, frame):
        # Strictly async-signal-safe: lock-free flag only (no logging I/O, no Event/Lock calls)
        signal_received[0] = True

    def _signal_relay_loop() -> None:
        stopped_obj_id: Optional[int] = None
        while not relay_done.wait(0.02):
            if signal_received[0]:
                if not stop_event.is_set():
                    stop_event.set()
                obj_ref = active_executor.get("obj")
                if (
                    obj_ref is not None
                    and id(obj_ref) != stopped_obj_id
                    and hasattr(obj_ref, "stop")
                ):
                    stopped_obj_id = id(obj_ref)
                    try:
                        obj_ref.stop()
                    except Exception:
                        pass

    installed_signals = []
    if threading.current_thread() is threading.main_thread():
        for sig_name in ("SIGTERM", "SIGINT", "SIGBREAK"):
            sig_val = getattr(signal, sig_name, None)
            if sig_val is not None:
                prev = signal.getsignal(sig_val)
                signal.signal(sig_val, _handle_signal)
                installed_signals.append((sig_val, prev))

    relay_thread = threading.Thread(
        target=_signal_relay_loop,
        name=f"strider-signal-relay-{run_id}",
        daemon=True,
    )
    relay_thread.start()

    exit_code = 0
    error_msg: Optional[str] = None
    obj = None
    returned = None
    try:
        if stop_event.is_set() or signal_received[0]:
            stop_event.set()
            return 0, RunStatus.STOPPED, None, None
        target = _load_target(target_spec)
        obj = target(run_id=run_id, parameters=parameters, stop_event=stop_event)
        active_executor["obj"] = obj

        if stop_event.is_set() or signal_received[0]:
            stop_event.set()
            if obj is not None and hasattr(obj, "stop"):
                obj.stop()
            return 0, RunStatus.STOPPED, None, None

        if hasattr(obj, "run_blocking"):
            returned = obj.run_blocking()
        elif hasattr(obj, "run"):
            returned = obj.run()
    except SpiderRuntimeError as exc:
        redacted = redact_exception(exc)
        log.error("Worker SpiderRuntimeError for run_id=%s: %s", run_id, redacted)
        exit_code = exc.exit_code
        error_msg = redacted
    except Exception as exc:
        redacted = redact_exception(exc)
        log.error("Worker fatal error for run_id=%s: %s", run_id, redacted)
        exit_code = 1
        error_msg = redacted
    finally:
        relay_done.set()
        relay_thread.join(timeout=0.5)
        for sig_val, prev in installed_signals:
            try:
                signal.signal(sig_val, prev)
            except Exception:
                pass
        returned_result = _try_extract_run_result_dict(returned)
        before, executor = _extract_result_and_executor(obj)
        allow_partial = _allows_partial(obj, executor)
        after = None
        close_failed = False
        if obj is not None and hasattr(obj, "close"):
            try:
                obj.close()
            except Exception as exc:
                close_failed = True
                message = f"Worker close failed: {redact_exception(exc)}"
                log.error("run_id=%s: %s", run_id, message)
                if exit_code == 0:
                    exit_code, error_msg = 1, message
            after, executor = _extract_result_and_executor(obj)
            allow_partial = allow_partial or _allows_partial(obj, executor)
        # For equal outcomes prefer the final snapshot, including final counters.
        run_result_dict = max(
            (r for r in (after, before, returned_result) if r is not None),
            key=_delivery_severity, default=None,
        )
        if close_failed and run_result_dict is not None:
            run_result_dict.update(execution_status="failed", shutdown_incomplete=True)
            if run_result_dict["delivery_status"] == "complete":
                run_result_dict["delivery_status"] = "incomplete"

    if signal_received[0]:
        return exit_code, RunStatus.STOPPED, error_msg, run_result_dict
    if exit_code == 0:
        if run_result_dict is not None:
            delivery_status = run_result_dict["delivery_status"]
            severity = _delivery_severity(run_result_dict)
            if severity == 0 or (severity == 1 and allow_partial):
                return 0, RunStatus.SUCCEEDED, None, run_result_dict
            missing_ev = run_result_dict.get("missing_evidence")
            missing_suffix = f", missing_evidence={missing_ev}" if missing_ev else ""
            summary = (
                f"Run delivery {delivery_status} "
                f"(succeeded={run_result_dict.get('succeeded', 0)}, "
                f"dead={run_result_dict.get('dead', 0)}, "
                f"source_succeeded={run_result_dict.get('source_succeeded', 0)}, "
                f"source_failed={run_result_dict.get('source_failed', 0)}, "
                f"uncertain={run_result_dict.get('uncertain', 0)}, "
                f"pending_events={run_result_dict.get('pending_events', 0)}, "
                f"failed_events={run_result_dict.get('failed_events', 0)}, "
                f"shutdown_incomplete={run_result_dict.get('shutdown_incomplete', False)}"
                f"{missing_suffix})"
            )
            return 1, RunStatus.FAILED, summary, run_result_dict
        return 0, RunStatus.SUCCEEDED, None, run_result_dict
    return (
        exit_code,
        RunStatus.FAILED,
        error_msg or f"Worker exited with code {exit_code}",
        run_result_dict,
    )


def execute_worker(
    target_spec: str,
    run_id: str,
    parameters: Dict[str, Any],
) -> int:
    exit_code, _, _, _ = _execute_worker_detailed(target_spec, run_id, parameters)
    return exit_code


def _perform_activation_handshake(
    *,
    run_id: str,
    ready_file: str,
    activation_timeout: float,
) -> Optional[Dict[str, Any]]:
    """
    Two-phase activation handshake over stdin + private ready_file:
    1. Read Line 1 JSON bootstrap envelope (`parameters`, `activation_token`, `owner_epoch`, `store_config`).
    2. Publish own (pid, OS process birth_time, activation_token, owner_epoch) to `ready_file`.
    3. Block on Line 2 waiting for Supervisor's `{"action": "ACTIVATE", ...}`.
       If Supervisor crashes (EOF) or times out or token mismatches, abort BEFORE running Spider.
    """
    bootstrap_line = _readline_with_timeout(sys.stdin, activation_timeout)
    if not bootstrap_line:
        return None
    try:
        envelope = json.loads(bootstrap_line)
    except Exception:
        return None
    if not isinstance(envelope, dict):
        return None

    activation_token = envelope.get("activation_token")
    owner_epoch = int(envelope.get("owner_epoch", 0) or 0)
    if not isinstance(activation_token, str) or not activation_token:
        return None

    birth_time = get_process_birth_time(os.getpid())
    ready_payload = {
        "run_id": run_id,
        "pid": os.getpid(),
        "birth_time": birth_time,
        "activation_token": activation_token,
        "owner_epoch": owner_epoch,
    }
    _atomic_write_json(ready_file, ready_payload)

    # Wait strictly for Supervisor ACTIVATE confirmation after RunStore persists PID & birth_time
    activate_line = _readline_with_timeout(sys.stdin, activation_timeout)
    if not activate_line:
        return None
    try:
        activate_msg = json.loads(activate_line)
    except Exception:
        return None
    if (
        not isinstance(activate_msg, dict)
        or activate_msg.get("action") != "ACTIVATE"
        or activate_msg.get("activation_token") != activation_token
        or int(activate_msg.get("owner_epoch", -1)) != owner_epoch
    ):
        return None

    return envelope


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Strider isolated worker entrypoint")
    parser.add_argument("--target", required=True, help="Allowlisted module:callable target")
    parser.add_argument("--run-id", required=True, help="Run identifier")
    parser.add_argument("--params-json", default="{}", help="JSON-encoded run parameters")
    parser.add_argument(
        "--params-stdin",
        action="store_true",
        help="Read JSON-encoded run parameters from stdin (avoids ARG_MAX and argv exposure)",
    )
    parser.add_argument(
        "--activation-handshake",
        action="store_true",
        help="Require two-phase supervisor activation handshake before running target",
    )
    parser.add_argument("--ready-file", default=None, help="Private handshake ready file path")
    parser.add_argument("--receipt-file", default=None, help="Private terminal receipt file path")
    parser.add_argument("--receipt-namespace", help="Redis namespace for container receipts")
    parser.add_argument("--receipt-owner-epoch", type=int, help="Expected container owner epoch")
    parser.add_argument(
        "--activation-timeout",
        type=float,
        default=10.0,
        help="Maximum seconds to wait for supervisor ACTIVATE signal",
    )
    args = parser.parse_args(argv)

    activation_token: Optional[str] = None
    owner_epoch = 0
    store_config: Optional[Dict[str, Any]] = None
    heartbeat_interval = 5.0

    if args.activation_handshake:
        if not args.ready_file:
            sys.exit(2)
        envelope = _perform_activation_handshake(
            run_id=args.run_id,
            ready_file=args.ready_file,
            activation_timeout=args.activation_timeout,
        )
        if envelope is None:
            # Supervisor crashed, cancelled, or timed out before ACTIVATE -> exit cleanly without running Spider
            sys.exit(2)
        parameters = envelope.get("parameters")
        if parameters is None:
            parameters = {}
        if not isinstance(parameters, dict):
            raise ValueError("Worker parameters must be a JSON object")
        activation_token = str(envelope["activation_token"])
        owner_epoch = int(envelope.get("owner_epoch", 0) or 0)
        store_config = envelope.get("store_config")
        heartbeat_interval = max(0.2, float(envelope.get("heartbeat_interval", 5.0) or 5.0))
    else:
        raw_params = sys.stdin.read() if args.params_stdin else args.params_json
        parameters = json.loads(raw_params or "{}")
        if not isinstance(parameters, dict):
            raise ValueError("Worker parameters must be a JSON object")

        if args.receipt_namespace:
            owner_epoch = args.receipt_owner_epoch
            store_config = {"type": "redis", "container": True, "namespace": args.receipt_namespace}

    worker_store, redis_client = _connect_worker_store(store_config)
    if args.receipt_namespace and not args.activation_handshake:
        # Read the token from the trusted store, never from the command line.
        # A delayed container must not adopt a replacement owner's epoch.
        if worker_store is None and os.environ.get("STRIDER_WORKER_REDIS_CONFIG"):
            sys.exit(2)
        if worker_store is not None:
            try:
                record = worker_store.get(args.run_id)
                if (record is None or record.owner_epoch != owner_epoch
                        or record.execution_backend not in ("docker", "kubernetes_job")
                        or record.status != RunStatus.RUNNING or not record.activation_token
                        or record.termination_fenced_epoch >= owner_epoch):
                    sys.exit(2)
                activation_token = record.activation_token
            finally:
                if not activation_token and redis_client is not None:
                    redis_client.close()
    hb_stop = threading.Event()
    hb_thread: Optional[threading.Thread] = None

    if worker_store is not None and activation_token:
        def _heartbeat_loop() -> None:
            while not hb_stop.wait(heartbeat_interval):
                try:
                    worker_store.record_worker_heartbeat(
                        args.run_id,
                        activation_token=activation_token,
                        owner_epoch=owner_epoch,
                    )
                except Exception:
                    pass

        try:
            worker_store.record_worker_heartbeat(
                args.run_id,
                activation_token=activation_token,
                owner_epoch=owner_epoch,
            )
        except Exception:
            pass
        hb_thread = threading.Thread(
            target=_heartbeat_loop,
            name=f"strider-worker-hb-{args.run_id}",
            daemon=True,
        )
        hb_thread.start()

    exit_code = 1
    terminal_status = RunStatus.FAILED
    terminal_error: Optional[str] = None
    run_result_dict: Optional[Dict[str, Any]] = None
    try:
        exit_code, terminal_status, terminal_error, run_result_dict = (
            _execute_worker_detailed(args.target, args.run_id, parameters)
        )
    finally:
        hb_stop.set()
        if hb_thread is not None and hb_thread.is_alive():
            hb_thread.join(timeout=1.0)

        # Persist worker terminal receipt BEFORE exiting so post-crash reconciliation
        # recovers true exit_code, SUCCEEDED/STOPPED/FAILED status, and delivery RunResult.
        if worker_store is not None and activation_token:
            try:
                _, recorded = worker_store.record_worker_terminal(
                    args.run_id,
                    activation_token=activation_token,
                    owner_epoch=owner_epoch,
                    status=terminal_status,
                    exit_code=exit_code,
                    error=terminal_error,
                    run_result=run_result_dict,
                )
                if not recorded and args.receipt_namespace:
                    log.warning("Worker receipt rejected for run_id=%s", args.run_id)
                    exit_code = exit_code or 1
            except Exception as exc:
                if args.receipt_namespace:
                    exit_code = exit_code or 1
                log.warning(
                    "Worker failed to persist terminal receipt to RunStore for run_id=%s: %s",
                    args.run_id,
                    redact_exception(exc),
                )

        if args.receipt_file:
            try:
                receipt_payload: Dict[str, Any] = {
                    "run_id": args.run_id,
                    "status": terminal_status.value,
                    "exit_code": int(exit_code),
                    "error": terminal_error,
                    "finished_at": time.time(),
                    "owner_epoch": owner_epoch,
                }
                if run_result_dict is not None:
                    receipt_payload["run_result"] = run_result_dict
                _atomic_write_json(args.receipt_file, receipt_payload)
            except Exception:
                pass

        if redis_client is not None:
            try:
                redis_client.close()
            except Exception:
                pass

    sys.exit(exit_code)


if __name__ == "__main__":
    main()
