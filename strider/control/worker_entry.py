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
from contextlib import ExitStack
import importlib
import json
import os
from queue import Empty, Queue
import signal
import sys
import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple

from strider.control.cooperation import cooperative_delivery_complete
from strider.control.models import RunStatus
from strider.control.process_identity import get_process_birth_time
from strider.control.recovery import (
    CooperationMember, CooperationPlan, RecoveryPlan, RecoveryRejectedError, RunContext,
)
from strider.control.seed_stream import RecoverySeedStream
from strider.core.exceptions import SpiderRuntimeError
from strider.core.runtime import RunResult, RuntimeExecutor
from strider.core.serialization import safe_dumps
from strider.utils.log import log
from strider.utils.redact import redact_exception


def load_target(target_spec: str) -> Callable:
    """按 Worker 原生规则解析 module:callable，不创建运行实例。"""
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


# 既有 Worker 测试和嵌入方使用此替换点。
def _load_target(target_spec: str) -> Callable:
    return load_target(target_spec)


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


def connect_worker_store(store_config: Optional[Dict[str, Any]]):
    """从 Worker 启动配置打开控制存储和客户端。失败返回两个 None，调用方负责关闭客户端。"""
    if not isinstance(store_config, dict) or store_config.get("type") != "redis":
        return None, None
    try:
        import redis
        from strider.control.history import RecoveryHistory, receipt_paths_from_environment
        from strider.control.receipt_registry import REGISTRY_URLS, registry_from_environment, registry_options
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
        client: redis.Redis | redis.RedisCluster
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
        # 见证地址只由 Worker 所在环境配置，不从激活信封读取或回传连接参数。
        witness_url = os.environ.get("STRIDER_RECOVERY_WITNESS_URL")
        history_path = os.environ.get("STRIDER_RECOVERY_HISTORY_PATH")
        anchor_path = os.environ.get("STRIDER_RECOVERY_ANCHOR_PATH") or None
        minimum = os.environ.get("STRIDER_RECOVERY_HISTORY_CHECKPOINT")
        checkpoint_path = os.environ.get("STRIDER_RECOVERY_CHECKPOINT_PATH")
        floor_path: str | tuple[str, ...] | None = os.environ.get("STRIDER_RECOVERY_FLOOR_PATH")
        floor_paths = os.environ.get("STRIDER_RECOVERY_FLOOR_PATHS")
        receipt_paths = receipt_paths_from_environment()
        roles = [role for role, url in REGISTRY_URLS.items() if url in os.environ]
        inherited = store_config.get("recovery_history_checkpoint")
        if "recovery_history_checkpoint" in store_config and (not isinstance(inherited, str) or not inherited):
            client.close()
            raise ValueError("Worker 继承的历史检查点无效")
        needs_history = bool(roles or receipt_paths) or any(value is not None for value in (
            anchor_path, minimum, checkpoint_path, inherited, floor_path, floor_paths,
        ))
        if not witness_url and not history_path and not needs_history:
            return RedisRunStore(client, namespace=namespace), client
        with ExitStack() as clients:
            clients.callback(client.close)
            if not witness_url or (needs_history and not history_path):
                raise ValueError("Worker 库外历史、链头和见证配置不完整")
            if floor_paths is not None:
                paths = json.loads(floor_paths)
                if floor_path is not None or not isinstance(paths, list):
                    raise ValueError("Worker 可信下限路径配置冲突或格式无效")
                floor_path = tuple(paths)
            try:
                witness = redis.Redis.from_url(
                    witness_url, decode_responses=True, socket_timeout=3.0, socket_connect_timeout=3.0,
                )
            except (TypeError, ValueError):
                raise ValueError("Worker 见证库连接配置无效") from None
            clients.callback(witness.close)
            registries = {role: clients.enter_context(registry_from_environment(role)) for role in roles}
            store = RedisRunStore(
                client, namespace=namespace, recovery_witness=witness,
                recovery_history=RecoveryHistory(
                    history_path, anchor_path=anchor_path, minimum_checkpoint=minimum, checkpoint_path=checkpoint_path,
                    inherited_checkpoint=inherited, floor_path=floor_path, **receipt_paths, **registry_options(registries),
                ) if history_path else None,
            )
            return store, clients.pop_all()
    except Exception as exc:
        log.warning(
            "Worker failed to connect to RunStore for heartbeat/receipt: %s",
            redact_exception(exc),
        )
        return None, None


def _connect_worker_store(store_config: Optional[Dict[str, Any]]):
    return connect_worker_store(store_config)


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
        return parsed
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


def _abort_recovery(recovery: RecoverySeedStream) -> None:
    try:
        recovery.abort()
    except Exception as exc:
        log.warning("Worker 取消传播未确认，需按本次执行身份对账: %s", redact_exception(exc))


def _execute_worker_detailed(
    target_spec: str,
    run_id: str,
    parameters: Dict[str, Any],
    *, recovery: Optional[RecoverySeedStream] = None,
    authority_lost: Optional[threading.Event] = None,
) -> Tuple[int, RunStatus, Optional[str], Optional[Dict[str, Any]]]:
    stop_event = threading.Event()
    signal_received = [False]
    stop_confirmed = False
    active_executor: Dict[str, Optional[Any]] = {"obj": None}
    relay_done = threading.Event()

    def _handle_signal(signum, frame):
        # Strictly async-signal-safe: lock-free flag only (no logging I/O, no Event/Lock calls)
        signal_received[0] = True

    def stopping() -> bool:
        return stop_confirmed or signal_received[0] or (authority_lost is not None and authority_lost.is_set())

    def rejected_by_stop(exc: Exception) -> bool:
        if recovery is None or not isinstance(exc, RecoveryRejectedError):
            return False
        if stopping():
            return True
        try:
            return recovery.stopped_by_control(recovery.store.get(run_id))
        except Exception as query_error:
            log.warning("无法确认本代停止请求 run_id=%s: %s", run_id, redact_exception(query_error))
            return False

    def _signal_relay_loop() -> None:
        while not relay_done.wait(0.02):
            if stopping():
                stop_event.set()
                if recovery is not None:
                    recovery.cancel()
                obj_ref = active_executor["obj"]
                if obj_ref is not None:
                    if hasattr(obj_ref, "stop"):
                        try:
                            obj_ref.stop()
                        except Exception as exc:
                            log.warning("Worker 停止异常 run_id=%s: %s", run_id, redact_exception(exc))
                    if recovery is not None:
                        _abort_recovery(recovery)
                    return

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
    run_result_dict: Optional[Dict[str, Any]] = None
    exec_ref: Any = None
    try:
        if stop_event.is_set() or stopping():
            stop_event.set()
            return 0, RunStatus.STOPPED, None, None
        target = _load_target(target_spec)
        if recovery is None:
            obj = target(run_id=run_id, parameters=parameters, stop_event=stop_event)
        elif isinstance(recovery.context, CooperationMember):
            member = recovery.context
            plan = member.plan
            binding = getattr(target, "__strider_cooperation_binding__", None)
            if isinstance(binding, str):
                meta = getattr(target, "__strider_cooperation_plan__", None)
                if isinstance(meta, dict) and "binding_id" not in meta:
                    binding = {"binding_id": binding, **meta}
            if (
                member.control_run_id != run_id or not isinstance(binding, dict)
                or type(binding.get("seed_count")) is not int
                or binding != dict(binding_id=plan.binding_id, snapshot_id=plan.snapshot_id, seed_count=plan.seed_count)
            ):
                raise ValueError("工厂未声明该冻结协作计划")
            obj = target(
                run_id=plan.runtime_run_id, control_run_id=run_id, parameters=parameters, stop_event=stop_event,
            )
            recovery.bind(obj)
        else:
            context = recovery.context
            plans = getattr(target, "__strider_recovery_plans__", ())
            declared = [p for p in plans if isinstance(p, RecoveryPlan) and p.mode == context.plan.mode]
            if context.control_run_id != run_id or declared != [context.plan]:
                raise RecoveryRejectedError("工厂未声明该冻结恢复计划")
            obj = target(
                run_id=context.runtime_run_id, parameters=parameters,
                stop_event=stop_event, run_context=context,
            )
            recovery.bind(obj)
        # 发布对象前由当前线程负责停止，发布后只由 relay 调用 stop()。
        if stop_event.is_set() or stopping():
            stop_event.set()
            if obj is not None and hasattr(obj, "stop"):
                obj.stop()
            return 0, RunStatus.STOPPED, None, None

        active_executor["obj"] = obj
        if recovery is not None:
            obj.run_blocking(seed=recovery.context.should_seed)
            if not recovery.complete and not stopping():
                raise RecoveryRejectedError("Worker 未确认投种完成")
        elif isinstance(obj, RuntimeExecutor):
            obj.run_blocking()
        elif obj is not None and hasattr(obj, "run_blocking"):
            obj.run_blocking()
        elif obj is not None and hasattr(obj, "run"):
            obj.run()
    except SpiderRuntimeError as exc:
        redacted = redact_exception(exc)
        log.error("Worker SpiderRuntimeError for run_id=%s: %s", run_id, redacted)
        exit_code = exc.exit_code
        error_msg = redacted
    except Exception as exc:
        stop_confirmed = rejected_by_stop(exc)
        if not stop_confirmed:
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
        # Extract RunResult & executor reference BEFORE obj.close() so adapters that
        # clear internal state during close() never erase delivery evidence.
        run_result_dict, exec_ref = _extract_result_and_executor(obj)
        if obj is not None and hasattr(obj, "close"):
            try:
                obj.close()
            except Exception:
                pass
        if run_result_dict is None or exec_ref is None:
            post_dict, post_exec = _extract_result_and_executor(obj)
            if run_result_dict is None:
                run_result_dict = post_dict
            if exec_ref is None:
                exec_ref = post_exec

    if stopping():
        return exit_code, RunStatus.STOPPED, error_msg, run_result_dict
    if exit_code == 0:
        if recovery is not None and run_result_dict is None:
            return 1, RunStatus.FAILED, "恢复执行缺少运行结果", None
        if run_result_dict is not None:
            if recovery is not None:
                try:
                    if recovery.group:
                        if not cooperative_delivery_complete(run_result_dict):
                            return 1, RunStatus.FAILED, "协作成员缺少完整交付证据", run_result_dict
                        run_result_dict["cooperation_seal"] = recovery.seal_acks()
                        return 0, RunStatus.SUCCEEDED, None, run_result_dict
                    recovery.verify_completion()
                except Exception as exc:
                    if rejected_by_stop(exc):
                        return 0, RunStatus.STOPPED, None, run_result_dict
                    return 1, RunStatus.FAILED, redact_exception(exc), run_result_dict
            delivery_status = str(run_result_dict.get("delivery_status") or "complete")
            if delivery_status == "complete" and not run_result_dict.get("pending_events"):
                return 0, RunStatus.SUCCEEDED, None, run_result_dict
            allow_partial = bool(
                getattr(
                    getattr(getattr(exec_ref, "context", None), "config", None),
                    "allow_partial_success",
                    False,
                )
                or getattr(
                    getattr(obj, "config", None),
                    "allow_partial_success",
                    False,
                )
            )
            if (
                delivery_status == "partial_failure"
                and allow_partial
                and not run_result_dict.get("pending_events")
                and not run_result_dict.get("missing_evidence")
            ):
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
    if "recovery_history_checkpoint" in activate_msg:
        config = envelope.get("store_config")
        if not isinstance(config, dict) or "recovery_history_checkpoint" in config:
            return None
        config["recovery_history_checkpoint"] = activate_msg["recovery_history_checkpoint"]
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
    parser.add_argument("--docker-activation", help="等待本次 Docker 启动的控制信封")
    parser.add_argument("--ready-file", default=None, help="Private handshake ready file path")
    parser.add_argument("--receipt-file", default=None, help="Private terminal receipt file path")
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

    envelope: Optional[Dict[str, Any]] = None
    docker_ref = None
    if args.docker_activation is not None:
        from strider.control.docker_activation import receive

        try:
            envelope = receive(args.docker_activation, args.activation_timeout)
        except (OSError, ValueError) as exc:
            log.warning("Docker Worker 未收到有效激活信封: %s", type(exc).__name__)
            sys.exit(2)
        if envelope.get("run_id") != args.run_id or ("run_context" in envelope and "cooperation" in envelope):
            sys.exit(2)
        docker_ref = envelope["execution_ref"]
    elif args.activation_handshake:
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
    if envelope is not None:
        parameters = envelope.get("parameters")
        if parameters is None:
            parameters = {}
        if not isinstance(parameters, dict):
            raise ValueError("Worker parameters must be a JSON object")
        activation_token = str(envelope["activation_token"])
        owner_epoch = envelope["owner_epoch"] if docker_ref else int(envelope["owner_epoch"])
        store_config = envelope.get("store_config")
        heartbeat_interval = max(0.2, float(envelope.get("heartbeat_interval", 5.0) or 5.0))
    else:
        raw_params = sys.stdin.read() if args.params_stdin else args.params_json
        parameters = json.loads(raw_params or "{}")
        if not isinstance(parameters, dict):
            raise ValueError("Worker parameters must be a JSON object")

    worker_store, redis_client = _connect_worker_store(store_config)
    if args.docker_activation is not None:
        if worker_store is None or envelope is None or not activation_token or not docker_ref:
            sys.exit(2)
        try:
            plan_kind = next((name for name in ("run_context", "cooperation") if name in envelope), "")
            record = worker_store._begin_docker_worker(
                args.run_id, activation_token=activation_token, owner_epoch=owner_epoch,
                execution_ref=docker_ref, request_digest=envelope["request_digest"],
                host_id=envelope["host_id"], supervisor_id=envelope["supervisor_id"], plan_kind=plan_kind,
            )
            if record is None:
                sys.exit(2)
            # 激活前不允许投种，故此时进度也必须与领取原代时的冻结值完全相同。
            frozen = record._seed_fields()
            if not frozen.keys() <= envelope.keys() or safe_dumps(frozen) != safe_dumps(
                {k: envelope[k] for k in frozen}
            ):
                sys.exit(2)
            parameters = record.parameters
        except BaseException:
            redis_client.close()
            raise
    local_activation = bool(envelope and envelope.get("local_activation") and not docker_ref)
    if local_activation:
        try:
            if (worker_store is None or not activation_token or not worker_store._begin_local_worker(
                args.run_id, activation_token, owner_epoch, os.getpid(),
            )):
                sys.exit(2)
        except BaseException:
            if redis_client is not None:
                redis_client.close()
            raise

    authority_lost = threading.Event()
    hb_stop = threading.Event()
    hb_thread: Optional[threading.Thread] = None

    if worker_store is not None and activation_token:
        def _heartbeat_loop() -> None:
            while not hb_stop.wait(heartbeat_interval):
                try:
                    accepted = worker_store.record_worker_heartbeat(
                        args.run_id,
                        activation_token=activation_token,
                        owner_epoch=owner_epoch, execution_ref=docker_ref,
                    )
                except Exception as exc:
                    log.warning("Worker 心跳暂未确认 run_id=%s: %s", args.run_id, redact_exception(exc))
                    continue
                if not accepted:
                    authority_lost.set()
                    return

        if docker_ref is None and not local_activation:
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
    # SystemExit 等可能以其它退出码离开，只有真正返回的结果才能生成业务回执。
    terminal_status = None
    terminal_error: Optional[str] = None
    run_result_dict: Optional[Dict[str, Any]] = None
    try:
        recovery = None
        if envelope is not None and ("run_context" in envelope or "cooperation" in envelope):
            context: RunContext | CooperationMember
            if "cooperation" in envelope:
                if "run_context" in envelope:
                    raise ValueError("协作与原地恢复不能同时激活")
                context = CooperationMember(args.run_id, CooperationPlan.from_dict(envelope["cooperation"]))
            else:
                context = RunContext.from_dict(envelope["run_context"])
            if worker_store is None or not activation_token or context.control_run_id != args.run_id:
                raise RecoveryRejectedError("恢复 Worker 缺少控制存储或激活身份")
            recovery = RecoverySeedStream(
                worker_store, context, owner_epoch, activation_token, parameters, execution_ref=docker_ref,
            )
        exit_code, terminal_status, terminal_error, run_result_dict = (
            _execute_worker_detailed(
                args.target, args.run_id, parameters, recovery=recovery, authority_lost=authority_lost,
            )
        )
    finally:
        if recovery is not None and terminal_status != RunStatus.SUCCEEDED:
            _abort_recovery(recovery)
        hb_stop.set()
        if hb_thread is not None and hb_thread.is_alive():
            hb_thread.join(timeout=1.0)

        # Persist worker terminal receipt BEFORE exiting so post-crash reconciliation
        # recovers true exit_code, SUCCEEDED/STOPPED/FAILED status, and delivery RunResult.
        if worker_store is not None and activation_token and terminal_status is not None:
            try:
                current, accepted = worker_store.record_worker_terminal(
                    args.run_id,
                    activation_token=activation_token,
                    owner_epoch=owner_epoch,
                    status=terminal_status,
                    exit_code=exit_code,
                    error=terminal_error,
                    run_result=run_result_dict,
                    execution_ref=docker_ref,
                )
                if not accepted:
                    log.warning("Worker 终态回执未获确认 run_id=%s", args.run_id)
                    if recovery is not None and terminal_status == RunStatus.SUCCEEDED:
                        # STOP 可能在业务结束和终态写入之间先提交。明确拒绝后不能再用文件补签成功。
                        _abort_recovery(recovery)
                        if recovery.stopped_by_control(current):
                            terminal_status = RunStatus.STOPPED
                        else:
                            terminal_status, exit_code = RunStatus.FAILED, 1
                            terminal_error = "控制端已拒绝本次执行的成功回执"
            except Exception as exc:
                log.warning(
                    "Worker failed to persist terminal receipt to RunStore for run_id=%s: %s",
                    args.run_id,
                    redact_exception(exc),
                )

        if args.receipt_file and terminal_status is not None:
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
