"""每个 Worker 管理独立的下载器和解析器，按租约执行请求。"""

import inspect
import threading
import warnings
from collections.abc import Iterable
from contextlib import nullcontext
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from strider.core.delivery import ResponseTracker, TaskResultManager
from strider.core.delivery_commit import ChildRequestPublisher, CommitCoordinator
from strider.core.events import RuntimeEvent
from strider.core.exceptions import MigrationError, RecoveryRejectedError, RequestExecutionError, TaskResultConflictError
from strider.core.lease_processor import LeaseFailureHandler, LeaseRequestLoader
from strider.core.runtime_context import RuntimeContext
from strider.network.downloader.base import Downloader
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.pipelines.delivery import SinkCommitUncertaintyError
from strider.pipelines.receipt import StaleFencingTokenError
from strider.queue.base import Lease, LeaseRenewer, QueueBackend, QueueConnectionError
from strider.utils.log import log
from strider.utils.redact import redact_exception


_MAX_REQUEST_SYNC_DEPTH = 32


class ParserWorker(threading.Thread):
    """Dependency-injected Queue V2 worker with thread-exclusive Downloader & LeaseRenewer."""

    def __init__(
        self,
        worker_id: str,
        context: RuntimeContext,
        stop_event: threading.Event,
        *,
        poll_interval: float = 0.05,
        on_exit: Optional[Callable[[], None]] = None,
        on_rejected: Optional[Callable[[BaseException], None]] = None,
        start_renewer: Optional[Callable[[Callable[[], None], str], threading.Thread]] = None,
    ):
        super().__init__(name=worker_id, daemon=False)
        self.worker_id = worker_id
        self.context = context
        self._stop_event = stop_event
        self._poll_interval = poll_interval
        self._on_exit = on_exit
        self._on_rejected = on_rejected
        self._start_renewer = start_renewer
        self._downloader: Optional[Downloader] = None
        self._session_downloader: Optional[Downloader] = None
        self._render_downloader: Optional[Downloader] = None
        self._owned_parsers: Dict[str, Any] = {}
        self._worker_pipelines: Optional[List[BasePipeline]] = None
        self.is_idle = True
        self._request_loader = LeaseRequestLoader(worker_id, context)
        self._result_manager = TaskResultManager(context)
        self._child_publisher = ChildRequestPublisher(context)
        self._commit_coordinator = CommitCoordinator(
            context,
            self._child_publisher,
            self._commit_items,
        )
        self._failure_handler = LeaseFailureHandler(
            worker_id=worker_id,
            context=context,
            stop_event=stop_event,
            child_publisher=self._child_publisher,
            get_parser_fn=self._get_parser,
            commit_items_fn=self._commit_items,
        )

    def _get_parser(self, parser_name: str) -> Tuple[Any, Optional[threading.Lock]]:
        v2_bindings = self.context.get_v2_parser_bindings()
        if parser_name in self._owned_parsers:
            inst = self._owned_parsers[parser_name]
            if v2_bindings:
                for bk, bv in v2_bindings.items():
                    if getattr(inst, bk, None) is not bv:
                        try:
                            setattr(inst, bk, bv)
                        except Exception:
                            pass
            return inst, None
        registry = self.context.parser_registry
        parser, owned = registry.create_worker_instance(
            parser_name,
            worker_id=self.worker_id,
            run_state=self.context.get_run_state(parser_name),
        )
        if owned:
            if v2_bindings:
                for bk, bv in v2_bindings.items():
                    try:
                        setattr(parser, bk, bv)
                    except Exception:
                        pass
            open_fn = getattr(parser, "open", None)
            if callable(open_fn):
                try:
                    open_fn()
                except Exception:
                    if hasattr(parser, "close"):
                        try:
                            parser.close()
                        except Exception:
                            pass
                    raise
            self._owned_parsers[parser_name] = parser
            return parser, None
        return parser, registry.get_shared_lock(parser_name)

    def _get_worker_pipelines(self) -> List[BasePipeline]:
        if self._worker_pipelines is None:
            self._worker_pipelines = self.context.create_worker_pipelines()
        return self._worker_pipelines

    def _get_downloader(self, request: Request) -> Downloader:
        if getattr(request, "render", False):
            if self._render_downloader is None:
                self._render_downloader = self.context.create_render_downloader()
                if hasattr(self._render_downloader, "open"):
                    self._render_downloader.open(self)
            return self._render_downloader
        use_session = (
            self.context.config.transport.use_session
            if request.use_session is None
            else bool(request.use_session)
        )
        if use_session:
            if self._session_downloader is None:
                self._session_downloader = self.context.create_downloader(use_session=True)
                self._session_downloader.open(self)
            return self._session_downloader
        if self._downloader is None:
            self._downloader = self.context.create_downloader(use_session=False)
            self._downloader.open(self)
        return self._downloader

    def _close_owned_resources(self) -> None:
        for attr in ("_downloader", "_session_downloader"):
            dl = getattr(self, attr, None)
            if dl is not None:
                try:
                    dl.close()
                except Exception:
                    pass
                setattr(self, attr, None)
        if self._render_downloader is not None:
            try:
                pool = (
                    self._render_downloader.__dict__.get("_inst_pool")
                    or self._render_downloader.__dict__.get("webdriver_pool")
                    or getattr(self._render_downloader.__class__, "webdriver_pool", None)
                )
                if pool is not None and getattr(pool, "thread_safe", False):
                    # Release thread-local browser (e.g., PlaywrightDriver) on this exiting thread
                    thread_driver = getattr(pool, "driver", None)
                    if thread_driver is not None and hasattr(
                        self._render_downloader, "close"
                    ):
                        self._render_downloader.close(thread_driver)
                elif pool is None and not hasattr(self._render_downloader, "close_all"):
                    close_fn = getattr(self._render_downloader, "close", None)
                    if callable(close_fn):
                        sig = inspect.signature(close_fn)
                        req_params = [
                            p
                            for p in sig.parameters.values()
                            if p.default is inspect.Parameter.empty
                            and p.kind
                            in (
                                inspect.Parameter.POSITIONAL_ONLY,
                                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                            )
                        ]
                        if not req_params:
                            close_fn()
                # Shared pool / close_all() is closed once by RuntimeContext after all workers exit
            except Exception:
                pass
            self._render_downloader = None
        for parser in list(self._owned_parsers.values()):
            if hasattr(parser, "close"):
                try:
                    parser.close()
                except Exception:
                    pass
        self._owned_parsers.clear()
        if self._worker_pipelines is not None:
            for pipeline in self._worker_pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass
            self._worker_pipelines = None

    def _commit_items(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        lease: Optional[Lease] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        invoke_pre_to_db: bool = True,
    ) -> bool:
        if not items and not buckets:
            return True
        queue = self.context.queue

        def verify_before_write() -> None:
            # 续租响应可能仍在途中。等待 Sink 或读取收据期间，另一进程可能已经接管。
            if not queue.verify_lease(request_id, lease_token):
                raise StaleFencingTokenError(f"请求租约已失效，停止写入 request_id={request_id}")

        return self.context.commit_items(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            lease=lease,
            stop_event=self._stop_event,
            buckets=buckets,
            result_digest=result_digest,
            before_write=verify_before_write if lease is not None and queue.capabilities.fencing else None,
            invoke_pre_to_db=invoke_pre_to_db,
        )

    def _release_response(self, response: Any, downloader: Optional[Downloader] = None) -> None:
        if response is None:
            return
        browser = getattr(response, "browser", None)
        if browser is not None:
            render_dl = downloader or self._render_downloader or Request.render_downloader
            if render_dl is not None and hasattr(render_dl, "put_back"):
                try:
                    render_dl.put_back(browser)
                except Exception:
                    pass
                return
        if hasattr(response, "close"):
            try:
                response.close()
            except Exception:
                pass

    def _execute_request_pipeline(
        self,
        request: Request,
        parser_name: str,
        *,
        sync_depth: int = 0,
    ) -> Tuple[bool, List[Request], List[Item], List[Callable], List[RuntimeEvent], Any, Optional[Downloader]]:
        """
        Execute download_midware -> download -> validate -> callback (including recursive
        inline execution for child requests with `request_sync=True`).
        Returns (validated_ok, async_child_requests, items, callbacks, runtime_events, last_response, downloader).
        """
        if sync_depth > _MAX_REQUEST_SYNC_DEPTH:
            depth_err = RecursionError(
                f"Exceeded max request_sync depth ({_MAX_REQUEST_SYNC_DEPTH}) for {request.url}"
            )
            raise RequestExecutionError(
                request=request,
                parser_name=parser_name,
                cause=depth_err,
                stage="sync_depth",
                sync_depth=sync_depth,
            ) from depth_err
        cfg = self.context.config
        registry = self.context.parser_registry
        stage = "init_parser"
        response = None
        used_downloader = None

        try:
            parser, parser_lock = self._get_parser(parser_name)
            lock_ctx = parser_lock if parser_lock is not None else nullcontext()

            if request.auto_request:
                req_to_send = request
                stage = "download_midware"
                with lock_ctx:
                    if request.download_midware:
                        mws = (
                            request.download_midware
                            if isinstance(request.download_midware, (list, tuple))
                            else [request.download_midware]
                        )
                        for mw_name in mws:
                            if callable(mw_name):
                                maybe_req = mw_name(req_to_send)
                            else:
                                mw = registry.resolve_method(
                                    parser_name, mw_name, parser=parser
                                )
                                maybe_req = mw(req_to_send)
                            if maybe_req is not None:
                                req_to_send = maybe_req
                    elif request.download_midware is not False:
                        maybe_req = parser.download_midware(request)
                        if maybe_req is not None:
                            req_to_send = maybe_req

                if isinstance(req_to_send, (tuple, list)) and len(req_to_send) == 2:
                    req_to_send, response = req_to_send

                if response is None:
                    stage = "download"
                    used_downloader = self._get_downloader(req_to_send)
                    if (
                        not getattr(req_to_send, "render", False)
                        and "timeout" not in req_to_send.requests_kwargs
                    ):
                        req_to_send.requests_kwargs["timeout"] = cfg.transport.timeout
                    response = req_to_send.get_response(
                        downloader=used_downloader, stop_event=self._stop_event
                    )

                stage = "validate"
                with lock_ctx:
                    valid = parser.validate(request, response)
                if valid is False:
                    return False, [], [], [], [], response, used_downloader

            child_requests: List[Request] = []
            items: List[Item] = []
            callbacks: List[Callable] = []
            runtime_events: List[RuntimeEvent] = []
            sync_children: List[Request] = []

            stage = "callback"
            with lock_ctx:
                if callable(request.callback):
                    cb_fn = request.callback
                else:
                    cb_fn = registry.resolve_callback(
                        parser_name, request.callback, parser=parser
                    )
                results = cb_fn(request, response)
                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.{request.callback or 'parse'} must return an iterable"
                    )

                for result in results or []:
                    if isinstance(result, Request):
                        result.parser_name = result.parser_name or parser_name
                        if getattr(result, "request_sync", False):
                            sync_children.append(result)
                        else:
                            child_requests.append(result)
                    elif isinstance(result, Item):
                        items.append(result)
                    elif isinstance(result, RuntimeEvent):
                        runtime_events.append(result)
                    elif callable(result):
                        if not cfg.allow_non_durable_callbacks:
                            raise MigrationError(
                                f"{parser_name}.{request.callback or 'parse'} yielded a non-durable "
                                "callable, which cannot be persisted reliably across crashes. Yield a "
                                "durable RuntimeEvent (PostCommitEvent, TaskStateEvent, NotificationEvent) "
                                "instead, or pass allow_non_durable_callbacks=True temporarily during migration."
                            )
                        warnings.warn(
                            f"{parser_name}.{request.callback or 'parse'} yielded a non-durable callable "
                            "under allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                            DeprecationWarning,
                            stacklevel=2,
                        )
                        callbacks.append(result)
                    elif result is not None:
                        raise TypeError(
                            f"Unsupported yielded result type: {type(result).__name__}"
                        )

            # Release parent response promptly before recursing into request_sync children
            if sync_children:
                self._release_response(response, used_downloader)
                response = None
                used_downloader = None
                for sync_req in sync_children:
                    _, sub_children, sub_items, sub_cbs, sub_events, sub_resp, sub_dl = (
                        self._execute_request_pipeline(
                            sync_req,
                            sync_req.parser_name or parser_name,
                            sync_depth=sync_depth + 1,
                        )
                    )
                    self._release_response(sub_resp, sub_dl)
                    child_requests.extend(sub_children)
                    items.extend(sub_items)
                    callbacks.extend(sub_cbs)
                    runtime_events.extend(sub_events)

            return True, child_requests, items, callbacks, runtime_events, response, used_downloader
        except RequestExecutionError as rex:
            if sync_depth == 0 and rex.parent_request is None:
                rex.parent_request = request
                rex.parent_parser_name = parser_name
            raise
        except (
            StaleFencingTokenError,
            SinkCommitUncertaintyError,
            TaskResultConflictError,
        ):
            self._release_response(response, used_downloader)
            raise
        except Exception as exc:
            raise RequestExecutionError(
                request=request,
                parser_name=parser_name,
                cause=exc,
                response=response,
                downloader=used_downloader,
                stage=stage,
                sync_depth=sync_depth,
                parent_request=request if sync_depth == 0 else None,
                parent_parser_name=parser_name if sync_depth == 0 else None,
            ) from exc

    @staticmethod
    def _child_confirmed_absent_from_queue(
        queue: QueueBackend, child_id: str
    ) -> bool:
        return ChildRequestPublisher.child_confirmed_absent_from_queue(queue, child_id)

    def _sync_existing_child_terminal_state(
        self, queue: QueueBackend, child_id: str
    ) -> None:
        self._child_publisher.sync_existing_child_terminal_state(queue, child_id)

    def process_lease(self, lease: Lease) -> None:
        task = self._request_loader.load(lease)
        if task is None:
            return

        cfg = self.context.config
        renewer = LeaseRenewer(
            self.context.queue,
            lease,
            lease_seconds=cfg.retry.lease_seconds,
            interval_seconds=cfg.retry.renew_interval_seconds,
            start_thread=self._start_renewer,
        )
        task_ctx = None
        task_ctx_mgr = None
        response_tracker = ResponseTracker()
        try:
            task_ctx = self.context.resolve_task_context(lease.request_id)
            if task_ctx is not None:
                from strider.core.task_dispatch import task_execution_context

                task_ctx_mgr = task_execution_context(
                    run_id=task_ctx.run_id,
                    task_id=task_ctx.task_id,
                    lease_token=task_ctx.lease_token,
                    dispatch_id=task_ctx.dispatch_id,
                    user_task_id=task_ctx.user_task_id,
                    batch_id=task_ctx.batch_id,
                    batch_epoch=task_ctx.batch_epoch,
                    task_stable_key=task_ctx.task_stable_key,
                    requeue_epoch=task_ctx.requeue_epoch,
                    request_id=lease.request_id,
                    request_lease=lease.lease_token,
                    request_fence=lease.fencing_token,
                )
                task_ctx_mgr.__enter__()

            with renewer:
                prepared = self._result_manager.restore_or_execute(
                    task,
                    task_ctx=task_ctx,
                    response_tracker=response_tracker,
                    execute_pipeline=self._execute_request_pipeline,
                )
                if prepared.status != "ready":
                    return
                self._commit_coordinator.commit(task, prepared)
        except StaleFencingTokenError as stale_exc:
            self._failure_handler.handle_stale_fencing(lease, stale_exc)
        except SinkCommitUncertaintyError as u_exc:
            self._failure_handler.handle_uncertainty(task, u_exc)
        except Exception as exc:
            self._failure_handler.handle_exception(
                task,
                exc,
                task_ctx=task_ctx,
                response_tracker=response_tracker,
            )
        finally:
            if task_ctx_mgr is not None:
                task_ctx_mgr.__exit__(None, None, None)
            self._release_response(
                response_tracker.response, response_tracker.downloader
            )

    def run(self) -> None:
        cfg = self.context.config
        try:
            while not self._stop_event.is_set():
                try:
                    leases = self.context.queue.claim(
                        self.worker_id,
                        lease_seconds=cfg.retry.lease_seconds,
                        count=1,
                    )
                except RecoveryRejectedError as exc:
                    # 查权明确失败不能当成短暂断连重试，否则队列有积压时主线程永远等不到排空。
                    if self._on_rejected is not None:
                        self._on_rejected(exc)
                    else:
                        log.error("Worker %s 领取失权: %s", self.worker_id, redact_exception(exc))
                    return
                except QueueConnectionError as exc:
                    log.warning(
                        "Worker %s queue claim connection error: %s",
                        self.worker_id,
                        redact_exception(exc),
                    )
                    self.is_idle = True
                    self._stop_event.wait(min(1.0, max(0.1, self._poll_interval * 4)))
                    continue
                except Exception as exc:
                    log.error(
                        "Worker %s unexpected claim error: %s",
                        self.worker_id,
                        redact_exception(exc),
                    )
                    self.is_idle = True
                    self._stop_event.wait(min(1.0, max(0.1, self._poll_interval * 4)))
                    continue

                if not leases:
                    self.is_idle = True
                    self._stop_event.wait(self._poll_interval)
                    continue

                self.is_idle = False
                for lease in leases:
                    try:
                        self.process_lease(lease)
                    except Exception as exc:
                        log.error(
                            "Worker %s unexpected error processing lease %s: %s",
                            self.worker_id,
                            lease.request_id,
                            redact_exception(exc),
                        )
                self.is_idle = True
        finally:
            self.is_idle = True
            try:
                self._close_owned_resources()
            finally:
                if self._on_exit is not None:
                    self._on_exit()
