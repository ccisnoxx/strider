# -*- coding: utf-8 -*-
"""
Created on 2018-06-19 17:17
---------
@summary: request 管理器， 负责缓冲添加到数据库中的request
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import collections
import threading

import strider.setting as setting
import strider.utils.tools as tools
from strider.core.serialization import safe_dumps
from strider.db.memorydb import MemoryDB
from strider.db.redisdb import RedisDB
from strider.dedup import Dedup
from strider.utils.log import log

MAX_URL_COUNT = 1000  # 缓存中最大request数


class AirSpiderRequestBuffer:
    # Kept as None on the class solely for test monkeypatch compatibility;
    # runtime instances always store their own Dedup on `self.dedup`.
    dedup = None

    def __init__(self, db=None, dedup_name: str = None):
        self._db = db or MemoryDB()

        if self.__class__.dedup is None and setting.REQUEST_FILTER_ENABLE:
            if setting.REQUEST_FILTER_SETTING.get(
                "filter_type"
            ) == Dedup.BloomFilter or setting.REQUEST_FILTER_SETTING.get("name"):
                self.dedup = Dedup(
                    to_md5=False, **setting.REQUEST_FILTER_SETTING
                )
            else:
                self.dedup = Dedup(
                    to_md5=False, name=dedup_name, **setting.REQUEST_FILTER_SETTING
                )

    def check_exist_request(self, request) -> bool:
        """Read-only dedup check without mutating the dedup store."""
        dedup = self.dedup
        if (
            request.filter_repeat
            and setting.REQUEST_FILTER_ENABLE
            and dedup is not None
            and dedup.get(request.fingerprint)
        ):
            log.debug("request已存在  url = %s" % request.url)
            return True
        return False

    def commit_requests_dedup(self, fingerprints) -> None:
        """Commit deduplication fingerprints ONLY after queue persistence succeeds."""
        dedup = self.dedup
        if (
            fingerprints
            and setting.REQUEST_FILTER_ENABLE
            and dedup is not None
        ):
            dedup.add(list(fingerprints), skip_check=True)

    def is_exist_request(self, request):
        dedup = self.dedup
        if (
            request.filter_repeat
            and setting.REQUEST_FILTER_ENABLE
            and dedup is not None
            and not dedup.add(request.fingerprint)
        ):
            log.debug("request已存在  url = %s" % request.url)
            return True
        return False

    def put_request(self, request, ignore_max_size=True):
        if self.is_exist_request(request):
            return
        else:
            self._db.add(request, ignore_max_size=ignore_max_size)


class RequestBuffer(AirSpiderRequestBuffer, threading.Thread):
    def __init__(self, redis_key):
        AirSpiderRequestBuffer.__init__(self, db=RedisDB(), dedup_name=redis_key)
        threading.Thread.__init__(self)

        self._stop_event = threading.Event()
        self._flush_lock = threading.Lock()
        self._is_adding_to_db = False

        self._requests_deque = collections.deque()
        self._del_requests_deque = collections.deque()

        self._table_request = setting.TAB_REQUESTS.format(redis_key=redis_key)
        self._table_failed_request = setting.TAB_FAILED_REQUESTS.format(
            redis_key=redis_key
        )

    def _get_flush_lock(self) -> threading.Lock:
        lock = self.__dict__.get("_flush_lock")
        if lock is None:
            lock = threading.Lock()
            self._flush_lock = lock
        return lock

    @property
    def _thread_stop(self):
        return self._stop_event.is_set()

    @_thread_stop.setter
    def _thread_stop(self, value):
        if value:
            self._stop_event.set()
        else:
            self._stop_event.clear()

    def run(self):
        while not self._stop_event.is_set():
            try:
                self.__add_request_to_db()
            except Exception as e:
                log.exception(e)

            self._stop_event.wait(1)
        # 退出前刷出剩余请求与删除队列
        self.flush()

    def stop(self):
        self._stop_event.set()

    def put_request(self, request):
        self._requests_deque.append(request)

        if self.get_requests_count() > MAX_URL_COUNT:  # 超过最大缓存，主动调用
            self.flush()

    def put_del_request(self, request):
        self._del_requests_deque.append(request)

    def put_failed_request(self, request, table=None):
        try:
            request_payload = safe_dumps(request.to_dict)
            self._db.zadd(
                table or self._table_failed_request, request_payload, request.priority
            )
        except Exception as e:
            log.exception(e)

    def flush(self):
        try:
            self.__add_request_to_db()
        except Exception as e:
            log.exception(e)

    def get_requests_count(self):
        return len(self._requests_deque)

    def is_adding_to_db(self):
        return self._is_adding_to_db

    def __add_request_to_db(self):
        with self._get_flush_lock():
            request_list = []
            prioritys = []
            pending_raw_batch = []
            pending_fingerprints = []
            seen_fingerprints = set()
            persisted_serialized = set()
            batch_callbacks = []

            use_legacy_exist_check = (
                "is_exist_request" in self.__dict__
                or type(self).is_exist_request is not AirSpiderRequestBuffer.is_exist_request
            )

            def _run_callbacks(cbs):
                for callback in cbs:
                    try:
                        callback()
                    except Exception as e:
                        log.exception(e)

            def _persist_batch():
                if not request_list:
                    if batch_callbacks:
                        cbs_to_run = list(batch_callbacks)
                        batch_callbacks.clear()
                        pending_raw_batch.clear()
                        _run_callbacks(cbs_to_run)
                    return
                try:
                    self._db.zadd(self._table_request, request_list, prioritys)
                except Exception:
                    # Rollback ONLY this unpersisted batch back to the deque head
                    # preserving exact original Request/callback relative order.
                    for obj in reversed(pending_raw_batch):
                        self._requests_deque.appendleft(obj)
                    request_list.clear()
                    prioritys.clear()
                    pending_raw_batch.clear()
                    pending_fingerprints.clear()
                    batch_callbacks.clear()
                    raise
                else:
                    persisted_serialized.update(request_list)
                    if not use_legacy_exist_check and pending_fingerprints:
                        try:
                            self.commit_requests_dedup(pending_fingerprints)
                        except Exception as dedup_exc:
                            log.warning(
                                "RequestBuffer persisted batch to Redis but dedup commit failed: %s",
                                dedup_exc,
                            )
                    cbs_to_run = list(batch_callbacks)
                    request_list.clear()
                    prioritys.clear()
                    pending_raw_batch.clear()
                    pending_fingerprints.clear()
                    batch_callbacks.clear()
                    # Execute callbacks scoped to this committed batch immediately so a
                    # later batch failure never duplicates or reorders earlier barriers.
                    if cbs_to_run:
                        _run_callbacks(cbs_to_run)

            try:
                while self._requests_deque:
                    request = self._requests_deque.popleft()
                    self._is_adding_to_db = True

                    if callable(request):
                        # 函数
                        # 注意：应该考虑闭包情况。闭包情况可写成
                        # def test(xxx = xxx):
                        #     # TODO 业务逻辑 使用 xxx
                        # 这么写不会导致xxx为循环结束后的最后一个值
                        if not request_list:
                            # All preceding requests are already committed to Redis;
                            # run this barrier immediately instead of coupling it to a future batch.
                            _run_callbacks([request])
                        else:
                            batch_callbacks.append(request)
                            pending_raw_batch.append(request)
                        continue

                    priority = request.priority

                    # 先校验并序列化，避免单条非法 Request 毒化去重集合或丢弃同批合法请求
                    try:
                        serialized = safe_dumps(request.to_dict)
                    except Exception as exc:
                        log.error(
                            "Dropping non-serializable request url=%s error=%s",
                            getattr(request, "url", None),
                            exc,
                        )
                        continue

                    # 去重检查（默认只读检查，等待 Redis ZADD 成功后再提交去重标记）
                    if use_legacy_exist_check:
                        if self.is_exist_request(request):
                            continue
                    else:
                        if request.filter_repeat and setting.REQUEST_FILTER_ENABLE:
                            fp = request.fingerprint
                            if fp in seen_fingerprints or self.check_exist_request(request):
                                continue
                            seen_fingerprints.add(fp)
                            pending_fingerprints.append(fp)

                    request_list.append(serialized)
                    prioritys.append(priority)
                    pending_raw_batch.append(request)

                    if len(request_list) > MAX_URL_COUNT:
                        _persist_batch()

                # 入库（同时执行末尾批次关联的回调）
                _persist_batch()

                # 删除已做任务
                if self._del_requests_deque:
                    request_done_list = []
                    while self._del_requests_deque:
                        request_done_list.append(self._del_requests_deque.popleft())

                    # 去掉刚持久化的 requests，否则可能会将刚添加的 request 删除
                    request_done_list = list(
                        set(request_done_list) - persisted_serialized
                    )

                    if request_done_list:
                        try:
                            self._db.zrem(self._table_request, request_done_list)
                        except Exception:
                            for item in reversed(request_done_list):
                                self._del_requests_deque.appendleft(item)
                            raise
            finally:
                self._is_adding_to_db = False
