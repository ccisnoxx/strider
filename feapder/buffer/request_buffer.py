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

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.core.serialization import safe_dumps
from feapder.db.memorydb import MemoryDB
from feapder.db.redisdb import RedisDB
from feapder.dedup import Dedup
from feapder.utils.log import log

MAX_URL_COUNT = 1000  # 缓存中最大request数


class AirSpiderRequestBuffer:
    dedup = None

    def __init__(self, db=None, dedup_name: str = None):
        self._db = db or MemoryDB()

        if not self.__class__.dedup and setting.REQUEST_FILTER_ENABLE:
            if setting.REQUEST_FILTER_SETTING.get(
                "filter_type"
            ) == Dedup.BloomFilter or setting.REQUEST_FILTER_SETTING.get("name"):
                self.__class__.dedup = Dedup(
                    to_md5=False, **setting.REQUEST_FILTER_SETTING
                )
            else:
                self.__class__.dedup = Dedup(
                    to_md5=False, name=dedup_name, **setting.REQUEST_FILTER_SETTING
                )

    def check_exist_request(self, request) -> bool:
        """Read-only dedup check without mutating the dedup store."""
        if (
            request.filter_repeat
            and setting.REQUEST_FILTER_ENABLE
            and self.__class__.dedup is not None
            and self.__class__.dedup.get(request.fingerprint)
        ):
            log.debug("request已存在  url = %s" % request.url)
            return True
        return False

    def commit_requests_dedup(self, fingerprints) -> None:
        """Commit deduplication fingerprints ONLY after queue persistence succeeds."""
        if (
            fingerprints
            and setting.REQUEST_FILTER_ENABLE
            and self.__class__.dedup is not None
        ):
            self.__class__.dedup.add(list(fingerprints), skip_check=True)

    def is_exist_request(self, request):
        if (
            request.filter_repeat
            and setting.REQUEST_FILTER_ENABLE
            and not self.__class__.dedup.add(request.fingerprint)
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
            pending_requests = []
            pending_fingerprints = []
            seen_fingerprints = set()
            persisted_serialized = set()
            callbacks = []

            use_legacy_exist_check = (
                "is_exist_request" in self.__dict__
                or type(self).is_exist_request is not AirSpiderRequestBuffer.is_exist_request
            )

            def _persist_batch():
                if not request_list:
                    return
                try:
                    self._db.zadd(self._table_request, request_list, prioritys)
                except Exception:
                    # Rollback unpersisted requests & callbacks back to the front of the deque
                    # in original order without polluting dedup.
                    for cb in reversed(callbacks):
                        self._requests_deque.appendleft(cb)
                    callbacks.clear()
                    for req in reversed(pending_requests):
                        self._requests_deque.appendleft(req)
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
                    request_list.clear()
                    prioritys.clear()
                    pending_requests.clear()
                    pending_fingerprints.clear()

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
                        callbacks.append(request)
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
                    pending_requests.append(request)

                    if len(request_list) > MAX_URL_COUNT:
                        _persist_batch()

                # 入库
                _persist_batch()

                # 执行回调
                for callback in callbacks:
                    try:
                        callback()
                    except Exception as e:
                        log.exception(e)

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
                        self._db.zrem(self._table_request, request_done_list)
            finally:
                self._is_adding_to_db = False
