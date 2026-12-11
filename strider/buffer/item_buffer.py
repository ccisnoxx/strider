# -*- coding: utf-8 -*-
"""
Created on 2018-06-19 17:17
---------
@summary: item 管理器， 负责缓冲添加到数据库中的item， 由该manager统一添加。防止多线程同时访问数据库
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import collections
import datetime
from decimal import Decimal
import hashlib
import math
import threading
from queue import Empty, Full, Queue

import strider.utils.tools as tools
from strider import setting
from strider.core.serialization import safe_dumps
from strider.db.redisdb import RedisDB
from strider.dedup import Dedup
from strider.network.item import Item, UpdateItem
from strider.pipelines import BasePipeline
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.utils import metrics
from strider.utils.log import log
from strider.utils.redact import redact_value

MYSQL_PIPELINE_PATH = "strider.pipelines.mysql_pipeline.MysqlPipeline"


def _normalize_for_failed_dump(value):
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        return value
    if isinstance(value, (list, tuple)):
        return [_normalize_for_failed_dump(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _normalize_for_failed_dump(v) for k, v in value.items()}
    return str(value)


def _compute_batch_key(op: str, table: str, datas, requests) -> str:
    payload = _normalize_for_failed_dump(
        {
            "op": op,
            "table": table,
            "requests": list(requests or ()),
            "datas": datas,
        }
    )
    raw = safe_dumps(payload, allow_bytes_envelope=True)
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
    return f"{op}:{table}:{digest}"


class ItemBuffer(threading.Thread):
    dedup = None
    __redis_db = None

    def __init__(self, redis_key, task_table=None, is_air_spider=None):
        if not hasattr(self, "_table_item"):
            super(ItemBuffer, self).__init__()

            self._stop_event = threading.Event()
            self._flush_lock = threading.Lock()
            self._is_adding_to_db = False
            self._redis_key = redis_key
            self._task_table = task_table
            self._is_air_spider = (
                bool(is_air_spider)
                if is_air_spider is not None
                else (redis_key == "air_spider")
            )

            self._items_queue = Queue(maxsize=setting.ITEM_MAX_CACHED_COUNT)

            self._table_request = setting.TAB_REQUESTS.format(redis_key=redis_key)
            self._table_failed_items = setting.TAB_FAILED_ITEMS.format(
                redis_key=redis_key
            )

            self._item_tables = {
                # 'item_name': 'table_name' # 缓存item名与表名对应关系
            }

            self._item_update_keys = {
                # 'table_name': ['id', 'name'...] # 缓存table_name与__update_key__的关系
            }

            self._item_pipelines = {
                # 'table_name': ['pipeline1', 'pipeline2'] # 缓存table_name与pipelines的关系
            }

            self._pipelines = self.load_pipelines()

            self._have_mysql_pipeline = MYSQL_PIPELINE_PATH in setting.ITEM_PIPELINES
            self._mysql_pipeline = None

            self._redis_db = None

            if setting.ITEM_FILTER_ENABLE and self.__class__.dedup is None:
                if setting.ITEM_FILTER_SETTING.get(
                        "filter_type"
                ) == Dedup.BloomFilter or setting.ITEM_FILTER_SETTING.get("name"):
                    self.dedup = Dedup(
                        to_md5=False, **setting.ITEM_FILTER_SETTING
                    )
                else:
                    self.dedup = Dedup(
                        to_md5=False,
                        name=self._redis_key,
                        **setting.ITEM_FILTER_SETTING,
                    )

            # 按事件/批次隔离的有界重试状态与已成功 Pipeline 集合（防止键漂移导致内存泄漏）
            self._batch_retry_counts = collections.OrderedDict()
            self._batch_succeeded_pipelines = collections.OrderedDict()
            self._air_retry_batches = collections.deque()
            self.air_failed_items = collections.deque(maxlen=1000)

            # 兼容保留字段：仅同步当前未完成批次的最高重试次数，成功后复位
            self.export_retry_times = 0
            # 导出失败的次数 TODO 非air爬虫使用redis统计
            self.export_falied_times = 0

    def _get_flush_lock(self) -> threading.Lock:
        lock = self.__dict__.get("_flush_lock")
        if lock is None:
            lock = threading.Lock()
            self._flush_lock = lock
        return lock

    def _get_retry_counts(self):
        counts = self.__dict__.get("_batch_retry_counts")
        if not isinstance(counts, collections.OrderedDict):
            counts = collections.OrderedDict(counts or {})
            self._batch_retry_counts = counts
        return counts

    def _get_succeeded_pipelines_map(self):
        mapping = self.__dict__.get("_batch_succeeded_pipelines")
        if not isinstance(mapping, collections.OrderedDict):
            mapping = collections.OrderedDict(mapping or {})
            self._batch_succeeded_pipelines = mapping
        return mapping

    @staticmethod
    def _set_bounded(mapping: collections.OrderedDict, key, value, maxsize: int = 10000):
        mapping[key] = value
        mapping.move_to_end(key)
        while len(mapping) > maxsize:
            mapping.popitem(last=False)

    def _is_air_mode(self) -> bool:
        return bool(
            getattr(
                self,
                "_is_air_spider",
                getattr(self, "_redis_key", None) == "air_spider",
            )
        )

    def _get_air_retry_batches(self):
        return self.__dict__.setdefault("_air_retry_batches", collections.deque())

    def _get_air_failed_items(self):
        return self.__dict__.setdefault("air_failed_items", collections.deque(maxlen=1000))

    @property
    def redis_db(self):
        inst_db = self.__dict__.get("_redis_db")
        if inst_db is not None:
            return inst_db
        # Honor explicit class-level test monkeypatches without mutating class state.
        cls_override = self.__class__.__dict__.get("_ItemBuffer__redis_db")
        if cls_override is not None:
            return cls_override
        inst_db = RedisDB()
        self._redis_db = inst_db
        return inst_db

    def load_pipelines(self):
        pipelines = []
        for pipeline_path in setting.ITEM_PIPELINES:
            pipeline = tools.import_cls(pipeline_path)()
            if not isinstance(pipeline, BasePipeline):
                raise ValueError(f"{pipeline_path} 需继承 strider.pipelines.BasePipeline")
            pipelines.append(pipeline)

        return pipelines

    @property
    def mysql_pipeline(self):
        if not self._mysql_pipeline:
            self._mysql_pipeline = tools.import_cls(MYSQL_PIPELINE_PATH)()

        return self._mysql_pipeline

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
        try:
            while not self._stop_event.is_set():
                self.flush()
                self._stop_event.wait(setting.ITEM_UPLOAD_INTERVAL)
            # 停止前刷出队列中剩余数据
            self.flush()
        finally:
            self.close()

    def stop(self):
        self._stop_event.set()

    def put_item(self, item):
        if isinstance(item, Item):
            # 入库前的回调
            item.pre_to_db()

        self._items_queue.put(item)

    def flush(self):
        with self._get_flush_lock():
            popped_raw = []
            air_retries = self._get_air_retry_batches()
            current_retry_batch = None
            try:
                # 先处理 AirSpider 上一轮失败待重试批次
                pending_air_count = len(air_retries)
                for _ in range(pending_air_count):
                    current_retry_batch = air_retries.popleft()
                    self.__add_item_to_db(
                        list(current_retry_batch["items"]),
                        list(current_retry_batch["update_items"]),
                        list(current_retry_batch["requests"]),
                        list(current_retry_batch["callbacks"]),
                        list(current_retry_batch["items_fingerprints"]),
                    )
                    current_retry_batch = None

                items = []
                update_items = []
                requests = []
                callbacks = []
                items_fingerprints = []
                data_count = 0

                while not self._items_queue.empty():
                    try:
                        data = self._items_queue.get_nowait()
                    except Empty:
                        break
                    popped_raw.append(data)
                    data_count += 1

                    # data 分类
                    if callable(data):
                        callbacks.append(data)

                    elif isinstance(data, UpdateItem):
                        update_items.append(data)

                    elif isinstance(data, Item):
                        items.append(data)
                        if setting.ITEM_FILTER_ENABLE:
                            items_fingerprints.append(data.fingerprint)

                    else:  # request-redis
                        requests.append(data)

                    if data_count >= setting.ITEM_UPLOAD_BATCH_MAX_SIZE:
                        self.__add_item_to_db(
                            items, update_items, requests, callbacks, items_fingerprints
                        )
                        popped_raw.clear()

                        items = []
                        update_items = []
                        requests = []
                        callbacks = []
                        items_fingerprints = []
                        data_count = 0

                if data_count:
                    self.__add_item_to_db(
                        items, update_items, requests, callbacks, items_fingerprints
                    )
                    popped_raw.clear()

            except Exception as e:
                log.exception(e)
                if current_retry_batch is not None:
                    air_retries.appendleft(current_retry_batch)
                # 意外异常时尽量将尚未派发的数据回退队列，避免静默丢失
                for raw_item in popped_raw:
                    try:
                        self._items_queue.put_nowait(raw_item)
                    except Full:
                        log.error("ItemBuffer rollback failed: queue is full")
                        break

    def get_items_count(self):
        return self._items_queue.qsize() + len(self._get_air_retry_batches())

    def is_adding_to_db(self):
        return self._is_adding_to_db

    def __dedup_items(self, items, items_fingerprints):
        """
        去重
        @param items:
        @param items_fingerprints:
        @return: 返回去重后的items, items_fingerprints
        """
        if not items or self.dedup is None:
            return items, items_fingerprints

        is_exists = self.dedup.get(items_fingerprints)
        is_exists = is_exists if isinstance(is_exists, list) else [is_exists]

        dedup_items = []
        dedup_items_fingerprints = []
        items_count = dedup_items_count = dup_items_count = 0

        while is_exists:
            item = items.pop(0)
            items_fingerprint = items_fingerprints.pop(0)
            is_exist = is_exists.pop(0)

            items_count += 1

            if not is_exist:
                dedup_items.append(item)
                dedup_items_fingerprints.append(items_fingerprint)
                dedup_items_count += 1
            else:
                dup_items_count += 1

        log.info(
            "待入库数据 {} 条， 重复 {} 条，实际待入库数据 {} 条".format(
                items_count, dup_items_count, dedup_items_count
            )
        )

        return dedup_items, dedup_items_fingerprints

    def __pick_items(self, items, is_update_item=False):
        """
        将每个表之间的数据分开 拆分后 原items为空
        @param items:
        @param is_update_item:
        @return: 表名与数据的字典
        """
        datas_dict = {
            # 'table_name': [{}, {}]
        }

        while items:
            item = items.pop(0)
            # 取item下划线格式的名
            # 下划线类的名先从dict中取，没有则现取，然后存入dict。加快下次取的速度
            item_name = item.item_name
            table_name = self._item_tables.get(item_name)
            if not table_name:
                table_name = item.table_name
                self._item_tables[item_name] = table_name
                self._item_pipelines[table_name] = item.pipelines

            if is_update_item and table_name not in self._item_update_keys:
                self._item_update_keys[table_name] = item.update_key

            if table_name not in datas_dict:
                datas_dict[table_name] = []

            datas_dict[table_name].append(item.to_dict)

        return datas_dict

    def __export_to_db(
        self,
        table,
        datas,
        is_update=False,
        update_keys=(),
        used_pipelines=None,
        batch_key=None,
    ):
        pipelines = used_pipelines or self._pipelines  # 优先采用指定的pipelines
        succeeded_map = self._get_succeeded_pipelines_map()
        if batch_key:
            done_pipelines = succeeded_map.get(batch_key)
            if done_pipelines is None:
                done_pipelines = set()
                self._set_bounded(succeeded_map, batch_key, done_pipelines)
            else:
                succeeded_map.move_to_end(batch_key)
        else:
            done_pipelines = set()

        for idx, pipeline in enumerate(pipelines):
            pipeline_id = (
                f"{idx}:{pipeline.__class__.__module__}.{pipeline.__class__.__qualname__}"
            )
            if pipeline_id in done_pipelines:
                continue

            if is_update:
                if table == self._task_table and not isinstance(
                        pipeline, MysqlPipeline
                ):
                    continue

                try:
                    ok = pipeline.update_items(table, datas, update_keys=update_keys)
                except Exception as e:
                    log.error(
                        f"{pipeline.__class__.__name__} 更新数据异常. table: {table} error: {e}"
                    )
                    return False

                if not ok:
                    log.error(
                        f"{pipeline.__class__.__name__} 更新数据失败. table: {table}  items: {redact_value(datas)}"
                    )
                    return False

            else:
                try:
                    ok = pipeline.save_items(table, datas)
                except Exception as e:
                    log.error(
                        f"{pipeline.__class__.__name__} 保存数据异常. table: {table} error: {e}"
                    )
                    return False

                if not ok:
                    log.error(
                        f"{pipeline.__class__.__name__} 保存数据失败. table: {table}  items: {redact_value(datas)}"
                    )
                    return False

            done_pipelines.add(pipeline_id)

        # 若是任务表, 且上面的pipeline里没mysql，则需调用mysql更新任务
        if not self._have_mysql_pipeline and is_update and table == self._task_table:
            task_mysql_id = "task_mysql_pipeline"
            if task_mysql_id not in done_pipelines:
                try:
                    ok = self.mysql_pipeline.update_items(
                        table, datas, update_keys=update_keys
                    )
                except Exception as e:
                    log.error(
                        f"{self.mysql_pipeline.__class__.__name__} 更新数据异常. table: {table} error: {e}"
                    )
                    return False
                if not ok:
                    log.error(
                        f"{self.mysql_pipeline.__class__.__name__} 更新数据失败. table: {table}  items: {redact_value(datas)}"
                    )
                    return False
                done_pipelines.add(task_mysql_id)

        if batch_key:
            succeeded_map.pop(batch_key, None)
        self.metric_datas(table=table, datas=datas)
        return True

    def __add_item_to_db(
            self, items, update_items, requests, callbacks, items_fingerprints
    ):
        export_success = True
        self._is_adding_to_db = True
        retry_counts = self._get_retry_counts()
        succeeded_map = self._get_succeeded_pipelines_map()

        orig_items = list(items)
        orig_update_items = list(update_items)
        orig_fingerprints = list(items_fingerprints)

        try:
            # 去重
            if setting.ITEM_FILTER_ENABLE:
                items, items_fingerprints = self.__dedup_items(items, items_fingerprints)
                orig_items = list(items)
                orig_fingerprints = list(items_fingerprints)

            # 分捡（返回值包含 pipelines_dict）
            items_dict = self.__pick_items(items)
            update_items_dict = self.__pick_items(update_items, is_update_item=True)

            # item批量入库
            failed_items = {"add": [], "update": [], "requests": []}
            failed_batch_keys = []
            failed_add_tables = set()
            failed_update_tables = set()
            succeeded_batch_keys = []

            while items_dict:
                table, datas = items_dict.popitem()
                used_pipelines = self._item_pipelines.get(table)
                batch_key = _compute_batch_key("add", table, datas, requests)

                log.debug(
                    """
                    -------------- item 批量入库 --------------
                    表名: %s
                    datas: %s
                        """
                    % (table, tools.dumps_json(redact_value(datas), indent=16))
                )

                if not self.__export_to_db(
                    table,
                    datas,
                    used_pipelines=used_pipelines,
                    batch_key=batch_key,
                ):
                    export_success = False
                    failed_batch_keys.append(batch_key)
                    failed_add_tables.add(table)
                    failed_items["add"].append({"table": table, "datas": datas})
                else:
                    succeeded_batch_keys.append(batch_key)

            # 执行批量update
            while update_items_dict:
                table, datas = update_items_dict.popitem()
                used_pipelines = self._item_pipelines.get(table)
                batch_key = _compute_batch_key("update", table, datas, requests)

                log.debug(
                    """
                    -------------- item 批量更新 --------------
                    表名: %s
                    datas: %s
                        """
                    % (table, tools.dumps_json(redact_value(datas), indent=16))
                )

                update_keys = self._item_update_keys.get(table)
                if not self.__export_to_db(
                    table,
                    datas,
                    is_update=True,
                    update_keys=update_keys,
                    used_pipelines=used_pipelines,
                    batch_key=batch_key,
                ):
                    export_success = False
                    failed_batch_keys.append(batch_key)
                    failed_update_tables.add(table)
                    failed_items["update"].append(
                        {"table": table, "datas": datas, "update_keys": update_keys}
                    )
                else:
                    succeeded_batch_keys.append(batch_key)

            # 清理本次已成功批次的独立重试计数
            for bk in succeeded_batch_keys:
                retry_counts.pop(bk, None)
                succeeded_map.pop(bk, None)

            if export_success:
                # 执行回调
                while callbacks:
                    try:
                        callback = callbacks.pop(0)
                        callback()
                    except Exception as e:
                        log.exception(e)

                # 删除做过的request
                if requests:
                    self.redis_db.zrem(self._table_request, requests)

                # 去重入库
                if setting.ITEM_FILTER_ENABLE and self.dedup is not None:
                    if items_fingerprints:
                        self.dedup.add(items_fingerprints, skip_check=True)

                # 成功后同步/复位兼容计数
                self.export_retry_times = max(retry_counts.values(), default=0)
            else:
                failed_items["requests"] = requests
                legacy_forced_retry = (
                    self.export_retry_times if not retry_counts else 0
                )
                current_batch_retries = max(
                    (retry_counts.get(bk, 0) for bk in failed_batch_keys),
                    default=0,
                )
                effective_retries = max(current_batch_retries, legacy_forced_retry)

                if effective_retries > setting.EXPORT_DATA_MAX_RETRY_TIMES:
                    if not self._is_air_mode():
                        # 失败的item记录到redis（严格使用 JSON 序列化，自动兼容 datetime/Decimal/bytes）
                        self.redis_db.sadd(
                            self._table_failed_items,
                            safe_dumps(
                                _normalize_for_failed_dump(failed_items),
                                allow_bytes_envelope=True,
                            ),
                        )

                        # 删除做过的request
                        if requests:
                            self.redis_db.zrem(self._table_request, requests)

                        log.error(
                            "入库超过最大重试次数，不再重试，数据记录到redis，items:\n {}".format(
                                tools.dumps_json(redact_value(failed_items))
                            )
                        )
                    else:
                        self._get_air_failed_items().append(failed_items)
                        log.error(
                            "AirSpider 入库超过最大重试次数，已记录到内存失败队列，items:\n {}".format(
                                tools.dumps_json(redact_value(failed_items))
                            )
                        )

                    for bk in failed_batch_keys:
                        retry_counts.pop(bk, None)
                        succeeded_map.pop(bk, None)
                    self.export_retry_times = max(retry_counts.values(), default=0)

                else:
                    tip = ["入库不成功"]
                    if callbacks:
                        tip.append("不执行回调")
                    if requests:
                        tip.append("不删除任务")
                        exists = self.redis_db.zexists(self._table_request, requests)
                        if not isinstance(exists, (list, tuple)):
                            exists = [exists]
                        existing_requests = [
                            req for exist, req in zip(exists, requests) if exist
                        ]
                        if existing_requests:
                            self.redis_db.zadd(self._table_request, existing_requests, 300)

                    if setting.ITEM_FILTER_ENABLE:
                        tip.append("数据不入去重库")

                    if not self._is_air_mode():
                        tip.append("将自动重试")
                    else:
                        tip.append("AirSpider 将在内存中自动重试")
                        # 仅保留失败表对应的 items，避免同批中已成功表被重复写入
                        retry_items = []
                        retry_fps = []
                        for idx_it, it in enumerate(orig_items):
                            t_name = self._item_tables.get(it.item_name) or it.table_name
                            if t_name in failed_add_tables:
                                retry_items.append(it)
                                if idx_it < len(orig_fingerprints):
                                    retry_fps.append(orig_fingerprints[idx_it])
                        retry_update_items = [
                            it
                            for it in orig_update_items
                            if (self._item_tables.get(it.item_name) or it.table_name)
                            in failed_update_tables
                        ]
                        self._get_air_retry_batches().append(
                            {
                                "items": retry_items,
                                "update_items": retry_update_items,
                                "requests": list(requests),
                                "callbacks": list(callbacks),
                                "items_fingerprints": retry_fps,
                            }
                        )

                    tip.append("失败items:\n {}".format(tools.dumps_json(redact_value(failed_items))))
                    log.error("，".join(tip))

                    self.export_falied_times += 1

                    for bk in failed_batch_keys:
                        self._set_bounded(retry_counts, bk, retry_counts.get(bk, 0) + 1)
                    self.export_retry_times = max(retry_counts.values(), default=0)

                if self.export_falied_times > setting.EXPORT_DATA_MAX_FAILED_TIMES:
                    # 报警（不让告警异常触发上层 flush 将已入队重试批次重复回滚）
                    msg = "《{}》爬虫导出数据失败，失败次数：{}，请检查爬虫是否正常".format(
                        self._redis_key, self.export_falied_times
                    )
                    log.error(msg)
                    try:
                        tools.send_msg(
                            msg=msg,
                            level="error",
                            message_prefix="《%s》爬虫导出数据失败" % (self._redis_key),
                        )
                    except Exception as alert_exc:
                        log.warning("ItemBuffer alert dispatch failed: %s", alert_exc)
        finally:
            self._is_adding_to_db = False

    def metric_datas(self, table, datas):
        """
        打点 记录总条数及每个key情况
        @param table: 表名
        @param datas: 数据 列表
        @return:
        """
        total_count = 0
        for data in datas:
            total_count += 1
            for k, v in data.items():
                metrics.emit_counter(k, int(bool(v)), classify=table)
        metrics.emit_counter("total count", total_count, classify=table)

    def close(self):
        # 调用pipeline的close方法
        for pipeline in self._pipelines:
            try:
                pipeline.close()
            except:
                pass
