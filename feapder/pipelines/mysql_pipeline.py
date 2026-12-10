# -*- coding: utf-8 -*-
"""
Created on 2018-07-29 22:48:30
---------
@summary: 导出数据
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""
import threading
from typing import Any, Dict, List, Optional, Tuple

import feapder.utils.tools as tools
from feapder.db.mysqldb import MysqlDB
from feapder.pipelines import BasePipeline
from feapder.utils.log import log


class MysqlPipeline(BasePipeline):
    def __init__(
        self,
        mysql_config: Optional[Any] = None,
        *,
        db: Optional[MysqlDB] = None,
    ):
        self._mysql_config = mysql_config
        self._to_db = db
        self._db_lock = threading.Lock()

    @classmethod
    def from_runtime_config(cls, config: Any) -> "MysqlPipeline":
        return cls(mysql_config=getattr(config, "mysql", None))

    @property
    def to_db(self):
        if self._to_db is None:
            with self._db_lock:
                if self._to_db is None:
                    cfg = self._mysql_config
                    if cfg is not None:
                        self._to_db = MysqlDB(
                            ip=cfg.host,
                            port=cfg.port,
                            db=cfg.database,
                            user_name=cfg.username,
                            user_pass=cfg.password,
                            charset=cfg.charset,
                            max_retries=cfg.max_retries,
                            connect_timeout=cfg.connect_timeout,
                            read_timeout=cfg.read_timeout,
                            write_timeout=cfg.write_timeout,
                        )
                    else:
                        self._to_db = MysqlDB()

        return self._to_db

    def save_items(self, table, items: List[Dict]) -> bool:
        """
        保存数据
        Args:
            table: 表名
            items: 数据，[{},{},...]

        Returns: 是否保存成功 True / False
                 若False，不会将本批数据入到去重库，以便再次入库

        """
        sql, datas = tools.make_batch_sql(table, items)
        try:
            add_count = self.to_db.add_batch(sql, datas)
        except Exception as e:
            log.error(
                "MysqlPipeline save_items failed: table=%s error_type=%s error=%s",
                table,
                type(e).__name__,
                e,
            )
            return False

        datas_size = len(datas)
        if add_count:
            log.info(
                "共导出 %s 条数据 到 %s, 重复 %s 条" % (datas_size, table, datas_size - add_count)
            )
        else:
            log.debug("没有插入数据，可能全部重复")

        return add_count is not None

    def update_items(self, table, items: List[Dict], update_keys=Tuple) -> bool:
        """
        更新数据
        Args:
            table: 表名
            items: 数据，[{},{},...]
            update_keys: 更新的字段, 如 ("title", "publish_time")

        Returns: 是否更新成功 True / False
                 若False，不会将本批数据入到去重库，以便再次入库

        """
        sql, datas = tools.make_batch_sql(
            table, items, update_columns=update_keys or list(items[0].keys())
        )
        try:
            update_count = self.to_db.add_batch(sql, datas)
        except Exception as e:
            log.error(
                "MysqlPipeline update_items failed: table=%s error_type=%s error=%s",
                table,
                type(e).__name__,
                e,
            )
            return False

        if update_count:
            msg = "共更新 %s 条数据 到 %s" % (update_count // 2, table)
            if update_keys:
                msg += " 更新字段为 {}".format(update_keys)
            log.info(msg)

        return update_count is not None

    def close(self):
        with self._db_lock:
            db = self._to_db
            self._to_db = None
        if db is not None:
            db.close()
