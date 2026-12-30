# -*- coding: utf-8 -*-
"""
Created on 2016-11-16 16:25
---------
@summary: 操作mysql数据库（Fail-Fast 初始化、日志脱敏、仅重试瞬时错误、事务回滚、连接防泄漏）
---------
@author: Boris
@email: boris_liu@foxmail.com
"""
import datetime
import functools
import json
import time
from typing import Dict, List
from urllib import parse

import pymysql
from dbutils.pooled_db import PooledDB
from pymysql import cursors
from pymysql import err

import strider.setting as setting
from strider.utils.log import log
from strider.utils.redact import redact_sql
from strider.utils.tools import make_batch_sql, make_insert_sql, make_update_sql

# 仅对明确的瞬时错误（连接中断、死锁、锁等待超时、临时网络错误等）重试
TRANSIENT_MYSQL_ERRNOS = frozenset(
    {
        1040,  # ER_CON_COUNT_ERROR: Too many connections
        1158,  # ER_NET_READ_ERROR
        1159,  # ER_NET_READ_INTERRUPTED
        1160,  # ER_NET_ERROR_ON_WRITE
        1161,  # ER_NET_WRITE_INTERRUPTED
        1205,  # ER_LOCK_WAIT_TIMEOUT
        1213,  # ER_LOCK_DEADLOCK
        2002,  # CR_CONNECTION_ERROR
        2003,  # CR_CONN_HOST_ERROR
        2006,  # CR_SERVER_GONE_ERROR
        2013,  # CR_SERVER_LOST
        2055,  # CR_SERVER_LOST_EXTENDED
    }
)

_POOL_OPTION_KEYS = (
    "mincached",
    "maxcached",
    "maxshared",
    "maxconnections",
    "blocking",
    "maxusage",
    "reset",
    "failures",
    "ping",
)


class MysqlConnectionError(RuntimeError):
    """Raised when initializing a MySQL connection pool fails."""


def _redact_mysql_url(url: str) -> str:
    try:
        parsed = parse.urlparse(url)
        if not parsed.password:
            return url
        netloc = parsed.hostname or ""
        if parsed.port:
            netloc = f"{netloc}:{parsed.port}"
        if parsed.username:
            netloc = f"{parsed.username}:***@{netloc}"
        return parse.urlunparse(
            (
                parsed.scheme,
                netloc,
                parsed.path,
                parsed.params,
                parsed.query,
                parsed.fragment,
            )
        )
    except Exception:
        return "<redacted-mysql-url>"


def is_transient_mysql_error(exc: Exception) -> bool:
    """Return True only for transient MySQL/network errors that are safe to retry."""
    if isinstance(
        exc,
        (
            err.ProgrammingError,
            err.DataError,
            err.IntegrityError,
            err.NotSupportedError,
            MysqlConnectionError,
        ),
    ):
        return False

    if isinstance(exc, err.InterfaceError):
        errno = exc.args[0] if exc.args and isinstance(exc.args[0], int) else None
        return errno is None or errno == 0 or errno in TRANSIENT_MYSQL_ERRNOS

    if isinstance(exc, (err.OperationalError, err.InternalError)):
        errno = exc.args[0] if exc.args and isinstance(exc.args[0], int) else None
        if errno is not None:
            return errno in TRANSIENT_MYSQL_ERRNOS
        cause = getattr(exc, "__cause__", None)
        return isinstance(cause, (ConnectionError, TimeoutError, BrokenPipeError, OSError))

    if isinstance(exc, (ConnectionError, TimeoutError, BrokenPipeError)):
        return True

    return False


def auto_retry(func):
    @functools.wraps(func)
    def wrapper(self, *args, **kwargs):
        max_attempts = max(1, int(getattr(self, "_max_retries", 3)))
        base_backoff = float(getattr(self, "_retry_backoff", 0.1))
        sql = kwargs.get("sql") if "sql" in kwargs else (args[0] if args else "")

        for attempt in range(max_attempts):
            try:
                return func(self, *args, **kwargs)
            except Exception as exc:
                if not is_transient_mysql_error(exc) or attempt + 1 >= max_attempts:
                    log.error(
                        "MySQL operation failed (attempt=%s/%s, error_type=%s): %s | sql=%s",
                        attempt + 1,
                        max_attempts,
                        type(exc).__name__,
                        exc,
                        redact_sql(sql),
                    )
                    raise

                delay = base_backoff * (2 ** attempt)
                log.warning(
                    "Transient MySQL error (attempt=%s/%s, retry in %.2fs, error_type=%s): %s",
                    attempt + 1,
                    max_attempts,
                    delay,
                    type(exc).__name__,
                    exc,
                )
                if delay > 0:
                    time.sleep(delay)

    return wrapper


def mysql_database_name(db=None, *, options=None):
    """连接池和延迟初始化的写入管道按同一优先级确定收据所在的库。"""
    if options is None:
        options = getattr(setting, "MYSQL_KWARGS", {}) or {}
    database = options.get("database")
    return database if database is not None else (db or setting.MYSQL_DB)


def mysql_endpoint_is_explicit(options):
    """初始化命令能切换库，驱动配置文件也能补入连接参数或 Unix socket。"""
    return (options.get("init_command") is None
            and not options.get("read_default_file") and not options.get("read_default_group"))


class MysqlDB:
    def __init__(
        self,
        ip=None,
        port=None,
        db=None,
        user_name=None,
        user_pass=None,
        charset="utf8mb4",
        set_session=None,
        max_retries=3,
        retry_backoff=0.1,
        **kwargs,
    ):
        # 可能会改setting中的值，所以此处不能直接赋值为默认值，需要后加载赋值
        if not ip:
            ip = setting.MYSQL_IP
        if not port:
            port = setting.MYSQL_PORT
        if not user_name:
            user_name = setting.MYSQL_USER_NAME
        if user_pass is None:
            user_pass = setting.MYSQL_USER_PASS

        self._host = ip
        self._port = int(port) if port is not None else 3306
        self._user_name = user_name
        self._max_retries = max(1, int(max_retries))
        self._retry_backoff = max(0.0, float(retry_backoff))
        self.connect_pool = None

        # 复制全局 MYSQL_KWARGS 避免污染全局字典
        extra_kwargs = dict(getattr(setting, "MYSQL_KWARGS", {}) or {})
        extra_kwargs.update(kwargs)
        self._db = mysql_database_name(db, options=extra_kwargs)
        extra_kwargs.pop("database", None)
        # 与 PyMySQL 兼容，额外参数中的空密码不会覆盖 user_pass。
        password = extra_kwargs.pop("password", None) or user_pass
        # 自定义会话可切换数据库。无法仅从连接参数证明跨实例的收据归属。
        self._receipt_endpoint = None if set_session or not mysql_endpoint_is_explicit(extra_kwargs) else (
            self._host, self._port, self._db, extra_kwargs.get("unix_socket")
        )

        pool_kwargs = {
            "mincached": 1,
            "maxcached": 100,
            "maxconnections": 100,
            "blocking": True,
            "ping": 7,
        }
        for key in _POOL_OPTION_KEYS:
            if key in extra_kwargs:
                pool_kwargs[key] = extra_kwargs.pop(key)

        cursorclass = extra_kwargs.pop("cursorclass", cursors.SSCursor)
        extra_kwargs.setdefault("connect_timeout", 10)
        extra_kwargs.setdefault("read_timeout", 30)
        extra_kwargs.setdefault("write_timeout", 30)

        try:
            # 旧调用已占用这两个关键字，额外传入时仍应拒绝重复配置。
            if "db" in extra_kwargs or "passwd" in extra_kwargs:
                raise TypeError("额外连接参数中请使用 database 和 password")
            self.connect_pool = PooledDB(
                creator=pymysql,
                host=self._host,
                port=self._port,
                user=self._user_name,
                password=password,
                database=self._db,
                charset=charset,
                setsession=set_session,
                cursorclass=cursorclass,
                **pool_kwargs,
                **extra_kwargs,
            )  # cursorclass 默认使用服务端游标，关闭时先关 cursor 再还连接
        except Exception as exc:
            log.error(
                "MySQL connection failed: host=%s port=%s db=%s user=%s charset=%s "
                "error_type=%s error=%s",
                self._host,
                self._port,
                self._db,
                self._user_name,
                charset,
                type(exc).__name__,
                str(exc),
            )
            raise MysqlConnectionError(
                f"Unable to connect to MySQL {self._host}:{self._port}/{self._db}"
            ) from exc
        else:
            log.debug("连接到mysql数据库 %s : %s" % (self._host, self._db))

    @classmethod
    def from_url(cls, url, **kwargs):
        """
        Args:
            url: mysql://username:password@ip:port/db?charset=utf8mb4
            **kwargs:
        """
        url_parsed = parse.urlparse(url)

        db_type = (url_parsed.scheme or "").strip()
        if db_type != "mysql":
            raise ValueError(
                "url error, expect mysql://username:***@ip:port/db?charset=utf8mb4, "
                "but get {}".format(_redact_mysql_url(url))
            )

        connect_params = {
            "ip": (url_parsed.hostname or "").strip(),
            "port": url_parsed.port or 3306,
            "user_name": (url_parsed.username or "").strip(),
            "user_pass": (url_parsed.password or "").strip(),
            "db": (url_parsed.path or "").strip("/").strip(),
        }
        # 解析 query 字符串参数，比如 ?charset=utf8
        query_params = dict(parse.parse_qsl(url_parsed.query))
        connect_params.update(query_params)
        connect_params.update(kwargs)

        return cls(**connect_params)

    @staticmethod
    def unescape_string(value):
        if not isinstance(value, str):
            return value

        value = value.replace("\\0", "\0")
        value = value.replace("\\\\", "\\")
        value = value.replace("\\n", "\n")
        value = value.replace("\\r", "\r")
        value = value.replace("\\Z", "\032")
        value = value.replace('\\"', '"')
        value = value.replace("\\'", "'")

        return value

    def get_connection(self):
        if self.connect_pool is None:
            raise MysqlConnectionError("MySQL connection pool is not initialized or closed")
        conn = self.connect_pool.connection(shareable=False)
        try:
            cursor = conn.cursor()
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise
        return conn, cursor

    def close_connection(self, conn, cursor):
        # 必须先关闭 cursor（含 SSCursor 清理未读包），再释放连接回连接池
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def close(self):
        if self.connect_pool is not None:
            try:
                self.connect_pool.close()
            finally:
                self.connect_pool = None

    def size_of_connections(self):
        """当前活跃的连接数"""
        return self.connect_pool._connections

    def size_of_connect_pool(self):
        """池子里一共有多少连接"""
        return len(self.connect_pool._idle_cache)

    @auto_retry
    def find(self, sql, limit=0, to_json=False, conver_col=True):
        """
        @summary:
        无数据： 返回()
        有数据： 若limit == 1 则返回 (data1, data2)
                否则返回 ((data1, data2),)
        """
        conn, cursor = None, None
        try:
            conn, cursor = self.get_connection()
            cursor.execute(sql)

            if limit == 1:
                result = cursor.fetchone()
            elif limit > 1:
                result = cursor.fetchmany(limit)
            else:
                result = cursor.fetchall()

            if to_json and result:
                columns = [i[0] for i in cursor.description]

                def convert(col):
                    if isinstance(col, (datetime.date, datetime.time)):
                        return str(col)
                    elif isinstance(col, str) and (
                        col.startswith("{") or col.startswith("[")
                    ):
                        try:
                            return json.loads(col)
                        except Exception:
                            return col
                    else:
                        return col

                if limit == 1:
                    if conver_col:
                        result = [convert(col) for col in result]
                    result = dict(zip(columns, result))
                else:
                    if conver_col:
                        result = [[convert(col) for col in row] for row in result]
                    result = [dict(zip(columns, r)) for r in result]

            return result
        finally:
            self.close_connection(conn, cursor)

    def _execute_write(self, sql, datas=None):
        conn, cursor = None, None
        try:
            conn, cursor = self.get_connection()
            if datas is not None:
                affect_count = cursor.executemany(sql, datas)
            else:
                affect_count = cursor.execute(sql)
            conn.commit()
            return affect_count
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            self.close_connection(conn, cursor)

    @auto_retry
    def _add_with_retry(self, sql):
        return self._execute_write(sql)

    def add(self, sql, exception_callfunc=None):
        """
        Args:
            sql:
            exception_callfunc: 异常回调（仅在最终失败时触发）

        Returns: 添加行数
        """
        try:
            return self._add_with_retry(sql)
        except Exception as exc:
            if exception_callfunc:
                exception_callfunc(exc)
            raise

    def add_smart(self, table, data: Dict, **kwargs):
        """添加数据, 直接传递json格式的数据，不用拼sql"""
        sql = make_insert_sql(table, data, **kwargs)
        return self.add(sql)

    @auto_retry
    def add_batch(self, sql, datas: List[List]):
        """批量添加数据"""
        return self._execute_write(sql, datas=datas)

    def add_batch_smart(self, table, datas: List[Dict], **kwargs) -> int:
        """批量添加数据, 直接传递list格式的数据，不用拼sql"""
        sql, datas = make_batch_sql(table, datas, **kwargs)
        return self.add_batch(sql, datas)

    @auto_retry
    def update(self, sql) -> int:
        return self._execute_write(sql)

    def update_smart(self, table, data: Dict, condition) -> int:
        """更新, 不用拼sql"""
        sql = make_update_sql(table, data, condition)
        return self.update(sql)

    @auto_retry
    def delete(self, sql) -> int:
        """删除"""
        return self._execute_write(sql)

    @auto_retry
    def execute(self, sql) -> int:
        return self._execute_write(sql)
