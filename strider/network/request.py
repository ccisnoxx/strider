# -*- coding: utf-8 -*-
"""
Created on 2018-07-25 11:49:08
---------
@summary: 请求结构体
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

from collections.abc import Mapping
import copy
from dataclasses import dataclass
import hashlib
import json
import os
import re
import threading
import time
from typing import Any, List, Optional, Tuple

import strider.setting as setting
import strider.utils.tools as tools
from strider.core.serialization import (
    DeserializationError,
    SerializationError,
    clone_cookiejar,
    ensure_json_safe,
    extract_cookiejar,
    safe_dumps,
    safe_loads,
    select_cookies_for_url,
)
from strider.db.redisdb import RedisDB
from strider.network import user_agent
from strider.network.downloader.base import Downloader, RenderDownloader
from strider.network.downloader.errors import ProxyUnavailable
from strider.network.proxy_pool import BaseProxyPool
from strider.network.response import Response
from strider.utils.log import log
from strider.utils.redact import redact_mapping, redact_url


_VALID_FINGERPRINT_VERSIONS = frozenset({"v1", "v2"})


def _normalize_fp_version(version: Any) -> str:
    if not isinstance(version, str):
        raise ValueError(
            f"FingerprintPolicy.version must be a string, got {type(version).__name__}"
        )
    cleaned = version.strip()
    if cleaned not in _VALID_FINGERPRINT_VERSIONS:
        raise ValueError(
            f"Unsupported FingerprintPolicy.version {version!r}; "
            f"expected one of {sorted(_VALID_FINGERPRINT_VERSIONS)}"
        )
    return cleaned


@dataclass(frozen=True)
class FingerprintPolicy:
    """Configurable request deduplication fingerprint policy."""

    include_method: bool = True
    include_body: bool = True
    include_headers: Tuple[str, ...] = ()
    include_cookies: bool = False
    include_identity: Tuple[str, ...] = (
        "account_id",
        "region",
        "session_scope",
        "client_profile",
    )
    version: str = "v2"

    def __post_init__(self) -> None:
        object.__setattr__(self, "version", _normalize_fp_version(self.version))


def _canonicalize_fp_recursive(val: Any) -> str:
    """Produce a deterministic, type-preserving canonical string for fingerprint hashing."""
    if val is None:
        return "null"
    if isinstance(val, bool):
        return "bool:true" if val else "bool:false"
    if isinstance(val, int):
        return f"int:{val}"
    if isinstance(val, float):
        return f"float:{repr(val)}"
    if isinstance(val, str):
        return f"str:{json.dumps(val, ensure_ascii=False)}"
    if isinstance(val, (bytes, bytearray, memoryview)):
        digest = hashlib.sha256(bytes(val)).hexdigest()
        return f"bytes:{digest}"
    if isinstance(val, Mapping):
        items = sorted(
            ((_canonicalize_fp_recursive(k), _canonicalize_fp_recursive(v)) for k, v in val.items()),
            key=lambda kv: kv[0],
        )
        return "map:{" + ",".join(f"{k}:{v}" for k, v in items) + "}"
    if isinstance(val, (list, tuple)):
        return "seq:[" + ",".join(_canonicalize_fp_recursive(x) for x in val) + "]"
    if isinstance(val, (set, frozenset)):
        return "set:{" + ",".join(sorted(_canonicalize_fp_recursive(x) for x in val)) + "}"
    return f"obj:{type(val).__qualname__}:{repr(val)}"


def _canonicalize_fp_value(val: Any, *, kind: str = "generic") -> str:
    """Canonicalize a request body/parameter component according to wire semantics."""
    if kind == "json":
        try:
            dumped = json.dumps(
                val,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            return f"json:{dumped}"
        except (TypeError, ValueError):
            return f"json_fallback:{_canonicalize_fp_recursive(val)}"
    return _canonicalize_fp_recursive(val)


class Request:
    default_fingerprint_policy: FingerprintPolicy = FingerprintPolicy()
    user_agent_pool = user_agent
    proxies_pool: BaseProxyPool = None

    cache_db = None  # redis / pika
    cached_redis_key = None  # 缓存response的文件文件夹 response_cached:cached_redis_key:md5
    cached_expire_time = 1200  # 缓存过期时间

    # 下载器
    downloader: Downloader = None
    session_downloader: Downloader = None
    render_downloader: RenderDownloader = None
    _auto_downloader: Downloader = None
    _downloader_path: str = None
    _auto_session_downloader: Downloader = None
    _session_downloader_path: str = None
    _downloader_lock = threading.Lock()

    __REQUEST_ATTRS__ = {
        # "method",
        # "url",
        "params",
        "data",
        "headers",
        "cookies",
        "files",
        "auth",
        "timeout",
        "allow_redirects",
        "proxies",
        "proxy",
        "proxy_auth",
        "hooks",
        "stream",
        "verify",
        "cert",
        "json",
        "impersonate",
        "ja3",
        "akamai",
        "extra_fp",
        "http_version",
        "max_redirects",
        "default_headers",
        "referer",
        "accept_encoding",
        "multipart",
        "discard_cookies",
    }

    _DEFAULT_KEY_VALUE_ = dict(
        url="",
        method=None,
        retry_times=0,
        priority=300,
        parser_name=None,
        callback=None,
        filter_repeat=True,
        auto_request=True,
        request_sync=False,
        use_session=None,
        random_user_agent=True,
        download_midware=None,
        is_abandoned=False,
        render=False,
        render_time=0,
        make_absolute_links=None,
    )

    _CUSTOM_PROPERTIES_ = {
        "requests_kwargs",
        "custom_ua",
        "custom_proxies",
        "fingerprint_policy",
    }

    def __init__(
        self,
        url="",
        retry_times=0,
        priority=300,
        parser_name=None,
        callback=None,
        filter_repeat=True,
        auto_request=True,
        request_sync=False,
        use_session=None,
        random_user_agent=True,
        download_midware=None,
        is_abandoned=False,
        render=False,
        render_time=0,
        make_absolute_links=None,
        **kwargs,
    ):
        """
        @summary: Request参数
        ---------
        框架参数
        @param url: 待抓取url
        @param retry_times: 当前重试次数
        @param priority: 优先级 越小越优先 默认300
        @param parser_name: 回调函数所在的类名 默认为当前类
        @param callback: 回调函数 可以是函数 也可是函数名（如想跨类回调时，parser_name指定那个类名，callback指定那个类想回调的方法名即可）
        @param filter_repeat: 是否需要去重 (True/False) 当setting中的REQUEST_FILTER_ENABLE设置为True时该参数生效 默认True
        @param auto_request: 是否需要自动请求下载网页 默认是。设置为False时返回的response为空，需要自己去请求网页
        @param request_sync: 是否同步请求下载网页，默认异步。如果该请求url过期时间快，可设置为True，相当于yield的reqeust会立即响应，而不是去排队
        @param use_session: 是否使用session方式
        @param random_user_agent: 是否随机User-Agent (True/False) 当setting中的RANDOM_HEADERS设置为True时该参数生效 默认True
        @param download_midware: 下载中间件。默认为parser中的download_midware
        @param is_abandoned: 当发生异常时是否放弃重试 True/False. 默认False
        @param render: 是否用浏览器渲染
        @param render_time: 渲染时长，即打开网页等待指定时间后再获取源码
        @param make_absolute_links: 是否转成绝对连接，默认是
        --
        以下参数与requests参数使用方式一致
        @param method: 请求方式，如POST或GET，默认根据data值是否为空来判断
        @param params: 请求参数
        @param data: 请求body
        @param json: 请求json字符串，同 json.dumps(data)
        @param headers:
        @param cookies: 字典 或 CookieJar 对象
        @param files:
        @param auth:
        @param timeout: (浮点或元组)等待服务器数据的超时限制，是一个浮点数，或是一个(connect timeout, read timeout) 元组
        @param allow_redirects : Boolean. True 表示允许跟踪 POST/PUT/DELETE 方法的重定向
        @param proxies: 代理 {"http":"http://xxx", "https":"https://xxx"}
        @param verify: 为 True 时将会验证 SSL 证书
        @param stream: 如果为 False，将会立即下载响应内容
        @param cert:
        --
        @param **kwargs: 其他值: 如 Request(item=item) 则item可直接用 request.item 取出
        ---------
        @result:
        """

        self.url = url
        self.method = None
        self.retry_times = retry_times
        self.priority = priority
        self.parser_name = parser_name
        self.callback = callback
        self.filter_repeat = filter_repeat
        self.auto_request = auto_request
        self.request_sync = request_sync
        self.use_session = use_session
        self.random_user_agent = random_user_agent
        self.download_midware = download_midware
        self.is_abandoned = is_abandoned
        self.render = render
        self.render_time = render_time
        self.make_absolute_links = (
            make_absolute_links
            if make_absolute_links is not None
            else setting.MAKE_ABSOLUTE_LINKS
        )

        # 自定义属性，不参与序列化
        self.requests_kwargs = {}
        for key, value in kwargs.items():
            if key in self.__class__.__REQUEST_ATTRS__:  # 取requests参数
                self.requests_kwargs[key] = value

            self.__dict__[key] = value

        self.custom_ua = False
        self.custom_proxies = False
        if "fingerprint_policy" not in self.__dict__:
            self.fingerprint_policy = None

    def __repr__(self):
        try:
            return "<Request {}>".format(redact_url(self.url))
        except:
            return "<Request {}>".format(str(redact_mapping(self.to_dict))[:40])

    def __setattr__(self, key, value):
        """
        针对 request.xxx = xxx 的形式，更新reqeust及内部参数值
        @param key:
        @param value:
        @return:
        """
        self.__dict__[key] = value

        if key in self.__class__.__REQUEST_ATTRS__:
            self.requests_kwargs[key] = value

    # def __getattr__(self, item):
    #     try:
    #         return self.__dict__[item]
    #     except:
    #         raise AttributeError("Request has no attribute %s" % item)

    def __lt__(self, other):
        return self.priority < other.priority

    @property
    def _proxies_pool(self):
        if not self.__class__.proxies_pool:
            self.__class__.proxies_pool = tools.import_cls(setting.PROXY_POOL)()

        return self.__class__.proxies_pool

    @property
    def _downloader(self):
        cls = self.__class__
        with cls._downloader_lock:
            if cls.downloader is None or (
                cls.downloader is cls._auto_downloader
                and cls._downloader_path != setting.DOWNLOADER
            ):
                old_auto = None
                if (
                    cls._auto_downloader is not None
                    and cls.downloader is cls._auto_downloader
                ):
                    old_auto = cls._auto_downloader
                instance = tools.import_cls(setting.DOWNLOADER)()
                cls.downloader = instance
                cls._auto_downloader = instance
                cls._downloader_path = setting.DOWNLOADER
                if old_auto is not None:
                    try:
                        old_auto.close()
                    except Exception:
                        pass

            return cls.downloader

    @property
    def _session_downloader(self):
        cls = self.__class__
        with cls._downloader_lock:
            if cls.session_downloader is None or (
                cls.session_downloader is cls._auto_session_downloader
                and cls._session_downloader_path != setting.SESSION_DOWNLOADER
            ):
                old_auto = None
                if (
                    cls._auto_session_downloader is not None
                    and cls.session_downloader is cls._auto_session_downloader
                ):
                    old_auto = cls._auto_session_downloader
                instance = tools.import_cls(setting.SESSION_DOWNLOADER)()
                cls.session_downloader = instance
                cls._auto_session_downloader = instance
                cls._session_downloader_path = setting.SESSION_DOWNLOADER
                if old_auto is not None:
                    try:
                        old_auto.close()
                    except Exception:
                        pass

            return cls.session_downloader

    @property
    def _render_downloader(self):
        cls = self.__class__
        with cls._downloader_lock:
            if not cls.render_downloader:
                try:
                    cls.render_downloader = tools.import_cls(
                        setting.RENDER_DOWNLOADER
                    )()
                except (AttributeError, ImportError, ModuleNotFoundError) as exc:
                    msg = '当前是渲染模式，请安装 pip install "strider[render]"'
                    log.error(msg)
                    raise ImportError(msg) from exc

            return cls.render_downloader

    @property
    def to_dict(self):
        request_dict = {}

        callback_val = (
            getattr(self.callback, "__name__")
            if callable(self.callback)
            else self.callback
        )

        if isinstance(self.download_midware, (tuple, list)):
            midware_val = [
                getattr(download_midware, "__name__")
                if callable(download_midware)
                and download_midware.__class__.__name__ == "method"
                else download_midware
                for download_midware in self.download_midware
            ]
        else:
            midware_val = (
                getattr(self.download_midware, "__name__")
                if callable(self.download_midware)
                and self.download_midware.__class__.__name__ == "method"
                else self.download_midware
            )

        for key, value in self.__dict__.items():
            if key == "callback":
                value = callback_val
            elif key == "download_midware":
                value = midware_val

            if (
                key in self.__class__._DEFAULT_KEY_VALUE_
                and self.__class__._DEFAULT_KEY_VALUE_.get(key) == value
                or key in self.__class__._CUSTOM_PROPERTIES_
            ):
                continue

            if value is not None:
                jar = extract_cookiejar(value)
                if jar is not None:
                    value = select_cookies_for_url(jar, self.__dict__.get("url", ""))
                elif hasattr(value, "get_dict") and callable(value.get_dict):
                    value = value.get_dict()
                value = ensure_json_safe(value, path=key)

            request_dict[key] = value

        return request_dict

    @property
    def callback_name(self):
        return (
            getattr(self.callback, "__name__")
            if callable(self.callback)
            else self.callback
        )

    def make_requests_kwargs(
        self,
        *,
        apply_transport_defaults: bool = True,
        proxy_timeout=None,
        stop_event=None,
    ):
        """
        处理参数
        """
        if apply_transport_defaults:
            # 设置超时默认时间
            self.requests_kwargs.setdefault(
                "timeout", setting.REQUEST_TIMEOUT
            )  # connect=22 read=22

            # 设置stream
            # 默认情况下，当你进行网络请求后，响应体会立即被下载。
            # stream=True是，调用Response.content 才会下载响应体，默认只返回header。
            # 缺点： stream 设为 True，Requests 无法将连接释放回连接池，除非消耗了所有的数据，或者调用了 Response.close。 这样会带来连接效率低下的问题。
            self.requests_kwargs.setdefault("stream", True)

            # 默认开启 TLS 证书验证（自签名证书可传 CA bundle 路径或显式 verify=False）
            self.requests_kwargs.setdefault("verify", True)

        # 设置请求方法
        method = self.__dict__.get("method")
        if not method:
            if any(
                k in self.requests_kwargs for k in ("data", "json", "files", "multipart")
            ):
                method = "POST"
            else:
                method = "GET"
        self.method = method

        if apply_transport_defaults:
            # 设置user—agent
            raw_headers = self.requests_kwargs.get("headers")
            headers = dict(raw_headers) if raw_headers else {}
            if not any(k.lower() == "user-agent" for k in headers):
                if self.random_user_agent and setting.RANDOM_HEADERS:
                    # 随机user—agent
                    ua = self.__class__.user_agent_pool.get(setting.USER_AGENT_TYPE)
                    headers["User-Agent"] = ua
                    self.requests_kwargs["headers"] = headers
                else:
                    # 使用默认的user—agent
                    headers["User-Agent"] = setting.DEFAULT_USERAGENT
                    self.requests_kwargs["headers"] = headers
            else:
                self.custom_ua = True

        # 代理
        proxies = self.requests_kwargs.get("proxies", -1)
        has_single_proxy = bool(self.requests_kwargs.get("proxy"))
        if (
            proxies == -1
            and not has_single_proxy
            and setting.PROXY_ENABLE
            and setting.PROXY_EXTRACT_API
        ):
            timeout_sec = (
                float(proxy_timeout)
                if proxy_timeout is not None
                else float(getattr(setting, "PROXY_EXTRACT_TIMEOUT", 30.0))
            )
            retry_interval = max(
                0.01, float(getattr(setting, "PROXY_RETRY_INTERVAL", 0.2))
            )
            deadline = time.monotonic() + max(0.0, timeout_sec)
            backoff = min(0.05, retry_interval)
            while True:
                if stop_event is not None and stop_event.is_set():
                    raise ProxyUnavailable("Proxy acquisition cancelled by stop_event")
                proxies = self._proxies_pool.get_proxy()
                if proxies:
                    self.requests_kwargs.update(proxies=proxies)
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ProxyUnavailable(
                        f"No proxy available within {timeout_sec:.2f}s"
                    )
                log.debug("暂无可用代理 ...")
                wait_sec = min(backoff, remaining)
                if stop_event is not None:
                    if stop_event.wait(wait_sec):
                        raise ProxyUnavailable(
                            "Proxy acquisition cancelled by stop_event"
                        )
                else:
                    time.sleep(wait_sec)
                backoff = min(retry_interval, backoff * 2.0)
        else:
            self.custom_proxies = True

    def _resolve_downloader(self, downloader=None):
        if downloader is not None:
            return downloader

        # self.use_session 优先级高
        use_session = (
            setting.USE_SESSION if self.use_session is None else self.use_session
        )
        if self.render:
            return self._render_downloader
        if use_session:
            return self._session_downloader
        return self._downloader

    def get_response(self, save_cached=False, downloader=None, stop_event=None):
        """
        获取带有selector功能的response
        @param save_cached: 保存缓存 方便调试时不用每次都重新下载
        @param downloader: 可选注入的 Downloader 实例（如 ParserControl 线程独占实例）
        @return:
        """
        active_downloader = self._resolve_downloader(downloader=downloader)
        manages_defaults = getattr(
            active_downloader, "manages_transport_defaults", False
        )
        self.make_requests_kwargs(
            apply_transport_defaults=not manages_defaults,
            stop_event=stop_event,
        )

        log.debug(
            """
                -------------- %srequest for ----------------
                url  = %s
                method = %s
                args = %s
                """
            % (
                ""
                if not self.parser_name
                else "%s.%s "
                % (
                    self.parser_name,
                    (
                        self.callback
                        and callable(self.callback)
                        and getattr(self.callback, "__name__")
                        or self.callback
                    )
                    or "parse",
                ),
                redact_url(self.url),
                self.method,
                redact_mapping(self.requests_kwargs),
            )
        )

        # def hooks(response, *args, **kwargs):
        #     print(response.url)
        #
        # self.requests_kwargs.update(hooks={'response': hooks})

        response = active_downloader.download(self)

        response.make_absolute_links = self.make_absolute_links

        if save_cached:
            self.save_cached(response, expire_time=self.__class__.cached_expire_time)

        return response

    def get_params(self):
        return self.requests_kwargs.get("params")

    def get_proxies(self) -> dict:
        """

        Returns: {"https": "https://ip:port", "http": "http://ip:port"}

        """
        return self.requests_kwargs.get("proxies")

    def get_proxy(self) -> str:
        """

        Returns: ip:port

        """
        single_proxy = self.requests_kwargs.get("proxy")
        if single_proxy:
            return re.sub("http.*?//", "", str(single_proxy))
        proxies = self.get_proxies()
        if proxies:
            return re.sub(
                "http.*?//", "", proxies.get("http", "") or proxies.get("https", "")
            )

    def del_proxy(self):
        proxy = self.get_proxy()
        if proxy:
            self._proxies_pool.del_proxy(proxy)
            self.requests_kwargs.pop("proxies", None)
            self.requests_kwargs.pop("proxy", None)

    def get_headers(self) -> dict:
        return self.requests_kwargs.get("headers", {})

    def get_user_agent(self) -> str:
        return self.get_headers().get("user_agent") or self.get_headers().get(
            "User-Agent"
        )

    def get_cookies(self) -> dict:
        cookies = self.requests_kwargs.get("cookies")
        if cookies:
            jar = extract_cookiejar(cookies)
            if jar is not None:
                cookies = select_cookies_for_url(jar, self.__dict__.get("url", ""))
            elif hasattr(cookies, "get_dict") and callable(cookies.get_dict):
                cookies = cookies.get_dict()

        if not cookies:
            cookie_str = self.get_headers().get("Cookie") or self.get_headers().get(
                "cookie"
            )
            if cookie_str:
                cookies = tools.get_cookies_from_str(cookie_str)
        return cookies

    def compute_fingerprint(
        self, policy: Optional[FingerprintPolicy] = None
    ) -> str:
        """Compute request deduplication fingerprint according to FingerprintPolicy."""
        active_policy = (
            policy
            or self.__dict__.get("fingerprint_policy")
            or self.__class__.default_fingerprint_policy
        )
        fp_version = _normalize_fp_version(getattr(active_policy, "version", "v2"))
        url = self.__dict__.get("url", "")
        url = tools.canonicalize_url(url)
        args: List[Any]

        if fp_version == "v1":
            args = [url]
            if active_policy.include_method:
                method = self.__dict__.get("method")
                if not method:
                    method = (
                        "POST"
                        if any(
                            k in self.requests_kwargs
                            for k in ("data", "json", "files", "multipart")
                        )
                        else "GET"
                    )
                args.append(("method", str(method).upper()))

            if self.requests_kwargs.get("params"):
                args.append(("params", self.requests_kwargs.get("params")))

            if active_policy.include_body:
                for arg in ("data", "files", "multipart", "auth", "cert", "json"):
                    if self.requests_kwargs.get(arg):
                        args.append((arg, self.requests_kwargs.get(arg)))

            if active_policy.include_headers:
                headers = self.get_headers() or {}
                lower_map = {str(k).lower(): v for k, v in headers.items()}
                selected_headers = []
                for h_name in sorted(h.lower() for h in active_policy.include_headers):
                    if h_name in lower_map and lower_map[h_name] is not None:
                        selected_headers.append((h_name, lower_map[h_name]))
                if selected_headers:
                    args.append(("headers", selected_headers))

            if active_policy.include_cookies:
                cookies = self.get_cookies()
                if cookies:
                    args.append(("cookies", sorted(cookies.items())))

            if active_policy.include_identity:
                identity_vals = []
                for attr in sorted(active_policy.include_identity):
                    val = self.__dict__.get(attr)
                    if val is not None:
                        identity_vals.append((attr, val))
                if identity_vals:
                    args.append(("identity", identity_vals))

            return tools.get_md5(*args)

        args = [("fp_version", fp_version), url]

        if active_policy.include_method:
            method = self.__dict__.get("method")
            if not method:
                method = (
                    "POST"
                    if any(
                        self.requests_kwargs.get(k) is not None
                        for k in ("data", "json", "files", "multipart")
                    )
                    else "GET"
                )
            args.append(("method", str(method).upper()))

        params_val = self.requests_kwargs.get("params")
        if params_val is not None and params_val not in ({}, [], (), ""):
            args.append(("params", _canonicalize_fp_value(params_val, kind="params")))

        if active_policy.include_body:
            for arg in ("data", "files", "multipart", "auth", "cert", "json"):
                if arg in self.requests_kwargs and self.requests_kwargs[arg] is not None:
                    args.append(
                        (
                            arg,
                            _canonicalize_fp_value(
                                self.requests_kwargs[arg],
                                kind="json" if arg == "json" else "generic",
                            ),
                        )
                    )

        if active_policy.include_headers:
            headers = self.get_headers() or {}
            lower_map = {str(k).lower(): v for k, v in headers.items()}
            selected_headers = []
            for h_name in sorted(h.lower() for h in active_policy.include_headers):
                if h_name in lower_map and lower_map[h_name] is not None:
                    selected_headers.append(
                        (h_name, _canonicalize_fp_value(lower_map[h_name]))
                    )
            if selected_headers:
                args.append(("headers", selected_headers))

        if active_policy.include_cookies:
            cookies = self.get_cookies()
            if cookies:
                args.append(
                    (
                        "cookies",
                        sorted(
                            (str(k), _canonicalize_fp_value(v))
                            for k, v in cookies.items()
                        ),
                    )
                )

        if active_policy.include_identity:
            identity_vals = []
            for attr in sorted(active_policy.include_identity):
                val = self.__dict__.get(attr)
                if val is not None:
                    identity_vals.append((attr, _canonicalize_fp_value(val)))
            if identity_vals:
                args.append(("identity", identity_vals))

        return tools.get_md5(*args)

    @property
    def fingerprint(self):
        """
        request唯一表识
        @return:
        """
        return self.compute_fingerprint()

    @property
    def _cache_db(self):
        if not self.__class__.cache_db:
            self.__class__.cache_db = RedisDB()  # .from_url(setting.pika_spider_1_uri)

        return self.__class__.cache_db

    @property
    def _cached_redis_key(self):
        if self.__class__.cached_redis_key:
            return (
                f"response_cached:{self.__class__.cached_redis_key}:{self.fingerprint}"
            )
        else:
            return f"response_cached:test:{self.fingerprint}"

    def save_cached(self, response, expire_time=1200):
        """
        使用redis保存response 用于调试 不用每回都下载
        @param response:
        @param expire_time: 过期时间
        @return:
        """
        payload = safe_dumps(response.to_dict, allow_bytes_envelope=True)
        self._cache_db.strset(self._cached_redis_key, payload, ex=expire_time)

    def get_response_from_cached(self, save_cached=True, downloader=None):
        """
        从缓存中获取response
        注意：
            属性值为空：
                -raw ： urllib3.response.HTTPResponse
                -connection：requests.adapters.HTTPAdapter
                -history

            属性含义改变：
                - request 由requests 改为Request
        @param: save_cached 当无缓存 直接下载 下载完是否保存缓存
        @return:
        """
        response_dict = self._cache_db.strget(self._cached_redis_key)
        if not response_dict:
            log.info("无response缓存  重新下载")
            response_obj = self.get_response(
                save_cached=save_cached, downloader=downloader
            )
        else:
            response_dict = safe_loads(response_dict, restore_bytes=True)
            response_obj = Response.from_dict(response_dict)
        return response_obj

    def del_response_cached(self):
        self._cache_db.clear(self._cached_redis_key)

    @classmethod
    def from_dict(cls, request_dict):
        data = dict(request_dict)
        for key, value in data.items():
            if isinstance(value, bytes):
                raise DeserializationError(
                    f"Pickle/bytes payloads are disabled for field {key!r}; use JSON Schema"
                )

        return cls(**data)

    def copy(self):
        data = copy.deepcopy(self.to_dict)
        data.pop("request_id", None)
        copied = self.__class__.from_dict(data)
        raw_jar = extract_cookiejar(self.requests_kwargs.get("cookies"))
        if raw_jar is not None:
            copied.requests_kwargs["cookies"] = clone_cookiejar(raw_jar)
        if self.__dict__.get("fingerprint_policy") is not None:
            copied.fingerprint_policy = self.__dict__["fingerprint_policy"]
        return copied
