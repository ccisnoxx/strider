# -*- coding: utf-8 -*-
"""
curl_cffi HTTP downloader compatible with Strider's Downloader interface.

Key guarantees:
- Per-thread exclusive curl_cffi.Session instances with LRU eviction & close().
- Session isolation by business & transport context (site, scope, account, proxy,
  client_profile, region, TLS/fingerprint settings).
- Safe transport defaults: verify=True, stream=False, trust_env=False, retry=0.
- Strict option whitelist: unsupported options (e.g. requests hooks) raise
  UnsupportedTransportOption rather than failing silently.
- Fingerprint consistency: when impersonate is active, Strider does not inject a
  mismatched random/legacy User-Agent unless the caller explicitly provided one.
- Automatic conversion of Requests-style `files` dicts to `curl_cffi.CurlMime`
  with deterministic cleanup.
"""

from collections import OrderedDict, namedtuple
from collections.abc import Mapping
import threading
import weakref
from typing import Any, Callable, Dict, Optional
from urllib.parse import urlparse

import strider.setting as setting
from strider.core.serialization import (
    extract_cookiejar,
    filter_cookiejar_for_url,
)
from strider.network.downloader.base import Downloader
from strider.network.downloader.errors import (
    ConnectionError as TransportConnectionError,
    ConnectTimeout,
    DnsError,
    HTTPError,
    InvalidRequestError,
    ProtocolError,
    ProxyError,
    ReadTimeout,
    TlsError,
    TransportError,
    UnsupportedTransportOption,
)
from strider.network.response import Response

SessionKey = namedtuple(
    "SessionKey",
    [
        "site_id",
        "session_scope",
        "account_id",
        "proxy_key",
        "proxy_auth_key",
        "client_profile",
        "region",
        "verify_key",
        "cert_key",
        "fingerprint_key",
        "http_version",
        "default_headers",
    ],
)

FLOATING_IMPERSONATE_ALIASES = frozenset(
    {
        "chrome",
        "chrome_android",
        "safari",
        "safari_ios",
        "safari_beta",
        "safari_ios_beta",
        "edge",
        "firefox",
        "tor",
    }
)

SUPPORTED_REQUEST_OPTIONS = frozenset(
    {
        "params",
        "data",
        "json",
        "headers",
        "cookies",
        "files",
        "auth",
        "timeout",
        "allow_redirects",
        "max_redirects",
        "proxies",
        "proxy",
        "proxy_auth",
        "stream",
        "verify",
        "cert",
        "impersonate",
        "ja3",
        "akamai",
        "extra_fp",
        "http_version",
        "default_headers",
        "referer",
        "accept_encoding",
        "multipart",
        "discard_cookies",
    }
)

SUPPORTED_CURL_CFFI_CONFIG_KEYS = frozenset(
    {
        "impersonate",
        "verify",
        "trust_env",
        "default_headers",
        "retry",
        "max_sessions",
        "allow_floating_impersonate",
        "http_version",
        "ja3",
        "akamai",
        "extra_fp",
        "allow_redirects",
        "max_redirects",
        "proxies",
        "proxy",
        "proxy_auth",
        "cert",
        "timeout",
        "random_headers",
        "user_agent_type",
        "default_useragent",
    }
)


def _load_curl_cffi():
    try:
        from curl_cffi import CurlMime, Session
        from curl_cffi.requests import exceptions as curl_exceptions
    except ImportError as exc:
        raise ImportError(
            "curl_cffi is required for CurlCffiDownloader. "
            "Install it with: pip install 'curl_cffi>=0.14.0' (Python 3.10+)."
        ) from exc
    return Session, CurlMime, curl_exceptions


def _freeze_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool, bytes)):
        return value
    if isinstance(value, Mapping):
        return tuple(sorted((str(k), _freeze_value(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_value(v) for v in value)
    if isinstance(value, (set, frozenset)):
        return tuple(sorted(_freeze_value(v) for v in value))
    return repr(value)


def _extract_site_id(url: str) -> str:
    parsed = urlparse(url or "")
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}"
    return parsed.netloc.lower() or ""


def _normalize_proxies(proxy: Optional[str], proxies: Optional[Mapping]):
    """
    Normalize proxy / proxies into (proxy_str, proxies_dict, proxy_key).
    When http and https point to the exact same proxy URL, collapse to `proxy`.
    """
    if proxy is not None:
        proxy_str = str(proxy)
        return proxy_str, None, proxy_str

    if not proxies:
        return None, None, None

    if not isinstance(proxies, Mapping):
        raise InvalidRequestError(f"proxies must be a mapping, got {type(proxies).__name__}")

    cleaned = {str(k).lower(): str(v) for k, v in proxies.items() if v}
    if not cleaned:
        return None, None, None

    unique_values = set(cleaned.values())
    if (
        len(unique_values) == 1
        and set(cleaned.keys()).issubset({"http", "https", "all"})
        and ("all" in cleaned or {"http", "https"}.issubset(cleaned.keys()))
    ):
        single = next(iter(unique_values))
        return single, None, single

    return None, cleaned, tuple(sorted(cleaned.items()))


def _normalize_cookies(cookies: Any, *, url: Optional[str] = None):
    if cookies is None:
        return None
    jar = extract_cookiejar(cookies)
    if jar is not None:
        return filter_cookiejar_for_url(jar, url, normalize_for_curl=True)
    if hasattr(cookies, "get_dict") and callable(cookies.get_dict):
        return cookies.get_dict()
    if isinstance(cookies, Mapping):
        return dict(cookies)
    return cookies


def _read_part_bytes(content: Any) -> bytes:
    if isinstance(content, (bytes, bytearray)):
        return bytes(content)
    if isinstance(content, str):
        return content.encode("utf-8")
    if hasattr(content, "read") and callable(content.read):
        data = content.read()
        if isinstance(data, str):
            return data.encode("utf-8")
        return bytes(data)
    raise InvalidRequestError(
        f"Unsupported file content type for multipart upload: {type(content).__name__}"
    )


def _build_curl_mime(curl_mime_cls, files: Any, data: Any = None):
    """Convert Requests-style `files` (and optional form `data`) into CurlMime."""
    mime = curl_mime_cls()
    try:
        if data is not None:
            if isinstance(data, Mapping):
                data_items = data.items()
            elif isinstance(data, (list, tuple)):
                data_items = data
            else:
                raise InvalidRequestError(
                    f"Unsupported `data` type with multipart `files`: {type(data).__name__}"
                )
            for item in data_items:
                if not isinstance(item, tuple) or len(item) != 2:
                    raise InvalidRequestError(
                        "Sequence `data` with multipart `files` must contain (key, value) pairs"
                    )
                key, value = item
                if isinstance(value, (list, tuple)):
                    for sub in value:
                        if sub is None:
                            continue
                        part_bytes = (
                            _read_part_bytes(sub)
                            if isinstance(sub, (bytes, bytearray, str))
                            else _read_part_bytes(str(sub))
                        )
                        mime.addpart(name=str(key), data=part_bytes)
                elif value is not None:
                    part_bytes = (
                        _read_part_bytes(value)
                        if isinstance(value, (bytes, bytearray, str))
                        else _read_part_bytes(str(value))
                    )
                    mime.addpart(name=str(key), data=part_bytes)

        items = files.items() if isinstance(files, Mapping) else files
        for field_name, file_spec in items:
            filename = None
            content_type = None
            if isinstance(file_spec, tuple):
                if len(file_spec) == 2:
                    filename, file_obj = file_spec
                elif len(file_spec) == 3:
                    filename, file_obj, content_type = file_spec
                elif len(file_spec) == 4:
                    filename, file_obj, content_type, custom_headers = file_spec
                    if custom_headers:
                        raise UnsupportedTransportOption(
                            "files_headers",
                            "Per-part custom headers in `files` are not supported by CurlMime",
                        )
                else:
                    raise InvalidRequestError(
                        f"Invalid `files` tuple length ({len(file_spec)}) for field {field_name!r}"
                    )
            else:
                file_obj = file_spec
                filename = getattr(file_obj, "name", None)
                if isinstance(filename, str):
                    filename = filename.rsplit("/", 1)[-1].rsplit("\\", 1)[-1]
                else:
                    filename = str(field_name)

            part_kwargs = {
                "name": str(field_name),
                "data": _read_part_bytes(file_obj),
            }
            if filename:
                part_kwargs["filename"] = str(filename)
            if content_type:
                part_kwargs["content_type"] = str(content_type)
            mime.addpart(**part_kwargs)
    except Exception:
        mime.close()
        raise

    return mime


def map_curl_cffi_error(exc: Exception, curl_exceptions=None) -> TransportError:
    """Translate a curl_cffi exception into Strider's TransportError hierarchy."""
    if isinstance(exc, TransportError):
        return exc

    if curl_exceptions is None:
        try:
            from curl_cffi.requests import exceptions as curl_exceptions
        except ImportError:
            return TransportError(str(exc))

    code = getattr(exc, "code", None)
    msg = str(exc)

    def _is(name: str) -> bool:
        cls = getattr(curl_exceptions, name, None)
        return cls is not None and isinstance(exc, cls)

    if _is("DNSError"):
        return DnsError(msg, code=code)
    if _is("ProxyError"):
        return ProxyError(msg, code=code)
    if _is("CertificateVerifyError") or _is("SSLError"):
        return TlsError(msg, code=code)
    if _is("ConnectTimeout"):
        return ConnectTimeout(msg, code=code)
    if _is("ReadTimeout") or _is("Timeout"):
        return ReadTimeout(msg, code=code)
    if any(
        _is(n)
        for n in (
            "InvalidProxyURL",
            "InvalidURL",
            "InvalidSchema",
            "MissingSchema",
            "InvalidHeader",
            "ImpersonateError",
            "URLRequired",
        )
    ):
        return InvalidRequestError(msg, code=code)
    if any(
        _is(n)
        for n in (
            "TooManyRedirects",
            "ChunkedEncodingError",
            "ContentDecodingError",
            "IncompleteRead",
            "UnrewindableBodyError",
        )
    ):
        return ProtocolError(msg, code=code)
    if _is("HTTPError"):
        return HTTPError(msg, code=code)
    if _is("ConnectionError"):
        return TransportConnectionError(msg, code=code)

    return TransportError(msg, code=code)


class _ThreadSessionHolder:
    __slots__ = ("epoch", "sessions", "__weakref__")

    def __init__(self, epoch: int):
        self.epoch = epoch
        self.sessions: OrderedDict = OrderedDict()


def _cleanup_thread_sessions(
    sessions_dict: OrderedDict,
    all_sessions: Dict[int, Any],
    lock: Any,
):
    with lock:
        to_close = []
        for sess in list(sessions_dict.values()):
            if all_sessions.pop(id(sess), None) is not None:
                to_close.append(sess)
        sessions_dict.clear()
    for sess in to_close:
        try:
            sess.close()
        except Exception:
            pass


class CurlCffiDownloader(Downloader):
    """
    Synchronous curl_cffi downloader with per-thread Session pools and LRU eviction.

    By default (`persist_cookies=False`), cookies returned by servers are exposed on
    `Response.cookies` but discarded from the pooled Session (`discard_cookies=True`)
    to match stateless `RequestsDownloader` isolation while keeping connection reuse.
    Use `CurlCffiSessionDownloader` (or `use_session=True` / `session_scope` /
    `account_id`) when cookie persistence within an isolated session is desired.
    """

    manages_transport_defaults: bool = True
    default_persist_cookies: bool = False

    def __init__(
        self,
        config: Optional[Dict[str, Any]] = None,
        *,
        persist_cookies: Optional[bool] = None,
        max_sessions: Optional[int] = None,
        session_factory: Optional[Callable[..., Any]] = None,
        curl_mime_cls: Optional[Any] = None,
        use_global_setting: bool = True,
    ):
        self._use_global_setting = bool(use_global_setting)
        base_cfg = (
            dict(getattr(setting, "CURL_CFFI", {}) or {})
            if self._use_global_setting
            else {}
        )
        if config:
            base_cfg.update(config)

        unknown_cfg = sorted(set(base_cfg.keys()) - SUPPORTED_CURL_CFFI_CONFIG_KEYS)
        if unknown_cfg:
            raise UnsupportedTransportOption(
                unknown_cfg[0],
                f"Unsupported CURL_CFFI config option(s): {', '.join(repr(k) for k in unknown_cfg)}",
            )

        retry_cfg = base_cfg.get("retry", 0)
        if retry_cfg not in (0, None, False):
            raise UnsupportedTransportOption(
                "retry",
                "curl_cffi internal retries must be 0; manage retries at the Strider layer",
            )

        resolved_max = (
            max_sessions
            if max_sessions is not None
            else int(base_cfg.get("max_sessions", 64))
        )
        if resolved_max < 1:
            raise ValueError("max_sessions must be >= 1")

        self.config = base_cfg
        self.persist_cookies = (
            self.default_persist_cookies
            if persist_cookies is None
            else bool(persist_cookies)
        )
        self.max_sessions = resolved_max
        self._session_factory = session_factory
        self._curl_mime_cls = curl_mime_cls
        self._curl_exceptions = None

        self._local = threading.local()
        self._lock = threading.RLock()
        self._epoch = 0
        self._all_sessions: Dict[int, Any] = {}
        self.worker_context = None

    def open(self, context=None) -> None:
        self.worker_context = context

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def _ensure_curl_cffi(self):
        if self._session_factory is None or self._curl_mime_cls is None:
            session_cls, mime_cls, exceptions_mod = _load_curl_cffi()
            if self._session_factory is None:
                self._session_factory = session_cls
            if self._curl_mime_cls is None:
                self._curl_mime_cls = mime_cls
            self._curl_exceptions = exceptions_mod
        elif self._curl_exceptions is None:
            try:
                from curl_cffi.requests import exceptions as exceptions_mod

                self._curl_exceptions = exceptions_mod
            except ImportError:
                self._curl_exceptions = None

    def _get_thread_holder(self) -> _ThreadSessionHolder:
        with self._lock:
            current_epoch = self._epoch
        holder = getattr(self._local, "holder", None)
        if holder is None or holder.epoch != current_epoch:
            holder = _ThreadSessionHolder(current_epoch)
            weakref.finalize(
                holder,
                _cleanup_thread_sessions,
                holder.sessions,
                self._all_sessions,
                self._lock,
            )
            self._local.holder = holder
        return holder

    def _get_thread_sessions(self) -> OrderedDict:
        return self._get_thread_holder().sessions

    @property
    def active_session_count(self) -> int:
        with self._lock:
            return len(self._all_sessions)

    def _validate_impersonate(self, impersonate: Any):
        if (
            isinstance(impersonate, str)
            and impersonate.lower() in FLOATING_IMPERSONATE_ALIASES
            and not self.config.get("allow_floating_impersonate", False)
        ):
            raise InvalidRequestError(
                f"Floating impersonate alias {impersonate!r} is disabled; "
                "pin an explicit target (e.g. 'chrome152') or set "
                "CURL_CFFI['allow_floating_impersonate'] = True."
            )

    def _resolve_profile(self, request, req_kwargs: Mapping) -> Any:
        profile = (
            getattr(request, "client_profile", None)
            or req_kwargs.get("impersonate")
            or self.config.get("impersonate")
        )
        self._validate_impersonate(profile)
        return profile

    def build_session_key_and_options(self, request):
        req_kwargs = dict(getattr(request, "requests_kwargs", None) or {})

        for key in req_kwargs:
            if key not in SUPPORTED_REQUEST_OPTIONS:
                raise UnsupportedTransportOption(key)

        profile = self._resolve_profile(request, req_kwargs)
        ja3 = req_kwargs.get("ja3", self.config.get("ja3"))
        akamai = req_kwargs.get("akamai", self.config.get("akamai"))
        extra_fp = req_kwargs.get("extra_fp", self.config.get("extra_fp"))
        http_version = req_kwargs.get("http_version", self.config.get("http_version"))

        verify = req_kwargs.get("verify", self.config.get("verify", True))
        cert = req_kwargs.get("cert", self.config.get("cert"))
        default_headers = req_kwargs.get(
            "default_headers", self.config.get("default_headers", True)
        )
        stream = bool(req_kwargs.get("stream", False))

        if "proxy" in req_kwargs or "proxies" in req_kwargs:
            raw_proxy = req_kwargs.get("proxy")
            raw_proxies = req_kwargs.get("proxies")
        else:
            raw_proxy = self.config.get("proxy")
            raw_proxies = self.config.get("proxies")
        proxy, proxies, proxy_key = _normalize_proxies(raw_proxy, raw_proxies)
        explicit_proxy_key = getattr(request, "proxy_key", None)
        if explicit_proxy_key is not None:
            proxy_key = explicit_proxy_key

        proxy_auth = req_kwargs.get("proxy_auth", self.config.get("proxy_auth"))

        # Headers copy & fingerprint-consistent User-Agent handling
        raw_headers = req_kwargs.get("headers")
        headers = dict(raw_headers) if raw_headers else {}
        has_ua = any(k.lower() == "user-agent" for k in headers)
        if has_ua:
            request.custom_ua = True
        elif not (profile and default_headers):
            random_headers_enabled = self.config.get(
                "random_headers",
                setting.RANDOM_HEADERS if self._use_global_setting else True,
            )
            user_agent_type = self.config.get(
                "user_agent_type",
                setting.USER_AGENT_TYPE if self._use_global_setting else "chrome",
            )
            default_ua = self.config.get(
                "default_useragent",
                setting.DEFAULT_USERAGENT if self._use_global_setting else "",
            )
            if getattr(request, "random_user_agent", True) and random_headers_enabled:
                headers["User-Agent"] = request.__class__.user_agent_pool.get(
                    user_agent_type
                )
            elif default_ua:
                headers["User-Agent"] = default_ua

        session_scope = getattr(request, "session_scope", None)
        account_id = getattr(request, "account_id", None)
        site_id = getattr(request, "site_id", None) or _extract_site_id(request.url)
        region = getattr(request, "region", None)

        if "discard_cookies" in req_kwargs:
            discard_cookies = bool(req_kwargs["discard_cookies"])
        else:
            wants_session = (
                self.persist_cookies
                or getattr(request, "use_session", None) is True
                or session_scope is not None
                or account_id is not None
            )
            discard_cookies = not wants_session

        session_key = SessionKey(
            site_id=site_id,
            session_scope=session_scope,
            account_id=account_id,
            proxy_key=proxy_key,
            proxy_auth_key=_freeze_value(proxy_auth),
            client_profile=_freeze_value(profile),
            region=region,
            verify_key=_freeze_value(verify),
            cert_key=_freeze_value(cert),
            fingerprint_key=_freeze_value((ja3, akamai, extra_fp)),
            http_version=_freeze_value(http_version),
            default_headers=bool(default_headers),
        )

        session_kwargs: Dict[str, Any] = {
            "verify": verify,
            "trust_env": bool(self.config.get("trust_env", False)),
            "default_headers": bool(default_headers),
            "retry": 0,
        }
        if profile is not None:
            session_kwargs["impersonate"] = profile
        if ja3 is not None:
            session_kwargs["ja3"] = ja3
        if akamai is not None:
            session_kwargs["akamai"] = akamai
        if extra_fp is not None:
            session_kwargs["extra_fp"] = extra_fp
        if http_version is not None:
            session_kwargs["http_version"] = http_version
        if cert is not None:
            session_kwargs["cert"] = cert
        if proxy is not None:
            session_kwargs["proxy"] = proxy
        elif proxies is not None:
            session_kwargs["proxies"] = proxies
        if proxy_auth is not None:
            session_kwargs["proxy_auth"] = proxy_auth

        default_timeout = self.config.get(
            "timeout", setting.REQUEST_TIMEOUT if self._use_global_setting else 22
        )
        request_options: Dict[str, Any] = {
            "timeout": req_kwargs.get("timeout", default_timeout),
            "allow_redirects": req_kwargs.get(
                "allow_redirects", self.config.get("allow_redirects", True)
            ),
            "max_redirects": req_kwargs.get(
                "max_redirects", self.config.get("max_redirects", 30)
            ),
            "stream": stream,
            "verify": verify,
            "discard_cookies": discard_cookies,
        }

        if headers:
            request_options["headers"] = headers
        if "params" in req_kwargs and req_kwargs["params"] is not None:
            request_options["params"] = req_kwargs["params"]
        if "data" in req_kwargs and req_kwargs["data"] is not None:
            request_options["data"] = req_kwargs["data"]
        if "json" in req_kwargs and req_kwargs["json"] is not None:
            request_options["json"] = req_kwargs["json"]
        if "cookies" in req_kwargs and req_kwargs["cookies"] is not None:
            request_options["cookies"] = _normalize_cookies(
                req_kwargs["cookies"], url=request.url
            )
        if "auth" in req_kwargs and req_kwargs["auth"] is not None:
            request_options["auth"] = req_kwargs["auth"]
        if "referer" in req_kwargs and req_kwargs["referer"] is not None:
            request_options["referer"] = req_kwargs["referer"]
        if "accept_encoding" in req_kwargs and req_kwargs["accept_encoding"] is not None:
            request_options["accept_encoding"] = req_kwargs["accept_encoding"]
        if "multipart" in req_kwargs and req_kwargs["multipart"] is not None:
            request_options["multipart"] = req_kwargs["multipart"]

        files = req_kwargs.get("files")
        if files is not None and "multipart" in request_options:
            raise InvalidRequestError("Cannot specify both 'files' and 'multipart'")

        return session_key, session_kwargs, request_options, files

    def get_session(self, session_key: SessionKey, session_kwargs: Dict[str, Any]):
        self._ensure_curl_cffi()
        holder = self._get_thread_holder()
        cache = holder.sessions

        session = cache.get(session_key)
        if session is not None:
            cache.move_to_end(session_key)
            return session

        if len(cache) >= self.max_sessions:
            _, evicted = cache.popitem(last=False)
            self._close_single_session(evicted)

        session = self._session_factory(**session_kwargs)
        old_holder = None
        with self._lock:
            if holder.epoch != self._epoch:
                # Keep the previous holder alive until self._lock is released so
                # its weakref.finalize callback never runs synchronously under lock.
                old_holder = holder
                holder = _ThreadSessionHolder(self._epoch)
                weakref.finalize(
                    holder,
                    _cleanup_thread_sessions,
                    holder.sessions,
                    self._all_sessions,
                    self._lock,
                )
                self._local.holder = holder
                cache = holder.sessions
            cache[session_key] = session
            self._all_sessions[id(session)] = session
        del old_holder
        return session

    def _close_single_session(self, session):
        with self._lock:
            self._all_sessions.pop(id(session), None)
        try:
            session.close()
        except Exception:
            pass

    def download(self, request) -> Response:
        session_key, session_kwargs, request_options, files = (
            self.build_session_key_and_options(request)
        )
        session = self.get_session(session_key, session_kwargs)

        temp_mime = None
        if files is not None:
            self._ensure_curl_cffi()
            form_data = request_options.pop("data", None)
            temp_mime = _build_curl_mime(self._curl_mime_cls, files, data=form_data)
            request_options["multipart"] = temp_mime

        method = request.method
        if not method:
            method = (
                "POST"
                if (
                    "data" in request_options
                    or "json" in request_options
                    or "multipart" in request_options
                )
                else "GET"
            )

        is_stream = bool(request_options.get("stream", False))
        try:
            raw_response = session.request(
                method=method,
                url=request.url,
                **request_options,
            )
        except Exception as exc:
            if isinstance(exc, TransportError):
                raise
            if self._curl_exceptions is not None and isinstance(
                exc, self._curl_exceptions.RequestException
            ):
                raise map_curl_cffi_error(exc, self._curl_exceptions) from exc
            if type(exc).__module__.startswith("curl_cffi"):
                raise map_curl_cffi_error(exc, self._curl_exceptions) from exc
            raise
        finally:
            if temp_mime is not None:
                temp_mime.close()

        return Response.from_curl_cffi(
            raw_response,
            make_absolute_links=getattr(request, "make_absolute_links", None),
            stream=is_stream,
        )

    def close(self, response: Response = None) -> None:
        if response is not None:
            response.close()
            return

        with self._lock:
            self._epoch += 1
            sessions = list(self._all_sessions.values())
            self._all_sessions.clear()

        if hasattr(self._local, "holder"):
            delattr(self._local, "holder")

        for session in sessions:
            try:
                session.close()
            except Exception:
                pass


class CurlCffiSessionDownloader(CurlCffiDownloader):
    """Session-persistent curl_cffi downloader isolated per context key and thread."""

    default_persist_cookies: bool = True
