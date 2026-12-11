# -*- coding: utf-8 -*-
"""
Created on 2018-07-26 11:40:28
---------
@summary: Transport-agnostic Strider Response model
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""

import codecs
import copy
import datetime
import http.cookiejar as cookiejar
import json as jsonlib
import os
import re
import tempfile
import webbrowser
from collections.abc import Mapping, MutableMapping
from urllib.parse import urljoin, urlparse, urlunparse

from bs4 import BeautifulSoup, UnicodeDammit
from w3lib.encoding import html_body_declared_encoding, http_content_type_encoding

from strider import setting
from strider.network.downloader.errors import HTTPError
from strider.network.selector import Selector
from strider.utils.log import log

try:
    import charset_normalizer
except ImportError:  # pragma: no cover
    charset_normalizer = None

FAIL_ENCODING = "ISO-8859-1"

# html 源码中的特殊字符，需要删掉，否则会影响etree的构建
SPECIAL_CHARACTERS = [
    # 移除控制字符 全部字符列表 https://zh.wikipedia.org/wiki/%E6%8E%A7%E5%88%B6%E5%AD%97%E7%AC%A6
    "[\x00-\x08\x0B\x0C\x0E-\x1F\x7F-\x9F]"
]

SPECIAL_CHARACTER_PATTERNS = [
    re.compile(special_character) for special_character in SPECIAL_CHARACTERS
]

_CURL_HTTP_VERSION_MAP = {
    1: "HTTP/1.0",
    2: "HTTP/1.1",
    3: "HTTP/2",
    4: "HTTP/2",
    5: "HTTP/2",
    30: "HTTP/3",
    31: "HTTP/3",
}


class CaseInsensitiveHeaders(MutableMapping):
    """Case-insensitive HTTP headers mapping preserving original key casing."""

    def __init__(self, data=None):
        self._store = {}
        self._multi = {}
        if data is not None:
            self._load(data)

    def _load(self, data):
        if hasattr(data, "multi_items"):
            for key, value in data.multi_items():
                self._append(str(key), str(value))
        elif isinstance(data, Mapping):
            for key, value in data.items():
                self[str(key)] = str(value)
        else:
            for key, value in data:
                self._append(str(key), str(value))

    def _append(self, key: str, value: str):
        lower = key.lower()
        if lower in self._store:
            orig_key, existing = self._store[lower]
            self._store[lower] = (orig_key, f"{existing}, {value}")
            self._multi[lower].append(value)
        else:
            self._store[lower] = (key, value)
            self._multi[lower] = [value]

    def get_list(self, key: str):
        return list(self._multi.get(key.lower(), []))

    def __setitem__(self, key: str, value: str):
        lower = key.lower()
        self._store[lower] = (key, value)
        self._multi[lower] = [value]

    def __getitem__(self, key: str):
        return self._store[key.lower()][1]

    def __delitem__(self, key: str):
        lower = key.lower()
        del self._store[lower]
        del self._multi[lower]

    def __iter__(self):
        return (orig_key for orig_key, _ in self._store.values())

    def __len__(self):
        return len(self._store)

    def copy(self):
        cloned = CaseInsensitiveHeaders()
        cloned._store = dict(self._store)
        cloned._multi = {k: list(v) for k, v in self._multi.items()}
        return cloned

    def __repr__(self):
        return repr(dict(self.items()))


def _make_cookie(name: str, value: str, domain: str = "", path: str = "/"):
    return cookiejar.Cookie(
        version=0,
        name=str(name),
        value="" if value is None else str(value),
        port=None,
        port_specified=False,
        domain=domain,
        domain_specified=bool(domain),
        domain_initial_dot=domain.startswith("."),
        path=path,
        path_specified=bool(path),
        secure=False,
        expires=None,
        discard=True,
        comment=None,
        comment_url=None,
        rest={},
        rfc2109=False,
    )


class ResponseCookies(cookiejar.CookieJar, MutableMapping):
    """CookieJar compatible with both dict-style access and dict_from_cookiejar."""

    def __init__(self, cookies=None):
        super().__init__()
        if cookies is not None:
            self.update(cookies)

    @classmethod
    def from_source(cls, source):
        jar = cls()
        if source is None:
            return jar
        if isinstance(source, cls):
            for c in source:
                jar.set_cookie(copy.copy(c))
            return jar
        # curl_cffi.requests.Cookies exposes `.jar` as a CookieJar
        inner_jar = getattr(source, "jar", None)
        if isinstance(inner_jar, cookiejar.CookieJar):
            copied = False
            for c in inner_jar:
                jar.set_cookie(copy.copy(c))
                copied = True
            if copied:
                return jar
        if isinstance(source, cookiejar.CookieJar):
            for c in source:
                jar.set_cookie(copy.copy(c))
            return jar
        if hasattr(source, "get_dict") and callable(source.get_dict):
            jar.update(source.get_dict())
            return jar
        if isinstance(source, Mapping):
            jar.update(source)
            return jar
        for item in source:
            if isinstance(item, cookiejar.Cookie):
                jar.set_cookie(copy.copy(item))
            elif isinstance(item, (tuple, list)) and len(item) == 2:
                jar[item[0]] = item[1]
        return jar

    def get_dict(self, domain=None, path=None):
        result = {}
        for cookie in self:
            if domain is not None and cookie.domain != domain:
                continue
            if path is not None and cookie.path != path:
                continue
            result[cookie.name] = cookie.value
        return result

    def set(self, name, value, domain="", path="/"):
        if value is None:
            self._remove_by_name(name)
            return None
        cookie = _make_cookie(name, value, domain=domain, path=path)
        self.set_cookie(cookie)
        return cookie

    def _remove_by_name(self, name):
        removed = False
        for domain in list(self._cookies.keys()):
            for path in list(self._cookies[domain].keys()):
                if name in self._cookies[domain][path]:
                    self.clear(domain, path, name)
                    removed = True
        return removed

    def __getitem__(self, name):
        for cookie in self:
            if cookie.name == name:
                return cookie.value
        raise KeyError(name)

    def __setitem__(self, name, value):
        self.set(name, value)

    def __delitem__(self, name):
        if not self._remove_by_name(name):
            raise KeyError(name)

    def __contains__(self, name):
        return any(cookie.name == name for cookie in self)

    def get(self, name, default=None):
        try:
            return self[name]
        except KeyError:
            return default

    def keys(self):
        return list(self.get_dict().keys())

    def values(self):
        return list(self.get_dict().values())

    def items(self):
        return list(self.get_dict().items())

    def update(self, other=None, **kwargs):
        if other is not None:
            if isinstance(other, cookiejar.CookieJar):
                for cookie in other:
                    self.set_cookie(copy.copy(cookie))
            elif isinstance(other, Mapping):
                for k, v in other.items():
                    self[k] = v
            else:
                for k, v in other:
                    self[k] = v
        for k, v in kwargs.items():
            self[k] = v

    def __repr__(self):
        return f"<ResponseCookies {self.get_dict()!r}>"


def _normalize_elapsed(elapsed):
    if isinstance(elapsed, datetime.timedelta):
        return elapsed
    if elapsed is None:
        return datetime.timedelta(0)
    if isinstance(elapsed, (int, float)):
        return datetime.timedelta(seconds=float(elapsed))
    return datetime.timedelta(0)


def _normalize_http_version(version):
    if version is None or version == 0:
        return None
    if isinstance(version, str):
        return version
    if isinstance(version, int):
        return _CURL_HTTP_VERSION_MAP.get(version, str(version))
    return str(version)


def _is_curl_cffi_response(obj) -> bool:
    cls = type(obj)
    module = getattr(cls, "__module__", "")
    return module.startswith("curl_cffi")


class Response:
    def __init__(
        self,
        response=None,
        make_absolute_links=None,
        *,
        url: str = "",
        status_code: int = 200,
        headers=None,
        cookies=None,
        content=b"",
        elapsed=None,
        reason: str = "",
        encoding: str = None,
        http_version=None,
        history=None,
        request=None,
        raw_response=None,
        stream: bool = False,
    ):
        """
        Args:
            response: Optional legacy/raw transport response (requests or curl_cffi).
            make_absolute_links: Whether to rewrite relative HTML links to absolute URLs.
        """
        self.make_absolute_links = (
            make_absolute_links
            if make_absolute_links is not None
            else setting.MAKE_ABSOLUTE_LINKS
        )

        self._cached_selector = None
        self._cached_text = None
        self._cached_json = None
        self._encoding = None
        self._stream = False
        self._stream_consumed = False
        self._closed = False
        self.encoding_errors = "strict"  # strict / replace / ignore
        self.browser = self.driver = None

        if response is not None:
            self._init_from_raw(response, stream=stream)
        else:
            self.url = url or ""
            self.status_code = int(status_code) if status_code is not None else 0
            self.reason = reason or ""
            self.headers = CaseInsensitiveHeaders(headers)
            self.cookies = ResponseCookies.from_source(cookies)
            self._content = None if (stream and content is None) else (
                content if isinstance(content, (bytes, bytearray)) else bytes(content or b"")
            )
            self.elapsed = _normalize_elapsed(elapsed)
            self.http_version = _normalize_http_version(http_version)
            self.history = list(history) if history else []
            self.request = request
            self.raw_response = raw_response
            self._stream = bool(stream)
            if encoding:
                self._encoding = encoding

    def _init_from_raw(self, raw_response, *, stream: bool = False):
        if isinstance(raw_response, Response):
            self.url = raw_response.url
            self.status_code = raw_response.status_code
            self.reason = raw_response.reason
            self.headers = raw_response.headers.copy()
            self.cookies = ResponseCookies.from_source(raw_response.cookies)
            self._content = raw_response._content
            self.elapsed = raw_response.elapsed
            self.http_version = raw_response.http_version
            self.history = list(raw_response.history)
            self.request = raw_response.request
            self.raw_response = raw_response.raw_response
            self._stream = raw_response._stream
            self._stream_consumed = raw_response._stream_consumed
            self._encoding = raw_response._encoding
            return

        is_curl = _is_curl_cffi_response(raw_response)
        self.url = getattr(raw_response, "url", "") or ""
        status = getattr(raw_response, "status_code", 0)
        self.status_code = int(status) if status is not None else 0
        self.reason = getattr(raw_response, "reason", "") or ""
        self.headers = CaseInsensitiveHeaders(getattr(raw_response, "headers", None))
        self.cookies = ResponseCookies.from_source(getattr(raw_response, "cookies", None))
        self.elapsed = _normalize_elapsed(getattr(raw_response, "elapsed", None))
        self.request = getattr(raw_response, "request", None)
        self.raw_response = raw_response

        raw_history = getattr(raw_response, "history", None) or []
        self.history = [
            item
            if isinstance(item, Response)
            else Response(item, make_absolute_links=self.make_absolute_links)
            for item in raw_history
        ]

        if is_curl:
            self.http_version = _normalize_http_version(
                getattr(raw_response, "http_version", None)
            )
            is_streaming = bool(stream or getattr(raw_response, "_stream", None) is not None)
            self._stream = is_streaming
            if is_streaming:
                # curl_cffi leaves raw_response.content as b"" until iter_content() drains it
                self._content = None
            else:
                raw_content = getattr(raw_response, "content", b"")
                self._content = bytes(raw_content) if raw_content is not None else b""
        else:
            raw_obj = getattr(raw_response, "raw", None)
            raw_ver = getattr(raw_obj, "version", None) if raw_obj is not None else None
            if raw_ver == 10:
                self.http_version = "HTTP/1.0"
            elif raw_ver == 11:
                self.http_version = "HTTP/1.1"
            elif raw_ver == 20:
                self.http_version = "HTTP/2"
            else:
                self.http_version = _normalize_http_version(raw_ver)

            # For requests.Response, check whether body is already consumed so we preserve
            # lazy streaming behavior when stream=True.
            content_consumed = getattr(raw_response, "_content_consumed", True)
            if stream or not content_consumed:
                self._stream = True
                self._content = None
            else:
                raw_content = getattr(raw_response, "_content", None)
                if raw_content is None:
                    raw_content = getattr(raw_response, "content", b"")
                self._content = bytes(raw_content) if raw_content is not None else b""

    @classmethod
    def from_requests(cls, raw_response, make_absolute_links=None, *, stream: bool = False):
        return cls(raw_response, make_absolute_links=make_absolute_links, stream=stream)

    @classmethod
    def from_curl_cffi(cls, raw_response, make_absolute_links=None, *, stream: bool = False):
        return cls(raw_response, make_absolute_links=make_absolute_links, stream=stream)

    @classmethod
    def from_transport(cls, raw_response, make_absolute_links=None, *, stream: bool = False):
        return cls(raw_response, make_absolute_links=make_absolute_links, stream=stream)

    @classmethod
    def from_text(
        cls,
        text: str,
        url: str = "",
        cookies: dict = None,
        headers: dict = None,
        encoding="utf-8",
    ):
        response_dict = {
            "_content": text.encode(encoding=encoding),
            "cookies": cookies or {},
            "encoding": encoding,
            "headers": headers or {},
            "status_code": 200,
            "elapsed": 0,
            "url": url,
        }
        return cls.from_dict(response_dict)

    @classmethod
    def from_dict(cls, response_dict):
        """
        利用字典获取Response对象
        @param response_dict: 归一化后的 response 字典
        @return:
        """
        data = dict(response_dict)
        raw_elapsed = data.get("elapsed", 0)
        if isinstance(raw_elapsed, datetime.timedelta):
            elapsed = raw_elapsed
        elif isinstance(raw_elapsed, int):
            elapsed = datetime.timedelta(microseconds=raw_elapsed)
        elif isinstance(raw_elapsed, float):
            elapsed = datetime.timedelta(seconds=raw_elapsed)
        else:
            elapsed = datetime.timedelta(0)

        content = data.get("_content", data.get("content", b""))
        if isinstance(content, str):
            content = content.encode(data.get("encoding") or "utf-8")

        return cls(
            url=data.get("url", ""),
            status_code=data.get("status_code", 200),
            headers=data.get("headers") or {},
            cookies=data.get("cookies") or {},
            content=content,
            elapsed=elapsed,
            reason=data.get("reason", ""),
            encoding=data.get("encoding"),
            http_version=data.get("http_version"),
        )

    @property
    def to_dict(self):
        return {
            "_content": self.content,
            "cookies": self.cookies.get_dict(),
            "encoding": self.encoding,
            "headers": dict(self.headers.items()),
            "status_code": self.status_code,
            "elapsed": int(self.elapsed.total_seconds() * 1_000_000),  # 耗时（微秒）
            "url": self.url,
            "reason": self.reason,
            "http_version": self.http_version,
        }

    @property
    def elapsed_ms(self) -> float:
        return self.elapsed.total_seconds() * 1000.0

    @property
    def ok(self) -> bool:
        return 0 < self.status_code < 400

    @property
    def is_redirect(self) -> bool:
        return "location" in self.headers and self.status_code in (301, 302, 303, 307, 308)

    @property
    def is_permanent_redirect(self) -> bool:
        return "location" in self.headers and self.status_code in (301, 308)

    def __bool__(self):
        return self.ok

    def __repr__(self):
        return f"<Response [{self.status_code}]>"

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def raise_for_status(self):
        if 400 <= self.status_code < 600:
            kind = "Client" if self.status_code < 500 else "Server"
            retryable = self.status_code == 429 or self.status_code >= 500
            raise HTTPError(
                f"{self.status_code} {kind} Error: {self.reason} for url: {self.url}",
                retryable=retryable,
                code=self.status_code,
            )

    def __clear_cache(self):
        self.__dict__["_cached_selector"] = None
        self.__dict__["_cached_text"] = None
        self.__dict__["_cached_json"] = None

    @property
    def apparent_encoding(self):
        body = self.content
        if not body:
            return "utf-8"
        if charset_normalizer is not None:
            match = charset_normalizer.from_bytes(body).best()
            if match and match.encoding:
                return match.encoding
        dammit = UnicodeDammit(body, is_html=True)
        return dammit.original_encoding or "utf-8"

    @property
    def encoding(self):
        """
        编码优先级：自定义编码 > header中编码 > 页面编码 > 根据content猜测的编码
        """
        self._encoding = (
            self._encoding
            or self._headers_encoding()
            or self._body_declared_encoding()
            or self.apparent_encoding
        )
        return self._encoding

    @encoding.setter
    def encoding(self, val):
        self.__clear_cache()
        self._encoding = val

    code = encoding

    def _headers_encoding(self):
        """
        从headers获取头部charset编码
        """
        content_type = self.headers.get("Content-Type")
        if content_type:
            declared = http_content_type_encoding(content_type)
            if declared:
                return declared
            if "application/json" in content_type.lower():
                return "utf-8"
        return None

    def _body_declared_encoding(self):
        """
        从html xml等获取<meta charset="编码">
        """
        return html_body_declared_encoding(self.content)

    def _get_unicode_html(self, html):
        if not html or not isinstance(html, bytes):
            return html

        converted = UnicodeDammit(html, is_html=True)
        if not converted.unicode_markup:
            raise Exception(
                "Failed to detect encoding of article HTML, tried: %s"
                % ", ".join(converted.tried_encodings)
            )

        return converted.unicode_markup

    def _make_absolute(self, link):
        """Makes a given link absolute."""
        try:
            link = link.strip()

            # Parse the link with stdlib.
            parsed = urlparse(link)._asdict()

            # If link is relative, then join it with base_url.
            if not parsed["netloc"]:
                return urljoin(self.url, link)

            # Link is absolute; if it lacks a scheme, add one from base_url.
            if not parsed["scheme"]:
                parsed["scheme"] = urlparse(self.url).scheme

                # Reconstruct the URL to incorporate the new scheme.
                parsed = (v for v in parsed.values())
                return urlunparse(parsed)

        except Exception as e:
            log.error(
                "Invalid URL <{}> can't make absolute_link. exception: {}".format(
                    link, e
                )
            )

        # Link is absolute and complete with scheme; nothing to be done here.
        return link

    def _absolute_links(self, text):
        regexs = [
            r'(<a.*?href\s*?=\s*?["\'])(.+?)(["\'])',  # a
            r'(<img.*?src\s*?=\s*?["\'])(.+?)(["\'])',  # img
            r'(<link.*?href\s*?=\s*?["\'])(.+?)(["\'])',  # css
            r'(<script.*?src\s*?=\s*?["\'])(.+?)(["\'])',  # js
        ]

        for regex in regexs:

            def replace_href(match):
                link = match.group(2)
                absolute_link = self._make_absolute(link)
                return match.group(1) + absolute_link + match.group(3)

            text = re.sub(regex, replace_href, text, flags=re.S | re.I)

        return text

    def _del_special_character(self, text):
        """
        删除特殊字符
        """
        for special_character_pattern in SPECIAL_CHARACTER_PATTERNS:
            text = special_character_pattern.sub("", text)

        return text

    @property
    def __text(self):
        if not self.content:
            return ""

        try:
            content = str(self.content, self.encoding, errors=self.encoding_errors)
        except (LookupError, TypeError):
            content = str(self.content, errors=self.encoding_errors)

        return content

    @property
    def text(self):
        if self._cached_text is None:
            if self.encoding and self.encoding.upper() != FAIL_ENCODING:
                try:
                    self._cached_text = self.__text
                except UnicodeDecodeError:
                    self._cached_text = self._get_unicode_html(self.content)
            else:
                self._cached_text = self._get_unicode_html(self.content)

            if self._cached_text:
                if self.make_absolute_links:
                    self._cached_text = self._absolute_links(self._cached_text)
                self._cached_text = self._del_special_character(self._cached_text)

        return self._cached_text

    @text.setter
    def text(self, html):
        self._cached_text = html
        if self.make_absolute_links:
            self._cached_text = self._absolute_links(self._cached_text)
        self._cached_text = self._del_special_character(self._cached_text)
        self._cached_selector = Selector(self.text)

    @property
    def json(self):
        if self._cached_json is None:
            body = self.content
            enc = self._encoding or self._headers_encoding()
            if enc:
                enc_lower = enc.lower().replace("_", "-")
                if enc_lower in (
                    "utf-8",
                    "utf8",
                    "utf-8-sig",
                    "utf-16",
                    "utf-16-le",
                    "utf-16-be",
                    "utf-32",
                    "utf-32-le",
                    "utf-32-be",
                    "iso-8859-1",
                    "latin-1",
                ):
                    if body.startswith(b"\xef\xbb\xbf"):
                        self._cached_json = jsonlib.loads(body.decode("utf-8-sig"))
                    else:
                        try:
                            self._cached_json = jsonlib.loads(body)
                        except UnicodeDecodeError:
                            self._cached_json = jsonlib.loads(body.decode(enc))
                else:
                    try:
                        self._cached_json = jsonlib.loads(body.decode(enc))
                    except LookupError:
                        self._cached_json = jsonlib.loads(
                            body.decode("utf-8-sig")
                            if body.startswith(b"\xef\xbb\xbf")
                            else body
                        )
            else:
                if body.startswith(b"\xef\xbb\xbf"):
                    self._cached_json = jsonlib.loads(body.decode("utf-8-sig"))
                else:
                    try:
                        self._cached_json = jsonlib.loads(body)
                    except UnicodeDecodeError:
                        fallback_enc = self.encoding or "utf-8"
                        try:
                            self._cached_json = jsonlib.loads(body.decode(fallback_enc))
                        except LookupError:
                            self._cached_json = jsonlib.loads(body.decode("utf-8"))

        return self._cached_json

    @property
    def content(self) -> bytes:
        if self._content is None:
            if self._stream_consumed or self._closed:
                self._content = b""
            elif self.raw_response is not None:
                if _is_curl_cffi_response(self.raw_response) and self._stream:
                    self._stream_consumed = True
                    try:
                        self._content = b"".join(
                            self.raw_response.iter_content(
                                chunk_size=None, decode_unicode=False
                            )
                        )
                    finally:
                        self.close()
                else:
                    if self._stream:
                        self._stream_consumed = True
                    self._content = bytes(self.raw_response.content or b"")
            else:
                self._content = b""
        return self._content

    def _get_incremental_decoder(self):
        enc = self.encoding or "utf-8"
        try:
            return codecs.getincrementaldecoder(enc)(errors=self.encoding_errors)
        except LookupError:
            return codecs.getincrementaldecoder("utf-8")(errors=self.encoding_errors)

    def iter_content(self, chunk_size=1, decode_unicode=False):
        if (
            self._content is None
            and self.raw_response is not None
            and self._stream
            and not self._stream_consumed
            and not self._closed
        ):
            self._stream_consumed = True
            try:
                if _is_curl_cffi_response(self.raw_response):
                    decoder = (
                        self._get_incremental_decoder() if decode_unicode else None
                    )
                    for raw_chunk in self.raw_response.iter_content(
                        chunk_size=None, decode_unicode=False
                    ):
                        if not raw_chunk:
                            continue
                        chunk = (
                            decoder.decode(raw_chunk, final=False)
                            if decoder is not None
                            else raw_chunk
                        )
                        if not chunk:
                            continue
                        if chunk_size and chunk_size > 0 and len(chunk) > chunk_size:
                            for idx in range(0, len(chunk), chunk_size):
                                yield chunk[idx : idx + chunk_size]
                        else:
                            yield chunk
                    if decoder is not None:
                        tail = decoder.decode(b"", final=True)
                        if tail:
                            if chunk_size and chunk_size > 0 and len(tail) > chunk_size:
                                for idx in range(0, len(tail), chunk_size):
                                    yield tail[idx : idx + chunk_size]
                            else:
                                yield tail
                else:
                    for chunk in self.raw_response.iter_content(
                        chunk_size=chunk_size, decode_unicode=decode_unicode
                    ):
                        yield chunk
            finally:
                self.close()
            return

        data = self.content
        if decode_unicode:
            enc = self.encoding or "utf-8"
            try:
                data = data.decode(enc, errors=self.encoding_errors)
            except LookupError:
                data = data.decode("utf-8", errors=self.encoding_errors)
        if not chunk_size or chunk_size <= 0:
            if data:
                yield data
            return
        for idx in range(0, len(data), chunk_size):
            yield data[idx : idx + chunk_size]

    def iter_lines(self, chunk_size=512, decode_unicode=False, delimiter=None):
        gen = self.iter_content(chunk_size=chunk_size, decode_unicode=decode_unicode)
        pending = None
        crlf = "\r\n" if decode_unicode else b"\r\n"
        cr = "\r" if decode_unicode else b"\r"
        lf = "\n" if decode_unicode else b"\n"
        try:
            for chunk in gen:
                if pending is not None:
                    chunk = pending + chunk
                    pending = None

                if delimiter is not None:
                    parts = chunk.split(delimiter)
                    pending = parts.pop()
                    for line in parts:
                        yield line
                else:
                    parts = chunk.splitlines(keepends=True)
                    if parts and (
                        not parts[-1].endswith((lf, cr)) or parts[-1].endswith(cr)
                    ):
                        pending = parts.pop()
                    for part in parts:
                        if part.endswith(crlf):
                            yield part[:-2]
                        elif part.endswith((lf, cr)):
                            yield part[:-1]
                        else:
                            yield part

            if pending is not None and pending != ("" if decode_unicode else b""):
                if delimiter is None:
                    if pending.endswith(crlf):
                        yield pending[:-2]
                    elif pending.endswith((lf, cr)):
                        yield pending[:-1]
                    else:
                        yield pending
                else:
                    yield pending
        finally:
            gen.close()

    @property
    def is_html(self):
        content_type = self.headers.get("Content-Type", "")
        return "text/html" in content_type.lower()

    @property
    def selector(self):
        if self._cached_selector is None:
            self._cached_selector = Selector(self.text)
        return self._cached_selector

    def bs4(self, features="html.parser"):
        return BeautifulSoup(self.text, features)

    def extract(self):
        return self.selector.get()

    def xpath(self, query, **kwargs):
        return self.selector.xpath(query, **kwargs)

    def css(self, query):
        return self.selector.css(query)

    def re(self, regex, replace_entities=False):
        """
        @summary: 正则匹配
        注意：网页源码<a class='page-numbers'...  会被处理成<a class="page-numbers" ； 写正则时要写<a class="(.*?)"。 但不会改非html的文本引号格式
        为了使用方便，正则单双引号自动处理为不敏感
        ---------
        @param regex: 正则或者re.compile
        @param replace_entities: 为True时 去掉&nbsp;等字符， 转义&quot;为 " 等， 会使网页结构发生变化。如在网页源码中提取json， 建议设置成False
        ---------
        @result: 列表
        """
        if isinstance(regex, str):
            regex = re.sub("['\"]", "['\"]", regex)

        return self.selector.re(regex, replace_entities)

    def re_first(self, regex, default=None, replace_entities=False):
        """
        @summary: 正则匹配
        注意：网页源码<a class='page-numbers'...  会被处理成<a class="page-numbers" ； 写正则时要写<a class="(.*?)"。 但不会改非html的文本引号格式
        为了使用方便，正则单双引号自动处理为不敏感
        ---------
        @param regex: 正则或者re.compile
        @param default: 未匹配到， 默认值
        @param replace_entities: 为True时 去掉&nbsp;等字符， 转义&quot;为 " 等， 会使网页结构发生变化。如在网页源码中提取json， 建议设置成False
        ---------
        @result: 第一个值或默认值
        """
        if isinstance(regex, str):
            regex = re.sub("['\"]", "['\"]", regex)

        return self.selector.re_first(regex, default, replace_entities)

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self._stream:
            self._stream_consumed = True
        if self.raw_response is not None and hasattr(self.raw_response, "close"):
            try:
                self.raw_response.close()
            except Exception:
                pass

    def close_browser(self, request):
        if self.browser:
            request.render_downloader.close(self.browser)

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def open(self):
        body = self.content
        if b"<base" not in body:
            repl = rf'\1<base href="{self.url}">'
            body = re.sub(rb"(<head(?:>|\s.*?>))", repl.encode("utf-8"), body)

        fd, fname = tempfile.mkstemp(".html")
        os.write(fd, body)
        os.close(fd)
        return webbrowser.open(f"file://{fname}")
