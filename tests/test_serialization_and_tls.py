# -*- coding: utf-8 -*-
"""Tests for P1-1: JSON Schema V2 serialization, ParserRegistry, no eval/pickle, TLS default ON."""

import ast
from pathlib import Path
import ssl
from unittest.mock import MagicMock

import pytest

from feapder import Request, Response
from feapder.core.base_parser import BaseParser
from feapder.core.serialization import (
    REQUEST_SCHEMA_VERSION,
    DeserializationError,
    ParserRegistry,
    SerializationError,
    callback as callback_decorator,
    deserialize_request_v2,
    download_midware as midware_decorator,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
import feapder.utils.tools as tools


class SampleParser(BaseParser):
    def parse(self, request, response):
        return []

    @callback_decorator
    def parse_detail(self, request, response):
        return []

    @midware_decorator
    def custom_midware(self, request):
        return request


def test_request_v2_json_schema_round_trip_with_parser_registry():
    parser = SampleParser()
    registry = ParserRegistry([parser])

    req = Request(
        url="https://example.com/api/products",
        method="POST",
        priority=120,
        parser_name=parser.name,
        callback=parser.parse_detail,
        download_midware=parser.custom_midware,
        headers={"X-App": "feapder2"},
        params={"page": 2},
        json={"q": "phone"},
        cookies={"sid": "abc"},
        timeout=(5, 15),
        client_profile="chrome152",
        session_scope="example:acc_01",
        account_id="acc_01",
        site_id="example",
        region="us",
        task_id=999,
    )

    encoded = serialize_request_v2(req, request_id="req_1001", run_id="run_42")
    raw_obj = safe_loads(encoded, allow_legacy_literal=False)
    assert raw_obj["schema_version"] == REQUEST_SCHEMA_VERSION
    assert raw_obj["request_id"] == "req_1001"
    assert raw_obj["run_id"] == "run_42"
    assert raw_obj["callback"] == "parse_detail"
    assert raw_obj["download_midware"] == "custom_midware"
    assert raw_obj["client_profile"] == "chrome152"
    assert raw_obj["session_scope"] == "example:acc_01"
    assert raw_obj["meta"]["task_id"] == 999

    restored = deserialize_request_v2(encoded, parser_registry=registry)
    assert restored.url == req.url
    assert restored.method == "POST"
    assert restored.priority == 120
    assert restored.callback == "parse_detail"
    assert restored.download_midware == "custom_midware"
    assert restored.requests_kwargs["headers"] == {"X-App": "feapder2"}
    assert restored.requests_kwargs["json"] == {"q": "phone"}
    assert restored.requests_kwargs["timeout"] == (5, 15)
    assert restored.client_profile == "chrome152"
    assert restored.session_scope == "example:acc_01"
    assert restored.task_id == 999


def test_serialization_rejects_arbitrary_objects_callables_pickle_and_code_injection():
    parser = SampleParser()
    registry = ParserRegistry([parser])

    class CustomObj:
        pass

    # Arbitrary lambda callback rejected
    with pytest.raises(SerializationError):
        serialize_request_v2(Request("https://example.com", callback=lambda r, resp: []))

    # Arbitrary class instance in metadata rejected (no pickle fallback)
    with pytest.raises(SerializationError):
        serialize_request_v2(Request("https://example.com", bad_obj=CustomObj()))

    # Legacy Request.to_dict also forbids arbitrary Python objects (no pickle)
    with pytest.raises(SerializationError):
        _ = Request("https://example.com", bad_obj=CustomObj()).to_dict

    # Legacy Request.from_dict rejects bytes/pickle payloads
    with pytest.raises(DeserializationError):
        Request.from_dict({"url": "https://example.com", "item": b"\x80\x04\x95..."})

    # tools.dumps_obj / loads_obj explicitly disabled
    with pytest.raises(SerializationError):
        tools.dumps_obj({"a": 1})
    with pytest.raises(DeserializationError):
        tools.loads_obj(b"fake")

    # Code injection via eval payload MUST fail without executing
    with pytest.raises(DeserializationError):
        safe_loads("__import__('os').system('echo should_never_run')")

    # Dunder or import-path callback rejected by ParserRegistry
    bad_cb_payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com",
            "parser_name": parser.name,
            "callback": "__class__",
        }
    )
    with pytest.raises(DeserializationError):
        deserialize_request_v2(bad_cb_payload, parser_registry=registry)

    # Unregistered callback name rejected by ParserRegistry
    missing_cb_payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com",
            "parser_name": parser.name,
            "callback": "non_existent_method",
        }
    )
    with pytest.raises(DeserializationError):
        deserialize_request_v2(missing_cb_payload, parser_registry=registry)

    # Unknown schema version rejected
    wrong_ver = safe_dumps({"schema_version": 1, "url": "https://example.com"})
    with pytest.raises(DeserializationError):
        deserialize_request_v2(wrong_ver, parser_registry=registry)


def test_response_cache_uses_safe_json_without_eval(monkeypatch):
    storage = {}
    fake_cache = MagicMock()
    fake_cache.strset.side_effect = lambda k, v, ex=None: storage.__setitem__(k, v)
    fake_cache.strget.side_effect = lambda k: storage.get(k)

    monkeypatch.setattr(Request, "cache_db", fake_cache)
    req = Request("https://example.com/cached")
    orig = Response(
        url="https://example.com/cached",
        status_code=200,
        headers={"Content-Type": "text/html; charset=utf-8"},
        cookies={"k": "v"},
        content=b"<html><body>\xe4\xb8\xad\xe6\x96\x87</body></html>",
    )
    req.save_cached(orig, expire_time=60)

    # Stored string must be strict JSON
    raw_stored = storage[req._cached_redis_key]
    assert isinstance(raw_stored, str)
    safe_loads(raw_stored, allow_legacy_literal=False)

    restored = req.get_response_from_cached(save_cached=False)
    assert restored.content == orig.content
    assert restored.cookies.get_dict() == {"k": "v"}
    assert "中文" in restored.text


def test_tls_verification_enabled_by_default():
    # Importing feapder.utils.tools must NOT replace default HTTPS context with unverified context
    assert ssl._create_default_https_context is not ssl._create_unverified_context

    req = Request("https://example.com/secure")
    req.make_requests_kwargs()
    assert req.requests_kwargs["verify"] is True

    # Custom CA bundle path or explicit opt-out still honored
    req_ca = Request("https://example.com/internal", verify="/etc/ssl/custom-ca.pem")
    req_ca.make_requests_kwargs()
    assert req_ca.requests_kwargs["verify"] == "/etc/ssl/custom-ca.pem"


def test_no_python_eval_pickle_or_global_ssl_disable_in_feapder_package():
    pkg_root = Path(__file__).resolve().parents[1] / "feapder"
    eval_calls = []
    pickle_imports = []
    unverified_ssl = []

    for py_file in pkg_root.rglob("*.py"):
        rel = str(py_file.relative_to(pkg_root))
        source = py_file.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(py_file))

        for node in ast.walk(tree):
            # Builtin eval(...) call (excludes redis.eval / execjs.eval method calls)
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "eval"
            ):
                eval_calls.append(f"{rel}:{node.lineno}")
            # import pickle / from pickle import ...
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "pickle":
                        pickle_imports.append(f"{rel}:{node.lineno}")
            if isinstance(node, ast.ImportFrom) and node.module == "pickle":
                pickle_imports.append(f"{rel}:{node.lineno}")
            # ssl._create_unverified_context assignment
            if (
                isinstance(node, ast.Attribute)
                and node.attr == "_create_unverified_context"
            ):
                unverified_ssl.append(f"{rel}:{node.lineno}")

    assert eval_calls == []
    assert pickle_imports == []
    assert unverified_ssl == []
