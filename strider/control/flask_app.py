# -*- coding: utf-8 -*-
"""
Flask control-plane API (HTTP 202 async dispatch, fail-closed auth, tiered
PublicRunView / AdminRunView, distributed Redis rate limiting + trusted proxy
client IP extraction, body cap, and audit logging).
"""

from collections import deque
import hmac
import ipaddress
import threading
import time
from typing import Any, Callable, Dict, Iterable, Optional, Tuple, Union
import uuid

from strider.control.models import AdminRunView, PublicRunView, RunStatus
from strider.control.service import (
    QuotaExceededError,
    RunService,
    UnknownSpiderError,
)
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_text

IPNetwork = Union[ipaddress.IPv4Network, ipaddress.IPv6Network]

_REDIS_SLIDING_WINDOW_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local key = KEYS[1]
local limit = tonumber(ARGV[1]) or 1
local window = tonumber(ARGV[2]) or 60
local member = ARGV[3]

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local cutoff = now - window

redis.call("ZREMRANGEBYSCORE", key, "-inf", cutoff)
local count = tonumber(redis.call("ZCARD", key)) or 0
if count >= limit then
    redis.call("PEXPIRE", key, math.max(1000, math.ceil((window + 5) * 1000)))
    return 0
end
redis.call("ZADD", key, now, member)
redis.call("PEXPIRE", key, math.max(1000, math.ceil((window + 5) * 1000)))
return 1
"""


class _SlidingWindowRateLimiter:
    def __init__(self, limit_per_minute: int, max_clients: int = 10000):
        self._limit = max(1, int(limit_per_minute))
        self._max_clients = max(16, int(max_clients))
        self._lock = threading.Lock()
        self._buckets: Dict[str, deque] = {}
        self._last_prune = 0.0

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        cutoff = now - 60.0
        with self._lock:
            if (now - self._last_prune) >= 60.0 or len(self._buckets) > self._max_clients:
                self._last_prune = now
                stale_keys = [
                    k
                    for k, b in self._buckets.items()
                    if not b or b[-1] <= cutoff
                ]
                for k in stale_keys:
                    self._buckets.pop(k, None)
                while len(self._buckets) >= self._max_clients:
                    oldest_key = next(iter(self._buckets))
                    self._buckets.pop(oldest_key, None)

            bucket = self._buckets.setdefault(key, deque())
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()
            if len(bucket) >= self._limit:
                return False
            bucket.append(now)
            return True


class RedisSlidingWindowRateLimiter:
    """
    Cluster-safe distributed sliding-window rate limiter backed by Redis server TIME
    and an atomic single-key Lua script (shared across Gunicorn workers / API replicas).
    """

    def __init__(
        self,
        redis_client: Any,
        limit_per_minute: int,
        *,
        window_seconds: float = 60.0,
        namespace: str = "strider_ctrl",
    ):
        self._redis = redis_client
        self._limit = max(1, int(limit_per_minute))
        self._window = max(1.0, float(window_seconds))
        clean_ns = str(namespace or "strider_ctrl").replace("{", "").replace("}", "")
        self._namespace = clean_ns
        self._script = self._redis.register_script(_REDIS_SLIDING_WINDOW_LUA)

    def _bucket_key(self, key: str) -> str:
        return f"sc_rl:{{{self._namespace}:{key}}}"

    def allow(self, key: str) -> bool:
        member = f"{uuid.uuid4().hex}"
        res = self._script(
            keys=[self._bucket_key(key)],
            args=[self._limit, self._window, member],
        )
        return int(res or 0) == 1


def _parse_trusted_proxies(
    trusted_proxies: Optional[Iterable[str]],
) -> Tuple[IPNetwork, ...]:
    if trusted_proxies is None:
        return ()
    nets = []
    for raw in trusted_proxies:
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError(f"Invalid trusted_proxies entry: {raw!r}")
        nets.append(ipaddress.ip_network(raw.strip(), strict=False))
    return tuple(nets)


def _ip_in_networks(
    raw_ip: str, networks: Tuple[IPNetwork, ...]
) -> Optional[bool]:
    try:
        addr = ipaddress.ip_address(raw_ip)
    except ValueError:
        return None
    return any(addr in net for net in networks)


def _normalize_ip_token(raw_token: str) -> Optional[str]:
    """
    Parse a bare IPv4/IPv6 address or an `IPv4:port` / `[IPv6]:port` token into a
    canonical IP string. Returns None for unparseable/garbage values.
    """
    tok = (raw_token or "").strip()
    if not tok:
        return None
    try:
        return str(ipaddress.ip_address(tok))
    except ValueError:
        pass
    if tok.startswith("["):
        end_bracket = tok.find("]")
        if end_bracket != -1:
            host_part = tok[1:end_bracket]
            port_part = tok[end_bracket + 1 :]
            if not port_part or (port_part.startswith(":") and port_part[1:].isdigit()):
                try:
                    return str(ipaddress.ip_address(host_part))
                except ValueError:
                    return None
        return None
    if tok.count(":") == 1:
        host_part, port_part = tok.split(":", 1)
        if port_part.isdigit():
            try:
                return str(ipaddress.ip_address(host_part))
            except ValueError:
                return None
    return None


def _resolve_client_ip(
    remote_addr: Optional[str],
    x_forwarded_for: Optional[str],
    trusted_networks: Tuple[IPNetwork, ...],
) -> str:
    """
    Resolve effective client IP safely:
    - Without `trusted_proxies`, always returns `remote_addr` (ignoring spoofable XFF).
    - With `trusted_proxies`, inspects `X-Forwarded-For` ONLY when `remote_addr` is a
      trusted proxy, walking right-to-left and returning the first untrusted client IP.
    - Stops immediately upon encountering an unparseable hop rather than skipping
      leftward into attacker-controlled XFF entries.
    """
    peer = (remote_addr or "").strip()
    if not peer:
        return "unknown"
    if not trusted_networks:
        return peer
    norm_peer = _normalize_ip_token(peer)
    if norm_peer is None or not _ip_in_networks(norm_peer, trusted_networks):
        return peer
    if not x_forwarded_for:
        return norm_peer

    hops = [part.strip() for part in x_forwarded_for.split(",") if part.strip()]
    if not hops:
        return norm_peer
    last_trusted: Optional[str] = None
    for hop in reversed(hops):
        norm_hop = _normalize_ip_token(hop)
        if norm_hop is None:
            # Unparseable boundary hop: NEVER skip leftward into spoofable entries!
            return last_trusted or norm_peer
        in_trusted = _ip_in_networks(norm_hop, trusted_networks)
        if not in_trusted:
            return norm_hop
        last_trusted = norm_hop
    return last_trusted or norm_peer


def _extract_bearer_or_api_key(req: Any, *, allow_admin_header: bool = False) -> Optional[str]:
    if allow_admin_header and "X-Admin-Token" in req.headers:
        val = req.headers.get("X-Admin-Token", "").strip()
        if val:
            return val
    auth_header = req.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        return auth_header[7:].strip()
    if "X-API-Key" in req.headers:
        return req.headers.get("X-API-Key", "").strip()
    return None


def _token_matches(supplied: Optional[str], expected: Optional[str]) -> bool:
    if not supplied or not expected:
        return False
    return hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))


def create_control_app(
    run_service: RunService,
    *,
    import_name: str = __name__,
    auth_token: Optional[str] = None,
    authenticator: Optional[Callable[[Any], bool]] = None,
    admin_token: Optional[str] = None,
    admin_authenticator: Optional[Callable[[Any], bool]] = None,
    max_content_length: Optional[int] = 1024 * 1024,
    rate_limit_per_minute: Optional[int] = None,
    rate_limiter: Optional[Any] = None,
    trusted_proxies: Optional[Iterable[str]] = None,
    rate_limit_namespace: Optional[str] = None,
    require_auth_for_health: bool = False,
    require_auth: bool = True,
):
    """
    Create a Flask application exposing Run management endpoints.

    - Fail-closed authentication by default (`require_auth=True`).
    - `/runs` and `/runs/<run_id>` return `PublicRunView` (business view only; omits
      PID, host, supervisor, owner epoch, and process birth time).
    - `/admin/runs` and `/admin/runs/<run_id>` return `AdminRunView` and require
      `admin_token` or `admin_authenticator` (401 unauthenticated, 403 non-admin).
    - When `rate_limit_per_minute` is configured and `run_service.store` uses Redis,
      automatically shares sliding-window limits across replicas via
      `RedisSlidingWindowRateLimiter` unless an explicit `rate_limiter` is injected.
    """
    if auth_token is not None:
        if not isinstance(auth_token, str) or not auth_token.strip():
            raise ValueError("auth_token must be a non-empty string")
    if admin_token is not None:
        if not isinstance(admin_token, str) or not admin_token.strip():
            raise ValueError("admin_token must be a non-empty string")

    has_any_auth = any(
        x is not None for x in (auth_token, authenticator, admin_token, admin_authenticator)
    )
    if require_auth and not has_any_auth:
        raise ValueError(
            "Control-plane API requires authentication by default; configure `auth_token` "
            "or `authenticator`, or explicitly opt out for local testing with `require_auth=False`."
        )
    if not has_any_auth:
        log.warning(
            "Control-plane Flask API initialized with require_auth=False (no authentication); "
            "do not expose unauthenticated control plane outside trusted localhost."
        )

    trusted_networks = _parse_trusted_proxies(trusted_proxies)

    try:
        from flask import Flask, jsonify, request
    except ImportError as exc:
        raise ImportError(
            "Flask is required for create_control_app. Install it with: pip install flask"
        ) from exc

    app = Flask(import_name)
    if max_content_length is not None:
        app.config["MAX_CONTENT_LENGTH"] = int(max_content_length)

    active_limiter = rate_limiter
    if active_limiter is None and rate_limit_per_minute is not None:
        store_obj = getattr(run_service, "store", None)
        store_redis = getattr(store_obj, "_redis", None)
        if store_redis is not None:
            ns = (
                rate_limit_namespace
                if rate_limit_namespace
                else (getattr(store_obj, "namespace", None) or "strider_ctrl")
            )
            active_limiter = RedisSlidingWindowRateLimiter(
                store_redis,
                rate_limit_per_minute,
                namespace=str(ns),
            )
        else:
            active_limiter = _SlidingWindowRateLimiter(rate_limit_per_minute)

    def _is_admin_request(req: Any) -> bool:
        if admin_authenticator is not None:
            return bool(admin_authenticator(req))
        if admin_token is not None:
            supplied = _extract_bearer_or_api_key(req, allow_admin_header=True)
            return _token_matches(supplied, admin_token)
        return False

    def _is_user_authenticated(req: Any) -> bool:
        if authenticator is not None:
            return bool(authenticator(req))
        if auth_token is not None:
            supplied = _extract_bearer_or_api_key(req, allow_admin_header=False)
            return _token_matches(supplied, auth_token)
        return not require_auth and not has_any_auth

    def _effective_client_ip() -> str:
        return _resolve_client_ip(
            request.remote_addr,
            request.headers.get("X-Forwarded-For"),
            trusted_networks,
        )

    @app.errorhandler(413)
    def payload_too_large(_exc):
        return jsonify({"error": "request payload too large"}), 413

    def _check_rate_limit(bucket_key: str):
        if active_limiter is None:
            return None
        try:
            allowed = bool(active_limiter.allow(bucket_key))
        except Exception as exc:
            log.error("Control API rate limiter backend error: %s", redact_exception(exc))
            return jsonify({"error": "control plane backend unavailable"}), 503
        if not allowed:
            return jsonify({"error": "rate limit exceeded"}), 429
        return None

    @app.before_request
    def _enforce_security():
        is_health = request.path == "/health"
        is_admin_path = request.path == "/admin/runs" or request.path.startswith(
            "/admin/runs/"
        )
        client_addr = _effective_client_ip()

        if not is_health or require_auth_for_health:
            if not require_auth and not has_any_auth:
                admin_ok = True
                auth_ok = True
            else:
                admin_ok = _is_admin_request(request)
                auth_ok = admin_ok or _is_user_authenticated(request)

            if not auth_ok:
                rl_err = _check_rate_limit(f"unauth:{client_addr}")
                if rl_err is not None:
                    return rl_err
                return jsonify({"error": "unauthorized"}), 401

            if is_admin_path and not admin_ok:
                rl_err = _check_rate_limit(f"auth:{client_addr}")
                if rl_err is not None:
                    return rl_err
                return jsonify({"error": "forbidden: admin privileges required"}), 403

        if not is_health:
            rl_err = _check_rate_limit(f"auth:{client_addr}")
            if rl_err is not None:
                return rl_err

        return None

    def _parse_list_query():
        raw_limit = request.args.get("limit")
        if raw_limit is None:
            limit = 50
        else:
            try:
                limit = int(raw_limit)
            except (TypeError, ValueError):
                return None, (
                    jsonify({"error": "limit must be an integer between 1 and 500"}),
                    400,
                )
            if limit < 1 or limit > 500:
                return None, (
                    jsonify({"error": "limit must be an integer between 1 and 500"}),
                    400,
                )

        raw_offset = request.args.get("offset")
        if raw_offset is None:
            offset = 0
        else:
            try:
                offset = int(raw_offset)
            except (TypeError, ValueError):
                return None, (
                    jsonify({"error": "offset must be a non-negative integer"}),
                    400,
                )
            if offset < 0:
                return None, (
                    jsonify({"error": "offset must be a non-negative integer"}),
                    400,
                )

        raw_status = request.args.get("status")
        status_filter = None
        if raw_status is not None:
            try:
                status_filter = RunStatus(raw_status)
            except ValueError:
                return None, (
                    jsonify({"error": f"invalid status: {redact_text(raw_status)}"}),
                    400,
                )
        return (limit, offset, status_filter), None

    @app.after_request
    def _security_headers(response):
        response.headers.setdefault("Cache-Control", "no-store")
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        return response

    @app.get("/health")
    def health():
        return jsonify({"status": "ok"}), 200

    @app.post("/runs")
    def create_run():
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict) or not payload.get("spider_name"):
            return jsonify({"error": "spider_name is required"}), 400

        try:
            record = run_service.create_run(
                spider_name=payload["spider_name"],
                parameters=payload.get("parameters"),
            )
        except UnknownSpiderError as exc:
            return jsonify({"error": redact_text(str(exc))}), 404
        except QuotaExceededError as exc:
            return jsonify({"error": redact_text(str(exc))}), 429
        except ValueError as exc:
            return jsonify({"error": redact_text(str(exc))}), 400
        except Exception as exc:
            log.error("Control API create_run backend error: %s", redact_exception(exc))
            return jsonify({"error": "control plane backend unavailable"}), 503

        log.info(
            "AUDIT create_run run_id=%s spider=%s remote=%s status=%s",
            record.run_id,
            record.spider_name,
            _effective_client_ip(),
            record.status.value,
        )
        return jsonify(PublicRunView(record)), 202

    @app.get("/runs")
    def list_runs():
        parsed, err_resp = _parse_list_query()
        if err_resp is not None:
            return err_resp
        assert parsed is not None
        limit, offset, status_filter = parsed
        try:
            runs = [
                PublicRunView(rec)
                for rec in run_service.list_runs(
                    limit=limit, offset=offset, status=status_filter
                )
            ]
        except Exception as exc:
            log.error("Control API list_runs backend error: %s", redact_exception(exc))
            return jsonify({"error": "control plane backend unavailable"}), 503
        return jsonify({"runs": runs}), 200

    @app.get("/runs/<run_id>")
    def get_run(run_id: str):
        try:
            record = run_service.get_run(run_id)
        except Exception as exc:
            log.error("Control API get_run backend error: %s", redact_exception(exc))
            return jsonify({"error": "control plane backend unavailable"}), 503
        if record is None:
            return jsonify({"error": "run not found"}), 404
        return jsonify(PublicRunView(record)), 200

    @app.get("/admin/runs")
    def admin_list_runs():
        parsed, err_resp = _parse_list_query()
        if err_resp is not None:
            return err_resp
        assert parsed is not None
        limit, offset, status_filter = parsed
        try:
            runs = [
                AdminRunView(rec)
                for rec in run_service.list_runs(
                    limit=limit, offset=offset, status=status_filter
                )
            ]
        except Exception as exc:
            log.error(
                "Control API admin_list_runs backend error: %s", redact_exception(exc)
            )
            return jsonify({"error": "control plane backend unavailable"}), 503
        return jsonify({"runs": runs}), 200

    @app.get("/admin/runs/<run_id>")
    def admin_get_run(run_id: str):
        try:
            record = run_service.get_run(run_id)
        except Exception as exc:
            log.error(
                "Control API admin_get_run backend error: %s", redact_exception(exc)
            )
            return jsonify({"error": "control plane backend unavailable"}), 503
        if record is None:
            return jsonify({"error": "run not found"}), 404
        return jsonify(AdminRunView(record)), 200

    @app.post("/runs/<run_id>/stop")
    def stop_run(run_id: str):
        try:
            record = run_service.stop_run(run_id)
        except Exception as exc:
            log.error("Control API stop_run backend error: %s", redact_exception(exc))
            return jsonify({"error": "control plane backend unavailable"}), 503
        if record is None:
            return jsonify({"error": "run not found"}), 404
        log.info(
            "AUDIT stop_run run_id=%s spider=%s remote=%s status=%s",
            record.run_id,
            record.spider_name,
            _effective_client_ip(),
            record.status.value,
        )
        return jsonify(PublicRunView(record)), 202

    return app
