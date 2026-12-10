# -*- coding: utf-8 -*-
"""Flask control-plane API (HTTP 202 async dispatch, optional auth, rate limit, body cap, audit log)."""

from collections import deque
import hmac
import threading
import time
from typing import Any, Callable, Dict, Optional

from feapder.control.service import (
    QuotaExceededError,
    RunService,
    UnknownSpiderError,
)
from feapder.utils.log import log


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


def create_control_app(
    run_service: RunService,
    *,
    import_name: str = __name__,
    auth_token: Optional[str] = None,
    authenticator: Optional[Callable[[Any], bool]] = None,
    max_content_length: Optional[int] = 1024 * 1024,
    rate_limit_per_minute: Optional[int] = None,
    require_auth_for_health: bool = False,
):
    """Create a Flask application exposing Run management endpoints."""
    try:
        from flask import Flask, jsonify, request
    except ImportError as exc:
        raise ImportError(
            "Flask is required for create_control_app. Install it with: pip install flask"
        ) from exc

    app = Flask(import_name)
    if max_content_length is not None:
        app.config["MAX_CONTENT_LENGTH"] = int(max_content_length)

    rate_limiter = (
        _SlidingWindowRateLimiter(rate_limit_per_minute)
        if rate_limit_per_minute is not None
        else None
    )

    @app.errorhandler(413)
    def payload_too_large(_exc):
        return jsonify({"error": "request payload too large"}), 413

    @app.before_request
    def _enforce_security():
        is_health = request.path == "/health"

        if not is_health or require_auth_for_health:
            if authenticator is not None:
                if not authenticator(request):
                    return jsonify({"error": "unauthorized"}), 401
            elif auth_token is not None:
                supplied = None
                auth_header = request.headers.get("Authorization", "")
                if auth_header.startswith("Bearer "):
                    supplied = auth_header[7:].strip()
                elif "X-API-Key" in request.headers:
                    supplied = request.headers.get("X-API-Key", "").strip()
                if not supplied or not hmac.compare_digest(
                    supplied.encode("utf-8"), auth_token.encode("utf-8")
                ):
                    return jsonify({"error": "unauthorized"}), 401

        if rate_limiter is not None and not is_health:
            client_key = request.remote_addr or "unknown"
            if not rate_limiter.allow(client_key):
                return jsonify({"error": "rate limit exceeded"}), 429

        return None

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
            return jsonify({"error": str(exc)}), 404
        except QuotaExceededError as exc:
            return jsonify({"error": str(exc)}), 429
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

        log.info(
            "AUDIT create_run run_id=%s spider=%s remote=%s status=%s",
            record.run_id,
            record.spider_name,
            request.remote_addr,
            record.status.value,
        )
        return jsonify(record.to_dict()), 202

    @app.get("/runs")
    def list_runs():
        raw_limit = request.args.get("limit")
        if raw_limit is None:
            limit = 50
        else:
            try:
                limit = int(raw_limit)
            except (TypeError, ValueError):
                return jsonify({"error": "limit must be an integer between 1 and 500"}), 400
            if limit < 1 or limit > 500:
                return jsonify({"error": "limit must be an integer between 1 and 500"}), 400
        runs = [rec.to_dict() for rec in run_service.list_runs(limit=limit)]
        return jsonify({"runs": runs}), 200

    @app.get("/runs/<run_id>")
    def get_run(run_id: str):
        record = run_service.get_run(run_id)
        if record is None:
            return jsonify({"error": "run not found"}), 404
        return jsonify(record.to_dict()), 200

    @app.post("/runs/<run_id>/stop")
    def stop_run(run_id: str):
        record = run_service.stop_run(run_id)
        if record is None:
            return jsonify({"error": "run not found"}), 404
        log.info(
            "AUDIT stop_run run_id=%s spider=%s remote=%s status=%s",
            record.run_id,
            record.spider_name,
            request.remote_addr,
            record.status.value,
        )
        return jsonify(record.to_dict()), 202

    return app
