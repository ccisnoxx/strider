# -*- coding: utf-8 -*-
"""Flask control-plane API (submits RunCommands and returns HTTP 202; never runs spiders in-process)."""

from typing import Optional

from feapder.control.service import RunService, UnknownSpiderError


def create_control_app(run_service: RunService, *, import_name: str = __name__):
    """Create a Flask application exposing Run management endpoints."""
    try:
        from flask import Flask, jsonify, request
    except ImportError as exc:
        raise ImportError(
            "Flask is required for create_control_app. Install it with: pip install flask"
        ) from exc

    app = Flask(import_name)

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
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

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
        return jsonify(record.to_dict()), 202

    return app
