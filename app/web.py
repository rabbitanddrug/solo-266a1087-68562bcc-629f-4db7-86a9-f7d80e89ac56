"""Flask 应用：单线计件页与 JSON API。

页面（``GET /``）提供：报件数、开首班/换班、按班号查产量、
按误开班号撤销误换班、WAL 字节与恢复字节展示、写入流水，
以及仅在 ``FAULT_INJECTION=1`` 时出现的“半写强退”复现按钮。
"""

from __future__ import annotations

import os
from typing import Any

from flask import Flask, jsonify, render_template, request

from .store import Conflict, NotFound, Store, StoreError


def _payload() -> dict[str, Any]:
    if request.is_json:
        data = request.get_json(silent=True)
        return data if isinstance(data, dict) else {}
    if request.form:
        return request.form.to_dict()
    # 兼容 text/plain / 无 content-type 的 JSON 体
    raw = request.get_data(as_text=True)
    if raw:
        import json
        try:
            data = json.loads(raw)
            return data if isinstance(data, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def create_app(data_dir: str | None = None, fault_injection: bool | None = None) -> Flask:
    app = Flask(__name__)
    app.json.ensure_ascii = False  # 中文键/值直接输出 UTF-8

    if data_dir is None:
        data_dir = os.environ.get("DATA_DIR") or os.path.join(os.getcwd(), "data")
    if fault_injection is None:
        fault_injection = os.environ.get("FAULT_INJECTION", "").strip().lower() in {
            "1", "true", "yes", "on"
        }

    store = Store(data_dir, fault_injection=fault_injection)
    app.extensions["piece_store"] = store

    def store_of() -> Store:
        return app.extensions["piece_store"]

    @app.errorhandler(StoreError)
    def handle_store_error(exc: StoreError):
        return jsonify({"ok": False, "error": {"code": type(exc).__name__,
                                               "status": exc.status_code,
                                               "message": str(exc)}}), exc.status_code

    @app.errorhandler(404)
    def handle_404(exc):
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": {"code": "NotFound",
                                                   "message": "接口或资源不存在"}}), 404
        return render_template("index.html"), 404

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/health")
    def health():
        s = store_of()
        return jsonify({
            "ok": True,
            "service": "single-line-piece-wal",
            "pid": os.getpid(),
            "data_dir": s.data_dir,
            "wal_path": s.wal_path,
            "wal_size_bytes": s.wal.file_size(),
            "fault_injection": s.fault_injection,
            "active": s.state["active"],
            "recovery_read_bytes": s.recovery.read_bytes,
            "writable": s.write_blocked_reason() is None,
            "blocked_reason": s.write_blocked_reason(),
        })

    @app.get("/api/stats")
    def api_stats():
        return jsonify(store_of().stats())

    @app.get("/api/state")
    def api_state():
        return jsonify(store_of().snapshot())

    @app.get("/api/shifts")
    def api_shifts():
        no = request.args.get("shift_no") or request.args.get("no")
        if no:
            view = store_of().shift_view(no)
            if view is None:
                raise NotFound(f"查无此班号: {no}")
            return jsonify({"ok": True, "shift": view})
        return jsonify({"ok": True, "shifts": store_of().list_shifts()})

    @app.get("/api/shifts/<path:shift_no>")
    def api_shift_detail(shift_no: str):
        view = store_of().shift_view(shift_no)
        if view is None:
            raise NotFound(f"查无此班号: {shift_no}")
        return jsonify({"ok": True, "shift": view})

    @app.get("/api/merges")
    def api_merges():
        return jsonify({"ok": True, "merges": store_of().list_merges()})

    @app.post("/api/open")
    def api_open():
        p = _payload()
        result = store_of().open_shift(p.get("shift_no") or p.get("班号"), p.get("note"))
        return jsonify(result), 201

    @app.post("/api/report")
    def api_report():
        p = _payload()
        result = store_of().report(p.get("qty") if p.get("qty") is not None else p.get("件数"),
                                   p.get("ref"))
        return jsonify(result), 201

    @app.post("/api/change")
    @app.post("/api/change-shift")
    def api_change():
        p = _payload()
        new_no = p.get("new_shift_no") or p.get("shift_no") or p.get("新班号")
        result = store_of().change_shift(new_no, p.get("note"))
        return jsonify(result), 201

    @app.post("/api/undo")
    def api_undo():
        p = _payload()
        target = p.get("shift_no") or p.get("target_shift_no") or p.get("误开班号") or p.get("班号")
        result = store_of().undo_accidental_change(target)
        return jsonify(result), 200 if result.get("idempotent") else 201

    @app.post("/api/debug/crash-half-undo")
    def api_debug_crash():
        p = _payload()
        target = p.get("shift_no") or p.get("target_shift_no") or p.get("误开班号")
        # 该调用不会返回：服务在半笔写入后被 SIGKILL。
        store_of().debug_crash_half_undo(target)
        return jsonify({"ok": True}), 200  # pragma: no cover

    @app.post("/api/debug/crash")
    def api_debug_crash_plain():
        """仅 FAULT_INJECTION=1：立即 SIGKILL（不写半帧），用于强退持久性样例。"""
        store_of().debug_crash()
        return jsonify({"ok": True}), 200  # pragma: no cover

    @app.post("/api/debug/fault")
    def api_debug_fault():
        """仅 FAULT_INJECTION=1：让下一笔写入在写到一半时报错（不杀进程）。"""
        p = _payload()
        mode = p.get("mode") or "half_write"
        target = p.get("shift_no") or p.get("新班号") or p.get("target_shift_no")
        result = store_of().debug_fault(mode, shift_no=target)
        return jsonify(result), 200

    @app.post("/api/debug/clear-fault")
    def api_debug_clear_fault():
        """仅 FAULT_INJECTION=1：解除故障注入，等价于存储恢复（不重启进程）。"""
        return jsonify(store_of().clear_write_fault()), 200

    return app
