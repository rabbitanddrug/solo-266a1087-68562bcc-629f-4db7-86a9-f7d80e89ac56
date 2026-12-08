#!/usr/bin/env python3
"""本地样例复现脚本（仅用 Python 标准库）。

三种用法：

1) 本机一键端到端（自动启动 Flask、真实 HTTP、真实 WAL/fsync、真实 SIGKILL）：
     python3 samples/reproduce.py local [--workdir .sample-run] [--port 8000]
   建议用装有 Flask 的解释器运行，例如：
     .venv/bin/python samples/reproduce.py local

2) 驱动已启动的栈（Docker Compose 或本机 Flask）：
     python3 samples/reproduce.py scenario-a          --base-url http://127.0.0.1:8000
     python3 samples/reproduce.py scenario-b-seed     --base-url http://127.0.0.1:8000
     #   docker compose restart piece-line   （挂原卷重启）
     python3 samples/reproduce.py scenario-b-verify   --base-url http://127.0.0.1:8000
     #   docker compose restart piece-line
     python3 samples/reproduce.py scenario-b-persist  --base-url http://127.0.0.1:8000

复现故事：

  A. 误点换班把 S01 在产产量拆到 S02，之后又正常换班到 S03；
     按误开班号 S02 撤销，只合并 S01/S02；S00（更早班）与 S03（之后班）照旧；
     S01、S02 两个原班单号都能查到前班号与合并产量；重复撤销幂等。

  B. 撤销 MERGE 只写半笔即 SIGKILL；挂原卷重启后仍是 T01/T02 两班、
     已确认计件一笔不少、可再次撤销；完整合并在再次重启后仍有效。

  C. ★本次修复的核心场景：换班“写到一半就报错”→ 拒写期内计件页有原因、
     已确认班产量仍可查、写失败的班在重启前后都不存在；存储恢复后不重启进程
     继续报件/换班；随后强退并挂原卷重启，逐笔核对已确认记录、当前班与各班产量。

  D. 同一个 WAL 上自己的核心断言（帧、半写、提交边界、并发、旧版升级）；
     由 tests/check_core.py 提供，可直接用系统 Python 运行。
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class ApiError(RuntimeError):
    def __init__(self, status: int, payload: dict):
        self.status = status
        self.payload = payload
        msg = (payload.get("error") or {}).get("message") if isinstance(payload, dict) else None
        super().__init__(f"HTTP {status}: {msg or payload}")


class ServerUnreachable(RuntimeError):
    pass


class Client:
    def __init__(self, base_url: str, timeout: float = 20.0):
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    def request(self, method: str, path: str, body: dict | None = None,
               timeout: float | None = None):
        url = self.base + path
        data = None
        headers = {}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"error": {"message": raw[:500]}}
            raise ApiError(exc.code, payload) from exc
        except (urllib.error.URLError, ConnectionError, http.client.HTTPException,
                OSError) as exc:
            raise ServerUnreachable(str(exc)) from exc

    def get(self, path: str, timeout: float | None = None):
        return self.request("GET", path, timeout=timeout)

    def post(self, path: str, body: dict | None = None, timeout: float | None = None):
        return self.request("POST", path, body or {}, timeout=timeout)

    def get_raw(self, path: str, timeout: float | None = None):
        """GET 原始响应（用于页面 HTML 冒烟）。"""
        try:
            with urllib.request.urlopen(self.base + path, timeout=timeout or self.timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            return exc.read()
        except (urllib.error.URLError, ConnectionError, http.client.HTTPException,
                OSError) as exc:
            raise ServerUnreachable(str(exc)) from exc


class Reporter:
    def __init__(self, title: str):
        self.title = title
        self.checks = 0
        self.failures: list[str] = []
        print(f"\n{'─' * 72}\n■ {title}\n{'─' * 72}")

    def check(self, cond: bool, msg: str) -> bool:
        self.checks += 1
        if cond:
            print(f"  [PASS] {msg}")
        else:
            self.failures.append(msg)
            print(f"  [FAIL] {msg}")
        return bool(cond)

    def line(self, msg: str) -> None:
        print(f"         {msg}")

    def finish(self) -> bool:
        print(f"  → 核对 {self.checks} 项，失败 {len(self.failures)} 项")
        return not self.failures


def bytes_note(resp: dict) -> str:
    return f"WAL 实际写入 {resp.get('wal_bytes')} 字节" + \
           ("（幂等未写入）" if resp.get("wal_bytes") == 0 else "（已 fsync + 提交边界确认）")


def shift_outputs(c: Client) -> dict[str, int]:
    data = c.get("/api/shifts")
    return {s["shift_no"]: s["own_output"] for s in data["shifts"]}


def active_of(c: Client) -> str | None:
    return c.get("/api/stats")["active"]


# ---------------------------------------------------------------------------
# 阶段 A：误开 + 之后正常换班 + 按误开班号撤销 + 双单号查询 + 重复撤销
# ---------------------------------------------------------------------------
def phase_a(c: Client, r: Reporter) -> None:
    r.line("造数：S00(更早正常班,10) → 正常换班 S01 → 报 12+8=20")
    r.line("      → 【误点换班】S02 → 报 5 → 【之后正常换班】S03 → 报 7")

    resp = c.post("/api/open", {"shift_no": "S00", "note": "更早的正常班"})
    r.check(resp.get("ok") and resp["wal_bytes"] > 0, f"开首班 S00 已落盘：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 10, "ref": "base-shift"})
    r.check(resp["shift_no"] == "S00" and resp["wal_bytes"] > 0,
            f"报件 10 归班 {resp['shift_no']}：{bytes_note(resp)}")

    resp = c.post("/api/change", {"new_shift_no": "S01", "note": "正常换班"})
    r.check(resp["from_shift"] == "S00" and resp["to_shift"] == "S01",
            f"正常换班 S00→S01：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 12})
    r.check(resp["shift_no"] == "S01", f"报件 12 按落盘顺序归入 {resp['shift_no']}：{bytes_note(resp)}")
    resp = c.post("/api/report", {"qty": 8})
    r.check(resp["shift_no"] == "S01" and resp["shift_own_output"] == 20,
            f"报件 8 后 S01 直接产量 {resp['shift_own_output']}：{bytes_note(resp)}")

    resp = c.post("/api/change", {"new_shift_no": "S02", "note": "值班员误点换班"})
    r.check(resp["from_shift"] == "S01" and resp["to_shift"] == "S02",
            f"【误开】换班 S01→S02，分界 {resp['boundary_id']}：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 5})
    r.check(resp["shift_no"] == "S02", f"误开后报件 5 归入新班 S02：{bytes_note(resp)}")

    resp = c.post("/api/change", {"new_shift_no": "S03", "note": "之后的正常换班"})
    r.check(resp["from_shift"] == "S02" and resp["to_shift"] == "S03",
            f"之后正常换班 S02→S03（不影响待撤销分界）：{bytes_note(resp)}")

    resp = c.post("/api/report", {"qty": 7})
    r.check(resp["shift_no"] == "S03", f"报件 7 归入当前班 S03：{bytes_note(resp)}")

    q01 = c.get("/api/shifts/S01")["shift"]
    q02 = c.get("/api/shifts/S02")["shift"]
    r.check(q02["前班号"] == "S01", f"撤销前查误开班 S02 的前班号 = {q02['前班号']}（应 S01）")
    r.check(q01["前班号"] == "S00", f"撤销前查原班 S01 的前班号 = {q01['前班号']}（应 S00）")
    r.check(q01["本班直接产量"] == 20 and q02["本班直接产量"] == 5,
            f"撤销前两单各自产量 S01={q01['本班直接产量']} / S02={q02['本班直接产量']}")

    print("\n  -- 按误开的班号 S02 撤销那次换班 --")
    und = c.post("/api/undo", {"shift_no": "S02"})
    r.check(und.get("ok") and not und.get("idempotent"), "撤销请求确认成功（首次合并）")
    r.check(und["wal_bytes"] > 0, f"MERGE 记录确认写入：{bytes_note(und)}")
    m = und["merge"]
    r.check((m["front_shift_no"], m["back_shift_no"]) == ("S01", "S02"),
            f"只合并误分界两侧：{m['front_shift_no']} + {m['back_shift_no']}（未碰 S00/S03）")
    r.check(m["merged_output"] == 25, f"合并后产量 = {m['merged_output']}（20+5，应 25）")

    q01 = c.get("/api/shifts/S01")["shift"]
    q02 = c.get("/api/shifts/S02")["shift"]
    q00 = c.get("/api/shifts/S00")["shift"]
    q03 = c.get("/api/shifts/S03")["shift"]
    r.check(q01["合并后产量"] == 25, f"用原班单号 S01 查询：合并后产量 {q01['合并后产量']}（应 25）")
    r.check(q02["合并后产量"] == 25, f"用原班单号 S02 查询：合并后产量 {q02['合并后产量']}（应 25）")
    r.check(q01["前班号"] == "S00", f"S01 仍可查到前班号 {q01['前班号']}")
    r.check(q02["前班号"] == "S01", f"S02 仍可查到前班号 {q02['前班号']}")
    r.check(q01["merge"] is not None and q02["merge"] is not None, "两张原班单都挂同一合并记录")
    r.check(q00["合并后产量"] == 10, f"更早班 S00 产量照旧 = {q00['合并后产量']}（应 10）")
    r.check(q03["合并后产量"] == 7, f"之后正常班 S03 产量照旧 = {q03['合并后产量']}（应 7）")
    r.check(c.get("/api/stats")["active"] == "S03", "当前班仍是 S03，产线未被撤销操作打断")

    print("\n  -- 重复撤销 S02（模拟值班员重复点击）--")
    again = c.post("/api/undo", {"shift_no": "S02"})
    r.check(again.get("idempotent") is True, "重复撤销返回 idempotent=true")
    r.check(again["wal_bytes"] == 0, f"重复撤销不写 WAL：{bytes_note(again)}")
    stats = c.get("/api/stats")
    r.check(stats["merge_count"] == 1, f"合并记录仍为 1 条（实际 {stats['merge_count']}）")
    r.check(c.get("/api/shifts/S01")["shift"]["合并后产量"] == 25,
            "重复撤销后合并产量仍为 25（没有重复加数）")

    print("\n  -- 页面字节指标 --")
    rec = stats["recovery"]
    r.line(f"启动恢复读到字节数 = {rec['read_bytes']}（有效帧 {rec['valid_frames']}，"
           f"提交边界 {rec['committed_bytes']} B，截断尾部 {rec['tail_truncated_bytes']} B）")
    r.line(f"最近一次确认写入 = {stats['write']['last_bytes']} B；"
           f"本进程累计写入 = {stats['write']['process_total_bytes']} B；"
           f"WAL 文件 = {stats['wal_size_bytes']} B")
    r.check(stats["write"]["last_bytes"] > 0, "统计接口报告了每次确认的实际写入字节")


# ---------------------------------------------------------------------------
# 阶段 B：半笔撤销强退（保留的旧故事）
# ---------------------------------------------------------------------------
def phase_b_seed(c: Client, r: Reporter) -> None:
    r.line("造数（全新卷）：T00=10 → T01=11+13=24 →【误开】T02=6 →【正常】T03=8；合计 48")
    c.post("/api/open", {"shift_no": "T00"})
    c.post("/api/report", {"qty": 10})
    c.post("/api/change", {"new_shift_no": "T01"})
    c.post("/api/report", {"qty": 11})
    c.post("/api/report", {"qty": 13})
    c.post("/api/change", {"new_shift_no": "T02", "note": "误点换班"})
    c.post("/api/report", {"qty": 6})
    c.post("/api/change", {"new_shift_no": "T03", "note": "之后正常换班"})
    c.post("/api/report", {"qty": 8})

    before = c.get("/api/stats")
    r.check(before["shift_count"] == 4 and before["merge_count"] == 0,
            f"崩溃前 4 个班单、0 合并（实际 shifts={before['shift_count']} merges={before['merge_count']}）")
    r.check(bool(before.get("fault_injection")), "服务已开启故障注入 FAULT_INJECTION=1")

    print("\n  -- 调用 /api/debug/crash-half-undo：半笔 MERGE 后 SIGKILL --")
    try:
        c.post("/api/debug/crash-half-undo", {"shift_no": "T02"}, timeout=10)
        r.check(False, "崩溃接口不应正常返回响应")
    except ServerUnreachable as exc:
        r.check(True, f"崩溃请求连接中断（预期）")
    except ApiError as exc:
        r.check(False, f"崩溃接口返回了 HTTP {exc.status}（故障注入未启用？）：{exc}")

    deadline = time.time() + 10
    down = False
    while time.time() < deadline:
        try:
            c.get("/api/health", timeout=2)
        except ServerUnreachable:
            down = True
            break
        time.sleep(0.3)
    r.check(down, "强退后健康检查不可达（服务进程已退出，WAL 留下半笔帧）")


def phase_b_verify(c: Client, r: Reporter) -> None:
    stats = c.get("/api/stats")
    rec = stats["recovery"]
    r.line(f"重启恢复：读到 {rec['read_bytes']} 字节，起始 WAL {rec['wal_size']} B，"
           f"有效帧 {rec['valid_frames']}，提交边界 {rec['committed_bytes']} B，"
           f"截断半写尾部 {rec['tail_truncated_bytes']} B")
    r.check(rec["read_bytes"] > 0, f"启动恢复读到字节数 > 0（{rec['read_bytes']}）")
    r.check(rec["tail_truncated_bytes"] > 0,
            f"半写撤销尾部被识别并截断（{rec['tail_truncated_bytes']} B）")
    r.check(rec["valid_frames"] == 9,
            f"回放 9 条已确认业务记录（实际 {rec['valid_frames']}；半笔 MERGE 未确认、不计入）")
    r.check(stats["merge_count"] == 0, "重启后仍无合并：原来 T01/T02 两班都在")
    r.check(stats["active"] == "T03", "当前班仍为 T03")

    t00 = c.get("/api/shifts/T00")["shift"]
    t01 = c.get("/api/shifts/T01")["shift"]
    t02 = c.get("/api/shifts/T02")["shift"]
    t03 = c.get("/api/shifts/T03")["shift"]
    r.check(t01["本班直接产量"] == 24, f"T01 原产量 {t01['本班直接产量']} == 24")
    r.check(t02["本班直接产量"] == 6, f"T02 原产量 {t02['本班直接产量']} == 6")
    total = sum(q["本班直接产量"] for q in (t00, t01, t02, t03))
    r.check(total == 48, f"已确认计件合计 {total} == 48，一笔不少")
    r.check(t01["前班号"] == "T00" and t02["前班号"] == "T01",
            "前班号链路完整：T01→T00，T02→T01")

    print("\n  -- 半写恢复后重新按 T02 撤销 --")
    und = c.post("/api/undo", {"shift_no": "T02"})
    r.check(und.get("ok") and not und.get("idempotent"), "重新撤销成功")
    r.check(und["wal_bytes"] > 0, f"完整 MERGE 已落盘：{bytes_note(und)}")
    m = und["merge"]
    r.check((m["front_shift_no"], m["back_shift_no"], m["merged_output"]) == ("T01", "T02", 30),
            f"合并 T01+T02 = {m['merged_output']}（应 30）")
    q1 = c.get("/api/shifts/T01")["shift"]
    q2 = c.get("/api/shifts/T02")["shift"]
    r.check(q1["合并后产量"] == 30 and q2["合并后产量"] == 30,
            "T01/T02 两个原班单号都查到合并产量 30")
    r.check(c.get("/api/shifts/T00")["shift"]["合并后产量"] == 10, "T00 照旧 10")
    r.check(c.get("/api/shifts/T03")["shift"]["合并后产量"] == 8, "T03 照旧 8")

    again = c.post("/api/undo", {"shift_no": "T02"})
    r.check(again["idempotent"] and again["wal_bytes"] == 0, "再次重复撤销幂等、0 写入、不加数")
    r.check(c.get("/api/stats")["merge_count"] == 1, "合并记录恰好 1 条")


def phase_b_persist(c: Client, r: Reporter) -> None:
    stats = c.get("/api/stats")
    rec = stats["recovery"]
    r.line(f"第二次重启恢复：读到 {rec['read_bytes']} 字节，有效帧 {rec['valid_frames']}")
    r.check(stats["merge_count"] == 1, f"已确认的合并重启后仍有效（merge_count={stats['merge_count']}）")
    r.check(rec["valid_frames"] == 10,
            f"WAL 回放 10 条记录（9 条业务 + 1 条 MERGE；实际 {rec['valid_frames']}）")
    q1 = c.get("/api/shifts/T01")["shift"]
    q2 = c.get("/api/shifts/T02")["shift"]
    r.check(q1["合并后产量"] == 30 and q2["合并后产量"] == 30,
            "重启后 T01/T02 合并产量仍为 30")
    r.check(q2["merge"] is not None and q2["merge"]["merge_id"] == q1["merge"]["merge_id"],
            "两张原班单号解析到同一条合并记录")
    r.check(c.get("/api/shifts/T03")["shift"]["合并后产量"] == 8, "T03 产量仍照旧 8")


# ---------------------------------------------------------------------------
# 阶段 C：本次修复的核心 —— 写到一半报错、同进程续写、强退后持久
# ---------------------------------------------------------------------------
C_OUTAGE_QTY = 7       # 拒写期尝试报 7：被拒绝、未确认；恢复后重试成功并计入
C_OK_QTY_1 = 9         # 失败前 K01 已确认的报件
C_OK_QTY_2 = 6         # 恢复后续写、归入新班 K02 的报件
C_OK_QTY_3 = 4         # 并发报件后再报一笔
C_CONCURRENT = 100     # 并发报件笔数（每笔 1 件，全部归 K02）


def phase_c_seed(c: Client, r: Reporter) -> None:
    r.line("造数：K00=10 → 换班 K01 → 报 9（确认）→ 换班 K02 写到一半失败")
    r.line("      拒写期：报 7 被拒、产量可查；存储恢复后重试报 7 成功 → 换班 K02")
    r.line("      → 报 6 + 并发 100 笔 + 报 4，然后强退")

    resp = c.post("/api/open", {"shift_no": "K00"})
    r.check(resp.get("ok") and resp["wal_bytes"] > 0, f"开首班 K00 已确认：{bytes_note(resp)}")
    resp = c.post("/api/report", {"qty": 10})
    r.check(resp["shift_no"] == "K00" and resp["shift_own_output"] == 10,
            f"K00 报件 10：{bytes_note(resp)}")
    resp = c.post("/api/change", {"new_shift_no": "K01"})
    r.check(resp["to_shift"] == "K01", f"换班 K00→K01 已确认：{bytes_note(resp)}")
    resp = c.post("/api/report", {"qty": C_OK_QTY_1})
    r.check(resp["shift_no"] == "K01", f"K01 报件 {C_OK_QTY_1} 已确认：{bytes_note(resp)}")

    before_outputs = shift_outputs(c)
    before_active = active_of(c)
    before_seq = c.get("/api/stats")["seq"]
    before_frames = c.get("/api/stats")["seq"]  # seq 连续分配；已确认帧数 == seq
    before_size = c.get("/api/stats")["wal_size_bytes"]

    print("\n  -- 让下一笔换班写到一半就报错（不杀进程）--")
    # 先武装，再通过测试接口触发一次“报件写到一半失败”？这里直接换班：
    # 武装 shift_no=K02，然后调用 /api/change 触发半写失败。
    armed = c.post("/api/debug/fault", {"mode": "half_write", "shift_no": "K02"})
    r.check(armed.get("ok") and armed.get("armed"), "已武装：下一笔换班 K01→K02 写到一半失败")
    print(f"  注入前：active={before_active} 各班产量={before_outputs} seq={before_seq} "
          f"有效帧={before_frames} WAL={before_size}B")

    # 再触发一次“报件写到一半”的场景放在后面：这里换班先失败。
    try:
        c.post("/api/change", {"new_shift_no": "K02"})
        r.check(False, "写到一半的换班不应返回成功")
    except ApiError as exc:
        r.check(exc.status == 503, f"写到一半的换班返回 HTTP {exc.status}（应 503）")
        r.line(f"  错误信息：{exc}")
        err = (exc.payload or {}).get("error", {})
        r.check(err.get("code") == "WriteFailed", f"错误码 {err.get('code')} == WriteFailed")

    stats = c.get("/api/stats")
    after_outputs = shift_outputs(c)
    r.check(after_outputs == before_outputs, f"失败后各班产量不变：{after_outputs}")
    r.check(stats["active"] == before_active, f"失败后当前班仍是 {before_active}")
    r.check("K02" not in after_outputs, "写失败的换班没有创建 K02（重启前也不存在）")
    r.check(stats["seq"] == before_seq, f"失败记录未推进已确认序号（仍 {before_seq}）")
    r.check(stats["health"]["writable"] is False, "存储进入“不可安全追加”：writable=false")
    r.line(f"  计件页拒写原因：{stats['health']['blocked_reason']}")
    r.check(bool(stats["health"]["blocked_reason"]), "计件页有明确的拒写原因")
    r.check(stats["wal_size_bytes"] == stats["wal_committed_bytes"],
            f"WAL 尾部已回滚：文件 {stats['wal_size_bytes']}B == 提交边界 "
            f"{stats['wal_committed_bytes']}B")

    print("\n  -- 拒写期：写操作被拒，已确认班产量仍可查 --")
    for path, body, label in [
        ("/api/report", {"qty": C_OUTAGE_QTY}, "报件"),
        ("/api/change", {"new_shift_no": "K03"}, "换班"),
        ("/api/open", {"shift_no": "K99"}, "开首班"),
        ("/api/undo", {"shift_no": "K01"}, "撤销"),
    ]:
        try:
            c.post(path, body)
            r.check(False, f"拒写期 {label} 应返回 503")
        except ApiError as exc:
            r.check(exc.status == 503, f"拒写期 {label} 被拒绝（HTTP {exc.status}）")
    r.check(shift_outputs(c) == before_outputs, "拒写期已确认班产量仍可查询且不变")
    q = c.get("/api/shifts/K00")["shift"]
    r.check(q["本班直接产量"] == 10, "查询 K00 仍为 10 件")
    q = c.get("/api/shifts/K01")["shift"]
    r.check(q["本班直接产量"] == C_OK_QTY_1, f"查询 K01 仍为 {C_OK_QTY_1} 件")
    r.check(c.get("/api/health")["blocked_reason"] is not None, "/api/health 也报告拒写原因")
    r.check(c.get_raw("/").startswith(b"<!DOCTYPE"), "计件页 GET / 仍可打开（页面展示拒写原因与已确认产量）")

    print("\n  -- 存储恢复（解除故障），不重启进程：下一次写入自动校验并继续 --")
    cleared = c.post("/api/debug/clear-fault")
    r.check(cleared.get("ok"), "故障注入已解除（等价于存储恢复）")
    retry = c.post("/api/report", {"qty": C_OUTAGE_QTY})
    r.check(retry["shift_no"] == "K01",
            f"恢复后第一次写入成功（报件 {C_OUTAGE_QTY} 归原当前班 K01）")
    r.check(retry["shift_own_output"] == C_OK_QTY_1 + C_OUTAGE_QTY,
            f"K01 直接产量 {C_OK_QTY_1}+{C_OUTAGE_QTY}={retry['shift_own_output']}")
    stats = c.get("/api/stats")
    r.check(stats["health"]["writable"] is True and stats["health"]["repair_count"] >= 1,
            f"同进程自动修复 {stats['health']['repair_count']} 次，writable=true")
    r.check(stats["health"]["last_repair"] is not None, "修复统计可见（截断/校验字节）")

    resp = c.post("/api/change", {"new_shift_no": "K02"})
    r.check(resp["from_shift"] == "K01" and resp["to_shift"] == "K02",
            f"恢复后换班 K01→K02 成功（写失败的班号重新可用）：{bytes_note(resp)}")
    resp = c.post("/api/report", {"qty": C_OK_QTY_2})
    r.check(resp["shift_no"] == "K02", f"换班后报件 {C_OK_QTY_2} 按落盘顺序归入 K02")

    print("\n  -- 并发报件：按落盘顺序归班，每笔只计一班 --")
    import threading
    results: list[dict] = []
    lock = threading.Lock()

    def worker() -> None:
        for _ in range(10):
            try:
                res = c.post("/api/report", {"qty": 1})
                with lock:
                    results.append(res)
            except ApiError as exc:
                with lock:
                    results.append({"ok": False, "error": str(exc)})

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok = [x for x in results if x.get("ok")]
    r.check(len(ok) == C_CONCURRENT, f"并发 10×10 报件全部确认（实际 {len(ok)}）")
    seqs = [x["seq"] for x in ok]
    r.check(len(set(seqs)) == C_CONCURRENT and seqs == sorted(seqs),
            f"{C_CONCURRENT} 笔确认序号互不相同且按落盘顺序递增")
    r.check(all(x["shift_no"] == "K02" for x in ok), "并发报件全部归入当时当前班 K02")

    resp = c.post("/api/report", {"qty": C_OK_QTY_3})
    r.check(resp["shift_no"] == "K02"
            and resp["shift_own_output"] == C_OK_QTY_2 + C_CONCURRENT + C_OK_QTY_3,
            f"并发后再报 {C_OK_QTY_3}：K02 产量 {resp['shift_own_output']}")

    final_outputs = shift_outputs(c)
    final_active = active_of(c)
    final_stats = c.get("/api/stats")
    r.line(f"强退前快照：active={final_active} 产量={final_outputs} "
           f"seq={final_stats['seq']}（=已确认帧数）WAL={final_stats['wal_size_bytes']}B")
    r.check(final_outputs == {"K00": 10, "K01": C_OK_QTY_1 + C_OUTAGE_QTY,
                              "K02": C_OK_QTY_2 + C_CONCURRENT + C_OK_QTY_3},
            f"强退前各班产量符合预期：{final_outputs}")
    with open(os.path.join(os.environ.get("PIECE_SAMPLE_DIR", "."), "c-before-crash.json"),
              "w", encoding="utf-8") as fh:
        json.dump({"outputs": final_outputs, "active": final_active,
                   "seq": final_stats["seq"],
                   "frames": final_stats["seq"],
                   "wal_size": final_stats["wal_size_bytes"]}, fh, ensure_ascii=False)

    print("\n  -- 强退（SIGKILL，不优雅关闭）--")
    try:
        c.post("/api/debug/crash", timeout=10)
        r.check(False, "强退接口不应正常返回")
    except ServerUnreachable:
        r.check(True, "强退请求连接中断（预期：SIGKILL）")
    except ApiError as exc:
        r.check(False, f"强退接口返回 HTTP {exc.status}：{exc}")
    wait_down(c, r)


def phase_c_verify(c: Client, r: Reporter) -> None:
    stats = c.get("/api/stats")
    rec = stats["recovery"]
    snap_path = os.path.join(os.environ.get("PIECE_SAMPLE_DIR", "."), "c-before-crash.json")
    with open(snap_path, encoding="utf-8") as fh:
        snap = json.load(fh)
    r.line(f"挂原卷重启：恢复读到 {rec['read_bytes']}B，有效帧 {rec['valid_frames']}，"
           f"提交边界 {rec['committed_bytes']}B，截断未确认尾部 {rec['tail_truncated_bytes']}B")
    r.check(rec["valid_frames"] == snap["frames"],
            f"重启回放有效帧 {rec['valid_frames']} == 强退前 {snap['frames']}")
    r.check(stats["seq"] == snap["seq"], f"已确认序号 {stats['seq']} == 强退前 {snap['seq']}")
    r.check(stats["active"] == snap["active"], f"当前班 {stats['active']} == 强退前 {snap['active']}")
    outputs = shift_outputs(c)
    r.check(outputs == snap["outputs"],
            f"各班产量与强退前一致：{outputs}")
    total = sum(outputs.values())
    r.check(total == 10 + (C_OK_QTY_1 + C_OUTAGE_QTY) + (C_OK_QTY_2 + C_CONCURRENT + C_OK_QTY_3),
            f"已确认计件合计 {total} 件，一笔不少")
    r.check("K02" in outputs and "K99" not in outputs and "K03" not in outputs,
            "成功换班的 K02 在；写失败/被拒的 K99、K03 都不在")
    k01 = c.get("/api/shifts/K01")["shift"]
    k02 = c.get("/api/shifts/K02")["shift"]
    r.check(k01["前班号"] == "K00" and k02["前班号"] == "K01", "前班号链路 K00→K01→K02 完整")
    r.check(k01["本班直接产量"] == C_OK_QTY_1 + C_OUTAGE_QTY,
            f"K01 产量 {k01['本班直接产量']} 未混入拒写期被拒的那笔")
    r.check(stats["health"]["writable"] is True, "重启后可直接继续写入，无需修复")
    # 重启后仍能正常报件/换班
    resp = c.post("/api/report", {"qty": 2})
    r.check(resp["shift_no"] == "K02" and resp["shift_own_output"] ==
            C_OK_QTY_2 + C_CONCURRENT + C_OK_QTY_3 + 2, "重启后报件 2 正常归 K02")
    resp = c.post("/api/change", {"new_shift_no": "K04"})
    r.check(resp["to_shift"] == "K04", "重启后换班 K02→K04 成功")
    resp = c.post("/api/report", {"qty": 3})
    r.check(resp["shift_no"] == "K04", "重启后新班 K04 可继续报件")


def wait_down(c: Client, r: Reporter) -> None:
    deadline = time.time() + 10
    down = False
    while time.time() < deadline:
        try:
            c.get("/api/health", timeout=2)
        except ServerUnreachable:
            down = True
            break
        time.sleep(0.3)
    r.check(down, "强退后服务进程已退出（健康检查不可达）")


# ---------------------------------------------------------------------------
# 本机自启编排（无 Docker 时的等价端到端）
# ---------------------------------------------------------------------------
def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_server(data_dir: str, port: int, log_path: str) -> subprocess.Popen:
    os.makedirs(data_dir, exist_ok=True)
    log_fh = open(log_path, "ab", buffering=0)
    env = os.environ.copy()
    env.update({
        "DATA_DIR": data_dir,
        "FAULT_INJECTION": "1",
        "FLASK_HOST": "127.0.0.1",
        "FLASK_PORT": str(port),
        "PYTHONUNBUFFERED": "1",
    })
    proc = subprocess.Popen(
        [sys.executable, "-m", "app"],
        cwd=REPO_ROOT, env=env, stdout=log_fh, stderr=subprocess.STDOUT,
    )
    proc._sample_log_fh = log_fh  # type: ignore[attr-defined]
    return proc


def stop_server(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    log_fh = getattr(proc, "_sample_log_fh", None)
    if log_fh is not None:
        try:
            log_fh.close()
        except OSError:
            pass


def wait_health(proc: subprocess.Popen, base: str, log_path: str,
                timeout: float = 45) -> Client:
    c = Client(base, timeout=5)
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"服务进程提前退出 rc={proc.returncode}\n{tail_log(log_path)}")
        try:
            c.get("/api/health")
            return c
        except ServerUnreachable as exc:
            last_err = exc
            time.sleep(0.5)
    raise RuntimeError(f"等待健康检查超时：{last_err}\n{tail_log(log_path)}")


def tail_log(path: str, n: int = 2500) -> str:
    try:
        with open(path, "rb") as fh:
            return fh.read()[-n:].decode("utf-8", "replace")
    except OSError:
        return ""


def run_phase(label: str, fn, client: Client, r: Reporter, total: list[int]) -> None:
    try:
        fn(client, r)
        if not r.finish():
            total[0] += len(r.failures)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] {label} 编排失败: {exc}")
        total[0] += 1


def cmd_local(args: argparse.Namespace) -> int:
    workdir = os.path.abspath(args.workdir or os.path.join(REPO_ROOT, ".sample-run"))
    os.makedirs(workdir, exist_ok=True)
    print(f"样例工作目录（数据卷等价物）: {workdir}")
    failures = [0]

    dir_a = os.path.join(workdir, "a-data")
    dir_b = os.path.join(workdir, "b-data")
    dir_c = os.path.join(workdir, "c-data")
    for d in (dir_a, dir_b, dir_c):
        shutil.rmtree(d, ignore_errors=True)

    # ---- 故事 A：独立数据目录 + 独立进程 ----
    port_a = args.port or free_port()
    log_a = os.path.join(workdir, "a-server.log")
    proc_a = start_server(dir_a, port_a, log_a)
    try:
        try:
            c = wait_health(proc_a, f"http://127.0.0.1:{port_a}", log_a)
            run_phase("样例 A", phase_a, c,
                      Reporter("样例 A（本机）：误开后已正常换班 → 按误开班号撤销 → 双单号查询"),
                      failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 A 启动失败: {exc}")
            print(tail_log(log_a))
            failures[0] += 1
    finally:
        stop_server(proc_a)

    # ---- 故事 B：同一数据目录经历 半写强退 -> 重启 -> 再重启 ----
    port_b = args.port or free_port()
    log_b = os.path.join(workdir, "b-server.log")
    proc_b = start_server(dir_b, port_b, log_b)
    try:
        try:
            c = wait_health(proc_b, f"http://127.0.0.1:{port_b}", log_b)
            run_phase("样例 B-1", phase_b_seed, c,
                      Reporter("样例 B-1（本机）：播种 + 半笔撤销强退"), failures)
            rc = proc_b.wait(timeout=20)
            print(f"  服务进程退出码 = {rc}（-9 表示被 SIGKILL 强退）")
            if rc != -9:
                failures[0] += 1
                print("  [FAIL] 期望退出码 -9 (SIGKILL)")
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 B-1 编排失败: {exc}")
            print(tail_log(log_b))
            failures[0] += 1
    finally:
        stop_server(proc_b)

    proc_b2 = start_server(dir_b, port_b, log_b)
    try:
        c2 = wait_health(proc_b2, f"http://127.0.0.1:{port_b}", log_b)
        run_phase("样例 B-2", phase_b_verify, c2,
                  Reporter("样例 B-2（本机，挂原卷重启）：半写恢复 + 原两班仍在 + 重新撤销"),
                  failures)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 样例 B-2 编排失败: {exc}")
        print(tail_log(log_b))
        failures[0] += 1
    finally:
        stop_server(proc_b2)

    proc_b3 = start_server(dir_b, port_b, log_b)
    try:
        c3 = wait_health(proc_b3, f"http://127.0.0.1:{port_b}", log_b)
        run_phase("样例 B-3", phase_b_persist, c3,
                  Reporter("样例 B-3（本机，再次重启）：已确认合并仍有效"), failures)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 样例 B-3 编排失败: {exc}")
        print(tail_log(log_b))
        failures[0] += 1
    finally:
        stop_server(proc_b3)

    # ---- 故事 C：写到一半报错 -> 同进程续写 -> 强退 -> 挂原卷重启 ----
    port_c = free_port()
    log_c = os.path.join(workdir, "c-server.log")
    os.environ["PIECE_SAMPLE_DIR"] = workdir
    proc_c = start_server(dir_c, port_c, log_c)
    try:
        c = wait_health(proc_c, f"http://127.0.0.1:{port_c}", log_c)
        run_phase("样例 C-1", phase_c_seed, c,
                  Reporter("样例 C-1（本机）：换班写到一半失败 → 拒写/可查 → 同进程续写 → 强退"),
                  failures)
        rc = proc_c.wait(timeout=20)
        print(f"  服务进程退出码 = {rc}（-9 表示被 SIGKILL 强退）")
        if rc != -9:
            failures[0] += 1
            print("  [FAIL] 期望退出码 -9 (SIGKILL)")
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 样例 C-1 编排失败: {exc}")
        print(tail_log(log_c))
        failures[0] += 1
    finally:
        stop_server(proc_c)

    proc_c2 = start_server(dir_c, port_c, log_c)
    try:
        cc = wait_health(proc_c2, f"http://127.0.0.1:{port_c}", log_c)
        run_phase("样例 C-2", phase_c_verify, cc,
                  Reporter("样例 C-2（本机，挂原卷重启）：逐笔保留、当前班与产量一致"),
                  failures)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 样例 C-2 编排失败: {exc}")
        print(tail_log(log_c))
        failures[0] += 1
    finally:
        stop_server(proc_c2)

    print(f"\n{'=' * 72}")
    if failures[0] == 0:
        print("LOCAL SAMPLE DEMO OK：A/B/C 三个复现故事全部核对通过。")
        print(f"WAL 数据保留在 {workdir}（可检查 a-data/wal.log、b-data/wal.log、c-data/wal.log）")
        return 0
    print(f"LOCAL SAMPLE DEMO FAILED：累计失败 {failures[0]} 项")
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="单线计件 WAL 样例复现")
    sub = parser.add_subparsers(dest="command", required=True)

    p_local = sub.add_parser("local", help="本机自启服务并完整复现 A/B/C 三个故事")
    p_local.add_argument("--workdir", default=os.path.join(REPO_ROOT, ".sample-run"))
    p_local.add_argument("--port", type=int, default=0)
    p_local.set_defaults(func=cmd_local)

    for name, fn in [("scenario-a", phase_a),
                     ("scenario-b-seed", phase_b_seed),
                     ("scenario-b-verify", phase_b_verify),
                     ("scenario-b-persist", phase_b_persist),
                     ("scenario-c-seed", phase_c_seed),
                     ("scenario-c-verify", phase_c_verify)]:
        p = sub.add_parser(name)
        p.add_argument("--base-url", default="http://127.0.0.1:8000")
        p.add_argument("--sample-dir", default=os.getcwd())
        p.set_defaults(func=lambda args, fn=fn, name=name: _run_remote_phase(args, fn, name))

    args = parser.parse_args()
    return args.func(args)


def _run_remote_phase(args: argparse.Namespace, fn, name: str) -> int:
    os.environ.setdefault("PIECE_SAMPLE_DIR", os.path.abspath(args.sample_dir))
    c = Client(args.base_url)
    r = Reporter(f"远程阶段 {name} @ {args.base_url}")
    try:
        fn(c, r)
    except ApiError as exc:
        r.check(False, f"接口返回错误: {exc}")
    except ServerUnreachable as exc:
        r.check(False, f"服务不可达: {exc}")
    return 0 if r.finish() else 1


if __name__ == "__main__":
    raise SystemExit(main())
