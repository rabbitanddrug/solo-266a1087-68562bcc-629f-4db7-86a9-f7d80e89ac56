#!/usr/bin/env python3
"""本地样例复现脚本（仅用 Python 标准库）。

两种用法：

1) 本机一键端到端（自动启动 Flask、制造半写强退、挂同一数据卷重启、再重启验证合并持久）：
     python3 samples/reproduce.py local [--workdir .sample-run] [--port 8000]
   建议用装有 Flask 的解释器运行，例如：
     .venv/bin/python samples/reproduce.py local

2) 驱动 Docker Compose 栈的分步阶段（由 samples/docker_demo.sh 编排）：
     python3 samples/reproduce.py scenario-a          --base-url http://127.0.0.1:8000
     python3 samples/reproduce.py scenario-b-seed     --base-url http://127.0.0.1:8000
     #   docker compose restart app
     python3 samples/reproduce.py scenario-b-verify   --base-url http://127.0.0.1:8000
     #   docker compose restart app
     python3 samples/reproduce.py scenario-b-persist  --base-url http://127.0.0.1:8000

两个复现故事：
  A. 误点换班把 S01 在产产量拆到 S02，之后又正常换班到 S03；
     按误开班号 S02 撤销，只合并 S01/S02；S00（更早班）与 S03（之后班）照旧；
     S01、S02 两个原班单号都能查到前班号与合并产量；重复撤销幂等。
  B. 同样的误分界 T01->T02 上，撤销 MERGE 只写半笔即 SIGKILL；
     挂原卷重启后仍是 T01/T02 两班、已确认计件一笔不少、可再次撤销；
     完整合并在再次重启后仍然有效；页面/API 能读到启动恢复字节数与截断字节数。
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
           ("（幂等未写入）" if resp.get("wal_bytes") == 0 else "（已 fsync 确认）")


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
    q00 = c.get("/api/shifts/S00")["shift"]
    q03 = c.get("/api/shifts/S03")["shift"]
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
           f"截断尾部 {rec['tail_truncated_bytes']} B）")
    r.line(f"最近一次确认写入 = {stats['write']['last_bytes']} B；"
           f"本进程累计写入 = {stats['write']['process_total_bytes']} B；"
           f"WAL 文件 = {stats['wal_size_bytes']} B")
    r.check(stats["write"]["last_bytes"] > 0, "统计接口报告了每次确认的实际写入字节")


# ---------------------------------------------------------------------------
# 阶段 B-1：造半写撤销场景并触发强退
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
        r.check(True, f"崩溃请求连接中断（预期）：{exc}")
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


# ---------------------------------------------------------------------------
# 阶段 B-2：挂原卷重启后核对 + 重新撤销 + 幂等
# ---------------------------------------------------------------------------
def phase_b_verify(c: Client, r: Reporter) -> None:
    stats = c.get("/api/stats")
    rec = stats["recovery"]
    r.line(f"重启恢复：读到 {rec['read_bytes']} 字节，起始 WAL {rec['wal_size']} B，"
           f"有效帧 {rec['valid_frames']}，截断半写尾部 {rec['tail_truncated_bytes']} B")
    r.check(rec["read_bytes"] > 0, f"启动恢复读到字节数 > 0（{rec['read_bytes']}）")
    r.check(rec["tail_truncated_bytes"] > 0,
            f"半写撤销尾部被识别并截断（{rec['tail_truncated_bytes']} B）")
    r.check(rec["valid_frames"] == 9,
            f"回放 9 条已确认业务记录（实际 {rec['valid_frames']}；半笔 MERGE 不计入）")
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


# ---------------------------------------------------------------------------
# 阶段 B-3：再重启，已确认合并仍有效
# ---------------------------------------------------------------------------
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


def cmd_local(args: argparse.Namespace) -> int:
    workdir = os.path.abspath(args.workdir or os.path.join(REPO_ROOT, ".sample-run"))
    os.makedirs(workdir, exist_ok=True)
    print(f"样例工作目录（数据卷等价物）: {workdir}")
    total_fail = 0

    # 样例可重复运行：每次先清空两个故事的数据目录（仅影响样例工作目录）。
    dir_a = os.path.join(workdir, "a-data")
    dir_b = os.path.join(workdir, "b-data")
    shutil.rmtree(dir_a, ignore_errors=True)
    shutil.rmtree(dir_b, ignore_errors=True)

    # ---- 故事 A：独立数据目录 + 独立进程 ----
    port_a = args.port or free_port()
    log_a = os.path.join(workdir, "a-server.log")
    proc_a = start_server(dir_a, port_a, log_a)
    try:
        try:
            c = wait_health(proc_a, f"http://127.0.0.1:{port_a}", log_a)
            r = Reporter("样例 A（本机）：误开后已正常换班 → 按误开班号撤销 → 双单号查询")
            phase_a(c, r)
            if not r.finish():
                total_fail += len(r.failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 A 编排失败: {exc}")
            print(tail_log(log_a))
            total_fail += 1
    finally:
        stop_server(proc_a)

    # ---- 故事 B：同一数据目录经历 崩溃 -> 重启 -> 再重启 ----
    port_b = args.port if args.port else free_port()
    # 若指定了固定 port 且 A 用过同端口（args.port 非空），A 已停，端口可复用。
    log_b = os.path.join(workdir, "b-server.log")
    proc_b = start_server(dir_b, port_b, log_b)
    try:
        try:
            c = wait_health(proc_b, f"http://127.0.0.1:{port_b}", log_b)
            r1 = Reporter("样例 B-1（本机）：播种 + 半笔撤销强退")
            phase_b_seed(c, r1)
            if not r1.finish():
                total_fail += len(r1.failures)
            try:
                rc = proc_b.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc_b.kill()
                rc = proc_b.wait()
            print(f"  服务进程退出码 = {rc}（-9 表示被 SIGKILL 强退）")
            if rc != -9:
                total_fail += 1
                print("  [FAIL] 期望退出码 -9 (SIGKILL)")
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 B-1 编排失败: {exc}")
            print(tail_log(log_b))
            total_fail += 1
    finally:
        stop_server(proc_b)

    # 挂原卷第一次重启
    proc_b2 = start_server(dir_b, port_b, log_b)
    try:
        try:
            c2 = wait_health(proc_b2, f"http://127.0.0.1:{port_b}", log_b)
            r2 = Reporter("样例 B-2（本机，挂原卷重启）：半写恢复 + 原两班仍在 + 重新撤销")
            phase_b_verify(c2, r2)
            if not r2.finish():
                total_fail += len(r2.failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 B-2 编排失败: {exc}")
            print(tail_log(log_b))
            total_fail += 1
        finally:
            stop_server(proc_b2)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 重启 B 失败: {exc}")
        total_fail += 1

    # 已确认合并后的第二次重启（优雅停止即可，记录均已 fsync）
    proc_b3 = start_server(dir_b, port_b, log_b)
    try:
        try:
            c3 = wait_health(proc_b3, f"http://127.0.0.1:{port_b}", log_b)
            r3 = Reporter("样例 B-3（本机，再次重启）：已确认合并仍有效")
            phase_b_persist(c3, r3)
            if not r3.finish():
                total_fail += len(r3.failures)
        except Exception as exc:  # noqa: BLE001
            print(f"[ERROR] 样例 B-3 编排失败: {exc}")
            print(tail_log(log_b))
            total_fail += 1
        finally:
            stop_server(proc_b3)
    except Exception as exc:  # noqa: BLE001
        print(f"[ERROR] 第三次启动失败: {exc}")
        total_fail += 1

    print(f"\n{'=' * 72}")
    if total_fail == 0:
        print("LOCAL SAMPLE DEMO OK：两个复现故事全部核对通过。")
        print(f"WAL 数据保留在 {workdir}（可检查 a-data/wal.log、b-data/wal.log）")
        return 0
    print(f"LOCAL SAMPLE DEMO FAILED：累计失败 {total_fail} 项")
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="单线计件 WAL 样例复现")
    sub = parser.add_subparsers(dest="command", required=True)

    p_local = sub.add_parser("local", help="本机自启服务并完整复现两个故事")
    p_local.add_argument("--workdir", default=os.path.join(REPO_ROOT, ".sample-run"))
    p_local.add_argument("--port", type=int, default=0)
    p_local.set_defaults(func=cmd_local)

    for name, fn in [("scenario-a", phase_a),
                     ("scenario-b-seed", phase_b_seed),
                     ("scenario-b-verify", phase_b_verify),
                     ("scenario-b-persist", phase_b_persist)]:
        p = sub.add_parser(name)
        p.add_argument("--base-url", default="http://127.0.0.1:8000")
        p.set_defaults(func=lambda args, fn=fn: _run_remote_phase(args, fn, name))

    args = parser.parse_args()
    return args.func(args)


def _run_remote_phase(args: argparse.Namespace, fn, name: str) -> int:
    c = Client(args.base_url)
    r = Reporter(f"Docker/远程阶段 {name} @ {args.base_url}")
    try:
        fn(c, r)
    except ApiError as exc:
        r.check(False, f"接口返回错误: {exc}")
    except ServerUnreachable as exc:
        r.check(False, f"服务不可达: {exc}")
    return 0 if r.finish() else 1


if __name__ == "__main__":
    raise SystemExit(main())
