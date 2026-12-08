#!/usr/bin/env python3
"""核心语义核对（只用标准库，不依赖 Flask / pytest）。

运行：
    /tmp/pie-venv/bin/python -I tests/check_core.py
或：
    python3 tests/check_core.py   # 若已装 Flask 也不影响，本脚本不导入 flask

覆盖：
1. WAL 帧往返与字节计数；
2. 半笔 MERGE 落盘后“重启”：半帧截断、原两班仍在、已确认计件不少、仍可撤销；
3. 撤销只合并分界两侧；两张原班单号都能查前班号与合并产量；其他班照旧；
4. 重复撤销幂等：不写 WAL、不加数；
5. 已确认合并重启后仍有效；
6. 并发报数 + 换班按落盘顺序归班，每笔只计入一班，重启后一笔不少。
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import traceback

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from app.store import Conflict, NotFound, Store, StoreError  # noqa: E402
from app.wal import WalLog, encode_frame  # noqa: E402

FAILURES: list[str] = []
CHECKS = 0


def check(cond: bool, msg: str) -> None:
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"  PASS  {msg}")
    else:
        FAILURES.append(msg)
        print(f"  FAIL  {msg}")


def section(title: str) -> None:
    print(f"\n=== {title} ===")


def build_accidental_line(store: Store, prefix: str = "S") -> dict:
    """构造：更早正常班 S00 ->（正常换班）S01 ->（误点）S02 ->（之后正常换班）S03。

    产量：S00=10；S01=12+8=20；S02=5；S03=7。已确认计件合计 42。
    """
    store.open_shift(f"{prefix}00", note="更早的正常班")
    store.report(10, ref="base")
    store.change_shift(f"{prefix}01", note="正常换班（A 班开始）")
    store.report(12)
    store.report(8)
    store.change_shift(f"{prefix}02", note="【误点】换班，把在产的 S01 拆成两张单")
    store.report(5)
    store.change_shift(f"{prefix}03", note="之后的正常换班")
    store.report(7)
    return {"p00": 10, "p01": 20, "p02": 5, "p03": 7, "total": 42}


def test_wal_roundtrip(tmp: str) -> None:
    section("1. WAL 帧往返与实际字节计数")
    path = os.path.join(tmp, "roundtrip.log")
    wal = WalLog(path)
    recs = [{"type": "OPEN", "seq": 1, "ts": "t", "shift_no": "A"},
            {"type": "PIECE", "seq": 2, "ts": "t", "shift_no": "A", "qty": 3}]
    total = 0
    for rec in recs:
        n = wal.append_frame(encode_frame(rec))
        frame_len = len(encode_frame(rec))
        check(n == frame_len, f"append 返回实际字节 {n} == 帧长 {frame_len}")
        total += n
    wal.close()

    wal2 = WalLog(path)
    stats = wal2.recover()
    check(len(stats.records) == 2, f"恢复出 2 条记录（实际 {len(stats.records)}）")
    check(stats.valid_frames == 2, f"有效帧 2（实际 {stats.valid_frames}）")
    check(stats.read_bytes == total, f"恢复读到字节 {stats.read_bytes} == 写入 {total}")
    check(stats.wal_size == total, f"WAL 大小 {stats.wal_size} == {total}")
    check(stats.tail_truncated_bytes == 0 and not stats.truncated, "无半写尾部、未截断")
    check(stats.records[1]["qty"] == 3, "记录内容完整（qty=3）")
    wal2.close()


def test_half_write_crash_and_undo(tmp: str) -> None:
    section("2. 半笔撤销强退后挂原卷重启")
    data_dir = os.path.join(tmp, "crash")
    store = Store(data_dir, fault_injection=True)
    expected = build_accidental_line(store, "H")
    wal_path = store.wal_path

    frames_before = store.recovery.valid_frames + len(store.write_log)
    check(frames_before == 9, f"场景写入 9 条业务记录（实际帧计数 {frames_before}）")

    # 直接模拟故障注入端点的底层动作：构造与真实撤销相同的 MERGE 帧，只写前一半。
    boundary = store._boundary_creating("H02")
    merge_rec = {
        "type": "MERGE", "seq": 999, "ts": "crash", "id": "MGCRASH-test",
        "boundary_id": boundary["id"], "front": "H01", "back": "H02",
        "reason": "fault-injection-half-write",
    }
    frame = encode_frame(merge_rec)
    half = min(len(frame) - 1, max(16, len(frame) // 2))
    written = store.wal.write_raw_prefix(frame[:half])
    check(0 < written < len(frame), f"半笔写入 {written}/{len(frame)} 字节")
    store.wal.close()  # 模拟进程消失（不做任何补偿）

    # —— 挂“原卷”重启：新 Store 打开同一 DATA_DIR ——
    restarted = Store(data_dir, fault_injection=True)
    rec = restarted.recovery
    check(rec.truncated and rec.tail_truncated_bytes > 0,
          f"恢复检测并截断半写尾部 {rec.tail_truncated_bytes} 字节")
    check(rec.read_bytes >= rec.wal_size - rec.tail_truncated_bytes,
          f"启动恢复读到 {rec.read_bytes} 字节（WAL 起始大小 {rec.wal_size}）")
    check(len(restarted.state["merges"]) == 0, "半笔 MERGE 未生效：合并数为 0")
    check(restarted.state["active"] == "H03", "当前班仍是之后的正常班 H03")

    v01 = restarted.shift_view("H01")
    v02 = restarted.shift_view("H02")
    v00 = restarted.shift_view("H00")
    v03 = restarted.shift_view("H03")
    check(v01["own_output"] == expected["p01"], f"H01 原产量 {v01['own_output']} == 20")
    check(v02["own_output"] == expected["p02"], f"H02 原产量 {v02['own_output']} == 5")
    check(v00["own_output"] == 10 and v03["own_output"] == 7,
          "其他班 H00=10 / H03=7 一笔不少")
    total_confirmed = sum(v["own_output"] for v in restarted.list_shifts())
    check(total_confirmed == expected["total"],
          f"已确认计件合计 {total_confirmed} == {expected['total']}（一笔不少）")
    check(v01["prev_shift_no"] == "H00", f"H01 前班号={v01['prev_shift_no']}（应为 H00）")
    check(v02["prev_shift_no"] == "H01", f"H02 前班号={v02['prev_shift_no']}（应为 H01）")

    # 半写之后仍可撤销 —— 正常写完整 MERGE 并 fsync
    result = restarted.undo_accidental_change("H02")
    check(result["ok"] and not result["idempotent"], "重启后撤销成功（非幂等返回）")
    check(result["wal_bytes"] > 0, f"完整 MERGE 写入 {result['wal_bytes']} 字节并确认")
    m = result["merge"]
    check(m["front_shift_no"] == "H01" and m["back_shift_no"] == "H02",
          "合并对象恰好是误分界两侧 H01/H02")
    check(m["merged_output"] == 25, f"合并产量 {m['merged_output']} == 20+5=25")

    q1 = restarted.shift_view("H01")
    q2 = restarted.shift_view("H02")
    check(q1["merged_output"] == 25 and q2["merged_output"] == 25,
          "用两张原班单号 H01/H02 都查到合并产量 25")
    check(q1["前班号"] == "H00" and q2["前班号"] == "H01",
          "两张原班单号都能查到各自前班号")
    check(q1["merge"] is not None and q2["merge"] is not None, "两张单都带合并记录")
    check(restarted.shift_view("H00")["merged_output"] == 10, "H00 产量照旧 10")
    check(restarted.shift_view("H03")["merged_output"] == 7, "H03（之后正常换班）产量照旧 7")

    # 重复撤销：幂等、0 字节、不加数
    writes_before = len(restarted.write_log)
    again = restarted.undo_accidental_change("H02")
    check(again["idempotent"] and again["wal_bytes"] == 0, "重复撤销幂等且 WAL 写入 0 字节")
    check(len(restarted.write_log) == writes_before, "重复撤销未新增写入流水")
    check(restarted.state["merges"].__len__() == 1, "合并记录仍只有 1 条")
    check(restarted.shift_view("H01")["merged_output"] == 25, "重复撤销后合并产量仍是 25（未加数）")

    # —— 已确认的合并再重启仍有效 ——
    restarted.wal.close()
    persisted = Store(data_dir)
    pv2 = persisted.shift_view("H02")
    pv1 = persisted.shift_view("H01")
    check(len(persisted.state["merges"]) == 1, "再次重启后合并记录仍在（已确认合并有效）")
    check(pv1["merged_output"] == 25 and pv2["merged_output"] == 25,
          "重启后 H01/H02 合并产量仍为 25")
    check(persisted.recovery.valid_frames >= 10,
          f"重启回放有效帧 {persisted.recovery.valid_frames}（含 MERGE）")
    persisted.wal.close()


def test_concurrency(tmp: str) -> None:
    section("3. 并发报数与换班：按落盘顺序归班，每笔只计一班")
    data_dir = os.path.join(tmp, "conc")
    store = Store(data_dir)
    store.open_shift("C0")

    errors: list[BaseException] = []
    report_calls = 0
    report_lock = threading.Lock()

    def report_worker() -> None:
        nonlocal report_calls
        try:
            for _ in range(20):
                r = store.report(1)
                with report_lock:
                    report_calls += 1
                assert r["shift_no"] in store.state["shifts"]
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def change_worker(i: int) -> None:
        try:
            store.change_shift(f"CCH{i:02d}")
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=report_worker) for _ in range(10)]
    threads += [threading.Thread(target=change_worker, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    check(not errors, f"并发线程无异常（{len(errors)} 个错误）")
    check(report_calls == 200, f"200 笔报件全部成功（实际 {report_calls}）")
    check(len(store.state["boundaries"]) == 5, f"5 次换班全部落盘（实际 {len(store.state['boundaries'])}）")

    total = sum(s["total"] for s in store.state["shifts"].values())
    entries = sum(len(s["pieces"]) for s in store.state["shifts"].values())
    check(total == 200, f"各班产量合计 {total} == 200（无丢失/重复）")
    check(entries == 200, f"计件条目 {entries} == 200（每笔只计入一班）")

    # 落盘顺序一致性：每条 PIECE 归属的班都存在；重启回放后结果相同
    store.wal.close()
    reloaded = Store(data_dir)
    total2 = sum(s["total"] for s in reloaded.state["shifts"].values())
    entries2 = sum(len(s["pieces"]) for s in reloaded.state["shifts"].values())
    check(total2 == 200 and entries2 == 200, f"重启回放后合计 {total2} / 条目 {entries2} 仍为 200")
    check(len(reloaded.state["boundaries"]) == 5, "重启后 5 条换班分界都在")
    reloaded.wal.close()


def test_validation(tmp: str) -> None:
    section("4. 入参与撤销目标校验")
    store = Store(os.path.join(tmp, "val"))
    store.open_shift("V0")
    store.report(3)
    try:
        store.report(0)
        check(False, "qty=0 应被拒绝")
    except StoreError:
        check(True, "qty=0 被拒绝")
    try:
        store.change_shift("V0")
        check(False, "换班到已存在班号应被拒绝")
    except Conflict:
        check(True, "重复班号换班被拒绝")
    try:
        store.undo_accidental_change("V0")
        check(False, "对首班执行撤销应报错")
    except Conflict:
        check(True, "对开班首班撤销被拒绝（需填误开的新班号）")
    try:
        store.undo_accidental_change("NOPE")
        check(False, "对不存在班号撤销应 404")
    except NotFound:
        check(True, "不存在班号返回 NotFound")
    store.wal.close()


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="piece-wal-check-")
    print(f"临时数据目录: {tmp}")
    try:
        test_wal_roundtrip(tmp)
        test_half_write_crash_and_undo(tmp)
        test_concurrency(tmp)
        test_validation(tmp)
    except Exception:  # noqa: BLE001
        print("\n核心核对脚本自身异常：")
        traceback.print_exc()
        return 2

    print(f"\n{'='*60}")
    print(f"核对项 {CHECKS} 条，失败 {len(FAILURES)} 条")
    if FAILURES:
        for f in FAILURES:
            print("  - " + f)
        print("CORE CHECKS FAILED")
        return 1
    print("CORE CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
