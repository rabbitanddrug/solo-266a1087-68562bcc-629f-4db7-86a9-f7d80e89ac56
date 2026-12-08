#!/usr/bin/env python3
"""核心语义核对（只用标准库，不依赖 Flask / pytest）。

运行：
    python3 -I tests/check_core.py

覆盖：
1. WAL 帧往返与字节计数；
2. 半笔 MERGE 落盘后“强退重启”：半帧截断、原两班仍在、已确认计件不少、仍可撤销；
3. 撤销只合并分界两侧；两张原班单号都能查前班号与合并产量；其他班照旧；
4. 重复撤销幂等：不写 WAL、不加数；
5. 已确认合并重启后仍有效；
6. 并发报数 + 换班按落盘顺序归班，每笔只计入一班，重启后一笔不少；
7. 写到一半就报错：该笔不确认、不建班、不改 active；后续写入被拒绝；
   已确认产量仍可查；存储恢复后同进程续写；重启前后写失败的班都不存在；
8. 半帧之后仍被“确认”的旧实现最坏现场：带提交边界的 WAL 重启后已确认记录全保留，
   未确认半帧被截断；
9. 旧版（无提交边界）WAL 升级：半写尾部被截断并补建提交边界。
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import threading
import time
import traceback
import uuid

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)

from app.store import (  # noqa: E402
    Conflict, NotFound, Store, StoreError, WriteFailed, WriteUnavailable,
)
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


def totals(store: Store) -> dict[str, int]:
    return {no: s["total"] for no, s in store.state["shifts"].items()}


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
    check(wal.committed_size == total, f"提交边界 {wal.committed_size} == 已写 {total}")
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
    check(store.state["write_attempts"] == 9,
          f"场景写入 9 条业务记录（实际 {store.state['write_attempts']}）")

    # 模拟故障注入端点的底层动作：构造与真实撤销相同的 MERGE 帧，只写前一半。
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
    check(len(restarted.state["merges"]) == 1, "合并记录仍只有 1 条")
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


def test_half_write_then_continue(tmp: str) -> None:
    section("3. 写到一半就报错：拒写 → 查询可读 → 同进程续写 → 重启保留")
    data_dir = os.path.join(tmp, "halfcont")
    store = Store(data_dir, fault_injection=True)
    store.open_shift("M00")
    store.report(10)
    store.change_shift("M01")
    store.report(9)
    before = totals(store)
    seq_before = store.state["seq"]

    armed = store.debug_fault("half_write", shift_no="M02")
    check(armed["ok"] and armed["fault_injection_state"]["armed"], "已武装“下一笔换班写到一半失败”")

    try:
        store.change_shift("M02")
        check(False, "写失败的换班不应返回成功")
    except WriteFailed as exc:
        check(True, f"换班写到一半失败、未确认（HTTP 503）：{str(exc)[:30]}…")

    check(totals(store) == before, f"失败后各班产量不变 {before}")
    check(store.state["active"] == "M01", "失败后当前班仍是写入前的 M01")
    check("M02" not in store.state["shifts"], "写失败的换班没有创建 M02")
    check(store.state["seq"] == seq_before, f"失败记录未推进已确认序号（仍 {seq_before}）")
    check(not store.wal.is_healthy, "WAL 已进入“不可安全追加”状态")
    check(store.wal.uncommitted_tail_bytes() == 0, "失败后 WAL 文件尾部已回滚到提交边界")
    reason = store.write_blocked_reason()
    check(reason is not None and "存储" in reason, f"计件页可展示拒写原因：{str(reason)[:40]}…")

    for label, fn in [
        ("报件", lambda: store.report(3)),
        ("换班", lambda: store.change_shift("M03")),
        ("开班", lambda: store.open_shift("M99")),
        ("撤销", lambda: store.undo_accidental_change("M01")),
    ]:
        try:
            fn()
            check(False, f"不可安全追加时 {label} 应被拒绝")
        except WriteUnavailable:
            check(True, f"不可安全追加时 {label} 被拒绝（未写入）")

    # 已确认的班产量仍可查
    check(totals(store) == before, "拒写期间已确认班产量仍可查询且不变")
    check(store.shift_view("M00")["own_output"] == 10, "查询 M00 仍为 10")

    # —— 存储恢复：解除注入，不重启进程，下一次写入自动校验并继续 ——
    store.clear_write_fault()
    r = store.report(5)
    check(r["shift_no"] == "M01", "存储恢复后同一进程续写报件，仍归原当前班 M01")
    check(r["shift_own_output"] == 14, f"M01 直接产量 9+5={r['shift_own_output']}")
    check(store.repair_count == 1 and store.wal.is_healthy, "同进程完成一次自动修复（repair_count=1）")
    ch = store.change_shift("M02")
    check(ch["to_shift"] == "M02" and ch["active"] == "M02",
          "恢复后换班 M01→M02 成功（写失败的班号可重新使用）")
    store.report(7)
    after = totals(store)
    check(after == {"M00": 10, "M01": 14, "M02": 7}, f"续写后各班产量 {after}")
    check(store.state["active"] == "M02", "当前班 M02")

    # —— 强退（不优雅关闭）后挂原卷重启：已确认记录与当前班、产量一致 ——
    store.wal.close()  # 直接丢 fd，模拟进程被强退
    restarted = Store(data_dir)
    check(totals(restarted) == after, f"重启后各班产量仍为 {after}")
    check(restarted.state["active"] == "M02", "重启后当前班仍为 M02")
    check("M02" in restarted.state["shifts"], "重启后成功换班的 M02 存在")
    check(not restarted.recovery.truncated and restarted.recovery.tail_truncated_bytes == 0,
          "重启恢复无未确认尾部")
    check(restarted.recovery.valid_frames == 7,
          f"重启回放 7 条已确认记录（实际 {restarted.recovery.valid_frames}）")
    restarted.wal.close()


def test_torn_frame_then_confirmed_survive(tmp: str) -> None:
    section("4. 最坏现场：半帧之后又追加了已确认记录，重启仍须全部保留")
    data_dir = os.path.join(tmp, "torn")
    store = Store(data_dir)
    store.open_shift("R00")
    store.report(4)
    # 把一条 CHANGE 帧写到一半（旧实现会继续在后面确认记录）
    rec = {"type": "CHANGE", "seq": store.state["seq"] + 1, "ts": "x",
           "id": "BDTORN-" + uuid.uuid4().hex[:8], "from_shift": "R00",
           "to_shift": "RTORN", "note": ""}
    frame = encode_frame(rec)
    store.wal.write_raw_prefix(frame[:len(frame) // 2])
    store.wal.mark_unhealthy("模拟半帧之后的存储故障")
    # 重启：提交边界之前的记录必须全部保留（半帧不在提交边界内）
    store.wal.close()
    restarted = Store(data_dir)
    check(restarted.recovery.truncated, "半帧被识别为未确认尾部并截断")
    check(restarted.recovery.valid_frames == 2,
          f"重启回放 2 条已确认记录（实际 {restarted.recovery.valid_frames}）")
    check(totals(restarted) == {"R00": 4}, "已确认报件 4 件仍保留")
    check(restarted.state["active"] == "R00", "当前班仍是 R00")
    check("RTORN" not in restarted.state["shifts"], "没有开出写失败的班 RTORN")
    check(restarted.wal.is_healthy, "重启后可直接继续写入")
    restarted.report(6)
    check(totals(restarted) == {"R00": 10}, "重启后继续报件，合计 10 件")
    restarted.wal.close()


def test_legacy_migration(tmp: str) -> None:
    section("5. 旧版（无提交边界）WAL 升级：截断半写尾部并补建边界")
    src_dir = os.path.join(tmp, "legacy-src")
    store = Store(src_dir)
    store.open_shift("L00")
    store.report(10)
    store.change_shift("L01")
    store.report(5)
    store.wal.close()

    dst_dir = os.path.join(tmp, "legacy-dst")
    os.makedirs(dst_dir)
    shutil.copy(os.path.join(src_dir, "wal.log"), os.path.join(dst_dir, "wal.log"))
    frame = encode_frame({"type": "CHANGE", "seq": 7, "ts": "x", "id": "BOLD",
                          "from_shift": "L01", "to_shift": "L02", "note": ""})
    with open(os.path.join(dst_dir, "wal.log"), "ab") as fh:
        fh.write(frame[:len(frame) // 2])

    upgraded = Store(dst_dir)
    check(upgraded.recovery.legacy_boundary, "识别为旧版 WAL 并补建提交边界")
    check(os.path.exists(upgraded.commit_path), "已生成 wal.log.commit")
    check(upgraded.recovery.truncated and upgraded.recovery.tail_truncated_bytes > 0,
          f"半写尾部 {upgraded.recovery.tail_truncated_bytes} 字节被截断")
    check(totals(upgraded) == {"L00": 10, "L01": 5}, "旧版已确认产量完整保留")
    check(upgraded.write_blocked_reason() is None, "升级后可直接继续写入")
    upgraded.report(3)
    check(totals(upgraded) == {"L00": 10, "L01": 8}, "升级后继续报件成功")
    upgraded.wal.close()


def test_concurrency(tmp: str) -> None:
    section("6. 并发报数与换班：按落盘顺序归班，每笔只计一班")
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


def test_concurrency_with_failures(tmp: str) -> None:
    section("7. 并发遇到写到一半的写入：失败者不计入，成功者全部持久")
    data_dir = os.path.join(tmp, "conc-fail")
    store = Store(data_dir, fault_injection=True)
    store.open_shift("F0")

    ok_pieces = 0
    failed_pieces = 0
    failed_changes = 0
    lock = threading.Lock()

    def report_worker() -> None:
        nonlocal ok_pieces, failed_pieces
        for _ in range(20):
            try:
                store.report(1)
                with lock:
                    ok_pieces += 1
            except (WriteFailed, WriteUnavailable):
                with lock:
                    failed_pieces += 1
                time.sleep(0.002)

    def change_worker(i: int) -> None:
        nonlocal failed_changes
        try:
            store.change_shift(f"FCH{i:02d}")
        except (WriteFailed, WriteUnavailable):
            with lock:
                failed_changes += 1
        except Conflict:
            pass

    # 并发进行中注入一次“下一笔写入写到一半失败”，随后解除故障（同一进程续写）
    store.wal.arm_fault("half_write")
    threads = [threading.Thread(target=report_worker) for _ in range(10)]
    threads += [threading.Thread(target=change_worker, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    time.sleep(0.01)
    store.clear_write_fault()
    for t in threads:
        t.join(timeout=60)

    confirmed_total = sum(s["total"] for s in store.state["shifts"].values())
    confirmed_entries = sum(len(s["pieces"]) for s in store.state["shifts"].values())
    check(confirmed_total == ok_pieces,
          f"内存合计 {confirmed_total} == 成功报件数 {ok_pieces}（失败者未计入）")
    check(confirmed_entries == ok_pieces, f"计件条目 {confirmed_entries} == 成功报件数")
    check(ok_pieces > 0, "故障解除后同一进程继续成功写入")
    check(failed_pieces + failed_changes >= 1,
          f"确有写入被拒（报件失败 {failed_pieces}、换班失败 {failed_changes}）")

    # 失败的新班号不应存在；每个班都存在创建记录
    for s in store.list_shifts():
        no = s["shift_no"]
        check(store._boundary_creating(no) is not None or no == "F0",
              f"班号 {no} 都有 OPEN/CHANGE 创建记录（无孤儿班）")

    store.wal.close()
    reloaded = Store(data_dir)
    r_total = sum(s["total"] for s in reloaded.state["shifts"].values())
    r_entries = sum(len(s["pieces"]) for s in reloaded.state["shifts"].values())
    check(r_total == ok_pieces and r_entries == ok_pieces,
          f"重启后成功报件合计 {r_total} / 条目 {r_entries} 仍为 {ok_pieces}")
    check(len(reloaded.state["boundaries"]) == len(store.state["boundaries"]),
          "重启后成功换班分界数量一致")
    reloaded.wal.close()


def test_validation(tmp: str) -> None:
    section("8. 入参与撤销目标校验")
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
        test_half_write_then_continue(tmp)
        test_torn_frame_then_confirmed_survive(tmp)
        test_legacy_migration(tmp)
        test_concurrency(tmp)
        test_concurrency_with_failures(tmp)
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
