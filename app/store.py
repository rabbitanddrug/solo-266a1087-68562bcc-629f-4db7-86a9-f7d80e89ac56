"""单线计件的状态机与业务操作。

所有写操作（开班 / 报件 / 换班 / 撤销合并）都在同一把进程锁内完成
“确定归班 -> 编码 -> 整帧追加 + fsync -> 更新提交边界 -> 回放进内存状态”，
因此并发请求的归属严格等于 WAL 落盘顺序：

- 报件时取当前 ``active`` 班号；若换班记录先落盘，报件归入新班，
  若报件先落盘，则归入旧班。每笔 PIECE 只带一个 ``shift_no``，只计入一班。
- 撤销“误开的换班”按“误开新班号”找到创建它的那条 CHANGE 分界，
  只把该分界两侧的班（前班 + 误开的班）做合并标记；其后的正常换班
  分界与其他班完全不动。
- 合并本身不搬运、不重复累加件数：产量由 PIECE 事件按班汇总，
  MERGE 只是一条幂等的合并标记。重复撤销返回已有合并，不再写 WAL、不再加数。

写入安全（核心约束）：

- 一笔记录没确认（返回 ``ok=true``）之前，绝不应用/计数；
- 任何写入失败（写到一半、fsync 失败、提交边界失败）都会把 WAL 回滚到上一个
  已确认长度并进入“不可安全追加”状态，此后开班/换班/报件/撤销全部**拒绝写入**，
  直到存储恢复且新提交校验通过。已确认的数据仍可查询、重启后仍在；
- 存储恢复后无需重启：下一次写操作会先校验已确认区域、截断未确认尾部，
  校验通过后在该进程内继续追加；
- 写失败的换班不会新建班单，也不会推进 ``active``；重启前后都开不出新班，
  报件仍归原 ``active`` 班，不会出现“没有 create 记录的班上有件数”的孤儿班。

样例故障注入（仅 ``FAULT_INJECTION=1``）：``DEBUG_HALF_WRITE`` 让下一笔不间断
的写入只写半帧后报错；``DEBUG_CRASH_HALF_UNDO`` 仍保留旧的“半笔 MERGE 后 SIGKILL”
故事。
"""

from __future__ import annotations

import os
import signal
import threading
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any

from .wal import RecoveryStats, WalError, WalIOError, WalLog, encode_frame


class StoreError(Exception):
    status_code = 400


class NotFound(StoreError):
    status_code = 404


class Conflict(StoreError):
    status_code = 409


class WriteUnavailable(StoreError):
    """存储不可安全追加：拒绝写入，但已确认数据仍可查询。"""

    status_code = 503


class WriteFailed(StoreError):
    """本次写入未被确认（写到一半/落盘失败），状态保持写入前。"""

    status_code = 503


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def validate_shift_no(value: Any) -> str:
    if value is None:
        raise StoreError("缺少班号 shift_no")
    no = str(value).strip()
    if not no:
        raise StoreError("班号不能为空")
    if len(no) > 40:
        raise StoreError("班号最长 40 个字符")
    if any(ch in no for ch in "\r\n\t/\\"):
        raise StoreError("班号不能包含换行或路径分隔符")
    return no


def validate_qty(value: Any) -> int:
    try:
        qty = int(value)
    except (TypeError, ValueError):
        raise StoreError("件数必须是正整数")
    if isinstance(value, float) and not float(value).is_integer():
        raise StoreError("件数必须是整数")
    if qty < 1:
        raise StoreError("件数至少为 1")
    if qty > 1_000_000:
        raise StoreError("单笔件数不能超过 1,000,000")
    return qty


def fresh_state() -> dict[str, Any]:
    return {
        "seq": 0,
        "active": None,          # 当前（落盘顺序下最新的）班号
        "shifts": {},            # shift_no -> 班单
        "boundaries": {},        # boundary_id -> 换班分界
        "merges": {},            # merge_id -> 合并记录
        # 以下为恢复期的完整性信息，不属于业务状态
        "invalid_frames": 0,     # 已确认区域内无法应用的记录数
        "pending_change": None,  # 最后一个有效帧是 CHANGE 但无法应用（to 班已存在）
        "write_attempts": 0,     # 恢复时遇到的完整帧数（含未应用）
    }


class Store:
    def __init__(self, data_dir: str, *, fault_injection: bool = False):
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.wal_path = os.path.join(self.data_dir, "wal.log")
        self.commit_path = self.wal_path + ".commit"
        self.fault_injection = bool(fault_injection)

        self.lock = threading.RLock()
        self._write_lock = threading.Lock()  # WAL 临界区：分配 seq -> 追加 -> 提交 -> 应用
        self._heal_lock = threading.Lock()
        self.wal = WalLog(self.wal_path, fault_injection=fault_injection)
        self.state = fresh_state()
        self.recovery: RecoveryStats = self.wal.recover()
        # 恢复时按 WAL 顺序应用所有有效记录（未提交尾部已被截断）。
        # 旧版日志若在已确认区域遇到无法应用的帧，只保留它之前的记录并截断。
        for index, record in enumerate(self.recovery.records):
            self._apply(record, recovery=True)
            if (self.state["pending_change"] is not None
                    or self.state["invalid_frames"]):
                self._clean_legacy_tail(index)
                break

        self.repair_count = 0
        self.last_repair: dict[str, Any] | None = None

        # 最近的实际落盘写入流水（仅真正追加帧的操作，含失败的尝试）。
        self.write_log: deque[dict[str, Any]] = deque(maxlen=200)
        self.process_write_bytes = 0
        self.started_at = now_iso()

        if self.state["pending_change"] is not None or self.state["invalid_frames"]:
            self.wal.mark_unhealthy(
                f"WAL 尾部换班记录无法安全应用（{self.state['invalid_frames']} 条待定），"
                "已拒绝新写入，请修复/截断后重试"
            )

    # ------------------------------------------------------------------
    # 内部：记录应用与追加
    # ------------------------------------------------------------------
    def _clean_legacy_tail(self, bad_index: int) -> None:
        """旧版日志升级：已确认区域内有一条无法应用的帧时，截掉它及其后的尾部。

        只对“没有提交边界文件的旧版 WAL”执行，并相应修正恢复统计；新格式日志
        遇到同样情况一律保持拒写（避免把可能已确认的数据静默丢弃）。
        """
        if not self.recovery.legacy_boundary:
            return
        end = self.recovery.frame_ends[bad_index - 1] if bad_index > 0 else 0
        removed = self.wal.truncate_committed(end)
        self.state = fresh_state()
        for record in self.recovery.records[:bad_index]:
            self._apply(record)
        self.state["write_attempts"] = self.recovery.valid_frames
        self.recovery.records = self.recovery.records[:bad_index]
        self.recovery.frame_ends = self.recovery.frame_ends[:bad_index]
        self.recovery.valid_frames = bad_index
        self.recovery.valid_bytes = end
        self.recovery.committed_bytes = end
        self.recovery.tail_truncated_bytes += removed
        self.recovery.truncated = True

    def _new_shift(self, no: str, ts: Any, note: Any = "") -> dict[str, Any]:
        return {
            "shift_no": no,
            "opened_at": ts,
            "note": note or "",
            "total": 0,
            "pieces": [],
            "merged_into": None,
            "merge_id": None,
        }

    def _apply_change(self, rec: dict[str, Any]) -> bool:
        """应用一条 CHANGE。返回 False 表示该帧无法安全应用（保留为 pending）。"""
        st = self.state
        bid = rec["id"]
        frm, to = rec["from_shift"], rec["to_shift"]
        seq = int(rec.get("seq", 0))

        if bid in st["boundaries"]:
            # 同一分界已经应用过（同一帧被重复回放）：幂等跳过。
            return True
        if to in st["shifts"]:
            # 目标班号已存在但不是同一条分界创建的：无法安全应用，由调用方保留 pending。
            return False
        if frm not in st["shifts"]:
            # 前班不存在：链路的起点必须已经应用，否则无法保证归班顺序。
            return False

        st["boundaries"][bid] = {
            "id": bid,
            "from_shift": frm,
            "to_shift": to,
            "ts": rec.get("ts"),
            "seq": seq,
            "note": rec.get("note", ""),
        }
        st["shifts"][to] = self._new_shift(to, rec.get("ts"), rec.get("note"))
        st["active"] = to
        return True

    def _apply(self, rec: dict[str, Any], *, recovery: bool = False) -> bool:
        """把一条已确认（或恢复出的有效）记录应用到内存状态。幂等。

        ``recovery=True`` 时返回 False 表示该帧无法安全应用（而不是抛异常），
        调用方会把 store 置为“拒绝写入”并保留待定信息。
        """
        st = self.state
        rtype = rec.get("type")
        seq = int(rec.get("seq", 0))
        applied = True

        if rtype == "OPEN":
            no = rec["shift_no"]
            if no not in st["shifts"]:
                st["shifts"][no] = self._new_shift(no, rec.get("ts"), rec.get("note"))
            st["active"] = no

        elif rtype == "CHANGE":
            applied = self._apply_change(rec)
            if not applied and recovery:
                st["pending_change"] = rec

        elif rtype == "PIECE":
            no = rec["shift_no"]
            shift = st["shifts"].get(no)
            if shift is None:
                # 引用了不存在班单的件数：不能静默丢弃，也不能挂到别的班。
                if recovery:
                    applied = False
                else:
                    raise StoreError(f"WAL 记录引用了不存在的班号: {no}")
            else:
                shift["pieces"].append({
                    "seq": seq,
                    "qty": int(rec["qty"]),
                    "ref": rec.get("ref"),
                    "ts": rec.get("ts"),
                })
                shift["total"] += int(rec["qty"])

        elif rtype == "MERGE":
            mid = rec["id"]
            if mid in st["merges"]:
                pass
            else:
                front, back = rec["front"], rec["back"]
                if front not in st["shifts"] or back not in st["shifts"]:
                    if recovery:
                        applied = False
                    else:
                        raise StoreError("MERGE 记录引用了不存在的班号")
                else:
                    st["merges"][mid] = {
                        "id": mid,
                        "boundary_id": rec["boundary_id"],
                        "front": front,
                        "back": back,
                        "ts": rec.get("ts"),
                        "seq": seq,
                    }
                    st["shifts"][back]["merged_into"] = front
                    st["shifts"][back]["merge_id"] = mid
                    # 若被合并的正是当前班（撤销的是最新一次换班），当前班回落到前班。
                    if st["active"] == back:
                        st["active"] = front
        else:
            if recovery:
                applied = False
            else:
                raise StoreError(f"未知 WAL 记录类型: {rtype}")

        if not applied and recovery:
            st["invalid_frames"] += 1
        if seq > st["seq"]:
            st["seq"] = seq
        return applied

    # ------------------------------------------------------------------
    # 内部：写入临界区与存储健康
    # ------------------------------------------------------------------
    def write_blocked_reason(self) -> str | None:
        """当前无法安全追加时的原因；可写返回 None。"""
        with self.lock:
            block = self._structural_block()
            if block is not None:
                return block
            if not self.wal.is_healthy:
                return (
                    "存储不可安全追加"
                    + (f"（{self.wal.last_error}）" if self.wal.last_error else "")
                    + "。写失败的记录不会被确认、不会计入产量；"
                    "存储恢复后下一次写入会自动校验并继续，无需重启。"
                    "已确认的班产量仍可查询。"
                )
            return None

    def _ensure_writable_unlocked(self) -> None:
        reason = self.write_blocked_reason()
        if reason is not None:
            raise WriteUnavailable(reason)

    def _structural_block(self) -> str | None:
        """无法靠重试/修复解除的拒写原因（换班记录无法应用 / 有效区域有坏记录）。"""
        with self.lock:
            if self.state["pending_change"] is not None:
                rec = self.state["pending_change"]
                return (
                    f"WAL 尾部有一条换班记录（{rec.get('from_shift')} -> {rec.get('to_shift')}）"
                    f"无法安全应用：目标班号 {rec.get('to_shift')} 已存在或链路不连续。"
                    "为避免重复开单/错乱归班，新增班与报件、换班、撤销写入均已拒绝；"
                    "请修复或截断 WAL 后重试。已确认的班产量仍可查询。"
                )
            if self.state["invalid_frames"]:
                return (
                    f"WAL 已确认区域有 {self.state['invalid_frames']} 条记录无法安全应用。"
                    "为避免错乱归班，写入已拒绝；已确认的班产量仍可查询。"
                )
            return None

    def _heal_if_needed(self) -> None:
        """存储恢复后、下一次写之前，在同一进程内校验并清除未确认尾部。"""
        if self.wal.is_healthy:
            return
        with self._heal_lock:
            if self.wal.is_healthy:
                return
            block = self._structural_block()
            if block is not None:
                raise WriteUnavailable(block)
            if self.wal.faults.down:
                raise WriteUnavailable(
                    "存储暂不可用（故障注入仍在生效），写入被拒绝；"
                    "解除故障后无需重启即可继续。已确认的班产量仍可查询。"
                )
            info = self.wal.heal()
            self.repair_count += 1
            self.last_repair = {**info, "at": now_iso()}

    def clear_write_fault(self) -> dict[str, Any]:
        """样例端点：解除故障注入（等价于存储恢复），不重启进程。

        若结构上可恢复，会立即在同一进程内校验已确认区域并清除未确认尾部，
        使页面马上回到可写；否则保持拒写并返回原因。
        """
        if not self.fault_injection:
            raise NotFound("故障注入未启用（设置 FAULT_INJECTION=1 后可用）")
        with self.lock:
            self.wal.clear_faults()
            block = self._structural_block()
            repair_info = None
            error = None
            if block is None and not self.wal.is_healthy:
                with self._heal_lock:
                    try:
                        repair_info = self.wal.heal()
                        self.repair_count += 1
                        self.last_repair = {**repair_info, "at": now_iso()}
                    except (WalError, OSError) as exc:  # noqa: BLE001
                        error = str(exc)
            return {
                "ok": error is None,
                "action": "clear-fault",
                "fault_injection": self.wal.faults.to_dict(),
                "repair": repair_info,
                "error": error,
                "writable": self.write_blocked_reason() is None,
                "message": (
                    "存储故障注入已解除；已校验并清除未确认尾部，无需重启即可继续"
                    if repair_info is not None
                    else ("故障注入已解除" if error is None else f"故障已解除但修复失败：{error}")
                ),
            }

    def _commit(
        self, build: "callable[[int], tuple[dict[str, Any], str]]"
    ) -> tuple[dict[str, Any], int]:
        """在同一 WAL 临界区里：分配 seq -> 追加+提交 -> 应用。

        ``build(seq)`` 返回 ``(record, label)``；记录只在确认后才应用。
        写入失败时抛出 :class:`WriteFailed`，内存状态保持写入前。
        """
        with self._write_lock:
            with self.lock:
                block = self._structural_block()
            if block is not None:
                raise WriteUnavailable(block)
            self._heal_if_needed()
            with self.lock:
                self._ensure_writable_unlocked()
                rec, label = build(self._next_seq())
                self.state["write_attempts"] += 1
                try:
                    n = self._append_confirmed(rec, label)
                except WalIOError as exc:
                    self.write_log.append({
                        "seq": rec["seq"],
                        "type": rec["type"],
                        "label": label,
                        "ts": rec["ts"],
                        "bytes": 0,
                        "frame_bytes": len(encode_frame(rec)),
                        "fsync": False,
                        "ok": False,
                        "error": str(exc),
                    })
                    raise WriteFailed(
                        f"写入失败、未确认且未计入：{exc}。"
                        "状态已回退到上一个已确认写入；存储恢复后可直接重试。"
                    ) from exc
                self._apply(rec)
                return rec, n

    def _append_confirmed(self, rec: dict[str, Any], label: str) -> int:
        """编码 -> 写 WAL -> fsync -> 更新提交边界（在 WalLog 内）。调用方持锁。"""
        frame = encode_frame(rec)
        n = self.wal.append_frame(frame)
        self.process_write_bytes += n
        self.write_log.append({
            "seq": rec["seq"],
            "type": rec["type"],
            "label": label,
            "ts": rec["ts"],
            "bytes": n,
            "frame_bytes": len(frame),
            "fsync": True,
            "ok": True,
        })
        return n

    def _next_seq(self) -> int:
        return self.state["seq"] + 1

    # ------------------------------------------------------------------
    # 查询辅助
    # ------------------------------------------------------------------
    def resolve_canonical(self, no: str) -> str:
        """沿 merged_into 链找到合并后的有效班号（正常情况一跳）。"""
        seen: set[str] = set()
        cur = no
        while cur in self.state["shifts"] and self.state["shifts"][cur].get("merged_into"):
            if cur in seen:
                break
            seen.add(cur)
            cur = self.state["shifts"][cur]["merged_into"]
        return cur

    def _merge_for_front(self, front_no: str) -> dict[str, Any] | None:
        for m in self.state["merges"].values():
            if m["front"] == front_no:
                return m
        return None

    def _boundary_creating(self, no: str) -> dict[str, Any] | None:
        """找到“创建班号 no”的那条换班分界（to_shift == no）。"""
        found = None
        for b in self.state["boundaries"].values():
            if b["to_shift"] == no:
                # 正常链路上一个新班号只由一条分界创建；若多条取 seq 最大者。
                if found is None or b["seq"] > found["seq"]:
                    found = b
        return found

    def _boundary_from(self, no: str) -> dict[str, Any] | None:
        found = None
        for b in self.state["boundaries"].values():
            if b["from_shift"] == no:
                if found is None or b["seq"] > found["seq"]:
                    found = b
        return found

    def _merge_view(self, m: dict[str, Any]) -> dict[str, Any]:
        front_shift = self.state["shifts"][m["front"]]
        back_shift = self.state["shifts"][m["back"]]
        return {
            "merge_id": m["id"],
            "boundary_id": m["boundary_id"],
            "front_shift_no": m["front"],
            "back_shift_no": m["back"],
            "front_output": front_shift["total"],
            "back_output": back_shift["total"],
            "merged_output": front_shift["total"] + back_shift["total"],
            "at": m["ts"],
            "seq": m["seq"],
            "boundary_at": self.state["boundaries"][m["boundary_id"]]["ts"]
            if m["boundary_id"] in self.state["boundaries"] else None,
        }

    def shift_view(self, no: str) -> dict[str, Any] | None:
        with self.lock:
            return self._shift_view_unlocked(no)

    def _shift_view_unlocked(self, no: str) -> dict[str, Any] | None:
        if no not in self.state["shifts"]:
            return None
        s = self.state["shifts"][no]
        canonical = self.resolve_canonical(no)
        merge = self._merge_for_front(canonical)
        prev_b = self._boundary_creating(no)
        next_b = self._boundary_from(no)

        if merge is not None:
            mv = self._merge_view(merge)
            members = [
                {"shift_no": mv["front_shift_no"], "own_output": mv["front_output"]},
                {"shift_no": mv["back_shift_no"], "own_output": mv["back_output"]},
            ]
            effective_output = mv["merged_output"]
            merge_view = mv
        else:
            members = [{"shift_no": canonical, "own_output": self.state["shifts"][canonical]["total"]}]
            effective_output = self.state["shifts"][canonical]["total"]
            merge_view = None

        if s.get("merged_into"):
            status = f"已并入 {s['merged_into']}"
        elif no == self.state["active"]:
            status = "当前班"
        else:
            status = "历史班"

        return {
            "shift_no": no,
            "canonical_shift_no": canonical,
            "merged_alias": canonical != no,
            "status": status,
            "is_current": no == self.state["active"] or canonical == self.state["active"],
            "opened_at": s["opened_at"],
            "note": s.get("note", ""),
            "piece_entries": len(s["pieces"]),
            "own_output": s["total"],
            "output": effective_output,
            "merged_output": effective_output if merge_view else s["total"],
            "prev_shift_no": prev_b["from_shift"] if prev_b else None,
            "next_shift_no": next_b["to_shift"] if next_b else None,
            "boundary_id": prev_b["id"] if prev_b else None,
            "merge": merge_view,
            "merged_members": members,
            # 便于中文调用方/页面直接读取的别名
            "班号": no,
            "前班号": prev_b["from_shift"] if prev_b else None,
            "后班号": next_b["to_shift"] if next_b else None,
            "本班直接产量": s["total"],
            "合并后产量": effective_output,
            "状态": status,
        }

    def list_shifts(self) -> list[dict[str, Any]]:
        with self.lock:
            return self._list_shifts_unlocked()

    def _list_shifts_unlocked(self) -> list[dict[str, Any]]:
        views = [self._shift_view_unlocked(no) for no in self.state["shifts"]]

        def sort_key(v: dict[str, Any]) -> int:
            no = v["shift_no"]
            s = self.state["shifts"][no]
            seqs = [p["seq"] for p in s["pieces"]]
            b = self._boundary_creating(no)
            base = b["seq"] if b else 0
            return min([base] + seqs) if (seqs or base) else 0
        return sorted(views, key=sort_key)

    def list_merges(self) -> list[dict[str, Any]]:
        with self.lock:
            return [self._merge_view(m) for m in sorted(
                self.state["merges"].values(), key=lambda m: m["seq"])]

    def stats(self) -> dict[str, Any]:
        with self.lock:
            return self._stats_unlocked()

    def _stats_unlocked(self) -> dict[str, Any]:
        last_ok = next((w for w in reversed(self.write_log) if w.get("ok", True)), None)
        last_bytes = last_ok["bytes"] if last_ok else 0
        blocked = self.write_blocked_reason()
        return {
            "ok": True,
            "service": "single-line-piece-wal",
            "pid": os.getpid(),
            "started_at": self.started_at,
            "data_dir": self.data_dir,
            "wal_path": self.wal_path,
            "wal_size_bytes": self.wal.file_size(),
            "wal_committed_bytes": self.wal.committed_size,
            "wal_uncommitted_bytes": self.wal.uncommitted_tail_bytes(),
            "fault_injection": self.fault_injection,
            "fault_injection_state": self.wal.faults.to_dict(),
            "active": self.state["active"],
            "seq": self.state["seq"],
            "shift_count": len(self.state["shifts"]),
            "boundary_count": len(self.state["boundaries"]),
            "merge_count": len(self.state["merges"]),
            "health": {
                "writable": blocked is None,
                "blocked_reason": blocked,
                "wal_healthy": self.wal.is_healthy,
                "last_error": self.wal.last_error,
                "pending_change": self.state["pending_change"],
                "invalid_frames": self.state["invalid_frames"],
                "write_attempts": self.state["write_attempts"],
                "repair_count": self.repair_count,
                "last_repair": self.last_repair,
            },
            # 顶层字节别名，便于外部检查直接读取
            "bytes_written_last": last_bytes,
            "bytes_written_total": self.process_write_bytes,
            "recovery_bytes_read": self.recovery.read_bytes,
            "recovery_bytes_truncated": self.recovery.tail_truncated_bytes,
            "recovery": self.recovery.to_dict(),
            "write": {
                "last_bytes": last_bytes,
                "process_total_bytes": self.process_write_bytes,
                "recent": list(reversed(self.write_log)),
            },
        }

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "active": self.state["active"],
                "seq": self.state["seq"],
                "shifts": self.list_shifts(),
                "boundaries": list(self.state["boundaries"].values()),
                "merges": self.list_merges(),
                "health": self._stats_unlocked()["health"],
                "stats": self.stats(),
            }

    # ------------------------------------------------------------------
    # 业务操作
    # ------------------------------------------------------------------
    def open_shift(self, shift_no: Any, note: Any = None) -> dict[str, Any]:
        no = validate_shift_no(shift_no)

        def build(seq: int) -> tuple[dict[str, Any], str]:
            if self.state["shifts"]:
                raise Conflict("线体已经开有班单；新增班号请使用「换班」")
            return {
                "type": "OPEN",
                "seq": seq,
                "ts": now_iso(),
                "shift_no": no,
                "note": str(note or ""),
            }, f"开班 {no}"

        rec, n = self._commit(build)
        return {
            "ok": True, "action": "open", "seq": rec["seq"],
            "shift_no": no, "active": no,
            "wal_bytes": n, "bytes_written": n, "fsync": True,
            "write": self.write_log[-1],
        }

    def report(self, qty: Any, ref: Any = None) -> dict[str, Any]:
        q = validate_qty(qty)

        def build(seq: int) -> tuple[dict[str, Any], str]:
            target = self.state["active"]
            if not target:
                raise Conflict("尚未开班：请先开第一张班单，再报件")
            rec = {
                "type": "PIECE",
                "seq": seq,
                "ts": now_iso(),
                "shift_no": target,  # 归班在锁内、按当前落盘状态确定
                "qty": q,
                "ref": str(ref) if ref is not None else None,
            }
            return rec, f"报件 +{q} -> {target}"

        rec, n = self._commit(build)
        with self.lock:
            shift = self.state["shifts"][rec["shift_no"]]
            return {
                "ok": True, "action": "report", "seq": rec["seq"],
                "shift_no": rec["shift_no"], "qty": q,
                "shift_own_output": shift["total"],
                "wal_bytes": n, "bytes_written": n, "fsync": True,
                "write": self.write_log[-1],
            }

    def attempt_change(self, new_shift_no: Any, note: Any = None) -> dict[str, Any]:
        """换班：成功后才新建班单并推进 ``active``。

        失败时不会产生新班，也不会影响后续报件的归班
        （报件继续归写入前已确认的 ``active``）。
        """
        new_no = validate_shift_no(new_shift_no)

        def build(seq: int) -> tuple[dict[str, Any], str]:
            frm = self.state["active"]
            if not frm:
                raise Conflict("尚未开班，无法换班；请先开首班")
            if new_no in self.state["shifts"]:
                raise Conflict(f"班号 {new_no} 已存在，班号必须唯一，不能重复开单")
            return {
                "type": "CHANGE",
                "seq": seq,
                "ts": now_iso(),
                "id": f"BD{seq:06d}-{uuid.uuid4().hex[:8]}",
                "from_shift": frm,
                "to_shift": new_no,
                "note": str(note or ""),
            }, f"换班 {frm} -> {new_no}"

        rec, n = self._commit(build)
        with self.lock:
            if (rec["to_shift"] not in self.state["shifts"]
                    or self.state["active"] != rec["to_shift"]):
                # build 已在追加前校验唯一；这里只会是内部不一致。
                raise StoreError("换班记录已确认但应用结果不一致，请检查 WAL")
            return {
                "ok": True, "action": "change", "seq": rec["seq"],
                "boundary_id": rec["id"], "from_shift": rec["from_shift"],
                "to_shift": rec["to_shift"],
                "active": rec["to_shift"],
                "wal_bytes": n, "bytes_written": n, "fsync": True,
                "write": self.write_log[-1],
            }

    def change_shift(self, new_shift_no: Any, note: Any = None) -> dict[str, Any]:
        return self.attempt_change(new_shift_no, note)

    def undo_accidental_change(self, target_shift_no: Any) -> dict[str, Any]:
        """按“误开的班号”撤销那次换班，只合并该分界两侧的班。幂等。"""
        target = validate_shift_no(target_shift_no)

        def build(seq: int) -> tuple[dict[str, Any], str]:
            if target not in self.state["shifts"]:
                raise NotFound(f"查无此班号: {target}")

            boundary = self._boundary_creating(target)
            if boundary is None:
                raise Conflict(
                    f"班号 {target} 是开班首班，不是某次换班新开的班；"
                    "请填写误点换班时新开的那个班号"
                )

            existing = next(
                (m for m in self.state["merges"].values()
                 if m["boundary_id"] == boundary["id"]),
                None,
            )
            if existing is not None:
                raise _AlreadyMerged(existing)

            front, back = boundary["from_shift"], boundary["to_shift"]
            # 安全检查：分界两侧都不能已被别的合并覆盖。
            for no in (front, back):
                if self.state["shifts"][no].get("merged_into"):
                    raise Conflict(f"班号 {no} 已在另一组合并中，不能再合并")

            return {
                "type": "MERGE",
                "seq": seq,
                "ts": now_iso(),
                "id": f"MG{seq:06d}-{uuid.uuid4().hex[:8]}",
                "boundary_id": boundary["id"],
                "front": front,
                "back": back,
                "reason": "undo-accidental-change",
            }, f"撤销换班 {front}~{back}（合并 {front}+{back}）"

        try:
            rec, n = self._commit(build)
        except _AlreadyMerged as already:
            # 重复撤销：直接返回已有合并，不写 WAL、不加任何产量。
            existing = already.merge
            boundary_id = existing["boundary_id"]
            with self.lock:
                return {
                    "ok": True, "action": "undo", "idempotent": True,
                    "deduplicated": True,
                    "target_shift_no": target,
                    "boundary_id": boundary_id,
                    "merge": self._merge_view(existing),
                    "wal_bytes": 0, "bytes_written": 0, "fsync": False,
                    "message": "该误换班已撤销过，本次为重复请求：未重复写入、未重复加数",
                }

        with self.lock:
            merge = self.state["merges"][rec["id"]]
            return {
                "ok": True, "action": "undo", "idempotent": False,
                "deduplicated": False,
                "target_shift_no": target,
                "boundary_id": rec["boundary_id"],
                "merge": self._merge_view(merge),
                "wal_bytes": n, "bytes_written": n, "fsync": True,
                "write": self.write_log[-1],
                "message": f"已撤销 {rec['front']} -> {rec['back']} 的误换班，"
                           "仅合并这两个班；其后的正常换班不受影响",
            }

    # ------------------------------------------------------------------
    # 故障注入（仅供本地样例 / 容器样例显式开启）
    # ------------------------------------------------------------------
    def debug_fault(self, mode: str = "half_write", *, shift_no: Any = None) -> dict[str, Any]:
        """让下一笔写入失败（半写或直接拒绝），不杀进程，用于“写失败后继续写”。"""
        if not self.fault_injection:
            raise NotFound("故障注入未启用（设置 FAULT_INJECTION=1 后可用）")
        if mode not in {"half_write", "reject"}:
            raise StoreError("mode 只能是 half_write 或 reject")
        with self.lock:
            target = None
            if shift_no is not None:
                target = validate_shift_no(shift_no)
                frm = self.state["active"]
                if not frm:
                    raise Conflict("尚未开班，无法注入换班失败")
                if target in self.state["shifts"]:
                    raise Conflict(f"班号 {target} 已存在，班号必须唯一，不能重复开单")
            self.wal.arm_fault(mode)
            result = {
                "ok": True, "action": "debug-fault",
                "mode": mode, "armed": True,
                "target_shift_no": target,
                "fault_injection_state": self.wal.faults.to_dict(),
            }
            if target is not None:
                result["front_shift"] = self.state["active"]
                result["message"] = (
                    "下一笔换班写入将失败；随后请观测：换班未确认、"
                    "新班在重启前后都不存在、报件仍归原班"
                )
            else:
                result["message"] = (
                    "下一笔写入将失败；已确认数据仍可查询，恢复后无需重启即可继续"
                )
            return result

    def debug_crash(self) -> None:
        """立即 SIGKILL（已确认记录均已 fsync + 提交边界落盘；不留下半帧）。"""
        if not self.fault_injection:
            raise NotFound("故障注入未启用（设置 FAULT_INJECTION=1 后可用）")
        os.sys.stderr.write(
            f"[fault] force-kill requested, committed={self.wal.committed_size} "
            f"active={self.state['active']} pid={os.getpid()}\n"
        )
        os.sys.stderr.flush()
        os.kill(os.getpid(), signal.SIGKILL)
        os._exit(137)

    def debug_crash_half_undo(self, target_shift_no: Any) -> dict[str, Any]:
        """旧样例：把一笔 MERGE 帧只写一半到 WAL，随即 SIGKILL 本进程。"""
        if not self.fault_injection:
            raise NotFound("故障注入未启用（设置 FAULT_INJECTION=1 后可用）")
        target = validate_shift_no(target_shift_no)
        with self.lock:
            if target not in self.state["shifts"]:
                raise NotFound(f"查无此班号: {target}")
            boundary = self._boundary_creating(target)
            if boundary is None:
                raise Conflict(f"班号 {target} 不是换班新开的班，无法构造撤销半写")
            if any(m["boundary_id"] == boundary["id"] for m in self.state["merges"].values()):
                raise Conflict("该分界已经合并，无需再构造半写撤销")

            mid = f"MGCRASH-{uuid.uuid4().hex[:8]}"
            rec = {
                "type": "MERGE",
                "seq": self._next_seq() + 1,  # 该记录并未确认，seq 不进状态
                "ts": now_iso(),
                "id": mid,
                "boundary_id": boundary["id"],
                "front": boundary["from_shift"],
                "back": boundary["to_shift"],
                "reason": "fault-injection-half-write",
            }
            frame = encode_frame(rec)
            half = min(len(frame) - 1, max(16, len(frame) // 2))
            prefix = frame[:half]
            written = self.wal.write_raw_prefix(prefix)
            os.sys.stderr.write(
                f"[fault] half MERGE frame written {written}/{len(frame)} bytes, "
                f"target={target}, killing pid={os.getpid()}\n"
            )
            os.sys.stderr.flush()
            os.kill(os.getpid(), signal.SIGKILL)
            os._exit(137)
            return {"ok": True}  # pragma: no cover


class _AlreadyMerged(Exception):
    """内部信号：该分界已有合并记录（不是错误响应）。"""

    def __init__(self, merge: dict[str, Any]):
        self.merge = merge
        super().__init__(merge["id"])
