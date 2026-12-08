"""单线计件的状态机与业务操作。

所有写操作（开班 / 报件 / 换班 / 撤销合并）都在同一把进程锁内完成
“确定归班 -> 编码 -> 写 WAL -> fsync -> 回放进内存状态”，
因此并发请求的归属严格等于 WAL 落盘顺序：

- 报件时取当前 ``active`` 班号；若换班记录先落盘，报件归入新班，
  若报件先落盘，则归入旧班。每笔 PIECE 只带一个 ``shift_no``，只计入一班。
- 撤销“误开的换班”按“误开新班号”找到创建它的那条 CHANGE 分界，
  只把该分界两侧的班（前班 + 误开的班）做合并标记；其后的正常换班
  分界与其他班完全不动。
- 合并本身不搬运、不重复累加件数：产量由 PIECE 事件按班汇总，
  MERGE 只是一条幂等的合并标记。重复撤销返回已有合并，不再写 WAL、不再加数。

崩溃半写由 :meth:`Store.debug_crash_half_undo` 模拟：把一笔 MERGE 帧
只写一半到 WAL，随即 SIGKILL 本进程。重启恢复时半帧被截断，
之前已确认的记录全部回放，两个原班仍在，撤销可重做；
完整 fsync 的 MERGE 重启后照样回放生效。
"""

from __future__ import annotations

import os
import signal
import threading
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any

from .wal import RecoveryStats, WalLog, encode_frame


class StoreError(Exception):
    status_code = 400


class NotFound(StoreError):
    status_code = 404


class Conflict(StoreError):
    status_code = 409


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
    }


class Store:
    def __init__(self, data_dir: str, *, fault_injection: bool = False):
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.wal_path = os.path.join(self.data_dir, "wal.log")
        self.fault_injection = bool(fault_injection)

        self.lock = threading.RLock()
        self.wal = WalLog(self.wal_path)
        self.state = fresh_state()
        self.recovery: RecoveryStats = self.wal.recover()
        # 恢复时按 WAL 顺序应用所有有效记录（半写尾部已被截断）。
        for record in self.recovery.records:
            self._apply(record)

        # 最近的实际落盘写入流水（仅真正追加帧的操作）。
        self.write_log: deque[dict[str, Any]] = deque(maxlen=200)
        self.process_write_bytes = 0
        self.started_at = now_iso()

    # ------------------------------------------------------------------
    # 内部：记录应用与追加
    # ------------------------------------------------------------------
    def _apply(self, rec: dict[str, Any]) -> None:
        """把一条已确认（或恢复出的有效）记录应用到内存状态。幂等。"""
        st = self.state
        rtype = rec.get("type")
        seq = int(rec.get("seq", 0))

        if rtype == "OPEN":
            no = rec["shift_no"]
            if no not in st["shifts"]:
                st["shifts"][no] = {
                    "shift_no": no,
                    "opened_at": rec.get("ts"),
                    "note": rec.get("note", ""),
                    "total": 0,
                    "pieces": [],
                    "merged_into": None,
                    "merge_id": None,
                }
            st["active"] = no

        elif rtype == "CHANGE":
            bid = rec["id"]
            frm, to = rec["from_shift"], rec["to_shift"]
            if bid not in st["boundaries"]:
                st["boundaries"][bid] = {
                    "id": bid,
                    "from_shift": frm,
                    "to_shift": to,
                    "ts": rec.get("ts"),
                    "seq": seq,
                    "note": rec.get("note", ""),
                }
            if to not in st["shifts"]:
                st["shifts"][to] = {
                    "shift_no": to,
                    "opened_at": rec.get("ts"),
                    "note": rec.get("note", ""),
                    "total": 0,
                    "pieces": [],
                    "merged_into": None,
                    "merge_id": None,
                }
            st["active"] = to

        elif rtype == "PIECE":
            no = rec["shift_no"]
            shift = st["shifts"].get(no)
            if shift is None:
                # WAL 引用了不存在的班单属于完整性错误，不应静默吞掉。
                raise StoreError(f"WAL 记录引用了不存在的班号: {no}")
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
                # 重复回放同一条合并（理论上不会重复写，恢复路径仍保持幂等）。
                pass
            else:
                front, back = rec["front"], rec["back"]
                if front not in st["shifts"] or back not in st["shifts"]:
                    raise StoreError("MERGE 记录引用了不存在的班号")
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
            raise StoreError(f"未知 WAL 记录类型: {rtype}")

        if seq > st["seq"]:
            st["seq"] = seq

    def _append_confirmed(self, rec: dict[str, Any], label: str) -> int:
        """编码 -> 写 WAL -> fsync（在 WalLog 内）-> 记录字节流水。调用方持锁。"""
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
        views = [self.shift_view(no) for no in self.state["shifts"]]
        # 按首次出现顺序（WAL seq 近似：用 opened_at + 插入顺序不可得，改用最小 piece seq / boundary seq）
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
        last_bytes = self.write_log[-1]["bytes"] if self.write_log else 0
        return {
            "ok": True,
            "service": "single-line-piece-wal",
            "pid": os.getpid(),
            "started_at": self.started_at,
            "data_dir": self.data_dir,
            "wal_path": self.wal_path,
            "wal_size_bytes": self.wal.file_size(),
            "fault_injection": self.fault_injection,
            "active": self.state["active"],
            "seq": self.state["seq"],
            "shift_count": len(self.state["shifts"]),
            "boundary_count": len(self.state["boundaries"]),
            "merge_count": len(self.state["merges"]),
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
                "stats": self.stats(),
            }

    # ------------------------------------------------------------------
    # 业务操作
    # ------------------------------------------------------------------
    def open_shift(self, shift_no: Any, note: Any = None) -> dict[str, Any]:
        no = validate_shift_no(shift_no)
        with self.lock:
            if self.state["shifts"]:
                raise Conflict("线体已经开有班单；新增班号请使用「换班」")
            rec = {
                "type": "OPEN",
                "seq": self._next_seq(),
                "ts": now_iso(),
                "shift_no": no,
                "note": str(note or ""),
            }
            n = self._append_confirmed(rec, f"开班 {no}")
            self._apply(rec)
            return {
                "ok": True, "action": "open", "seq": rec["seq"],
                "shift_no": no, "active": no,
                "wal_bytes": n, "bytes_written": n, "fsync": True,
                "write": self.write_log[-1],
            }

    def report(self, qty: Any, ref: Any = None) -> dict[str, Any]:
        q = validate_qty(qty)
        with self.lock:
            target = self.state["active"]
            if not target:
                raise Conflict("尚未开班：请先开第一张班单，再报件")
            rec = {
                "type": "PIECE",
                "seq": self._next_seq(),
                "ts": now_iso(),
                "shift_no": target,  # 归班在锁内、按当前落盘状态确定
                "qty": q,
                "ref": str(ref) if ref is not None else None,
            }
            n = self._append_confirmed(rec, f"报件 +{q} -> {target}")
            self._apply(rec)
            shift = self.state["shifts"][target]
            return {
                "ok": True, "action": "report", "seq": rec["seq"],
                "shift_no": target, "qty": q,
                "shift_own_output": shift["total"],
                "wal_bytes": n, "bytes_written": n, "fsync": True,
                "write": self.write_log[-1],
            }

    def change_shift(self, new_shift_no: Any, note: Any = None) -> dict[str, Any]:
        new_no = validate_shift_no(new_shift_no)
        with self.lock:
            frm = self.state["active"]
            if not frm:
                raise Conflict("尚未开班，无法换班；请先开首班")
            if new_no in self.state["shifts"]:
                raise Conflict(f"班号 {new_no} 已存在，班号必须唯一，不能重复开单")
            bid = f"BD{self._next_seq():06d}-{uuid.uuid4().hex[:8]}"
            rec = {
                "type": "CHANGE",
                "seq": self._next_seq(),
                "ts": now_iso(),
                "id": bid,
                "from_shift": frm,
                "to_shift": new_no,
                "note": str(note or ""),
            }
            n = self._append_confirmed(rec, f"换班 {frm} -> {new_no}")
            self._apply(rec)
            return {
                "ok": True, "action": "change", "seq": rec["seq"],
                "boundary_id": bid, "from_shift": frm, "to_shift": new_no,
                "active": new_no,
                "wal_bytes": n, "bytes_written": n, "fsync": True,
                "write": self.write_log[-1],
            }

    def undo_accidental_change(self, target_shift_no: Any) -> dict[str, Any]:
        """按“误开的班号”撤销那次换班，只合并该分界两侧的班。幂等。"""
        target = validate_shift_no(target_shift_no)
        with self.lock:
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
                # 重复撤销：直接返回已有合并，不写 WAL、不加任何产量。
                return {
                    "ok": True, "action": "undo", "idempotent": True,
                    "deduplicated": True,
                    "target_shift_no": target,
                    "boundary_id": boundary["id"],
                    "merge": self._merge_view(existing),
                    "wal_bytes": 0, "bytes_written": 0, "fsync": False,
                    "message": "该误换班已撤销过，本次为重复请求：未重复写入、未重复加数",
                }

            front, back = boundary["from_shift"], boundary["to_shift"]
            # 安全检查：分界两侧都不能已被别的合并覆盖。
            for no in (front, back):
                if self.state["shifts"][no].get("merged_into"):
                    raise Conflict(f"班号 {no} 已在另一组合并中，不能再合并")

            mid = f"MG{self._next_seq():06d}-{uuid.uuid4().hex[:8]}"
            rec = {
                "type": "MERGE",
                "seq": self._next_seq(),
                "ts": now_iso(),
                "id": mid,
                "boundary_id": boundary["id"],
                "front": front,
                "back": back,
                "reason": "undo-accidental-change",
            }
            n = self._append_confirmed(
                rec, f"撤销换班 {front}~{back}（合并 {front}+{back}）")
            self._apply(rec)
            merge = self.state["merges"][mid]
            return {
                "ok": True, "action": "undo", "idempotent": False,
                "deduplicated": False,
                "target_shift_no": target,
                "boundary_id": boundary["id"],
                "merge": self._merge_view(merge),
                "wal_bytes": n, "bytes_written": n, "fsync": True,
                "write": self.write_log[-1],
                "message": f"已撤销 {front} -> {back} 的误换班，仅合并这两个班；其后的正常换班不受影响",
            }

    # ------------------------------------------------------------------
    # 故障注入：半笔 MERGE 落盘后强退（仅供本地样例 / 容器样例显式开启）
    # ------------------------------------------------------------------
    def debug_crash_half_undo(self, target_shift_no: Any) -> dict[str, Any]:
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

            # 构造与真实撤销完全相同的 MERGE 帧，但只写前一半字节。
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
            # 不 fsync、不 apply、不返回：直接 SIGKILL，模拟“只写了半笔就强退”。
            # （write 已把前缀送入内核页缓存并更新文件长度；同卷重启后可见半帧。）
            os.sys.stderr.write(
                f"[fault] half MERGE frame written {written}/{len(frame)} bytes, "
                f"target={target}, killing pid={os.getpid()}\n"
            )
            os.sys.stderr.flush()
            os.kill(os.getpid(), signal.SIGKILL)
            # 若 SIGKILL 被某种环境拦截（几乎不可能），退化为立即退出。
            os._exit(137)
            return {"ok": True}  # pragma: no cover
