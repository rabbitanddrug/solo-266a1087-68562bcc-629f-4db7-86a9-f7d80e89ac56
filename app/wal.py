"""本地 WAL（Write-Ahead Log）。

帧格式（大端）::

    +--------+----------+-----------+------------------+----------+
    | magic  | body_len | payload   | crc32(payload)   |          |
    | 4 byte | u32      | JSON utf8 | u32              |          |
    +--------+----------+-----------+------------------+----------+

``body_len = len(payload) + 4``（末尾 4 字节是 CRC32，覆盖 magic+len+payload）。

提交边界文件（``wal.log.commit``）::

    +---------+-------------+---------+
    | "PCMT"  | u64 length  | crc32   |
    +---------+-------------+---------+

它记录“已确认的 WAL 字节长度”。一条记录只有满足以下顺序才算确认：

1. 整帧写入 ``wal.log`` 并 ``fsync``；
2. 把新的提交边界原子替换（临时文件 → ``fsync`` → ``os.replace`` → 目录 ``fsync``）。

这样即使某次追加只写了一半、或整帧写完但提交失败，重启恢复也只回放到最后一个
提交边界为止，未确认的尾部会被截断。**绝不会出现“半帧后面又跟着已确认帧”**——
这正是旧实现丢已确认记录的根因。

写入失败处理：

- ``append_frame`` 失败时先尽力把文件截断回本次写入前的已确认长度；
- 若存储此时不可用、回滚也失败，``WalLog`` 进入不健康状态，调用方必须拒绝后续写入；
- 存储恢复后调用 ``heal()`` 会在**同一进程内**校验已确认区域并截断未确认尾部，
  无需重启即可继续追加。

字节统计：
- ``append_frame`` 返回本次实际 ``os.write`` 接受的字节数（即写入数据卷的实际字节）。
- 恢复统计 ``read_bytes`` 为启动恢复过程中实际从 WAL 读到的字节数。
"""

from __future__ import annotations

import json
import os
import struct
import threading
import zlib
from dataclasses import dataclass, field
from typing import Any

MAGIC = b"PWAL"
HEADER_LEN = 8  # magic(4) + body_len(4)
CRC_LEN = 4
# 单帧 body 上限 1 MiB，远大于本应用的记录；用于识别损坏的长度字段。
MAX_BODY_LEN = 1_000_000

COMMIT_MAGIC = b"PCMT"
COMMIT_LEN = 16  # magic(4) + u64 length(8) + crc32(4)
_COMMIT_SUFFIX = ".commit"


class WalError(RuntimeError):
    """WAL 读写 / 恢复错误。"""


class WalIOError(WalError):
    """一次追加或提交失败：该笔记录不得视为已确认。"""


@dataclass
class FaultPlan:
    """样例故障注入（仅在 ``fault_injection=True`` 时可用）。

    ``down`` 为 True 时所有追加/修复都失败，模拟“存储暂不可用”；
    ``half_write_next`` 让下一次追加只写半帧后报错，模拟“写到一半就报错”。
    """

    down: bool = False
    half_write_next: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "down": self.down,
            "half_write_next": self.half_write_next,
            "armed": self.down or self.half_write_next,
        }


@dataclass
class RecoveryStats:
    read_bytes: int = 0          # 恢复时实际 os.read 读到的字节数
    wal_size: int = 0            # 恢复开始时 WAL 文件大小
    valid_frames: int = 0        # 完整且 CRC 正确、且位于提交边界内的帧数
    valid_bytes: int = 0         # 已确认区域的字节数（含帧头/CRC）
    committed_bytes: int = 0     # 恢复后采用的提交边界
    tail_truncated_bytes: int = 0  # 被判定为半写/未提交并截断的尾部字节数
    truncated: bool = False
    legacy_boundary: bool = False  # 旧版无 commit 文件，按扫描结果补建边界
    frame_ends: list[int] = field(default_factory=list)  # 每条有效帧的结束偏移
    records: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "read_bytes": self.read_bytes,
            "wal_size": self.wal_size,
            "valid_frames": self.valid_frames,
            "valid_bytes": self.valid_bytes,
            "committed_bytes": self.committed_bytes,
            "tail_truncated_bytes": self.tail_truncated_bytes,
            "truncated": self.truncated,
            "legacy_boundary": self.legacy_boundary,
        }


def encode_frame(record: dict[str, Any]) -> bytes:
    """把一条业务记录编码为完整 WAL 帧。"""
    payload = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    crc = zlib.crc32(MAGIC + struct.pack(">I", len(payload) + CRC_LEN) + payload) & 0xFFFFFFFF
    body = payload + struct.pack(">I", crc)
    return MAGIC + struct.pack(">I", len(body)) + body


def _read_exact(fd: int, size: int, counter: list[int]) -> bytes:
    """从 fd 读满 size 字节；遇到 EOF 返回已读到的前缀。counter[0] 累计实际读字节。"""
    buf = bytearray()
    remaining = size
    while remaining > 0:
        chunk = os.read(fd, remaining)
        if not chunk:
            break
        buf.extend(chunk)
        counter[0] += len(chunk)
        remaining -= len(chunk)
    return bytes(buf)


class WalLog:
    """追加型 WAL 文件句柄。所有写操作由 ``_io_lock`` 串行化。"""

    def __init__(self, path: str, *, fault_injection: bool = False):
        self.path = path
        self.commit_path = path + _COMMIT_SUFFIX
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        # O_APPEND：每次 write 都在文件末尾；O_RDWR 以便恢复时 ftruncate 半写尾部。
        self._fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        self._io_lock = threading.Lock()
        self._process_written_bytes = 0
        self._committed_size = 0
        self._healthy = True
        self._last_error: str | None = None
        self.fault_injection = bool(fault_injection)
        self.faults = FaultPlan()
        self._fsync_directory(directory)

    # ------------------------------------------------------------------
    # 目录 / 提交边界
    # ------------------------------------------------------------------
    @staticmethod
    def _fsync_directory(directory: str) -> None:
        """确保文件（尤其新建/rename）的目录项落盘；失败不影响主流程。"""
        try:
            dfd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    @property
    def fd(self) -> int:
        return self._fd

    @property
    def committed_size(self) -> int:
        return self._committed_size

    @property
    def is_healthy(self) -> bool:
        return self._healthy

    @property
    def last_error(self) -> str | None:
        return self._last_error

    def mark_unhealthy(self, reason: str) -> None:
        """由上层（Store）标记“不可安全追加”，后续追加一律拒绝。"""
        self._healthy = False
        self._last_error = reason

    def file_size(self) -> int:
        return os.fstat(self._fd).st_size

    def uncommitted_tail_bytes(self) -> int:
        """当前文件末尾超出提交边界的字节数（正常应为 0）。"""
        return max(0, self.file_size() - self._committed_size)

    def _read_commit_boundary(self) -> int | None:
        """读取提交边界；文件不存在返回 None，存在但损坏返回 -1。"""
        try:
            with open(self.commit_path, "rb") as fh:
                raw = fh.read()
        except FileNotFoundError:
            return None
        if len(raw) != COMMIT_LEN:
            return -1
        magic = raw[:4]
        (value,) = struct.unpack(">Q", raw[4:12])
        (crc_stored,) = struct.unpack(">I", raw[12:16])
        crc_calc = zlib.crc32(raw[:12]) & 0xFFFFFFFF
        if magic != COMMIT_MAGIC or crc_stored != crc_calc:
            return -1
        return value

    def _write_commit_boundary_unlocked(self, boundary: int) -> None:
        """原子更新提交边界：临时文件 fsync → os.replace → 目录 fsync。"""
        raw = COMMIT_MAGIC + struct.pack(">Q", boundary)
        raw += struct.pack(">I", zlib.crc32(raw) & 0xFFFFFFFF)
        tmp_path = self.commit_path + ".tmp"
        # 上次崩溃可能留下未 rename 的临时文件；先清掉，避免误读。
        try:
            os.unlink(tmp_path)
        except FileNotFoundError:
            pass
        tmp_fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            view = memoryview(raw)
            written = 0
            while written < len(raw):
                n = os.write(tmp_fd, view[written:])
                if n <= 0:
                    raise WalIOError("提交边界写入返回 0 字节")
                written += n
            os.fsync(tmp_fd)
        finally:
            os.close(tmp_fd)
        os.replace(tmp_path, self.commit_path)
        self._fsync_directory(os.path.dirname(os.path.abspath(self.commit_path)))

    # ------------------------------------------------------------------
    # 样例故障注入
    # ------------------------------------------------------------------
    def arm_fault(self, mode: str = "half_write") -> None:
        if not self.fault_injection:
            raise WalError("故障注入未启用（设置 FAULT_INJECTION=1 后可用）")
        if mode not in {"half_write", "reject"}:
            raise WalError("故障模式只能是 half_write 或 reject")
        self.faults.down = True
        self.faults.half_write_next = mode == "half_write"

    def clear_faults(self) -> None:
        self.faults.down = False
        self.faults.half_write_next = False

    # ------------------------------------------------------------------
    # 追加
    # ------------------------------------------------------------------
    def _check_ready_unlocked(self) -> None:
        size = os.fstat(self._fd).st_size
        if size != self._committed_size:
            self._healthy = False
            raise WalIOError(
                f"WAL 尾部有 {size - self._committed_size} 字节未确认数据，"
                "写入已拒绝；需先恢复/截断"
            )

    def _try_rollback_unlocked(self, start: int) -> bool:
        """把 WAL 截断回写入前长度；成功返回 True。"""
        try:
            os.ftruncate(self._fd, start)
            os.fsync(self._fd)
        except OSError as exc:
            self._healthy = False
            self._last_error = f"回滚未确认尾部失败: {exc}"
            return False
        return True

    def append_frame(self, frame: bytes, *, fsync: bool = True) -> int:
        """追加一整帧并提交。返回实际写入字节数；失败时该帧不算确认。

        任何失败（故障注入、写入错误、fsync 错误、提交边界更新错误）都会抛
        :class:`WalIOError`，并且不会推进 ``committed_size``。调用方必须拒绝该笔写入。
        """
        with self._io_lock:
            # 故障注入：模拟存储不可用 / 写到一半失败。
            if self.faults.down:
                if self.faults.half_write_next and len(frame) > 1:
                    self.faults.half_write_next = False
                    half = max(1, min(len(frame) - 1, len(frame) // 2))
                    try:
                        os.write(self._fd, frame[:half])
                    except OSError:
                        pass
                    self._try_rollback_unlocked(self._committed_size)
                    self._healthy = False
                    self._last_error = f"注入故障：帧只写到一半（{half}/{len(frame)} 字节）"
                    raise WalIOError(self._last_error)
                self._healthy = False
                self._last_error = "注入故障：存储暂不可用"
                raise WalIOError(self._last_error)

            self._check_ready_unlocked()
            start = self._committed_size
            written = 0
            try:
                view = memoryview(frame)
                while written < len(frame):
                    n = os.write(self._fd, view[written:])
                    if n <= 0:  # 理论上阻塞 fd 不会发生
                        raise WalIOError("WAL 写入返回 0 字节")
                    written += n
                if fsync:
                    os.fsync(self._fd)
            except (WalIOError, OSError) as exc:
                rolled_back = self._try_rollback_unlocked(start)
                if not rolled_back:
                    self._healthy = False
                self._last_error = f"WAL 追加失败: {exc}"
                raise WalIOError(self._last_error) from exc

            end = start + len(frame)
            try:
                self._write_commit_boundary_unlocked(end)
            except (WalIOError, OSError) as exc:
                # 提交失败：该笔未确认。尽力撤销整帧并恢复旧提交边界。
                restored = self._try_rollback_unlocked(start)
                try:
                    self._write_commit_boundary_unlocked(start)
                except (WalIOError, OSError):
                    restored = False
                self._healthy = False
                self._last_error = f"WAL 提交边界更新失败: {exc}"
                raise WalIOError(self._last_error) from exc

            self._committed_size = end
            self._healthy = True
            self._last_error = None
            self._process_written_bytes += written
            return written

    def write_raw_prefix(self, data: bytes) -> int:
        """只写一段原始字节前缀（故障注入用：模拟半笔落盘后强退）。不 fsync。

        该函数绕过提交边界，因此这些字节在重启后必定被视为未确认并被截断。
        """
        with self._io_lock:
            n = os.write(self._fd, data)
            if n <= 0:
                raise WalError("故障注入写入失败")
            self._process_written_bytes += n
            return n

    @property
    def process_written_bytes(self) -> int:
        return self._process_written_bytes

    # ------------------------------------------------------------------
    # 恢复 / 修复
    # ------------------------------------------------------------------
    def _scan_unlocked(
        self, limit: int | None, counter: list[int]
    ) -> tuple[list[dict[str, Any]], list[int], int]:
        """按帧顺序扫描 WAL。返回 (记录, 每条帧结束偏移, 有效总长)。

        ``limit`` 为 None 时：旧版兼容模式，遇到第一处不完整/损坏就停止，返回其前
        全部有效帧（全部视为已确认）。

        ``limit`` 为已确认长度时：必须恰好读到该长度且每帧都有效；否则说明已确认
        区域损坏/边界不对齐，直接抛 :class:`WalError`，绝不静默丢弃已确认数据。
        """
        records: list[dict[str, Any]] = []
        frame_ends: list[int] = []
        pos = 0
        read_fd = os.open(self.path, os.O_RDONLY)
        try:
            while True:
                if limit is not None and pos >= limit:
                    break
                header = _read_exact(read_fd, HEADER_LEN, counter)
                if not header:
                    if limit is not None:
                        raise WalError(
                            f"WAL 已确认区域在 {pos} 字节处提前结束（提交边界 {limit}）"
                        )
                    break
                if len(header) < HEADER_LEN:
                    if limit is not None:
                        raise WalError(f"WAL 已确认区域帧头不完整（偏移 {pos}）")
                    break
                magic, body_len = struct.unpack(">4sI", header)
                if magic != MAGIC or body_len < CRC_LEN or body_len > MAX_BODY_LEN:
                    if limit is not None:
                        raise WalError(f"WAL 已确认区域帧头非法（偏移 {pos}）")
                    break

                body = _read_exact(read_fd, body_len, counter)
                frame_total = HEADER_LEN + body_len
                if len(body) < body_len:
                    if limit is not None:
                        raise WalError(f"WAL 已确认区域帧内容不完整（偏移 {pos}）")
                    break

                payload = body[:-CRC_LEN]
                (crc_stored,) = struct.unpack(">I", body[-CRC_LEN:])
                crc_calc = zlib.crc32(header + payload) & 0xFFFFFFFF
                if crc_stored != crc_calc:
                    if limit is not None:
                        raise WalError(f"WAL 已确认区域 CRC 校验失败（偏移 {pos}）")
                    break

                if limit is not None and pos + frame_total > limit:
                    raise WalError(
                        f"提交边界 {limit} 未落在帧边界上（帧结束于 {pos + frame_total}）"
                    )
                try:
                    record = json.loads(payload.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    if limit is not None:
                        raise WalError(f"WAL 已确认区域 JSON 损坏（偏移 {pos}）")
                    break

                records.append(record)
                pos += frame_total
                frame_ends.append(pos)
        finally:
            os.close(read_fd)

        if limit is not None and pos != limit:
            raise WalError(f"WAL 已确认区域长度 {pos} 与提交边界 {limit} 不一致")
        return records, frame_ends, pos

    def recover(self) -> RecoveryStats:
        """扫描并校验 WAL，回放到提交边界，截断未确认尾部并 fsync。"""
        with self._io_lock:
            stats = RecoveryStats(wal_size=os.fstat(self._fd).st_size)
            read_counter = [0]
            boundary = self._read_commit_boundary()

            if boundary == -1:
                raise WalError(
                    f"提交边界文件 {self.commit_path} 损坏，拒绝猜测已确认边界"
                )

            legacy = boundary is None
            if legacy:
                # 旧版只有 wal.log：把“最后一条完整帧之前”视为已确认，并补建边界。
                records, frame_ends, committed = self._scan_unlocked(None, read_counter)
                stats.legacy_boundary = True
                if committed > 0:
                    self._write_commit_boundary_unlocked(committed)
            else:
                assert boundary is not None
                if boundary > stats.wal_size:
                    raise WalError(
                        f"提交边界 {boundary} 超过 WAL 文件大小 {stats.wal_size}，"
                        "WAL 可能被截断或损坏"
                    )
                records, frame_ends, committed = self._scan_unlocked(boundary, read_counter)

            stats.records = records
            stats.frame_ends = frame_ends
            stats.valid_frames = len(records)
            stats.valid_bytes = committed
            stats.committed_bytes = committed
            stats.read_bytes = read_counter[0]
            stats.tail_truncated_bytes = max(0, stats.wal_size - committed)
            if stats.wal_size > committed:
                os.ftruncate(self._fd, committed)
                os.fsync(self._fd)
                stats.truncated = True

            self._committed_size = committed
            self._healthy = True
            self._last_error = None
            return stats

    def heal(self) -> dict[str, Any]:
        """存储恢复后在同一进程内修复：校验已确认区域、截断未确认尾部。

        故障注入仍生效时（``faults.down``）拒绝修复，调用方应继续拒写。
        修复成功即可立刻继续追加，无需重启进程。
        """
        with self._io_lock:
            if self.faults.down:
                self._healthy = False
                self._last_error = "注入故障仍在生效：存储暂不可用"
                raise WalIOError(self._last_error)
            return self._repair_unlocked()

    def _repair_unlocked(self) -> dict[str, Any]:
        committed = self._committed_size
        size = os.fstat(self._fd).st_size
        if size < committed:
            self._healthy = False
            raise WalError(
                f"WAL 文件大小 {size} 小于已确认边界 {committed}，已确认数据缺失"
            )
        # 校验已确认区域完整（不应用记录，仅校验）。
        read_counter = [0]
        records, _ends, end = self._scan_unlocked(committed, read_counter)
        if end != committed:  # pragma: no cover - _scan 已保证
            raise WalError(f"已确认区域校验失败：{end} != {committed}")

        truncated = 0
        if size > committed:
            os.ftruncate(self._fd, committed)
            os.fsync(self._fd)
            truncated = size - committed

        stored = self._read_commit_boundary()
        if stored != committed:
            self._write_commit_boundary_unlocked(committed)

        self._healthy = True
        self._last_error = None
        return {
            "committed_bytes": committed,
            "truncated_bytes": truncated,
            "valid_frames": len(records),
            "read_bytes": read_counter[0],
        }

    def truncate_committed(self, size: int) -> int:
        """把已确认长度收敛到 ``size``（仅用于旧版日志迁移时截掉无法应用的尾部）。

        要求 ``size`` 落在帧边界上且不大于当前提交边界。返回截掉的字节数。
        """
        with self._io_lock:
            if size > self._committed_size:
                raise WalError("不能把已确认边界向后扩张")
            before = self.file_size()
            os.ftruncate(self._fd, size)
            os.fsync(self._fd)
            self._write_commit_boundary_unlocked(size)
            self._committed_size = size
            return before - size

    def close(self) -> None:
        try:
            os.close(self._fd)
        except OSError:
            pass
