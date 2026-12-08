"""本地 WAL（Write-Ahead Log）。

帧格式（大端）::

    +--------+----------+-----------+------------------+----------+
    | magic  | body_len | payload   | crc32(payload)   |          |
    | 4 byte | u32      | JSON utf8 | u32              |          |
    +--------+----------+-----------+------------------+----------+

``body_len = len(payload) + 4``（末尾 4 字节是 CRC32，覆盖 magic+len+payload）。

每条业务记录（开班 / 报件 / 换班 / 撤销合并）都先编码成一帧，
``os.write`` 全部落进 WAL 后再 ``os.fsync``，fsync 返回才向调用方确认。

恢复时逐帧校验：
- 帧头不完整 / magic 错 / 长度越界 / body 读不全 / CRC 错 / JSON 坏
  都视为“最后一笔半写或损坏”，在最后一个有效帧处截断文件，
  然后按顺序回放有效记录。半笔撤销因此不会生效，而此前已确认的记录一条不少。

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


class WalError(RuntimeError):
    """WAL 读写 / 恢复错误。"""


@dataclass
class RecoveryStats:
    read_bytes: int = 0          # 恢复时实际 os.read 读到的字节数
    wal_size: int = 0            # 恢复开始时 WAL 文件大小
    valid_frames: int = 0        # 完整且 CRC 正确的帧数
    valid_bytes: int = 0         # 有效帧占用的字节数（含帧头/CRC）
    tail_truncated_bytes: int = 0  # 被判定为半写/损坏并截断的尾部字节数
    truncated: bool = False
    records: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "read_bytes": self.read_bytes,
            "wal_size": self.wal_size,
            "valid_frames": self.valid_frames,
            "valid_bytes": self.valid_bytes,
            "tail_truncated_bytes": self.tail_truncated_bytes,
            "truncated": self.truncated,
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

    def __init__(self, path: str):
        self.path = path
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)
        # O_APPEND：每次 write 都在文件末尾；O_RDWR 以便恢复时 ftruncate 半写尾部。
        self._fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        self._io_lock = threading.Lock()
        self._process_written_bytes = 0
        self._fsync_directory(directory)

    @staticmethod
    def _fsync_directory(directory: str) -> None:
        """确保 WAL 文件的目录项（首次创建）落盘；失败不影响主流程。"""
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

    def file_size(self) -> int:
        return os.fstat(self._fd).st_size

    def append_frame(self, frame: bytes, *, fsync: bool = True) -> int:
        """追加一整帧并（默认）fsync。返回实际写入字节数。"""
        with self._io_lock:
            written = 0
            view = memoryview(frame)
            while written < len(frame):
                n = os.write(self._fd, view[written:])
                if n <= 0:  # 理论上阻塞 fd 不会发生
                    raise WalError("WAL 写入返回 0 字节")
                written += n
            if fsync:
                os.fsync(self._fd)
            self._process_written_bytes += written
            return written

    def write_raw_prefix(self, data: bytes) -> int:
        """只写一段原始字节前缀（故障注入用：模拟半笔落盘后强退）。不 fsync。"""
        with self._io_lock:
            n = os.write(self._fd, data)
            if n <= 0:
                raise WalError("故障注入写入失败")
            self._process_written_bytes += n
            return n

    @property
    def process_written_bytes(self) -> int:
        return self._process_written_bytes

    def recover(self) -> RecoveryStats:
        """扫描并校验 WAL，回放有效记录；截断半写/损坏尾部并 fsync。"""
        stats = RecoveryStats(wal_size=os.fstat(self._fd).st_size)
        read_counter = [0]
        valid_end = 0

        read_fd = os.open(self.path, os.O_RDONLY)
        try:
            while True:
                header = _read_exact(read_fd, HEADER_LEN, read_counter)
                if not header:
                    # 干净地停在帧边界。
                    break
                if len(header) < HEADER_LEN:
                    # 帧头都没写全：剩余即半笔尾部。
                    break
                magic, body_len = struct.unpack(">4sI", header)
                if magic != MAGIC or body_len < CRC_LEN or body_len > MAX_BODY_LEN:
                    # magic 不符或长度明显非法：从最后有效帧之后全部视为尾部。
                    break

                body = _read_exact(read_fd, body_len, read_counter)
                frame_total = HEADER_LEN + body_len
                if len(body) < body_len:
                    # body 只写了一半（或任何短读）：半笔。
                    break

                payload = body[:-CRC_LEN]
                (crc_stored,) = struct.unpack(">I", body[-CRC_LEN:])
                crc_calc = zlib.crc32(header + payload) & 0xFFFFFFFF
                if crc_stored != crc_calc:
                    # 完整帧但校验失败（损坏）：不回放，回退到该帧之前。
                    break

                try:
                    record = json.loads(payload.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    break

                stats.records.append(record)
                stats.valid_frames += 1
                stats.valid_bytes += frame_total
                valid_end += frame_total
        finally:
            os.close(read_fd)

        stats.read_bytes = read_counter[0]
        stats.tail_truncated_bytes = max(0, stats.wal_size - valid_end)
        if valid_end < stats.wal_size:
            os.ftruncate(self._fd, valid_end)
            os.fsync(self._fd)
            stats.truncated = True
        return stats

    def close(self) -> None:
        try:
            os.close(self._fd)
        except OSError:
            pass
