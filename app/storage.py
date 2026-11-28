"""待确认 (模板缺失) 报文正文存储。

小正文驻留内存, 超过阈值的正文写入临时盘; 同组报文存于同目录,
删除时随组目录一起清理。存储层自身不做配额决策, 由 manager 的全局
预算统一记账 (内存与盘上正文都计入同一字节上限)。

补计读取:
  * 正文按块读取 (ReadSession), 单块内存占用由 manager 计入全局预算;
  * 落盘正文暂时读不到时由 open_read / read_chunk 抛出 OSError,
    manager 保留未被读取的报文并在查询中报告原因, 文件恢复后可重试;
  * `read_delay_seconds` / `fail_spill_reads` / `read_fault_after` 是排障
    与测试用的故障注入点: 前者模拟读盘停顿 (在读取线程内 sleep), 后两者
    模拟文件暂时读不到 / 读到指定字节数后失败。默认不生效。
"""

from __future__ import annotations

import os
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO


@dataclass(frozen=True)
class StoredBody:
    key: str
    size: int          # 正文字节数 (记账依据)
    on_disk: bool
    _memory: bytes | None = None
    _path: Path | None = None

    def read(self) -> bytes:
        """一次性读取正文字节 (保留给简单调用; 补计走 ReadSession)。"""
        if self._memory is not None:
            return self._memory
        assert self._path is not None
        return self._path.read_bytes()


class ReadSession:
    """一份待确认正文的顺序读取会话。

    每次补计尝试新建一个会话; 读盘故障 (文件暂时不可读) 由 read_chunk
    抛出 OSError, 调用方据此保留该份报文并允许文件恢复后重试。
    """

    def __init__(
        self,
        stored: StoredBody,
        *,
        fault_after: int | None = None,
        delay_seconds: float = 0.0,
    ) -> None:
        self._stored = stored
        self._delay = max(0.0, float(delay_seconds))
        self._fault_remaining = fault_after
        self._offset = 0
        self._fh: BinaryIO | None = None
        if stored._memory is not None:
            self._memory = stored._memory
        else:
            if stored._path is None:
                raise OSError("待确认正文缺少存储位置")
            # 文件不存在 / 权限不足等都会在这里抛出 OSError
            self._fh = stored._path.open("rb")
            self._memory = None

    @property
    def stored(self) -> StoredBody:
        return self._stored

    def read_chunk(self, size: int) -> bytes:
        """阻塞读取至多 size 字节; 读盘故障时抛出 OSError。

        故障注入按"总字节数"计: 已读满 fault_after 且仍有剩余内容时失败,
        文件恰好读完则视为成功 (返回空串)。
        """
        if self._delay:
            time.sleep(self._delay)
        if size <= 0:
            return b""
        if self._fault_remaining is not None and self._fault_remaining <= 0:
            if self._offset < self._stored.size:
                raise OSError("待确认正文暂时无法读取 (读盘故障注入)")
            return b""
        if self._memory is not None:
            limit = size
            if self._fault_remaining is not None:
                limit = min(size, self._fault_remaining)
            chunk = self._memory[self._offset : self._offset + limit]
            self._offset += len(chunk)
            if self._fault_remaining is not None:
                self._fault_remaining -= len(chunk)
            return chunk
        assert self._fh is not None
        limit = size
        if self._fault_remaining is not None:
            limit = min(size, self._fault_remaining)
        chunk = self._fh.read(limit)
        self._offset += len(chunk)
        if self._fault_remaining is not None:
            self._fault_remaining -= len(chunk)
        return chunk

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None


class BodyStore:
    def __init__(self, spill_dir: str | os.PathLike[str], mem_spill_threshold: int = 4096):
        self._root = Path(spill_dir)
        self._root.mkdir(parents=True, exist_ok=True)
        self._mem_spill_threshold = max(0, int(mem_spill_threshold))
        # 目录按组隔离: root / <group-safe-name>
        self._group_dirs: dict[str, Path] = {}
        # ---- 故障注入 (测试/排障用; 默认不生效) ----
        # 读取落盘正文时先 sleep 指定秒数, 用于验证读盘停顿时其他组不被阻塞
        self.read_delay_seconds: float = 0.0
        # 全局开关: 落盘正文读取失败 (模拟文件暂时读不到), 恢复后置 False
        self.fail_spill_reads: bool = False
        # 失败前可读到的字节数 (0 表示一打开就失败)
        self.fail_after_bytes: int = 0
        # 单份正文的定向故障: stored.key -> 读到多少字节后抛 OSError
        self.read_fault_after: dict[str, int] = {}

    def _dir_for(self, group_key: str) -> Path:
        path = self._group_dirs.get(group_key)
        if path is None:
            safe = group_key.replace(":", "_").replace("/", "_")
            path = self._root / f"{safe}_{uuid.uuid4().hex[:8]}"
            path.mkdir(parents=True, exist_ok=True)
            self._group_dirs[group_key] = path
        return path

    def put(self, group_key: str, body: bytes) -> StoredBody:
        size = len(body)
        if size <= self._mem_spill_threshold:
            return StoredBody(key=uuid.uuid4().hex, size=size, on_disk=False, _memory=body)
        directory = self._dir_for(group_key)
        path = directory / f"{uuid.uuid4().hex}.ipfix"
        path.write_bytes(body)
        return StoredBody(key=path.name, size=size, on_disk=True, _path=path)

    def open_read(self, stored: StoredBody) -> ReadSession:
        """打开一份待确认正文的读取会话 (落盘文件不可读时抛 OSError)。"""
        fault_after = None
        if stored.on_disk:
            if stored.key in self.read_fault_after:
                fault_after = self.read_fault_after[stored.key]
            elif self.fail_spill_reads:
                fault_after = self.fail_after_bytes
        return ReadSession(
            stored,
            fault_after=fault_after,
            delay_seconds=self.read_delay_seconds if stored.on_disk else 0.0,
        )

    def delete(self, stored: StoredBody) -> None:
        if stored._path is not None:
            try:
                stored._path.unlink()
            except FileNotFoundError:
                pass

    def delete_group(self, group_key: str) -> None:
        path = self._group_dirs.pop(group_key, None)
        if path is not None and path.exists():
            for child in path.iterdir():
                try:
                    child.unlink()
                except FileNotFoundError:
                    pass
            path.rmdir()


def default_spill_dir() -> str:
    return tempfile.mkdtemp(prefix="ipfix_pending_")
