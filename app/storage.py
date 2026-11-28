"""待确认 (模板缺失) 报文正文存储。

小正文驻留内存, 超过阈值的正文写入临时盘; 同组报文存于同目录,
删除时随组目录一起清理。存储层自身不做配额决策, 由 manager 的全局
预算统一记账 (内存与盘上正文都计入同一字节上限)。

读盘一律走线程池 (read_async): 盘停顿 (如 tmpfs/NFS 抖动) 不会阻塞
事件循环, 其他分组的查询与收包不受影响; 读不到时抛 BodyReadError,
由 manager 标记补计未完成并保留待确认正文, 等待恢复后重试。
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path


class BodyReadError(OSError):
    """落盘正文暂时读不到 (文件被移走/盘故障等), 补计可稍后重试。"""


@dataclass(frozen=True)
class StoredBody:
    key: str
    size: int          # 正文字节数 (记账依据)
    on_disk: bool
    _memory: bytes | None = None
    _path: Path | None = None

    @property
    def path(self) -> Path | None:
        """落盘文件路径 (内存正文为 None); 排障/测试据此定位文件。"""

        return self._path

    def read(self) -> bytes:
        if self._memory is not None:
            return self._memory
        assert self._path is not None
        try:
            return self._path.read_bytes()
        except OSError as exc:
            raise BodyReadError(f"落盘正文读取失败 {self._path}: {exc}") from exc

    async def read_async(self) -> bytes:
        """线程池读取: 读盘停顿不阻塞事件循环, 其他分组照常收发。"""

        if self._memory is not None:
            return self._memory
        return await asyncio.to_thread(self.read)


class BodyStore:
    def __init__(self, spill_dir: str | os.PathLike[str], mem_spill_threshold: int = 4096):
        self._root = Path(spill_dir)
        self._root.mkdir(parents=True, exist_ok=True)
        self._mem_spill_threshold = max(0, int(mem_spill_threshold))
        # 目录按组隔离: root / <group-safe-name>
        self._group_dirs: dict[str, Path] = {}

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
        # 落盘后立即释放调用侧持有的同一引用靠 GC; 这里返回的句柄只保留路径
        return StoredBody(key=path.name, size=size, on_disk=True, _path=path)

    def delete(self, stored: StoredBody) -> None:
        if stored._path is not None and stored._path.exists():
            stored._path.unlink()

    def delete_group(self, group_key: str) -> None:
        path = self._group_dirs.pop(group_key, None)
        if path is not None and path.exists():
            for child in path.iterdir():
                child.unlink()
            path.rmdir()


def default_spill_dir() -> str:
    return tempfile.mkdtemp(prefix="ipfix_pending_")
