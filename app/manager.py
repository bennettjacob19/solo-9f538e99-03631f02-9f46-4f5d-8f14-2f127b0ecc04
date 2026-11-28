"""分组状态机 + 全局字节预算 + 模板迟到补计。

关键语义:
  * 分组键 = (源 IP, 源端口, 观察域 ID, 模板号); 同组模板固定。
  * 缺模板: 数据报进入待确认 (pending), 不产生出口计数, 查询显式区分
    "待确认" 与 "出口无流量"。
  * 模板到达: 组锁内串行补计, 按出接口累加 octetDeltaCount; 补计期间
    同组查询只能看到补计前或补计后的完整快照, 其他组的收发不受影响。
  * 原样重发: 按整份 UDP 净荷哈希去重, 不重复累加; 模板重发在补计未完成
    时仍会触发重试 (仅重读未完成的正文)。
  * 全局预算: 待确认正文 (内存/临时盘)、读盘缓冲与补计暂算结果统一计入
    字节上限; 超限只丢当份报文并标记本组统计不完整。

补计读盘失败:
  * 单份落盘正文暂时读不到时, 分组不会被误标为 active, 而是保持
    pending_confirmation + backfill_incomplete, 查询给出失败原因。
  * 同组其他可读旧报文仍完成暂算; 暂算结果在补计全部成功前不提交,
    出口统计不会提前入账。
  * 读失败期间新到的数据报按待确认规则入库, 不直接计入出口。
  * 文件恢复后原样重发模板会触发重试; 只重读尚未完成的正文,
    已暂算报文不会重复读取/重复入账。
  * 全部正文处理成功后一次性提交暂算结果。

预算记账 (补计阶段, 字节):
  * 待确认正文整份计入 (内存或临时盘)。
  * 正文每解析一段, 该段就从"正文"口径转为"工作记录"暂算口径
    (磁盘口径转内存口径, current_bytes 总额不变), 因此两份 4000 条记录
    报文先后补计时不会因为"正文 + 同一批工作记录"双重计数而超 128 KiB。
  * 每个此前不存在的出口计数槽再计 32B; 读取落盘正文的块缓冲也按内存
    计入 (剩余额度不足时按剩余额度收窄读取块)。
  * 读失败时已解析字节退回正文口径并释放本份新增出口槽;
    补计成功后释放剩余正文与工作记录, 暂算出口槽在提交时释放。
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from . import ipfix
from .storage import BodyStore, StoredBody

PENDING_STATUS = "pending_confirmation"
ACTIVE_STATUS = "active"

PENDING_TEXT = "待确认：模板未到，流量尚未计入（不等于出口无流量）"
ACTIVE_TEXT = "活跃：模板已到，按出接口计入字节数"
BACKFILL_INCOMPLETE_TEXT = (
    "补计未完成：模板已到，但部分待确认原报文暂时无法读取，"
    "出口统计尚未入账（不等于出口无流量）"
)

# 补计暂算结果的记账口径
INTERMEDIATE_BYTES_PER_RECORD = 16   # 解析出的工作记录
INTERMEDIATE_BYTES_PER_EGRESS = 32   # 每个新出口的暂存计数槽
# 一份数据报中 IPFIX 头 (16B) + 集合头 (4B); 余下都是记录正文
BACKFILL_HEADER_BYTES = ipfix.HEADER_LEN + ipfix.SET_HEADER_LEN
# 补计读盘的分块大小 (同时作为读盘缓冲计入全局预算)
DEFAULT_READ_CHUNK_BYTES = 2048


class OverLimit(Exception):
    """全局待确认字节预算不足。"""


@dataclass
class Budget:
    limit_bytes: int
    current_bytes: int = 0
    peak_bytes: int = 0
    memory_bytes: int = 0
    disk_bytes: int = 0
    # 补计暂算口径占用 (工作记录 + 出口槽 + 读盘缓冲) 及其峰值
    intermediate_bytes: int = 0
    peak_intermediate_bytes: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    # ------------------------------------------------------------------ #
    # 待确认正文分配
    # ------------------------------------------------------------------ #

    async def try_allocate(self, amount: int) -> bool:
        async with self._lock:
            if self.current_bytes + amount > self.limit_bytes:
                return False
            self.current_bytes += amount
            # 分配时先按内存记账; 若正文落到临时盘, 再由 reclassify 转到盘口径
            self.memory_bytes += amount
            self.peak_bytes = max(self.peak_bytes, self.current_bytes)
            return True

    async def reclassify(self, amount: int, on_disk: bool) -> None:
        async with self._lock:
            if on_disk:
                self.memory_bytes -= amount
                self.disk_bytes += amount
            # 内存驻留时无需调整 (try_allocate 已计入 memory_bytes)

    # ------------------------------------------------------------------ #
    # 补计阶段: 逐块把正文口径转为工作记录口径, 总额不重复计数
    # ------------------------------------------------------------------ #

    async def convert_consumed(self, amount: int, on_disk: bool) -> None:
        """正文中 amount 字节已解析为工作记录: 记账口径转成暂算结果。

        总额 (current_bytes) 不变, 避免"正文 + 同一批记录"重复计数;
        落盘正文的已读部分从盘口径转为内存暂算口径。
        """
        if amount <= 0:
            return
        async with self._lock:
            if on_disk:
                self.disk_bytes -= amount
                self.memory_bytes += amount
            self.intermediate_bytes += amount
            self.peak_intermediate_bytes = max(
                self.peak_intermediate_bytes, self.intermediate_bytes
            )

    async def revert_consumed(self, amount: int, on_disk: bool) -> None:
        """读失败: 已解析字节退回正文口径 (文件保留以便重试)。"""
        if amount <= 0:
            return
        async with self._lock:
            if on_disk:
                self.memory_bytes -= amount
                self.disk_bytes += amount
            self.intermediate_bytes -= amount

    async def release_body(self, amount: int, on_disk: bool) -> None:
        """释放正文剩余占用 (处理完成后的头部, 或整份丢弃)。"""
        if amount <= 0:
            return
        async with self._lock:
            self.current_bytes -= amount
            if on_disk:
                self.disk_bytes -= amount
            else:
                self.memory_bytes -= amount

    async def release_work(self, amount: int) -> None:
        """提交/丢弃后释放暂算工作记录占用。"""
        if amount <= 0:
            return
        async with self._lock:
            self.current_bytes -= amount
            self.memory_bytes -= amount
            self.intermediate_bytes -= amount

    async def try_reserve_memory(
        self, amount: int, *, as_intermediate: bool = True
    ) -> bool:
        """补计暂算结果/读盘缓冲申请 (内存口径)。"""
        async with self._lock:
            if self.current_bytes + amount > self.limit_bytes:
                return False
            self.current_bytes += amount
            if as_intermediate:
                self.memory_bytes += amount
                self.intermediate_bytes += amount
                self.peak_intermediate_bytes = max(
                    self.peak_intermediate_bytes, self.intermediate_bytes
                )
            self.peak_bytes = max(self.peak_bytes, self.current_bytes)
            return True

    async def reserve_up_to(self, amount: int, minimum: int = 1) -> int:
        """按剩余额度申请读盘缓冲 (内存口径), 返回实际获批字节数。

        0 表示剩余额度连 minimum 字节都不够。
        """
        async with self._lock:
            available = self.limit_bytes - self.current_bytes
            if available < minimum:
                return 0
            granted = min(amount, available)
            self.current_bytes += granted
            self.memory_bytes += granted
            self.peak_bytes = max(self.peak_bytes, self.current_bytes)
            return granted

    async def release_buffer(self, amount: int) -> None:
        """归还读盘缓冲占用。"""
        if amount <= 0:
            return
        async with self._lock:
            self.current_bytes -= amount
            self.memory_bytes -= amount

    async def release_memory(self, amount: int, *, as_intermediate: bool = True) -> None:
        async with self._lock:
            if amount <= 0:
                return
            self.current_bytes -= amount
            if as_intermediate:
                self.memory_bytes -= amount
                self.intermediate_bytes -= amount

    def snapshot(self) -> dict:
        return {
            "limit_bytes": self.limit_bytes,
            "current_bytes": self.current_bytes,
            "peak_bytes": self.peak_bytes,
            "memory_bytes": self.memory_bytes,
            "disk_bytes": self.disk_bytes,
            "intermediate_bytes": self.intermediate_bytes,
            "peak_intermediate_bytes": self.peak_intermediate_bytes,
        }

    @asynccontextmanager
    async def locked(self):
        """预算锁临界区 (调整上限/重置时使用, 不用于跨 IO 操作)。"""

        async with self._lock:
            yield

    def reset_counters(self) -> None:
        self.current_bytes = 0
        self.peak_bytes = 0
        self.memory_bytes = 0
        self.disk_bytes = 0
        self.intermediate_bytes = 0
        self.peak_intermediate_bytes = 0


@dataclass
class PendingEntry:
    stored: StoredBody
    payload_hash: str
    order: int


@dataclass
class GroupState:
    key: str
    src_ip: str
    src_port: int
    observation_domain_id: int
    template_id: int
    status: str = PENDING_STATUS
    template_variant: str | None = None
    template: ipfix.Template | None = None
    pending: list[PendingEntry] = field(default_factory=list)
    seen_hashes: set[str] = field(default_factory=set)
    egress_bytes: dict[int, int] = field(default_factory=dict)
    # 补计暂算 (未提交): 按出接口聚合, 仅在全部待确认正文处理成功后一次入账
    staged_egress: dict[int, int] = field(default_factory=dict)
    staged_slot_bytes: int = 0
    # 已读成功但仍占用暂算口径的工作记录字节 (提交时统一释放)
    work_bytes: int = 0
    over_limit_drops: int = 0
    incomplete: bool = False
    backfill_incomplete: bool = False
    backfill_error: str | None = None
    read_failures: int = 0
    backfill_read_bytes: int = 0
    total_datagrams: int = 0
    template_datagrams: int = 0
    data_datagrams: int = 0
    duplicate_datagrams: int = 0
    pending_bytes: int = 0
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    @property
    def backfill_status(self) -> str:
        if self.template is None:
            return "waiting_template"
        if self.backfill_incomplete:
            return "incomplete"
        if self.status == ACTIVE_STATUS:
            return "complete"
        return "pending"

    def status_text(self) -> str:
        if self.status == ACTIVE_STATUS:
            return ACTIVE_TEXT
        if self.backfill_incomplete:
            return BACKFILL_INCOMPLETE_TEXT
        return PENDING_TEXT

    def summary(self) -> dict:
        return {
            "group_key": self.key,
            "src_ip": self.src_ip,
            "src_port": self.src_port,
            "observation_domain_id": self.observation_domain_id,
            "template_id": self.template_id,
            "status": self.status,
            "status_text": self.status_text(),
            "template_variant": self.template_variant,
            "egress_bytes": dict(sorted(self.egress_bytes.items())),
            "pending_datagrams": len(self.pending),
            "pending_bytes": self.pending_bytes,
            "backfill_status": self.backfill_status,
            "backfill_incomplete": self.backfill_incomplete,
            "backfill_error": self.backfill_error,
            "read_failures": self.read_failures,
            "over_limit_drops": self.over_limit_drops,
            "incomplete": self.incomplete,
            "backfill_read_bytes": self.backfill_read_bytes,
            "staged_egress_bytes": dict(sorted(self.staged_egress.items())),
            "total_datagrams": self.total_datagrams,
            "template_datagrams": self.template_datagrams,
            "data_datagrams": self.data_datagrams,
            "duplicate_datagrams": self.duplicate_datagrams,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


class IpfixManager:
    def __init__(
        self,
        store: BodyStore,
        limit_bytes: int = 128 * 1024,
        read_chunk_bytes: int = DEFAULT_READ_CHUNK_BYTES,
    ):
        self.store = store
        self.budget = Budget(limit_bytes=limit_bytes)
        self.read_chunk_bytes = max(16, int(read_chunk_bytes))
        self.groups: dict[str, GroupState] = {}
        self._group_locks: dict[str, asyncio.Lock] = {}
        self._order = 0
        self.malformed_datagrams = 0

    @staticmethod
    def group_key(
        src_ip: str, src_port: int, observation_domain_id: int, template_id: int
    ) -> str:
        return f"{src_ip}:{src_port}/odid{observation_domain_id}/tid{template_id}"

    def _lock_for(self, key: str) -> asyncio.Lock:
        lock = self._group_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._group_locks[key] = lock
        return lock

    def _get_or_create(
        self, src_ip: str, src_port: int, domain_id: int, template_id: int
    ) -> GroupState:
        key = self.group_key(src_ip, src_port, domain_id, template_id)
        group = self.groups.get(key)
        if group is None:
            group = GroupState(
                key=key,
                src_ip=src_ip,
                src_port=src_port,
                observation_domain_id=domain_id,
                template_id=template_id,
            )
            self.groups[key] = group
        return group

    # ------------------------------------------------------------------ #
    # 接收入口
    # ------------------------------------------------------------------ #

    async def handle_datagram(self, data: bytes, src_ip: str, src_port: int) -> dict:
        try:
            msg = ipfix.parse_message(data)
        except ipfix.IpfixError:
            self.malformed_datagrams += 1
            return {"accepted": False, "reason": "malformed"}

        group = self._get_or_create(
            src_ip, src_port, msg.observation_domain_id, msg.template_id
        )
        payload_hash = hashlib.sha256(data).hexdigest()
        async with self._lock_for(group.key):
            group.total_datagrams += 1
            group.updated_at = time.time()

            if payload_hash in group.seen_hashes:
                group.duplicate_datagrams += 1
                # 原样重发模板是补计未完成时的显式重试入口: 只重读未完成正文,
                # 已成功暂算/已入账的部分不会重复累加。模板已到但补计因
                # 超限丢弃 / 读失败未完成时, 重发也会再尝试剩余正文。
                if msg.kind == "template" and group.template is not None and group.pending:
                    await self._backfill(group)
                return {
                    "accepted": True,
                    "duplicate": True,
                    "group_key": group.key,
                    "status": group.status,
                    "backfill_status": group.backfill_status,
                }

            if msg.kind == "template":
                result = await self._handle_template(group, msg, data)
            else:
                result = await self._handle_data(group, msg, data, payload_hash)
            group.seen_hashes.add(payload_hash)
            return result

    async def _handle_template(
        self, group: GroupState, msg: ipfix.ParsedMessage, raw: bytes
    ) -> dict:
        assert msg.template is not None
        if group.template is not None and group.template_variant != msg.template.variant:
            # 同组模板固定: 变体冲突视为畸形, 不替换原模板
            self.malformed_datagrams += 1
            return {"accepted": False, "reason": "template_conflict", "group_key": group.key}

        first_arrival = group.template is None
        if first_arrival:
            group.template = msg.template
            group.template_variant = msg.template.variant
        group.template_datagrams += 1

        if group.pending:
            # 首份模板到达, 或补计未完成后模板重发: 进入/继续补计
            await self._backfill(group)
        else:
            group.status = ACTIVE_STATUS
            group.backfill_incomplete = False
            group.backfill_error = None
        return {
            "accepted": True,
            "duplicate": False,
            "group_key": group.key,
            "status": group.status,
            "backfill_status": group.backfill_status,
            "backfilled": first_arrival and group.status == ACTIVE_STATUS,
        }

    async def _handle_data(
        self,
        group: GroupState,
        msg: ipfix.ParsedMessage,
        raw: bytes,
        payload_hash: str,
    ) -> dict:
        group.data_datagrams += 1

        if group.status != ACTIVE_STATUS:
            # 模板缺失, 或模板已到但补计未完成: 正文进入待确认存储,
            # 受全局字节预算约束, 不产生出口计数。
            if not await self.budget.try_allocate(len(raw)):
                group.over_limit_drops += 1
                group.incomplete = True
                return {
                    "accepted": False,
                    "reason": "over_limit_dropped",
                    "group_key": group.key,
                    "status": group.status,
                    "backfill_status": group.backfill_status,
                }
            stored = self.store.put(group.key, raw)
            await self.budget.reclassify(len(raw), stored.on_disk)
            self._order += 1
            group.pending.append(
                PendingEntry(stored=stored, payload_hash=payload_hash, order=self._order)
            )
            group.pending_bytes += stored.size
            return {
                "accepted": True,
                "duplicate": False,
                "group_key": group.key,
                "status": group.status,
                "backfill_status": group.backfill_status,
                "pending": True,
                "stored_on_disk": stored.on_disk,
            }

        # 模板已在且补计完成: 立即按出接口计入, 不占待确认预算
        payload = ipfix.set_payload_of(raw)
        records = ipfix.parse_records(payload, group.template)
        for rec in records:
            group.egress_bytes[rec.egress] = (
                group.egress_bytes.get(rec.egress, 0) + rec.octets
            )
        return {
            "accepted": True,
            "duplicate": False,
            "group_key": group.key,
            "status": group.status,
            "backfill_status": group.backfill_status,
            "records": len(records),
        }

    # ------------------------------------------------------------------ #
    # 补计
    # ------------------------------------------------------------------ #

    async def _read_entry(
        self, group: GroupState, entry: PendingEntry
    ) -> dict[int, int]:
        """读取并暂算一份正文 (不提交到 group.egress_bytes)。

        返回该份报文的局部出口聚合; 读取/解析失败抛异常, 预算由调用方
        回滚。本份新增的出口槽计入 group.staged_slot_bytes, 在提交或
        丢弃时由调用方统一释放。

        记账: 正文每解析一段, 就把对应字节从"正文"口径转为"暂算工作
        记录"口径 (current_bytes 不变), 读盘块缓冲额外计入; 读失败时
        把已解析字节退回正文口径。因此尚未读取的正文、已暂算工作记录、
        读盘缓冲与出口槽合计始终受同一全局上限约束, 且不重复计数。
        """
        assert group.template is not None
        stored = entry.stored
        size = stored.size
        on_disk = stored.on_disk

        try:
            session = await asyncio.to_thread(self.store.open_read, stored)
        except (OSError, ValueError):
            raise

        # 读盘块缓冲按内存计入同一上限; 内存驻留正文无需额外缓冲。
        # 剩余额度不足一个块时按剩余额度收窄 (最少 1 字节), 而不是丢整份。
        chunk_budget = 0
        if on_disk:
            wanted = min(self.read_chunk_bytes, max(1, size))
            chunk_budget = await self.budget.reserve_up_to(wanted)
            if chunk_budget <= 0:
                await asyncio.to_thread(session.close)
                raise OverLimit()
        read_size = chunk_budget if on_disk else max(1, size)

        local: dict[int, int] = {}
        local_slots = 0
        buffer = b""
        consumed = 0     # 已从正文口径转为工作记录口径的字节数
        converted = 0    # 已提交给预算记账转换的字节数
        skip = BACKFILL_HEADER_BYTES
        try:
            while True:
                chunk = await asyncio.to_thread(session.read_chunk, read_size)
                if not chunk:
                    break
                group.backfill_read_bytes += len(chunk)
                if skip:
                    drop = min(skip, len(chunk))
                    consumed += drop
                    chunk = chunk[drop:]
                    skip -= drop
                if chunk:
                    buffer += chunk
                    usable = (len(buffer) // ipfix.RECORD_LEN) * ipfix.RECORD_LEN
                    if usable:
                        records = ipfix.parse_records(buffer[:usable], group.template)
                        buffer = buffer[usable:]
                        consumed += usable
                        for rec in records:
                            if (
                                rec.egress not in group.egress_bytes
                                and rec.egress not in group.staged_egress
                                and rec.egress not in local
                            ):
                                if not await self.budget.try_reserve_memory(
                                    INTERMEDIATE_BYTES_PER_EGRESS
                                ):
                                    raise OverLimit()
                                local_slots += 1
                            local[rec.egress] = (
                                local.get(rec.egress, 0) + rec.octets
                            )
                await self.budget.convert_consumed(consumed - converted, on_disk)
                converted = consumed
            if buffer:
                # 余数不足一条记录: 入库时已校验为 16B 整数倍, 不应发生
                raise ipfix.IpfixError("待确认正文尾部存在不完整记录")
        except BaseException:
            await self.budget.release_memory(
                local_slots * INTERMEDIATE_BYTES_PER_EGRESS
            )
            await asyncio.to_thread(session.close)
            await self.budget.release_buffer(chunk_budget)
            await self.budget.revert_consumed(converted, on_disk)
            raise

        await asyncio.to_thread(session.close)
        await self.budget.release_buffer(chunk_budget)
        await self.budget.release_body(size - consumed, on_disk)
        group.staged_slot_bytes += local_slots * INTERMEDIATE_BYTES_PER_EGRESS
        group.work_bytes += consumed
        return local

    async def _backfill(self, group: GroupState) -> None:
        """组锁内执行: 逐份读取未完成正文, 全部成功后一次性提交。

        读失败: 保留该份正文, 继续尝试同组其他可读旧报文;
        本轮结束后若仍有未读正文, 分组保持 pending + backfill_incomplete,
        已完成的暂算结果保留但不提前计入 egress_bytes。
        超限: 只丢当份并置 incomplete, 其余继续。
        """
        assert group.template is not None
        first_error: str | None = None

        for entry in list(group.pending):
            try:
                local = await self._read_entry(group, entry)
            except OverLimit:
                # 暂算 / 读盘缓冲超限: 丢弃当份, 其余继续
                await self.budget.release_body(
                    entry.stored.size, entry.stored.on_disk
                )
                self.store.delete(entry.stored)
                group.pending.remove(entry)
                group.pending_bytes = max(0, group.pending_bytes - entry.stored.size)
                group.over_limit_drops += 1
                group.incomplete = True
                continue
            except (OSError, ValueError) as exc:
                # 读失败: 已读字节仍计入 backfill_read_bytes, 该份正文保留;
                # 继续补计同组其他可读旧报文, 文件恢复后可再重试本份。
                group.read_failures += 1
                if first_error is None:
                    first_error = (
                        f"读取待确认正文失败: {type(exc).__name__}: {exc}"
                    )
                continue

            # _read_entry 已把该份正文转为暂算工作记录, 只需累积暂算出口值
            for egress, octets in local.items():
                group.staged_egress[egress] = (
                    group.staged_egress.get(egress, 0) + octets
                )
            self.store.delete(entry.stored)
            group.pending.remove(entry)
            group.pending_bytes = max(0, group.pending_bytes - entry.stored.size)

        group.updated_at = time.time()
        if group.pending:
            # 存在未完成的正文: 不提交暂算, 不把分组标记为活跃
            group.status = PENDING_STATUS
            group.backfill_incomplete = True
            if first_error is not None:
                group.backfill_error = first_error
            return

        # 全部正文处理完成: 暂算结果一次入账
        for egress, octets in group.staged_egress.items():
            group.egress_bytes[egress] = group.egress_bytes.get(egress, 0) + octets
        group.staged_egress.clear()
        await self.budget.release_work(group.work_bytes)
        group.work_bytes = 0
        # 读盘时新增的出口槽暂算占用
        await self.budget.release_memory(group.staged_slot_bytes)
        group.staged_slot_bytes = 0
        group.pending_bytes = 0
        group.status = ACTIVE_STATUS
        group.backfill_incomplete = False
        group.backfill_error = None

    # ------------------------------------------------------------------ #
    # 查询 / 管理
    # ------------------------------------------------------------------ #

    async def query(
        self, src_ip: str, src_port: int, domain_id: int, template_id: int
    ) -> dict | None:
        key = self.group_key(src_ip, src_port, domain_id, template_id)
        group = self.groups.get(key)
        if group is None:
            return None
        async with self._lock_for(key):
            result = group.summary()
            result["global_budget"] = self.budget.snapshot()
            return result

    def snapshot(self) -> dict:
        return {
            "global_budget": self.budget.snapshot(),
            "malformed_datagrams": self.malformed_datagrams,
            "group_count": len(self.groups),
            "groups": [g.summary() for g in sorted(self.groups.values(), key=lambda x: x.key)],
        }

    async def set_limit(self, limit_bytes: int) -> None:
        async with self.budget.locked():
            self.budget.limit_bytes = max(0, int(limit_bytes))

    async def reset(self) -> None:
        for key in list(self.groups.keys()):
            self.store.delete_group(key)
        self.groups.clear()
        self._group_locks.clear()
        self._order = 0
        self.malformed_datagrams = 0
        self.store.read_fault_after.clear()
        async with self.budget.locked():
            self.budget.reset_counters()
