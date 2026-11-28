"""分组状态机 + 全局字节预算 + 模板迟到补计。

关键语义:
  * 分组键 = (源 IP, 源端口, 观察域 ID, 模板号); 同组模板固定。
  * 缺模板: 数据报进入待确认 (pending), 不产生出口计数, 查询显式区分
    "待确认" 与 "出口无流量"。
  * 模板到达: 组锁内串行补计, 按出接口累加 octetDeltaCount; 补计期间
    同组查询只能看到补计前或补计后的完整快照, 其他组的收发不受影响。
  * 补计读盘故障: 待确认正文全部保留, 分组保持"待确认/补计未完成"并
    记录原因; 文件恢复后原样重发模板即可重试补计 (重发模板被判重时
    放行)。补计未完成期间新数据报仍按待确认规则入库, 出口统计不提前
    入账。
  * 原样重发: 按整份 UDP 净荷哈希去重, 已补计的数据报重发不累加。
  * 全局预算: 待确认正文 (内存/临时盘) + 补计读盘缓冲 + 补计暂算结果
    统一计入同一字节上限; 超限只丢当份报文并标记本组统计不完整。
"""

from __future__ import annotations
import asyncio
import hashlib
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from . import ipfix
from .storage import BodyReadError, BodyStore, StoredBody

PENDING_STATUS = "pending_confirmation"
ACTIVE_STATUS = "active"

PENDING_TEXT = "待确认：模板未到，流量尚未计入（不等于出口无流量）"
BACKFILL_INCOMPLETE_TEXT = (
    "待确认：模板已到，但补计未完成，流量尚未计入（不等于出口无流量）"
)
ACTIVE_TEXT = "活跃：模板已到，按出接口计入字节数"

# 补计暂算结果的记账口径 (见 _backfill 注释):
# 流式聚合, 不保留工作记录列表, 故按在制记录与出口计数槽记账。
INTERMEDIATE_BYTES_PER_RECORD = 16   # 每份报文解析期间的在制工作记录
INTERMEDIATE_BYTES_PER_EGRESS = 32   # 每个新出口的暂存计数槽


class OverLimit(Exception):
    """全局待确认字节预算不足。"""


@dataclass
class Budget:
    limit_bytes: int
    current_bytes: int = 0
    peak_bytes: int = 0
    memory_bytes: int = 0
    disk_bytes: int = 0
    intermediate_bytes: int = 0
    peak_intermediate_bytes: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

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
                self.reclassify_locked(amount, to_disk=True)
            # 内存驻留时无需调整 (try_allocate 已计入 memory_bytes)

    def reclassify_locked(self, amount: int, *, to_disk: bool) -> None:
        """锁内同步口径转换 (内存 <-> 临时盘), 总量不变。"""

        if to_disk:
            self.memory_bytes -= amount
            self.disk_bytes += amount
        else:
            self.disk_bytes -= amount
            self.memory_bytes += amount

    def intermediate_acquire(self, amount: int) -> None:
        """锁内同步申请补计暂算额度, 不足抛 OverLimit。

        补计外层持有 budget 自身的锁, 故这里走同步快路径。
        """

        if amount <= 0:
            return
        if self.current_bytes + amount > self.limit_bytes:
            raise OverLimit()
        self.current_bytes += amount
        self.intermediate_bytes += amount
        self.peak_bytes = max(self.peak_bytes, self.current_bytes)
        self.peak_intermediate_bytes = max(
            self.peak_intermediate_bytes, self.intermediate_bytes
        )

    def intermediate_release(self, amount: int) -> None:
        if amount <= 0:
            return
        self.current_bytes -= amount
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
        """对外暴露的预算锁临界区 (补计/重置需要在同一临界区内完成多步操作)。"""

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
    over_limit_drops: int = 0
    incomplete: bool = False
    backfill_read_bytes: int = 0
    backfill_read_failures: int = 0
    backfill_error: str | None = None
    backfill_retries: int = 0
    total_datagrams: int = 0
    template_datagrams: int = 0
    data_datagrams: int = 0
    duplicate_datagrams: int = 0
    pending_bytes: int = 0
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    @property
    def backfill_incomplete(self) -> bool:
        """模板已到但仍有未补计的待确认报文 (补计失败待重试)。"""

        return self.template is not None and bool(self.pending)

    def summary(self) -> dict:
        backfill_incomplete = self.backfill_incomplete
        if self.status == ACTIVE_STATUS:
            status_text = ACTIVE_TEXT
        elif backfill_incomplete:
            status_text = BACKFILL_INCOMPLETE_TEXT
            if self.backfill_error:
                status_text += f"；原因：{self.backfill_error}"
        else:
            status_text = PENDING_TEXT
        return {
            "group_key": self.key,
            "src_ip": self.src_ip,
            "src_port": self.src_port,
            "observation_domain_id": self.observation_domain_id,
            "template_id": self.template_id,
            "status": self.status,
            "status_text": status_text,
            "template_variant": self.template_variant,
            "egress_bytes": dict(sorted(self.egress_bytes.items())),
            "pending_datagrams": len(self.pending),
            "pending_bytes": self.pending_bytes,
            "over_limit_drops": self.over_limit_drops,
            "incomplete": self.incomplete,
            "backfill_incomplete": backfill_incomplete,
            "backfill_error": self.backfill_error,
            "backfill_read_bytes": self.backfill_read_bytes,
            "backfill_read_failures": self.backfill_read_failures,
            "backfill_retries": self.backfill_retries,
            "total_datagrams": self.total_datagrams,
            "template_datagrams": self.template_datagrams,
            "data_datagrams": self.data_datagrams,
            "duplicate_datagrams": self.duplicate_datagrams,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


class IpfixManager:
    def __init__(self, store: BodyStore, limit_bytes: int = 128 * 1024):
        self.store = store
        self.budget = Budget(limit_bytes=limit_bytes)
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
                if msg.kind == "template" and group.backfill_incomplete:
                    # 补计未完成: 原样重发模板 = 请求重试补计, 放行
                    result = await self._maybe_backfill(group, retried=True)
                    return {
                        "accepted": True,
                        "duplicate": False,
                        "retried": True,
                        "group_key": group.key,
                        "status": group.status,
                        **result,
                    }
                group.duplicate_datagrams += 1
                return {
                    "accepted": True,
                    "duplicate": True,
                    "group_key": group.key,
                    "status": group.status,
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

        # 补计成功后才置活跃; 补计失败保持待确认, 等待重试
        result = await self._maybe_backfill(group, retried=not first_arrival)
        return {
            "accepted": True,
            "duplicate": False,
            "group_key": group.key,
            "status": group.status,
            **result,
        }

    async def _maybe_backfill(self, group: GroupState, *, retried: bool) -> dict:
        """有待确认报文则触发补计; 全部补完才置活跃。"""

        had_pending = bool(group.pending)
        if had_pending:
            if retried:
                group.backfill_retries += 1
            await self._backfill(group)
        if not group.pending:
            group.status = ACTIVE_STATUS
            group.backfill_error = None
        group.updated_at = time.time()
        return {
            "backfilled": had_pending and not group.pending,
            "backfill_incomplete": bool(group.pending),
            "backfill_error": group.backfill_error,
        }

    async def _handle_data(
        self,
        group: GroupState,
        msg: ipfix.ParsedMessage,
        raw: bytes,
        payload_hash: str,
    ) -> dict:
        group.data_datagrams += 1

        if group.template is None or group.pending:
            # 模板缺失或补计未完成: 正文进入待确认存储, 受全局字节预算约束
            # (补计未完成期间新报文按同一待确认规则接收, 出口统计不提前入账)
            if not await self.budget.try_allocate(len(raw)):
                group.over_limit_drops += 1
                group.incomplete = True
                return {
                    "accepted": False,
                    "reason": "over_limit_dropped",
                    "group_key": group.key,
                    "status": group.status,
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
            "records": len(records),
        }

    # ------------------------------------------------------------------ #
    # 补计
    # ------------------------------------------------------------------ #

    async def _backfill(self, group: GroupState) -> None:
        """组锁内执行: 先锁外读回全部待确认正文, 再锁内流式聚合、原子提交。

        读盘阶段 (预算锁外, 线程池): 读盘停顿不阻塞事件循环, 其他组照常
        查询/收包。任一份读不到: 保留全部 pending, 记录故障原因, 分组保持
        待确认 (补计未完成), 等文件恢复后重发模板重试; 失败轮次已读的
        字节计入 backfill_read_bytes。

        聚合阶段 (预算锁内, 纯内存操作): 流式逐条解析聚合, 暂算按
        "每份在制记录 16B + 每个新出口槽 32B" 记账; 读盘缓冲复用正文额度
        (盘上正文读回内存即由盘口径转内存口径, 总量不变)。暂算申请超限
        只丢当份报文并置本组 incomplete, 其余报文继续补计。

        原子性: 全部报文处理完后一次性提交 egress_bytes 并清空 pending,
        同组查询只能看到补计前或补计后的完整快照。
        """

        assert group.template is not None
        entries = list(group.pending)
        if not entries:
            return

        # 读盘缓冲记账: 盘上正文读回内存后额度由盘口径转内存口径,
        # 与待确认正文、暂算结果合计仍受同一全局限额约束 (总量不变)。
        async with self.budget.locked():
            for entry in entries:
                if entry.stored.on_disk:
                    self.budget.reclassify_locked(entry.stored.size, to_disk=False)

        raws: list[bytes] = []
        read_error: str | None = None
        for entry in entries:
            try:
                raw = await entry.stored.read_async()
            except BodyReadError as exc:
                read_error = str(exc)
                group.backfill_read_failures += 1
                break
            raws.append(raw)
            # 实际回读的原报文字节数: 失败轮次已读的字节也计入
            group.backfill_read_bytes += len(raw)

        if read_error is not None:
            # 读盘故障: 口径转回, 保留全部待确认正文, 标记补计未完成
            async with self.budget.locked():
                for entry in entries:
                    if entry.stored.on_disk:
                        self.budget.reclassify_locked(entry.stored.size, to_disk=True)
            group.backfill_error = read_error
            group.incomplete = True
            group.updated_at = time.time()
            return

        # 预算锁内流式聚合: 暂算申请全部为同步操作, 组锁 + 预算锁均不中途
        # 让出, 同组查询只能看到补计前/后的完整快照; 其他组只是暂时无法
        # 申请预算, 已缓存报文的读取/查询不受影响。
        staged: dict[int, int] = {}
        total_release = sum(entry.stored.size for entry in entries)
        async with self.budget.locked():
            slot_bytes = 0
            for raw in raws:
                payload = ipfix.set_payload_of(raw)
                try:
                    self.budget.intermediate_acquire(INTERMEDIATE_BYTES_PER_RECORD)
                    try:
                        # 第一遍: 统计本份新出口 (出口集合本身即出口槽暂算)
                        new_egress = {
                            rec.egress
                            for rec in ipfix.iter_records(payload, group.template)
                            if rec.egress not in group.egress_bytes
                            and rec.egress not in staged
                        }
                        # 先申请后聚合: 超限则整份不补, staged 不被部分污染
                        self.budget.intermediate_acquire(
                            len(new_egress) * INTERMEDIATE_BYTES_PER_EGRESS
                        )
                        slot_bytes += len(new_egress) * INTERMEDIATE_BYTES_PER_EGRESS
                        # 第二遍: 流式聚合, 不保留工作记录列表
                        for rec in ipfix.iter_records(payload, group.template):
                            staged[rec.egress] = staged.get(rec.egress, 0) + rec.octets
                    finally:
                        self.budget.intermediate_release(INTERMEDIATE_BYTES_PER_RECORD)
                except OverLimit:
                    group.over_limit_drops += 1
                    group.incomplete = True
            if slot_bytes:
                self.budget.intermediate_release(slot_bytes)

            # 统一归还正文占用: 盘上正文已在读盘缓冲转换时转为内存口径,
            # 此处全部从内存口径释放 (同步, 无中途 await)
            self.budget.current_bytes -= total_release
            self.budget.memory_bytes -= total_release

            # 一次性原子提交补计结果
            for egress, octets in staged.items():
                group.egress_bytes[egress] = (
                    group.egress_bytes.get(egress, 0) + octets
                )

        for entry in entries:
            self.store.delete(entry.stored)
        group.pending_bytes = 0
        group.pending.clear()
        group.updated_at = time.time()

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
        async with self.budget.locked():
            self.budget.reset_counters()
