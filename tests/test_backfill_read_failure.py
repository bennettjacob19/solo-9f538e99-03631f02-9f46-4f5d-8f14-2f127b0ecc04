"""补计读盘故障链路: 故障可见、保留待确认、恢复后重发模板重试、他组不受影响。

模拟"落盘报文暂时读不到"的方式: 直接把 spill 文件改名移走 (读时
FileNotFoundError), 恢复时改名放回。
"""

import asyncio
import threading
import time

from app import ipfix
from app.manager import (
    ACTIVE_STATUS,
    PENDING_STATUS,
    IpfixManager,
)
from app.storage import BodyReadError, StoredBody

SRC = ("127.0.0.1", 5000)
G2 = ("127.0.0.1", 5001)
ODID = 1
TID = 256


def _data(records, variant="A", odid=ODID, tid=TID):
    return ipfix.encode_data(records, variant, odid, template_id=tid)


def _template(variant="A", odid=ODID, tid=TID):
    return ipfix.encode_template(variant, odid, template_id=tid)


async def _send(manager: IpfixManager, raw: bytes, src=SRC):
    return await manager.handle_datagram(raw, src[0], src[1])


async def _query(manager: IpfixManager, src=SRC, odid=ODID, tid=TID):
    return await manager.query(src[0], src[1], odid, tid)


def _group(manager: IpfixManager, src=SRC, odid=ODID, tid=TID):
    return manager.groups[manager.group_key(src[0], src[1], odid, tid)]


def _hide(path):
    hidden = path.with_name(path.name + ".gone")
    path.rename(hidden)
    return hidden


def _restore(hidden, path):
    hidden.rename(path)


async def test_read_failure_keeps_pending_and_query_shows_reason(manager):
    raw = _data([(1, 2, 10)] * 4000)  # 64020B > 4096 阈值, 落临时盘
    await _send(manager, raw)
    group = _group(manager)
    path = group.pending[0].stored.path
    assert path is not None and path.exists()
    hidden = _hide(path)  # 落盘报文暂时读不到

    r = await _send(manager, _template("A"))
    assert r["backfill_incomplete"] is True
    assert r["backfill_error"]

    q = await _query(manager)
    # 不显示活跃: 保持待确认并说明补计未完成及原因
    assert q["status"] == PENDING_STATUS
    assert q["backfill_incomplete"] is True
    assert q["backfill_error"]
    assert "补计未完成" in q["status_text"]
    assert q["backfill_read_failures"] == 1
    # 出口统计不提前入账, 待确认正文保留
    assert q["egress_bytes"] == {}
    assert q["pending_datagrams"] == 1
    assert q["pending_bytes"] == len(raw)
    assert q["incomplete"] is True
    # 待确认正文仍占预算 (盘口径)
    assert manager.budget.current_bytes == len(raw)
    assert manager.budget.disk_bytes == len(raw)

    _restore(hidden, path)


async def test_resend_template_after_restore_retries_and_accounts_once(manager):
    raw = _data([(1, 2, 10)] * 4000)
    await _send(manager, raw)
    path = _group(manager).pending[0].stored.path
    hidden = _hide(path)
    await _send(manager, _template("A"))  # 首次补计失败
    assert _group(manager).backfill_incomplete

    # 补计未完成期间, 新报文按待确认规则接收, 出口统计不提前入账
    raw2 = _data([(1, 2, 5)] * 10)
    r2 = await _send(manager, raw2)
    assert r2["pending"] is True
    q = await _query(manager)
    assert q["egress_bytes"] == {}
    assert q["pending_datagrams"] == 2

    # 文件恢复后原样重发模板 (字节与首次完全相同): 判重放行, 触发重试
    _restore(hidden, path)
    r3 = await _send(manager, _template("A"))
    assert r3["retried"] is True
    assert r3["backfilled"] is True

    q = await _query(manager)
    assert q["status"] == ACTIVE_STATUS
    assert q["backfill_incomplete"] is False
    assert q["backfill_error"] is None
    assert q["backfill_retries"] == 1
    # 新旧待确认报文一起补计, 一次入账
    assert q["egress_bytes"] == {2: 4000 * 10 + 10 * 5}
    assert q["pending_datagrams"] == 0
    assert q["duplicate_datagrams"] == 0  # 重发模板用于重试, 不计重复
    assert manager.budget.current_bytes == 0

    # 补计完成后原样重发数据报: 判重不累加
    await _send(manager, raw)
    await _send(manager, raw2)
    q = await _query(manager)
    assert q["egress_bytes"] == {2: 4000 * 10 + 10 * 5}
    assert q["duplicate_datagrams"] == 2


async def test_failed_round_read_bytes_are_counted(manager):
    raw_a = _data([(1, 2, 1)] * 300)  # 4820B, 落盘
    raw_b = _data([(1, 3, 1)] * 300)  # 4820B, 落盘
    await _send(manager, raw_a)
    await _send(manager, raw_b)
    path_b = _group(manager).pending[1].stored.path
    hidden = _hide(path_b)  # 第二份读不到

    await _send(manager, _template("A"))
    q = await _query(manager)
    # 失败轮次已读的第一份字节也计入实际回读字节数
    assert q["backfill_read_bytes"] == len(raw_a)
    assert q["backfill_read_failures"] == 1

    _restore(hidden, path_b)
    await _send(manager, _template("A"))
    q = await _query(manager)
    # 重试再读两份, 累计 = 失败轮 + 成功轮
    assert q["backfill_read_bytes"] == 2 * len(raw_a) + len(raw_b)
    assert q["egress_bytes"] == {2: 300, 3: 300}


async def test_two_4000_record_datagrams_recover_within_128kib(manager):
    # 两份待确认报文各 4000 条记录, 共用同一对入/出接口
    raw1 = _data([(7, 8, 10)] * 4000)
    raw2 = _data([(7, 8, 20)] * 4000)
    assert len(raw1) == len(raw2) == 64020
    await _send(manager, raw1)
    await _send(manager, raw2)
    assert manager.budget.current_bytes == 2 * 64020

    group = _group(manager)
    paths = [entry.stored.path for entry in group.pending]
    hidden = [_hide(p) for p in paths]
    await _send(manager, _template("A"))  # 读不到, 补计失败
    assert _group(manager).backfill_incomplete

    for h, p in zip(hidden, paths):
        _restore(h, p)
    await _send(manager, _template("A"))  # 原样重发模板, 重试补计

    q = await _query(manager)
    assert q["status"] == ACTIVE_STATUS
    assert q["egress_bytes"] == {8: 4000 * 10 + 4000 * 20}
    assert q["backfill_read_bytes"] == 2 * 64020  # 失败轮 0 + 重试全量
    # 正文 + 读盘缓冲 + 暂算结果合计始终受 128 KiB 约束
    assert manager.budget.peak_bytes <= 128 * 1024
    assert manager.budget.current_bytes == 0
    assert manager.budget.disk_bytes == 0


async def test_other_groups_keep_working_while_read_stalls(manager, monkeypatch):
    # 组 1: 落盘待确认报文
    await _send(manager, _data([(1, 2, 10)] * 1000))

    read_started = threading.Event()
    original_read = StoredBody.read

    def stalled_read(self):
        if self._path is not None:
            read_started.set()
            time.sleep(0.6)  # 模拟读盘停顿, 然后失败
            raise BodyReadError("模拟读盘停顿")
        return original_read(self)

    monkeypatch.setattr(StoredBody, "read", stalled_read)

    task1 = asyncio.create_task(_send(manager, _template("A")))
    # 等组 1 补计进入读盘停顿 (读盘走线程池, 不阻塞事件循环)
    await asyncio.to_thread(read_started.wait, 2)

    start = time.monotonic()
    await _send(manager, _template("A", odid=2), src=G2)
    await _send(manager, _data([(1, 9, 700)], odid=2), src=G2)
    q2 = await _query(manager, src=G2, odid=2)
    elapsed = time.monotonic() - start

    await task1
    # 组 2 收发与查询未被组 1 的读盘停顿阻塞 (远小于 0.6s 停顿)
    assert elapsed < 0.45
    assert q2["status"] == ACTIVE_STATUS
    assert q2["egress_bytes"] == {9: 700}

    q1 = await _query(manager)
    assert q1["status"] == PENDING_STATUS
    assert q1["backfill_incomplete"] is True
    assert q1["backfill_read_failures"] == 1


async def test_other_group_receives_within_remaining_quota(manager):
    # 组 1 补计未完成, 待确认正文仍占预算; 组 2 按剩余额度收包
    raw1 = _data([(1, 2, 10)] * 300)  # 4820B, 落盘
    await _send(manager, raw1)
    hidden = _hide(_group(manager).pending[0].stored.path)
    await _send(manager, _template("A"))  # 补计失败, 4820B 仍占预算

    await manager.set_limit(4820 + 100)
    # 组 2 大报文 (180B) 超剩余额度 (100B): 只丢当份
    big = await _send(manager, _data([(1, 9, 700)] * 10, odid=2), src=G2)
    assert big["accepted"] is False and big["reason"] == "over_limit_dropped"
    # 组 2 小报文 (36B) 仍可入库
    small = await _send(manager, _data([(1, 9, 7)], odid=2), src=G2)
    assert small["pending"] is True

    q2 = await _query(manager, src=G2, odid=2)
    assert q2["over_limit_drops"] == 1
    assert q2["pending_datagrams"] == 1
    _restore(hidden, _group(manager).pending[0].stored.path)
