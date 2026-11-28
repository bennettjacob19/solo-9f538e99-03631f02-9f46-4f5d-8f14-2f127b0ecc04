"""补计读盘失败 / 恢复重试 / 读盘停顿隔离 / 双份 4000 条记录预算。"""

import asyncio
import time

from app import ipfix
from app.manager import ACTIVE_STATUS, PENDING_STATUS

SRC = ("127.0.0.1", 7000)
ODID = 7
TID = 256


def _data(records, variant="A", odid=ODID, tid=TID):
    return ipfix.encode_data(records, variant, odid, template_id=tid)


def _template(variant="A", odid=ODID, tid=TID):
    return ipfix.encode_template(variant, odid, template_id=tid)


async def _send(manager, raw, src=SRC):
    return await manager.handle_datagram(raw, src[0], src[1])


async def _query(manager, src=SRC, odid=ODID, tid=TID):
    return await manager.query(src[0], src[1], odid, tid)


def _spilled(manager):
    """返回当前所有落盘待确认正文 (用于定向注入读失败)。"""
    return [
        entry.stored
        for group in manager.groups.values()
        for entry in group.pending
        if entry.stored.on_disk
    ]


async def test_read_failure_keeps_pending_and_does_not_book_egress(manager):
    small = _data([(1, 2, 10)])              # 36B, 内存
    big = _data([(1, 2, 10)] * 400)          # 6420B, 落盘
    third = _data([(1, 5, 7)])               # 36B, 内存, 排在失败份之后
    await _send(manager, small)
    await _send(manager, big)
    await _send(manager, third)
    assert len(_spilled(manager)) == 1

    manager.store.fail_spill_reads = True
    manager.store.fail_after_bytes = 0
    result = await _send(manager, _template("A"))

    q = await _query(manager)
    # 模板已到, 但读盘失败: 不能显示活跃
    assert result["status"] == PENDING_STATUS
    assert q["status"] == PENDING_STATUS
    assert q["template_variant"] == "A"
    assert q["backfill_status"] == "incomplete"
    assert q["backfill_incomplete"] is True
    assert q["backfill_error"] and "读取待确认正文失败" in q["backfill_error"]
    assert q["read_failures"] >= 1
    # 出口统计不能提前入账 (可读份已暂算也不能计入)
    assert q["egress_bytes"] == {}
    # 只有落盘份保留; 同组其他可读旧报文已完成暂算
    assert q["pending_datagrams"] == 1
    assert q["pending_bytes"] == len(big)
    assert q["status_text"].startswith("补计未完成")
    # 暂算结果可见但明确标记为未入账
    assert q["staged_egress_bytes"] == {2: 10, 5: 7}
    # 失败轮次已读字节 (0) 也计入实际回读字节数
    assert q["backfill_read_bytes"] == len(small) + len(third)


async def test_partial_read_failure_bytes_are_counted_then_retry_completes(manager):
    big = _data([(1, 2, 10)] * 400)
    await _send(manager, big)
    stored = _spilled(manager)[0]
    manager.store.fail_spill_reads = True
    manager.store.fail_after_bytes = 1000

    await _send(manager, _template("A"))
    q = await _query(manager)
    assert q["status"] == PENDING_STATUS
    assert q["backfill_incomplete"] is True
    # 失败轮次真正读到的 1000 字节计入
    assert q["backfill_read_bytes"] == 1000
    assert q["staged_egress_bytes"] == {}
    assert q["egress_bytes"] == {}

    # 文件恢复, 原样重发模板 (与首次字节一致 -> 走重试路径)
    manager.store.fail_spill_reads = False
    await _send(manager, _template("A"))
    q = await _query(manager)
    assert q["status"] == ACTIVE_STATUS
    assert q["backfill_incomplete"] is False
    assert q["backfill_error"] is None
    assert q["pending_datagrams"] == 0
    assert q["egress_bytes"] == {2: 4000}
    # 实际回读 = 失败轮次 1000 + 恢复后完整 6420
    assert q["backfill_read_bytes"] == 1000 + len(big)
    assert manager.budget.current_bytes == 0
    assert manager.budget.memory_bytes == 0
    assert manager.budget.disk_bytes == 0


async def test_new_data_during_read_failure_waits_and_is_backfilled(manager):
    first = _data([(1, 2, 10)] * 400)
    await _send(manager, first)
    manager.store.fail_spill_reads = True
    manager.store.fail_after_bytes = 0
    await _send(manager, _template("A"))
    assert (await _query(manager))["status"] == PENDING_STATUS

    # 读失败期间新报文按待确认规则接收, 不直接计入出口
    during = _data([(1, 2, 7)] * 10)
    r = await _send(manager, during)
    assert r["pending"] is True
    q = await _query(manager)
    assert q["pending_datagrams"] == 2
    assert q["egress_bytes"] == {}

    # 恢复后重发模板: 旧报文 + 新报文一次补齐
    manager.store.fail_spill_reads = False
    await _send(manager, _template("A"))
    q = await _query(manager)
    assert q["status"] == ACTIVE_STATUS
    assert q["egress_bytes"] == {2: 4000 + 70}
    assert q["pending_datagrams"] == 0

    # 原样重发已入账数据报不累加
    await _send(manager, first)
    await _send(manager, during)
    q = await _query(manager)
    assert q["egress_bytes"] == {2: 4070}
    # 一次模板重发 + 两次数据原样重发
    assert q["duplicate_datagrams"] == 3


async def test_retry_only_rereads_unfinished_entries(manager):
    first = _data([(1, 2, 1000)])       # 内存份, 首次补计即成功
    big = _data([(1, 3, 10)] * 400)     # 落盘份, 读失败
    await _send(manager, first)
    await _send(manager, big)
    manager.store.fail_spill_reads = True
    manager.store.fail_after_bytes = 0

    await _send(manager, _template("A"))
    q1 = await _query(manager)
    assert q1["backfill_read_bytes"] == len(first)

    manager.store.fail_spill_reads = False
    await _send(manager, _template("A"))
    q2 = await _query(manager)
    # 成功份不会二次读取
    assert q2["backfill_read_bytes"] == len(first) + len(big)
    assert q2["egress_bytes"] == {2: 1000, 3: 4000}


async def test_stalled_read_does_not_block_other_group(manager):
    # 组 1: 4000 条落盘正文, 读盘每块停顿 50ms -> 补计持续较久
    big = _data([(1, 2, 10)] * 4000)
    await _send(manager, big)
    manager.store.read_delay_seconds = 0.05
    backfill = asyncio.create_task(_send(manager, _template("A")))
    await asyncio.sleep(0.08)  # 确保已进入逐块读取

    started = time.monotonic()
    # 其他组查询不阻塞
    assert await _query(manager, src=("127.0.0.1", 7001), odid=9) is None
    # 其他组仍能按剩余额度收包: 小报文 (36B) 正常进入待确认
    peer_src = ("127.0.0.1", 7001)
    small_peer = _data([(5, 6, 1)], odid=9)
    r1 = await _send(manager, small_peer, src=peer_src)
    # 第四组: 65492B 大于组 1 补计期间的剩余额度 -> 只丢当份
    r2 = await _send(manager, _data([(7, 8, 9)] * 4093, odid=10), src=("127.0.0.1", 7002))
    elapsed = time.monotonic() - started

    assert r1["accepted"] is True and r1["pending"] is True
    assert r2["accepted"] is False and r2["reason"] == "over_limit_dropped"
    q_dropped = await _query(manager, src=("127.0.0.1", 7002), odid=10)
    assert q_dropped["over_limit_drops"] == 1
    assert q_dropped["incomplete"] is True
    assert q_dropped["pending_datagrams"] == 0
    # 远小于组 1 的整轮补计时间, 且补计尚未结束
    assert elapsed < 1.0
    assert not backfill.done()
    # 同组查询会排队到补计完成 (原子快照语义), 这里只在结束后校验

    # 组 2 模板到达后也能独立完成补计
    await _send(manager, _template("A", odid=9), src=peer_src)
    q2 = await _query(manager, src=peer_src, odid=9)
    assert q2["status"] == ACTIVE_STATUS
    assert q2["egress_bytes"] == {6: 1}

    manager.store.read_delay_seconds = 0.0
    await backfill
    q1 = await _query(manager)
    assert q1["status"] == ACTIVE_STATUS
    assert q1["egress_bytes"] == {2: 40000}
    assert manager.budget.current_bytes == 0


async def test_two_4000_record_datagrams_share_egress_fit_128kib(manager):
    a = _data([(1, 9, 10)] * 4000)
    b = _data([(1, 9, 20)] * 4000)   # 字节不同, 不会被判重
    assert len(a) == len(b) == 64020
    await _send(manager, a)
    await _send(manager, b)
    assert manager.budget.disk_bytes == 2 * 64020

    await _send(manager, _template("A"))
    q = await _query(manager)
    assert q["status"] == ACTIVE_STATUS
    assert q["egress_bytes"] == {9: 4000 * 30}
    assert q["backfill_read_bytes"] == 2 * 64020
    # 两份先后补计, 峰值不超过 128 KiB
    assert manager.budget.peak_bytes <= 128 * 1024
    assert manager.budget.peak_intermediate_bytes <= 128 * 1024
    assert manager.budget.current_bytes == 0
    assert manager.budget.memory_bytes == 0
    assert manager.budget.disk_bytes == 0


async def test_two_4000_record_datagrams_recover_after_read_failure(manager):
    a = _data([(1, 9, 10)] * 4000)
    b = _data([(1, 9, 20)] * 4000)
    await _send(manager, a)
    await _send(manager, b)
    # 第一份读到 3000 字节后失败 (部分读取的字节也要计入)
    spilled = _spilled(manager)
    assert len(spilled) == 2
    manager.store.read_fault_after[spilled[0].key] = 3000

    await _send(manager, _template("A"))
    q = await _query(manager)
    assert q["status"] == PENDING_STATUS
    assert q["backfill_incomplete"] is True
    assert q["egress_bytes"] == {}
    # 失败份保留; 另一份 (每条 20 字节) 已暂算
    assert q["pending_datagrams"] == 1
    assert q["staged_egress_bytes"] == {9: 80000}
    assert q["backfill_read_bytes"] == 3000 + 64020
    assert q["read_failures"] == 1
    assert manager.budget.current_bytes <= 128 * 1024

    # 文件恢复: 只重读失败份, 一次补入剩余 40000, 峰值仍在 128 KiB 内
    manager.store.read_fault_after.clear()
    await _send(manager, _template("A"))
    q = await _query(manager)
    assert q["status"] == ACTIVE_STATUS
    assert q["egress_bytes"] == {9: 120000}
    assert q["pending_datagrams"] == 0
    # 失败轮次 3000 + 成功份 64020 + 重试份 64020
    assert q["backfill_read_bytes"] == 3000 + 64020 + 64020
    assert manager.budget.peak_bytes <= 128 * 1024
    assert manager.budget.peak_intermediate_bytes <= 128 * 1024
    assert manager.budget.current_bytes == 0
    assert manager.budget.memory_bytes == 0
    assert manager.budget.disk_bytes == 0
