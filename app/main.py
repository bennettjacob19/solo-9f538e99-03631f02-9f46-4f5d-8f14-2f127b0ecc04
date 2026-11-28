"""FastAPI 排障 API。

在 /docs (Swagger UI) 上即可控制本地样例端经 UDP 发包, 调换模板/数据顺序、
重发报文, 并查询分组状态与全局预算。
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import ipfix
from .manager import IpfixManager
from .receiver import start_udp_receiver
from .sender import SampleSender
from .storage import BodyStore, default_spill_dir

Variant = Literal["A", "B"]


# --------------------------------------------------------------------------- #
# 请求模型
# --------------------------------------------------------------------------- #


class Endpoint(BaseModel):
    src_ip: str = "127.0.0.1"
    src_port: int = Field(ge=1, le=65535)
    observation_domain_id: int = Field(ge=0)
    template_id: int = Field(default=ipfix.DEFAULT_TEMPLATE_ID, ge=256, le=65535)


class TemplateSend(Endpoint):
    variant: Variant


class RecordIn(BaseModel):
    ingress: int = Field(ge=0, le=0xFFFFFFFF)
    egress: int = Field(ge=0, le=0xFFFFFFFF)
    octets: int = Field(ge=0, le=0xFFFFFFFFFFFFFFFF)


class DataSend(Endpoint):
    variant: Variant
    records: list[RecordIn] = Field(default_factory=list)
    count: int = Field(default=1, ge=1, le=20000)
    ingress: int = Field(default=1, ge=0, le=0xFFFFFFFF)
    egress: int = Field(default=2, ge=0, le=0xFFFFFFFF)
    octets: int = Field(default=1000, ge=0, le=0xFFFFFFFFFFFFFFFF)


class ScenarioSend(Endpoint):
    variant: Variant = "A"
    order: Literal["data_first", "template_first"] = "data_first"
    count: int = Field(default=1, ge=1, le=20000)
    ingress: int = 1
    egress: int = 2
    octets: int = 1000
    delay_ms: int = Field(default=200, ge=0, le=60000)


class ResendRequest(BaseModel):
    index: int = Field(description="已发送报文留痕下标, -1 表示最近一份")


class LimitRequest(BaseModel):
    limit_bytes: int = Field(ge=0)


class FaultRequest(BaseModel):
    """排障用的读盘故障/停顿注入 (仅作用于落盘待确认正文)。"""

    fail_reads: bool | None = Field(
        default=None, description="true: 落盘正文暂时读不到; false: 恢复文件"
    )
    fail_after_bytes: int | None = Field(
        default=None, ge=0, description="失败前已能读到的字节数"
    )
    read_delay_ms: int | None = Field(
        default=None, ge=0, le=60000, description="每次读盘块前停顿的毫秒数"
    )


# --------------------------------------------------------------------------- #
# 应用装配
# --------------------------------------------------------------------------- #


def create_app(
    manager: IpfixManager | None = None,
    sender: SampleSender | None = None,
    start_udp: bool = True,
) -> FastAPI:
    udp_host = os.getenv("IPFIX_UDP_HOST", "127.0.0.1")
    udp_port = int(os.getenv("IPFIX_UDP_PORT", "4739"))
    # 监听地址可能是 0.0.0.0 (容器对外收包); 样例端始终连回环地址,
    # 这样同一进程既能被外部客户端使用, 样例端也不会连到 0.0.0.0。
    sender_host = os.getenv(
        "IPFIX_SENDER_HOST",
        "127.0.0.1" if udp_host in ("0.0.0.0", "::", "") else udp_host,
    )
    limit = int(os.getenv("IPFIX_PENDING_LIMIT", str(128 * 1024)))
    spill_dir = os.getenv("IPFIX_SPILL_DIR", default_spill_dir())
    spill_threshold = int(os.getenv("IPFIX_SPILL_THRESHOLD", "4096"))

    if manager is None:
        store = BodyStore(spill_dir, mem_spill_threshold=spill_threshold)
        manager = IpfixManager(store, limit_bytes=limit)
    if sender is None:
        sender = SampleSender(sender_host, udp_port)
    state: dict[str, object] = {
        "transport": None,
        "spill_dir": spill_dir,
        "udp": (udp_host, udp_port),
        "sender_target": (sender_host, udp_port),
    }

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if start_udp:
            transport, _protocol = await start_udp_receiver(
                manager, udp_host, udp_port
            )
            state["transport"] = transport
        try:
            yield
        finally:
            transport = state.get("transport")
            if transport is not None:
                transport.close()  # type: ignore[union-attr]
            sender.close()

    app = FastAPI(
        title="IPFIX 模板迟到排障 API",
        description=(
            "本地样例端经 UDP 发送 IPFIX v10 报文 (每报一个集合), "
            "演示模板迟到时的待确认/补计、原样重发去重、全局字节预算超限丢弃。"
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    # ------------------------------------------------------------------ #
    # 工具
    # ------------------------------------------------------------------ #

    async def _flush() -> None:
        # 让 loopback UDP 报文被事件循环接收并处理完; 短轮询兼顾确定性与延迟
        for _ in range(20):
            await asyncio.sleep(0.01)

    def _records(body: DataSend) -> list[tuple[int, int, int]]:
        if body.records:
            return [(r.ingress, r.egress, r.octets) for r in body.records]
        return [(body.ingress, body.egress, body.octets)] * body.count

    async def _query_or_404(body: Endpoint) -> dict:
        result = await manager.query(
            body.src_ip, body.src_port, body.observation_domain_id, body.template_id
        )
        if result is None:
            raise HTTPException(status_code=404, detail="该分组尚无任何报文")
        return result

    # ------------------------------------------------------------------ #
    # 发包控制 (样例端)
    # ------------------------------------------------------------------ #

    @app.post("/samples/template", tags=["样例发包"])
    async def send_template(body: TemplateSend) -> dict:
        item = sender.send_template(
            variant=body.variant,
            src_ip=body.src_ip,
            src_port=body.src_port,
            observation_domain_id=body.observation_domain_id,
            template_id=body.template_id,
        )
        await _flush()
        return {"sent": item, "group": await _query_or_404(body)}

    @app.post("/samples/data", tags=["样例发包"])
    async def send_data(body: DataSend) -> dict:
        item = sender.send_data(
            records=_records(body),
            variant=body.variant,
            src_ip=body.src_ip,
            src_port=body.src_port,
            observation_domain_id=body.observation_domain_id,
            template_id=body.template_id,
        )
        await _flush()
        result = await manager.query(
            body.src_ip, body.src_port, body.observation_domain_id, body.template_id
        )
        return {"sent": item, "group": result}

    @app.post("/samples/scenario", tags=["样例发包"])
    async def send_scenario(body: ScenarioSend) -> dict:
        records = [(body.ingress, body.egress, body.octets)] * body.count
        sent: list[dict] = []

        def _send_data() -> dict:
            return sender.send_data(
                records=records,
                variant=body.variant,
                src_ip=body.src_ip,
                src_port=body.src_port,
                observation_domain_id=body.observation_domain_id,
                template_id=body.template_id,
                note=f"场景: {body.order}, {body.count} 条记录",
            )

        def _send_template() -> dict:
            return sender.send_template(
                variant=body.variant,
                src_ip=body.src_ip,
                src_port=body.src_port,
                observation_domain_id=body.observation_domain_id,
                template_id=body.template_id,
            )

        if body.order == "data_first":
            sent.append(_send_data())
            await _flush()
            await asyncio.sleep(body.delay_ms / 1000)
            sent.append(_send_template())
        else:
            sent.append(_send_template())
            await _flush()
            await asyncio.sleep(body.delay_ms / 1000)
            sent.append(_send_data())
        await _flush()
        return {"order": body.order, "sent": sent, "group": await _query_or_404(body)}

    @app.post("/samples/resend", tags=["样例发包"])
    async def resend(body: ResendRequest) -> dict:
        try:
            item = sender.resend(body.index)
        except IndexError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        await _flush()
        group = await manager.query(
            item["src_ip"],
            item["src_port"],
            item["observation_domain_id"],
            item["template_id"],
        )
        return {"sent": item, "group": group}

    @app.get("/samples/sent", tags=["样例发包"])
    def list_sent() -> dict:
        return {"count": len(sender.sent), "sent": sender.sent}

    # ------------------------------------------------------------------ #
    # 查询
    # ------------------------------------------------------------------ #

    @app.post("/groups/query", tags=["查询"])
    async def query_group(body: Endpoint) -> dict:
        return await _query_or_404(body)

    @app.get("/groups", tags=["查询"])
    def list_groups() -> dict:
        return manager.snapshot()

    @app.get("/status", tags=["查询"])
    def status() -> dict:
        return {
            "udp_listen": state["udp"],
            "sample_sender_target": state["sender_target"],
            "spill_dir": state["spill_dir"],
            **manager.snapshot(),
        }

    # ------------------------------------------------------------------ #
    # 管理
    # ------------------------------------------------------------------ #

    @app.post("/admin/limit", tags=["管理"])
    async def set_limit(body: LimitRequest) -> dict:
        await manager.set_limit(body.limit_bytes)
        return manager.budget.snapshot()

    @app.post("/admin/reset", tags=["管理"])
    async def reset() -> dict:
        await manager.reset()
        sender.sent.clear()
        return {"reset": True, **manager.snapshot()}

    @app.post("/admin/fault", tags=["管理"])
    def set_fault(body: FaultRequest) -> dict:
        """注入/解除读盘故障与停顿, 便于在 /docs 复现"文件暂时读不到"。"""
        store = manager.store
        if body.fail_reads is not None:
            store.fail_spill_reads = body.fail_reads
            if not body.fail_reads:
                store.read_fault_after.clear()
        if body.fail_after_bytes is not None:
            store.fail_after_bytes = body.fail_after_bytes
        if body.read_delay_ms is not None:
            store.read_delay_seconds = body.read_delay_ms / 1000
        return {
            "fail_spill_reads": store.fail_spill_reads,
            "fail_after_bytes": store.fail_after_bytes,
            "read_delay_ms": int(store.read_delay_seconds * 1000),
        }

    @app.get("/", include_in_schema=False)
    def root() -> dict:
        return {"docs": "/docs", "openapi": "/openapi.json"}

    return app


app = create_app()
