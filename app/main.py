"""FastAPI 三上联 ECMP 调权演练页后端。"""

from __future__ import annotations

import ipaddress
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

from .engine import (
    BUCKET_COUNT,
    UPLINKS,
    ECMPEngine,
    FlowNotFoundError,
    make_flow_key,
)

app = FastAPI(title="ECMP 三上联调权演练", version="1.0.0")
engine = ECMPEngine()

STATIC_DIR = Path(__file__).resolve().parent / "static"


class FiveTupleIn(BaseModel):
    src_ip: str
    dst_ip: str
    src_port: int = Field(ge=0, le=65535)
    dst_port: int = Field(ge=0, le=65535)
    protocol: int = Field(ge=0, le=255, description="IP 协议号，如 6=TCP、17=UDP、1=ICMP")

    @field_validator("src_ip", "dst_ip")
    @classmethod
    def _valid_ipv4(cls, value: str) -> str:
        try:
            ipaddress.IPv4Address(value)
        except (ipaddress.AddressValueError, ValueError) as exc:
            raise ValueError("只支持合法的 IPv4 点分地址") from exc
        return value


class TargetsIn(BaseModel):
    uplink1: int = Field(ge=0)
    uplink2: int = Field(ge=0)
    uplink3: int = Field(ge=0)

    def as_dict(self) -> dict:
        return {"uplink1": self.uplink1, "uplink2": self.uplink2, "uplink3": self.uplink3}

    @field_validator("*")
    @classmethod
    def _non_negative_int(cls, value: int) -> int:
        # Field(ge=0) 已保证非负；显式拒绝布尔等隐式整型
        if isinstance(value, bool):
            raise ValueError("目标桶数必须是非负整数")
        return value


def _key_from_model(payload: FiveTupleIn):
    return make_flow_key(
        payload.src_ip,
        payload.dst_ip,
        payload.src_port,
        payload.dst_port,
        payload.protocol,
    )


@app.get("/api/state")
def get_state() -> dict:
    """当前桶表、活动流、等待中的调整与事件日志。"""
    return engine.snapshot()


@app.post("/api/flows/first-packet")
def first_packet(payload: FiveTupleIn) -> dict:
    """试发首包：按现行表定桶定出口并钉住。"""
    return engine.send_first_packet(_key_from_model(payload))


@app.post("/api/flows/continuation-packet")
def continuation_packet(payload: FiveTupleIn) -> dict:
    """试发续包：返回该流首包钉住的桶与出口。"""
    try:
        return engine.send_continuation_packet(_key_from_model(payload))
    except FlowNotFoundError:
        raise HTTPException(status_code=404, detail="该五元组没有活动流，请先发首包")


@app.post("/api/flows/end")
def end_flow(payload: FiveTupleIn) -> dict:
    """结束指定五元组的活动流；可能触发等待中调整的自动重试。"""
    try:
        return engine.end_flow(_key_from_model(payload))
    except FlowNotFoundError:
        raise HTTPException(status_code=404, detail="该五元组没有活动流，无法结束")


@app.post("/api/adjustments/dry-run")
def dry_run(targets: TargetsIn) -> dict:
    """试算新表：不提交、不改状态，返回迁移方案或各上联缺口。"""
    result = engine.dry_run(targets.as_dict())
    result["bucket_count"] = BUCKET_COUNT
    return result


@app.post("/api/adjustments")
def submit_adjustment(targets: TargetsIn) -> dict:
    """提交调权目标。合计必须等于 64；可行即原子切表，否则登记等待。"""
    total = targets.uplink1 + targets.uplink2 + targets.uplink3
    if total != BUCKET_COUNT:
        raise HTTPException(
            status_code=422,
            detail=f"三个上联的目标桶数合计必须为 {BUCKET_COUNT}，当前为 {total}",
        )
    return engine.submit_adjustment(targets.as_dict())


@app.get("/api/uplinks")
def list_uplinks() -> dict:
    return {"uplinks": list(UPLINKS), "bucket_count": BUCKET_COUNT}


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
