"""FastAPI 应用：代理配置、连接统计、上传试传、网页。"""
from __future__ import annotations

import asyncio
import dataclasses
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .engine import (MAX_ACTIVE_LIMIT, MAX_WAIT_LIMIT, MAX_WAIT_TIMEOUT_S,
                     DelayProxy, ProxyConfig)

STATIC_DIR = Path(__file__).resolve().parent / "static"
UPLOAD_CHUNK = 256 * 1024


def _env_config() -> ProxyConfig:
    return ProxyConfig(
        listen_host=os.getenv("LISTEN_HOST", "0.0.0.0"),
        listen_port=int(os.getenv("LISTEN_PORT", "7000")),
        target_host=os.getenv("TARGET_HOST", "127.0.0.1"),
        target_port=int(os.getenv("TARGET_PORT", "9000")),
        up_delay_ms=float(os.getenv("UP_DELAY_MS", "300")),
        down_delay_ms=float(os.getenv("DOWN_DELAY_MS", "300")),
        max_active=int(os.getenv("MAX_ACTIVE", "4")),
        max_waiting=int(os.getenv("MAX_WAITING", "8")),
        max_wait_s=float(os.getenv("MAX_WAIT_S", "10")),
    )


proxy = DelayProxy(_env_config())


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await proxy.apply_config(proxy.cfg)  # 启动监听器
    yield
    await proxy.shutdown()


app = FastAPI(title="TCP Delay Proxy", lifespan=lifespan)


class ConfigIn(BaseModel):
    listen_host: str = "0.0.0.0"
    listen_port: int = Field(ge=1, le=65535)
    target_host: str = Field(min_length=1)
    target_port: int = Field(ge=1, le=65535)
    up_delay_ms: float = Field(ge=0, le=3_600_000)
    down_delay_ms: float = Field(ge=0, le=3_600_000)
    max_active: int | None = Field(default=None, ge=1, le=MAX_ACTIVE_LIMIT,
                                   description="同时转发数")
    max_waiting: int | None = Field(default=None, ge=0, le=MAX_WAIT_LIMIT,
                                    description="等待队列长度")
    max_wait_s: float | None = Field(default=None, ge=1, le=MAX_WAIT_TIMEOUT_S,
                                     description="最长等待秒数")


@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/config")
async def get_config():
    snap = proxy.snapshot()
    return {k: snap[k] for k in ("config", "listening", "listen_error")}


@app.post("/api/config")
async def set_config(cfg: ConfigIn):
    # 未传的排队字段沿用当前值，兼容只改地址/延迟的旧调用方式
    merged = {**dataclasses.asdict(proxy.cfg),
              **{k: v for k, v in cfg.model_dump().items() if v is not None}}
    await proxy.apply_config(ProxyConfig(**merged))
    snap = proxy.snapshot()
    return {"ok": snap["listening"],
            **{k: snap[k] for k in ("config", "listening", "listen_error")}}


@app.get("/api/connections")
async def connections():
    return proxy.snapshot()


@app.post("/api/history/clear")
async def clear_history():
    proxy.history.clear()
    return {"ok": True}


async def _read_to_eof(reader: asyncio.StreamReader) -> bytes:
    parts = []
    while True:
        data = await reader.read(65536)
        if not data:
            return b"".join(parts)
        parts.append(data)


def _find_conn_by_port(port: int) -> dict | None:
    """按客户端本地端口在活动/历史连接中定位试传连接（用于解释失败原因）。"""
    snap = proxy.snapshot()
    suffix = f":{port}"
    for c in snap["active"] + snap["history"]:
        if c["client"].endswith(suffix):
            return c
    return None


@app.post("/api/test-upload")
async def test_upload(file: UploadFile):
    """把上传的文件经本代理转发到目标：先读欢迎行，发完文件后半关闭，
    再读回执直到 EOF。整条路径都经过延迟代理，等同真实设备链路。

    若该连接在排队阶段被拒绝（队列满/等待超时）或目标拒连，回执为空，
    此时返回 ok=false 并给出原因，绝不把等待失败显示为上传成功。
    """
    snap = proxy.snapshot()
    if not snap["listening"]:
        raise HTTPException(503, f"proxy listener not running: {snap['listen_error']}")
    cfg = proxy.cfg
    delay_s = (cfg.up_delay_ms + cfg.down_delay_ms) / 1000.0
    # 等待可能持续到最长等待时间，读取回执的超时要覆盖它
    receipt_timeout = max(120.0, 2 * delay_s + 60) + max(0.0, cfg.max_wait_s)
    result: dict = {"file_name": file.filename, "bytes_sent": 0, "ok": False}
    writer = None
    local_port = None
    t0 = time.monotonic()
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", cfg.listen_port), timeout=15)
        local_port = writer.get_extra_info("sockname")[1]
        # 目标（示例接收端）先发的欢迎行；自定义目标可能不发，探测失败不阻塞上传
        try:
            welcome = await asyncio.wait_for(reader.readline(),
                                             timeout=max(5.0, delay_s + 5))
            result["welcome"] = welcome.decode("utf-8", "replace").strip()
        except Exception:
            result["welcome"] = None
        while True:
            chunk = await file.read(UPLOAD_CHUNK)
            if not chunk:
                break
            writer.write(chunk)
            await writer.drain()
            result["bytes_sent"] += len(chunk)
        # 半关闭：目标读到 EOF 后才返回回执
        if writer.can_write_eof():
            writer.write_eof()
        else:
            writer.close()
        receipt = await asyncio.wait_for(_read_to_eof(reader), timeout=receipt_timeout)
        result["receipt"] = receipt.decode("utf-8", "replace").strip()
        if result["receipt"]:
            result["ok"] = True
        else:
            # 连接在入场前被拒（队列满/等待超时），或目标拒连/转发异常
            conn = _find_conn_by_port(local_port) if local_port else None
            if conn is not None:
                result["state"] = conn["state"]
                result["reason"] = conn["error"]
                if conn.get("wait_s") is not None:
                    result["wait_s"] = conn["wait_s"]
                result["error"] = (conn["error"] or
                                   f"connection ended in state {conn['state']} "
                                   f"without receipt")
            else:
                result["error"] = "no receipt: connection closed without response"
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        if local_port is not None:
            conn = _find_conn_by_port(local_port)
            if conn is not None:
                result["state"] = conn["state"]
                result["reason"] = conn["error"]
    finally:
        if result.get("ok") is not True:
            result["ok"] = False
        result["duration_ms"] = round((time.monotonic() - t0) * 1000, 1)
        if writer is not None:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
        await file.close()
    return result
