#!/usr/bin/env python3
"""并发名额 / 等待队列端到端自测。

前置（见 README）：
  * 代理网页/API 在 127.0.0.1:18000，代理 TCP 监听 127.0.0.1:17000
  * 本脚本自带可控目标端（临时端口），会把代理目标改到它上面；
    结束后恢复为 127.0.0.1:19000（示例接收端）。

运行：python3 tests/queue_test.py
可用环境变量覆盖：WEB_URL / PROXY_HOST / PROXY_PORT
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import sys
import time

import httpx

WEB = os.environ.get("WEB_URL", "http://127.0.0.1:18000")
PROXY_HOST = os.environ.get("PROXY_HOST", "127.0.0.1")
PROXY_PORT = int(os.environ.get("PROXY_PORT", "17000"))

failures: list[str] = []


def check(name: str, cond: bool, detail: str = ""):
    print(f"[{'ok ' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
    if not cond:
        failures.append(name)


# ---------------------------------------------------------------- 可控目标端

class Target:
    """记录每个目标侧连接的接收字节/顺序，并可延迟返回回执。"""

    def __init__(self, name: str, welcome: bytes, hold_s: float = 0.0):
        self.name = name
        self.welcome = welcome
        self.hold_s = hold_s
        self.server: asyncio.Server | None = None
        self.port = 0
        self.records: list[dict] = []
        self.active = 0
        self.max_active = 0
        self.accepted = 0

    async def start(self):
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
            self.server = None

    async def _handle(self, reader, writer):
        self.accepted += 1
        rec = {"seq": self.accepted, "bytes": 0, "sha": None,
               "accepted_at": time.monotonic(), "closed_at": None, "error": None}
        self.records.append(rec)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        h = hashlib.sha256()
        try:
            writer.write(self.welcome)
            await writer.drain()
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                h.update(chunk)
                rec["bytes"] += len(chunk)
            if self.hold_s:
                await asyncio.sleep(self.hold_s)
            rec["sha"] = h.hexdigest()
            writer.write(f"RECEIPT bytes={rec['bytes']} sha256={rec['sha']}\n".encode())
            await writer.drain()
        except (ConnectionError, OSError) as exc:
            rec["error"] = str(exc)
        finally:
            self.active -= 1
            rec["closed_at"] = time.monotonic()
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    def received_shas(self) -> list[str]:
        return [r["sha"] for r in self.records if r["sha"]]


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------- HTTP 辅助

async def set_cfg(client: httpx.AsyncClient, *, target_port: int,
                  max_active: int, max_waiting: int, max_wait_s: float,
                  up: float = 10, down: float = 10):
    r = await client.post("/api/config", json={
        "listen_host": "0.0.0.0", "listen_port": PROXY_PORT,
        "target_host": "127.0.0.1", "target_port": target_port,
        "up_delay_ms": up, "down_delay_ms": down,
        "max_active": max_active, "max_waiting": max_waiting,
        "max_wait_s": max_wait_s})
    r.raise_for_status()
    d = r.json()
    assert d["listening"], d
    return d


async def snap(client: httpx.AsyncClient) -> dict:
    return (await client.get("/api/connections")).json()


async def wait_until(client: httpx.AsyncClient, pred, timeout: float,
                     what: str) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        d = await snap(client)
        if pred(d):
            return True
        await asyncio.sleep(0.05)
    print(f"       (timeout waiting for {what})")
    return False


def active_of(d: dict, port: int) -> dict | None:
    for c in d["active"] + d["history"]:
        if c["client"].endswith(f":{port}"):
            return c
    return None


async def wait_conn(client: httpx.AsyncClient, port: int, state: str,
                    timeout: float = 10) -> dict | None:
    await wait_until(
        client,
        lambda d: (c := active_of(d, port)) is not None and c["state"] == state,
        timeout, f"conn :{port} state={state}")
    d = await snap(client)
    return active_of(d, port)


# ---------------------------------------------------------------- 原始 TCP 客户端

async def open_raw():
    reader, writer = await asyncio.open_connection(PROXY_HOST, PROXY_PORT)
    port = writer.get_extra_info("sockname")[1]
    return reader, writer, port


async def raw_roundtrip(client, payload: bytes, timeout: float = 30):
    """连接 -> 写 payload -> 半关闭 -> 读回执（返回 (text, elapsed, port)）。"""
    reader, writer, port = await open_raw()
    t0 = time.monotonic()
    try:
        writer.write(payload)
        await writer.drain()
        try:
            writer.write_eof()
        except (ConnectionError, OSError, RuntimeError):
            pass  # 已被代理拒绝/关闭：没有回执可读
    except (ConnectionError, OSError, RuntimeError):
        pass
    try:
        data = await asyncio.wait_for(reader.read(), timeout)
    except (ConnectionError, OSError):
        data = b""  # 代理拒绝时直接关闭/RST，视为无回执
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError, RuntimeError):
            pass  # 代理拒绝时可能直接 RST，不影响回执判定
    return data.decode("utf-8", "replace"), time.monotonic() - t0, port


def receipt_ok(text: str, payload: bytes) -> bool:
    return (f"bytes={len(payload)}" in text and sha(payload) in text)


# ---------------------------------------------------------------- 测试用例

async def test_limit_and_fifo(client: httpx.AsyncClient):
    print("\n== 1. 同时转发上限、FIFO 入场、等待时不连接目标 ==")
    t = await Target("A", b"WELCOME A\n").start()
    try:
        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=4, max_wait_s=20)
        # 先占住唯一名额，再按接入顺序建立两个排队连接
        h_reader, h_writer, h_port = await open_raw()
        h_writer.write(b"holder")
        await h_writer.drain()
        await wait_conn(client, h_port, "active")

        payloads = [f"fifo-{i}".encode() + os.urandom(2048) for i in range(2)]
        queued = []
        for p in payloads:
            r, w, port = await open_raw()
            w.write(p)
            await w.drain()
            w.write_eof()  # 排队中即半关闭
            queued.append((r, w, port))
            await wait_conn(client, port, "waiting")
            await asyncio.sleep(0.1)  # 确保接入顺序稳定

        d = await snap(client)
        waiting = [c for c in d["active"] if c["state"] == "waiting"]
        check("holder in slot, two waiting", d["in_slot"] == 1
              and len(waiting) == 2, f"in_slot={d['in_slot']} waiting={len(waiting)}")
        check("waiting conns never dialed target", t.accepted == 1,
              f"target accepted={t.accepted}")
        check("waiting snapshot has no bytes read",
              all(w["up"]["bytes"] == 0 for w in waiting),
              str([w["up"]["bytes"] for w in waiting]))
        check("queue positions follow access order",
              [w["id"] for w in waiting] == sorted(w["id"] for w in waiting)
              and d["queue_pos"].get(str(waiting[0]["id"])) == 1,
              str(d["queue_pos"]))

        h_writer.close()
        try:
            await h_writer.wait_closed()
        except Exception:
            pass

        results = []
        for r, w, port in queued:
            data = await asyncio.wait_for(r.read(), 30)
            results.append(data.decode("utf-8", "replace"))
            w.close()
            try:
                await w.wait_closed()
            except Exception:
                pass
        check("all queued receipts correct",
              all(receipt_ok(text, p) for text, p in zip(results, payloads)),
              str([r.strip()[:60] for r in results]))
        check("target saw at most 1 concurrent connection", t.max_active == 1,
              f"max_active={t.max_active}")
        check("admission order == access order",
              t.received_shas() == [sha(b"holder")] + [sha(p) for p in payloads],
              str(t.received_shas()))
        d = await snap(client)
        check("slot released after all connections end", d["in_slot"] == 0,
              str(d["in_slot"]))
        check("queued conns recorded positive wait_s",
              all(c["wait_s"] is not None and c["wait_s"] > 0
                  for c in d["history"]
                  if c["client"].endswith(f":{queued[0][2]}")
                  or c["client"].endswith(f":{queued[1][2]}")),
              str([c["wait_s"] for c in d["history"]][:5]))
    finally:
        await t.stop()


async def test_queued_data_and_half_close(client: httpx.AsyncClient):
    print("\n== 2. 排队期间已发数据 + 上行半关闭，入场后完整转发 ==")
    t = await Target("B", b"WELCOME B\n").start()
    try:
        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=4, max_wait_s=20)
        # 占位连接：连接后不发 EOF，占住唯一名额
        h_reader, h_writer, h_port = await open_raw()
        h_writer.write(b"holder")
        await h_writer.drain()
        await wait_conn(client, h_port, "active")

        payload = b"queued-data-" + os.urandom(8192)
        q_reader, q_writer, q_port = await open_raw()
        q_writer.write(payload)
        await q_writer.drain()
        q_writer.write_eof()  # 排队中即半关闭

        ok = await wait_conn(client, q_port, "waiting")
        check("second conn is waiting", ok)
        d = await snap(client)
        qc = active_of(d, q_port)
        check("queued conn has not dialed target", t.accepted == 1,
              f"target accepted={t.accepted}")
        check("queued conn: proxy read nothing yet",
              qc is not None and qc["up"]["bytes"] == 0,
              f"up bytes={qc and qc['up']['bytes']}")

        # 释放名额 -> 排队连接入场，把已在内核缓冲的数据与 EOF 完整转发
        h_writer.close()
        try:
            await h_writer.wait_closed()
        except Exception:
            pass
        data = await asyncio.wait_for(q_reader.read(), 30)
        text = data.decode("utf-8", "replace")
        q_writer.close()
        try:
            await q_writer.wait_closed()
        except Exception:
            pass
        check("queued data + half-close fully forwarded",
              receipt_ok(text, payload), text.strip()[:100])
        check("target accepted exactly 2 connections", t.accepted == 2,
              str(t.accepted))
        qc = await wait_conn(client, q_port, "closed", timeout=10)
        check("queued conn moved to history as closed",
              qc is not None and qc["wait_s"] is not None and qc["wait_s"] > 0,
              f"state={qc and qc['state']} wait_s={qc and qc['wait_s']}")
    finally:
        await t.stop()


async def test_wait_timeout(client: httpx.AsyncClient):
    print("\n== 3. 等待超时：关闭连接、记录原因、不占用名额 ==")
    t = await Target("C", b"WELCOME C\n", hold_s=1.0).start()
    try:
        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=5, max_wait_s=1)
        h_reader, h_writer, h_port = await open_raw()
        h_writer.write(b"holder")
        await h_writer.drain()
        await wait_conn(client, h_port, "active")

        text, elapsed, late_port = await raw_roundtrip(
            client, b"too-late", timeout=10)
        check("timed-out conn closed by proxy", text == "",
              f"received={text!r} elapsed={elapsed:.2f}s")
        check("closed after ~max_wait_s", 0.8 <= elapsed <= 3.0,
              f"{elapsed:.2f}s")
        c = await wait_conn(client, late_port, "rejected", timeout=5)
        check("rejection recorded in history", c is not None,
              str(c and c["state"]))
        check("rejection reason is wait timeout",
              bool(c and "wait timeout" in (c["error"] or "")),
              str(c and c["error"]))
        check("rejected conn never dialed target", t.accepted == 1,
              f"target accepted={t.accepted}")
        d = await snap(client)
        check("rejected conn does not hold a slot", d["in_slot"] == 1,
              str(d["in_slot"]))

        h_writer.close()
        try:
            await h_writer.wait_closed()
        except Exception:
            pass
        check("slot released after holder closes",
              await wait_until(client, lambda d: d["in_slot"] == 0, 10,
                               "in_slot back to 0"))
        text, _, _ = await raw_roundtrip(client, b"after-timeout", timeout=20)
        check("later conn admitted normally", receipt_ok(text, b"after-timeout"),
              text.strip()[:60])
    finally:
        await t.stop()


async def test_queue_full(client: httpx.AsyncClient):
    print("\n== 4. 队列满 / 不允许等待：立即拒绝并记录原因 ==")
    t = await Target("D", b"WELCOME D\n").start()
    try:
        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=1, max_wait_s=20)
        h_reader, h_writer, h_port = await open_raw()
        h_writer.write(b"holder")
        await h_writer.drain()
        await wait_conn(client, h_port, "active")

        # 占满唯一等待位
        w_reader, w_writer, w_port = await open_raw()
        await wait_conn(client, w_port, "waiting")

        text, elapsed, p2 = await raw_roundtrip(client, b"queue-full", timeout=10)
        c = await wait_conn(client, p2, "rejected", timeout=5)
        check("conn rejected when queue full", text == "" and c is not None,
              f"text={text!r} state={c and c['state']}")
        check("queue-full reason recorded",
              bool(c and "waiting queue full" in (c["error"] or "")),
              str(c and c["error"]))
        check("rejected fast (not after wait timeout)", elapsed < 2.0,
              f"{elapsed:.2f}s")
        check("target never saw rejected conn", t.accepted == 1,
              str(t.accepted))

        # 等待数设为 0：名额满时直接拒绝
        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=0, max_wait_s=20)
        text, _, p3 = await raw_roundtrip(client, b"no-wait", timeout=10)
        c3 = await wait_conn(client, p3, "rejected", timeout=5)
        check("conn rejected when waiting disabled", text == "" and c3 is not None,
              f"text={text!r} state={c3 and c3['state']}")
        check("waiting-disabled reason recorded",
              bool(c3 and "waiting disabled" in (c3["error"] or "")),
              str(c3 and c3["error"]))

        w_writer.close()
        h_writer.close()
        for w in (w_writer, h_writer):
            try:
                await w.wait_closed()
            except Exception:
                pass
        check("queue drains after holders close",
              await wait_until(client, lambda d: d["in_slot"] == 0
                               and d["waiting_count"] == 0, 10, "queue drains"))
    finally:
        await t.stop()


async def test_lower_and_raise(client: httpx.AsyncClient):
    print("\n== 5. 调低上限不打断已入场连接；调高后按序放行 ==")
    t = await Target("E", b"WELCOME E\n", hold_s=0.6).start()
    try:
        await set_cfg(client, target_port=t.port, max_active=2,
                      max_waiting=4, max_wait_s=20)
        holders = []
        for i in range(2):
            r, w, p = await open_raw()
            w.write(f"holder-{i}".encode())
            await w.drain()
            holders.append((r, w, p, f"holder-{i}".encode()))
        for _, _, p, _ in holders:
            await wait_conn(client, p, "active")

        waiters = []
        waiter_payloads = []
        for i in range(2):
            p = f"waiter-{i}".encode() + os.urandom(1024)
            waiter_payloads.append(p)
            waiters.append(asyncio.create_task(raw_roundtrip(client, p, timeout=40)))
            await asyncio.sleep(0.3)
        check("two waiters queued",
              await wait_until(client, lambda d: d["waiting_count"] == 2, 10,
                               "two waiting"),
              str([(c["id"], c["state"], c["client"], c["wait_s"], c["error"])
                   for c in (await snap(client))["history"][:4]]))

        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=4, max_wait_s=20)
        await asyncio.sleep(0.4)
        d = await snap(client)
        check("lowering limit does not interrupt admitted conns",
              all(active_of(d, p) is not None
                  and active_of(d, p)["state"] == "active"
                  for _, _, p, _ in holders), str(d["in_slot"]))
        check("waiters still waiting after lowering",
              d["waiting_count"] == 2, str(d["waiting_count"]))
        check("in_slot may exceed lowered limit (existing conns kept)",
              d["in_slot"] == 2, str(d["in_slot"]))

        # 调高上限：不等已有连接结束，两个排队连接立即按序入场
        await set_cfg(client, target_port=t.port, max_active=5,
                      max_waiting=4, max_wait_s=20)
        check("raising limit admits waiters without new access",
              await wait_until(client, lambda d: d["waiting_count"] == 0
                               and d["in_slot"] == 4, 10, "waiters admitted"),
              str(await snap(client)))
        check("waiters admitted in access order (target accepted 4th conn)",
              t.accepted == 4, f"target accepted={t.accepted}")

        # 已入场连接继续双向传输：补发数据后半关闭，回执应含全部字节
        for r, w, p, base in holders:
            w.write(b"-tail")
            await w.drain()
            w.write_eof()
        holder_results = await asyncio.gather(
            *(asyncio.wait_for(r.read(), 20) for r, _, _, _ in holders))
        check("admitted conns keep forwarding after lowering limit",
              all(f"bytes={len(base) + 5}" in data.decode()
                  for data, (_, _, _, base) in zip(holder_results, holders)),
              str([d.decode().strip()[:40] for d in holder_results]))
        for _, w, _, _ in holders:
            w.close()

        results = await asyncio.gather(*waiters)
        check("both waiters completed with correct receipts",
              all(receipt_ok(text, p) for (text, _, _), p in zip(results,
                                                               waiter_payloads)),
              str([r[0].strip()[:50] for r in results]))
        check("waiter admission order preserved",
              t.received_shas()[-2:] == [sha(p) for p in waiter_payloads],
              str(t.received_shas()[-2:]))
        check("queue fully released",
              await wait_until(client, lambda d: d["in_slot"] == 0
                               and d["waiting_count"] == 0, 20, "drained"))
    finally:
        await t.stop()


async def test_target_refused(client: httpx.AsyncClient):
    print("\n== 6. 目标拒连释放名额，后续连接继续入场 ==")
    # 找一个当前无人监听的端口
    probe = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    dead_port = probe.sockets[0].getsockname()[1]
    probe.close()
    await probe.wait_closed()

    good = await Target("F", b"WELCOME F\n").start()
    try:
        await set_cfg(client, target_port=dead_port, max_active=1,
                      max_waiting=2, max_wait_s=20)
        text, _, p1 = await raw_roundtrip(client, b"dead-target", timeout=10)
        c = await wait_conn(client, p1, "error", timeout=5)
        check("conn to refused target ends in error", text == "" and c is not None,
              f"text={text!r} state={c and c['state']}")
        check("connect failure reason recorded",
              bool(c and "connect target" in (c["error"] or "")),
              str(c and c["error"]))
        check("slot released after target refusal",
              await wait_until(client, lambda d: d["in_slot"] == 0, 5,
                               "in_slot 0"))

        await set_cfg(client, target_port=good.port, max_active=1,
                      max_waiting=2, max_wait_s=20)
        text, _, _ = await raw_roundtrip(client, b"good-target", timeout=20)
        check("next conn admitted after refusal", receipt_ok(text, b"good-target"),
              text.strip()[:60])
    finally:
        await good.stop()


async def test_snapshot_target_and_wait(client: httpx.AsyncClient):
    print("\n== 7. 排队连接沿用接入时的目标与最长等待配置 ==")
    ta = await Target("TA", b"WELCOME TARGET-A\n").start()
    tb = await Target("TB", b"WELCOME TARGET-B\n").start()
    try:
        await set_cfg(client, target_port=ta.port, max_active=1,
                      max_waiting=4, max_wait_s=8)
        h_reader, h_writer, h_port = await open_raw()
        h_writer.write(b"holder")
        await h_writer.drain()
        await wait_conn(client, h_port, "active")

        payload = b"snapshot-target"
        q_reader, q_writer, q_port = await open_raw()
        q_writer.write(payload)
        await q_writer.drain()
        q_writer.write_eof()
        await wait_conn(client, q_port, "waiting")

        # 排队期间：改目标为 B，并把最长等待改成 1 秒（只影响新连接）
        await set_cfg(client, target_port=tb.port, max_active=1,
                      max_waiting=4, max_wait_s=1)
        await asyncio.sleep(1.5)
        d = await snap(client)
        qc = active_of(d, q_port)
        check("queued conn keeps access-time wait limit (not rejected at 1s)",
              qc is not None and qc["state"] == "waiting",
              f"state={qc and qc['state']} error={qc and qc['error']}")
        check("queued conn keeps access-time target in snapshot",
              qc is not None and qc["target"].endswith(f":{ta.port}"),
              str(qc and qc["target"]))

        h_writer.close()
        try:
            await h_writer.wait_closed()
        except Exception:
            pass
        data = await asyncio.wait_for(q_reader.read(), 30)
        text = data.decode("utf-8", "replace")
        q_writer.close()
        try:
            await q_writer.wait_closed()
        except Exception:
            pass
        check("queued conn admitted to its access-time target A",
              "WELCOME TARGET-A" in text and receipt_ok(text, payload),
              text.strip()[:100])
        check("target B never contacted", tb.accepted == 0, str(tb.accepted))
    finally:
        await ta.stop()
        await tb.stop()


async def test_upload_not_success_on_wait_failure(client: httpx.AsyncClient):
    print("\n== 8. 试传在等待阶段失败时不显示上传成功 ==")
    t = await Target("G", b"WELCOME G\n").start()
    try:
        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=0, max_wait_s=20)
        h_reader, h_writer, h_port = await open_raw()
        h_writer.write(b"holder")
        await h_writer.drain()
        await wait_conn(client, h_port, "active")

        r = await client.post("/api/test-upload",
                              files={"file": ("wait.bin", b"x" * 4096)})
        d = r.json()
        check("test-upload reports ok=false when waiting rejected",
              d.get("ok") is False, str(d)[:200])
        check("test-upload exposes rejection reason",
              "waiting" in str(d.get("reason") or d.get("error") or ""),
              str(d.get("reason") or d.get("error")))
        check("test-upload has no receipt", not d.get("receipt"), str(d)[:200])
        check("rejected upload never reached target", t.accepted == 1,
              str(t.accepted))

        h_writer.close()
        try:
            await h_writer.wait_closed()
        except Exception:
            pass
        check("slot freed after holder closes",
              await wait_until(client, lambda d: d["in_slot"] == 0, 10,
                               "in_slot 0"))
        r2 = await client.post("/api/test-upload",
                               files={"file": ("ok.bin", b"y" * 4096)})
        d2 = r2.json()
        check("test-upload succeeds once slot is free",
              d2.get("ok") is True and "bytes=4096" in (d2.get("receipt") or ""),
              str(d2)[:200])
    finally:
        await t.stop()


async def test_config_validation(client: httpx.AsyncClient):
    print("\n== 9. 配置范围校验（1~16 / 0~32 / 1~30）==")
    base = {"listen_host": "0.0.0.0", "listen_port": PROXY_PORT,
            "target_host": "127.0.0.1", "target_port": 19000,
            "up_delay_ms": 10, "down_delay_ms": 10}
    cases = [
        ({"max_active": 0}, False), ({"max_active": 17}, False),
        ({"max_active": 1}, True), ({"max_active": 16}, True),
        ({"max_waiting": -1}, False), ({"max_waiting": 33}, False),
        ({"max_waiting": 0}, True), ({"max_waiting": 32}, True),
        ({"max_wait_s": 0.5}, False), ({"max_wait_s": 31}, False),
        ({"max_wait_s": 1}, True), ({"max_wait_s": 30}, True),
    ]
    for patch, expect_ok in cases:
        r = await client.post("/api/config", json={**base, **patch})
        check(f"config {patch} accepted={expect_ok}",
              r.status_code == 200 if expect_ok else r.status_code == 422,
              f"status={r.status_code}")
    # 显式设为最小/最大时不应被 clamp 悄悄改掉
    r = await client.post("/api/config", json={
        **base, "max_active": 16, "max_waiting": 32, "max_wait_s": 30})
    c = r.json()["config"]
    check("max values stored verbatim",
          (c["max_active"], c["max_waiting"], c["max_wait_s"]) == (16, 32, 30),
          str(c))


async def test_client_gone_while_waiting(client: httpx.AsyncClient):
    print("\n== 10. 排队期间客户端半关闭：保留并在入场后完整转发 ==")
    t = await Target("H", b"WELCOME H\n").start()
    try:
        await set_cfg(client, target_port=t.port, max_active=1,
                      max_waiting=3, max_wait_s=25)
        h_reader, h_writer, h_port = await open_raw()
        h_writer.write(b"holder")
        await h_writer.drain()
        await wait_conn(client, h_port, "active")

        # 半关闭（FIN）的排队连接必须保留，不能被当作断开丢弃
        payload = b"half-closed-while-waiting"
        q_reader, q_writer, q_port = await open_raw()
        q_writer.write(payload)
        await q_writer.drain()
        q_writer.write_eof()
        await wait_conn(client, q_port, "waiting")
        await asyncio.sleep(1.5)  # 跨过多个轮询周期
        d = await snap(client)
        qc = active_of(d, q_port)
        check("half-closed waiter is kept (not treated as gone)",
              qc is not None and qc["state"] == "waiting",
              f"state={qc and qc['state']} error={qc and qc['error']}")
        check("half-closed waiter still not dialed target", t.accepted == 1,
              str(t.accepted))

        # 名额释放后，半关闭的排队连接应完整转发已发数据与半关闭
        h_writer.close()
        try:
            await h_writer.wait_closed()
        except Exception:
            pass
        data = await asyncio.wait_for(q_reader.read(), 30)
        text = data.decode("utf-8", "replace")
        q_writer.close()
        try:
            await q_writer.wait_closed()
        except Exception:
            pass
        check("half-closed waiter forwarded fully after admission",
              receipt_ok(text, payload), text.strip()[:100])
        check("target accepted exactly 2 conns", t.accepted == 2, str(t.accepted))
        qc = await wait_conn(client, q_port, "closed", timeout=10)
        check("half-closed waiter recorded with positive wait_s",
              qc is not None and (qc["wait_s"] or 0) > 0,
              str(qc and qc["wait_s"]))
    finally:
        await t.stop()


# ---------------------------------------------------------------- main

async def main():
    async with httpx.AsyncClient(base_url=WEB,
                                 timeout=httpx.Timeout(120.0, connect=10.0)) as client:
        d = (await client.get("/api/config")).json()
        check("web api up, proxy listening", d.get("listening") is True, str(d)[:200])

        await test_limit_and_fifo(client)
        await test_queued_data_and_half_close(client)
        await test_wait_timeout(client)
        await test_queue_full(client)
        await test_lower_and_raise(client)
        await test_target_refused(client)
        await test_snapshot_target_and_wait(client)
        await test_upload_not_success_on_wait_failure(client)
        await test_config_validation(client)
        await test_client_gone_while_waiting(client)

        # 恢复示例接收端默认配置
        await set_cfg(client, target_port=19000, max_active=4,
                      max_waiting=8, max_wait_s=10, up=300, down=300)

    print()
    if failures:
        print(f"FAILED: {len(failures)} check(s): {failures}")
        sys.exit(1)
    print("ALL QUEUE CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
