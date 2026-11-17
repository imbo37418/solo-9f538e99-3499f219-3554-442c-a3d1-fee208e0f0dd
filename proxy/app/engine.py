"""TCP 延迟代理引擎（纯 asyncio，无第三方依赖）。

实现的语义：
* 延迟从代理读到字节时起算：每个数据块获得各自的投递时刻
  (read_time + delay)，按 FIFO 顺序写出，连续数据流水通过延迟线，
  不会按读取块数累加等待。
* 每个方向的应用缓冲（已读未写）上限 64 KiB；缓冲满时只暂停该方向的
  读取，反向及本机其他连接照常传输。
* 连接建立时快照配置，整条连接沿用，之后改配置不影响它。
* 收到单向 EOF 后，先把该方向队列中待发字节全部写出，再转发半关闭
  (write_eof)；反向方向继续传输直到结束。
* 断连（正常结束或对端 RST）时释放队列并关闭两侧连接。
* 并发名额按接入顺序分配：名额占用从连接目标开始，到双向传输及清理结束；
  等待中的连接不连接目标（客户端已发数据留在内核缓冲，入场后完整转发，
  包括上行半关闭）。等待队列满或等待超时会关闭客户端并记录原因。
* 调低同时转发数不会打断已入场连接；调高后按 FIFO 顺序放行等待连接。
"""
from __future__ import annotations

import asyncio
import dataclasses
import time
from collections import deque
from dataclasses import dataclass, field

BUFFER_LIMIT = 64 * 1024   # 每方向应用缓冲上限
READ_CHUNK = 16 * 1024     # 单次 read() 最大字节数
TAIL_KEEP = 4096           # 下行数据尾部保留长度（回执预览）
HISTORY_MAX = 100          # 历史连接保留条数
CONNECT_TIMEOUT = 15.0     # 连接目标的超时

MAX_ACTIVE_LIMIT = 16      # 同时转发数上限
MAX_WAIT_LIMIT = 32        # 等待队列上限
MAX_WAIT_TIMEOUT_S = 30.0  # 最长等待时间上限（秒）


@dataclass
class ProxyConfig:
    listen_host: str = "0.0.0.0"
    listen_port: int = 7000
    target_host: str = "127.0.0.1"
    target_port: int = 9000
    up_delay_ms: float = 300.0    # 客户端 -> 目标
    down_delay_ms: float = 300.0  # 目标 -> 客户端
    max_active: int = 4           # 同时转发（1..16）
    max_waiting: int = 8          # 等待队列（0..32）
    max_wait_s: float = 10.0      # 最长等待时间（1..30 秒）

    def __post_init__(self):
        self.max_active = min(MAX_ACTIVE_LIMIT, max(1, int(self.max_active)))
        self.max_waiting = min(MAX_WAIT_LIMIT, max(0, int(self.max_waiting)))
        self.max_wait_s = min(MAX_WAIT_TIMEOUT_S, max(1.0, float(self.max_wait_s)))


@dataclass
class DirectionStats:
    bytes: int = 0    # 已读累计字节
    peak: int = 0     # 应用缓冲峰值
    queued: int = 0   # 当前缓冲字节


@dataclass
class ConnInfo:
    id: int
    client: str
    cfg: ProxyConfig  # 建立时的配置快照
    started_at: float = field(default_factory=time.time)
    ended_at: float | None = None
    # waiting | active | rejected | closed | error
    state: str = "waiting"
    error: str | None = None
    wait_s: float | None = None       # 实际等待时长（入场/拒绝时记录）
    admitted_at: float | None = None  # 获得名额、开始连接目标的时刻
    up: DirectionStats = field(default_factory=DirectionStats)    # 客户端 -> 目标
    down: DirectionStats = field(default_factory=DirectionStats)  # 目标 -> 客户端
    downlink_tail: bytes = b""  # 下行数据尾部（回执预览）


class DirectionPump:
    """单向延迟管道：从 reader 读，延迟后写入 writer。"""

    def __init__(self, name, reader, writer, delay_s, stats, on_data=None):
        self.name = name
        self.reader = reader
        self.writer = writer
        self.delay = delay_s
        self.stats = stats
        self.on_data = on_data  # 写出后的回调（用于抓回执）
        self._queue: deque[tuple[float, bytes | None]] = deque()  # None = EOF 哨兵
        self._queued = 0
        self._space = asyncio.Event()   # 缓冲未满
        self._space.set()
        self._items = asyncio.Event()   # 队列非空

    async def run(self):
        rx = asyncio.create_task(self._read_loop(), name=f"pump-{self.name}-rx")
        tx = asyncio.create_task(self._write_loop(), name=f"pump-{self.name}-tx")
        try:
            await asyncio.gather(rx, tx)
        finally:
            for t in (rx, tx):
                t.cancel()
            await asyncio.gather(rx, tx, return_exceptions=True)
            # 断连/结束：释放队列
            self._queue.clear()
            self._queued = 0
            self.stats.queued = 0

    async def _read_loop(self):
        loop = asyncio.get_running_loop()
        while True:
            await self._space.wait()  # 缓冲满则暂停该向读取（反向不受影响）
            max_read = min(READ_CHUNK, BUFFER_LIMIT - self._queued)
            chunk = await self.reader.read(max_read)
            # 延迟自读到字节时起算；排队连接在入场前不读，故入场后
            # 已在内核缓冲中的数据也按入场后的读取时刻起算。
            ready_at = loop.time() + self.delay
            if chunk:
                self._queue.append((ready_at, chunk))
                self._queued += len(chunk)
                self.stats.bytes += len(chunk)
                self.stats.queued = self._queued
                if self._queued > self.stats.peak:
                    self.stats.peak = self._queued
                if self._queued >= BUFFER_LIMIT:
                    self._space.clear()
                self._items.set()
            else:
                # EOF 哨兵入队：半关闭只在该向待发字节全部写出后转发
                self._queue.append((ready_at, None))
                self._items.set()
                return

    async def _write_loop(self):
        loop = asyncio.get_running_loop()
        while True:
            while not self._queue:
                self._items.clear()
                await self._items.wait()
            ready_at, chunk = self._queue[0]
            wait = ready_at - loop.time()
            if wait > 0:
                # 只等到队首块到期；后续块各自带投递时刻，流水发送
                await asyncio.sleep(wait)
            self._queue.popleft()
            if chunk is None:
                # 该向待发字节已全部写出 -> 转发半关闭
                try:
                    if self.writer.can_write_eof():
                        self.writer.write_eof()
                        await self.writer.drain()
                    else:
                        self.writer.close()
                except (ConnectionError, OSError, RuntimeError):
                    pass
                return
            self.writer.write(chunk)
            await self.writer.drain()
            self._queued -= len(chunk)
            self.stats.queued = self._queued
            if self.on_data is not None:
                self.on_data(chunk)
            if self._queued < BUFFER_LIMIT:
                self._space.set()


class Connection:
    """一条代理连接：客户端 <-> 两个 DirectionPump <-> 目标。

    生命周期：waiting（排队，未连接目标）-> active（已连接目标，占用名额）
    -> closed / error；或 waiting -> rejected（队列满 / 等待超时）。
    名额占用从获准入场（开始连接目标）起，到 run() 完全返回（双向传输与
    两侧清理结束）止，由 DelayProxy 统一分配与释放。
    """

    def __init__(self, client_reader, client_writer, cfg: ProxyConfig, conn_id: int):
        self.client_reader = client_reader
        self.client_writer = client_writer
        self.target_reader = None
        self.target_writer = None
        peer = client_writer.get_extra_info("peername")
        client = f"{peer[0]}:{peer[1]}" if peer else "?"
        self.info = ConnInfo(id=conn_id, client=client, cfg=dataclasses.replace(cfg),
                             state="waiting")
        self.cancel_event = asyncio.Event()  # 排队期间被关闭/拒绝时置位
        self._admit: asyncio.Future | None = None  # 由 DelayProxy 在放行时完成
        self._enqueued_at: float | None = None
        self._proxy: DelayProxy | None = None
        self.slot_held = False  # 是否正占用并发名额（由 _grant/_finish 维护）
        self.released = False   # 名额是否已交还（_finish 中置位，避免重复扣减）

    def _enqueued_ok(self, max_waiting: int) -> bool:
        """名额已满时：根据接入时快照的 max_waiting 判断能否排队。"""
        if max_waiting <= 0:
            return False
        return self._proxy is not None and len(self._proxy._waiting) < max_waiting

    def _capture_downlink(self, data: bytes):
        tail = self.info.downlink_tail + data
        self.info.downlink_tail = tail[-TAIL_KEEP:]

    async def run(self):
        """连接生命周期：必要时先排队，入场后连接目标并双向转发。"""
        info = self.info
        cfg = info.cfg
        if info.state == "waiting" and not await self._wait_for_slot():
            # 队列满 / 等待超时：关闭客户端，原因已记入 error
            self._close(self.client_writer)
            await self._wait_closed(self.client_writer)
            info.ended_at = time.time()
            return

        info.state = "active"
        if info.admitted_at is None:
            info.admitted_at = time.time()
        try:
            self.target_reader, self.target_writer = await asyncio.wait_for(
                asyncio.open_connection(cfg.target_host, cfg.target_port),
                timeout=CONNECT_TIMEOUT,
            )
        except Exception as exc:
            # 目标拒连 / 连接超时：记录原因并释放名额（由 _finish 交还）
            info.state = "error"
            info.error = f"connect target {cfg.target_host}:{cfg.target_port} failed: {exc}"
            self._close(self.client_writer)
            await self._wait_closed(self.client_writer)
            info.ended_at = time.time()
            return

        up = DirectionPump("up", self.client_reader, self.target_writer,
                           cfg.up_delay_ms / 1000.0, info.up)
        down = DirectionPump("down", self.target_reader, self.client_writer,
                             cfg.down_delay_ms / 1000.0, info.down,
                             on_data=self._capture_downlink)
        tasks = [asyncio.create_task(up.run()), asyncio.create_task(down.run())]
        try:
            await asyncio.gather(*tasks)
        except Exception as exc:
            # 转发异常：记录原因；名额在 _finish 中释放
            info.state = "error"
            info.error = f"{type(exc).__name__}: {exc}"
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            # 断连：关闭两侧连接（队列已在 pump 内释放）
            self._close(self.client_writer)
            self._close(self.target_writer)
            await self._wait_closed(self.client_writer)
            await self._wait_closed(self.target_writer)
            if info.state == "active":
                info.state = "closed"
            info.ended_at = time.time()

    async def _wait_for_slot(self) -> bool:
        """等待入场。返回 False 表示被拒绝（原因已记录）。

        等待期间**不消费**客户端数据（留在内核缓冲，入场后完整转发）。
        不在等待期做断开探测：客户端发 FIN（上行半关闭）与彻底关闭在
        TCP 层无法区分，贸然丢弃会破坏“排队期间已发数据+半关闭必须完整
        转发”的保证。失去的客户端最迟在等待超时后被清理；若在入场后才
        被发现，转发失败同样会释放名额。
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.info.cfg.max_wait_s
        if self._admit is None:
            self._admit = loop.create_future()
        admit_task = asyncio.ensure_future(self._admit)
        cancel_task = asyncio.create_task(self.cancel_event.wait(),
                                          name=f"cancel-{self.info.id}")
        try:
            while True:
                if self.cancel_event.is_set():
                    self._reject("concurrency limit reached, "
                                 "waiting disabled or queue full")
                    return False
                if admit_task.done():
                    return True
                remaining = deadline - loop.time()
                if remaining <= 0:
                    self._reject(
                        f"wait timeout: no free slot within "
                        f"{self.info.cfg.max_wait_s:g}s")
                    return False
                done, _ = await asyncio.wait(
                    {admit_task, cancel_task}, timeout=remaining,
                    return_when=asyncio.FIRST_COMPLETED)
                if admit_task in done:
                    return True
                # 超时或被取消 -> 回到循环顶部按原因处理
        finally:
            cancel_task.cancel()
            await asyncio.gather(cancel_task, return_exceptions=True)
            if self.info.state != "active" and not admit_task.done():
                admit_task.cancel()  # 被拒绝时不留下悬空的放行任务
                await asyncio.gather(admit_task, return_exceptions=True)
            proxy = self._proxy
            if proxy is not None:
                try:
                    proxy._waiting.remove(self)
                except ValueError:
                    pass

    def _reject(self, reason: str):
        self.info.state = "rejected"
        self.info.error = f"rejected: {reason}"
        if self._enqueued_at is not None:
            self.info.wait_s = round(
                time.time() - self.info.started_at, 3)

    @staticmethod
    def _close(writer):
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass

    @staticmethod
    async def _wait_closed(writer):
        if writer is not None:
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=5)
            except Exception:
                pass


class DelayProxy:
    """监听 TCP 端口，为每条连接建立到目标的延迟管道。

    并发名额按接受顺序（接入顺序）分配：新连接在名额未满时直接入场；
    否则进入 FIFO 等待队列（受 max_waiting 限制，并按接入时快照的
    max_wait_s 计时）。等待期间不连接目标。
    """

    def __init__(self, cfg: ProxyConfig):
        self.cfg = cfg
        self.server: asyncio.Server | None = None
        self.listen_error: str | None = None
        self.active: dict[int, Connection] = {}
        self.history: deque[ConnInfo] = deque(maxlen=HISTORY_MAX)
        self._waiting: deque[Connection] = deque()  # 按接入顺序排队
        self._in_slot = 0                            # 已入场且未完成清理
        self._next_id = 1
        self._tasks: set[asyncio.Task] = set()
        self._lock = asyncio.Lock()

    @property
    def listening(self) -> bool:
        return self.server is not None and self.server.is_serving()

    async def apply_config(self, new_cfg: ProxyConfig):
        """应用新配置；仅影响之后建立的连接。监听地址/端口变化时重启监听器。

        调低 max_active 不会打断已入场连接（只影响后续放行）；调高后立即
        按 FIFO 放行等待连接。max_waiting / max_wait_s 同样只影响之后的
        排队决定，已入队连接沿用其接入时的时限与快照配置。
        """
        async with self._lock:
            restart = (
                self.server is None
                or new_cfg.listen_host != self.cfg.listen_host
                or new_cfg.listen_port != self.cfg.listen_port
            )
            self.cfg = dataclasses.replace(new_cfg)
            if restart:
                if self.server is not None:
                    self.server.close()
                    await self.server.wait_closed()
                    self.server = None
                self.listen_error = None
                try:
                    self.server = await asyncio.start_server(
                        self._on_client, new_cfg.listen_host, new_cfg.listen_port)
                except Exception as exc:
                    self.listen_error = str(exc)
            self._dispatch()

    def _on_client(self, reader, writer):
        cfg = dataclasses.replace(self.cfg)  # 建立时快照配置
        conn = Connection(reader, writer, cfg, self._next_id)
        conn._proxy = self
        self._next_id += 1
        cid = conn.info.id
        self.active[cid] = conn
        if self._in_slot < cfg.max_active:
            self._in_slot += 1
            self._grant(conn)  # 立即入场（先占名额，再启动任务）
        elif conn._enqueued_ok(cfg.max_waiting):
            conn._enqueued_at = asyncio.get_running_loop().time()
            self._waiting.append(conn)
        else:
            # 队列满或不允许等待：关闭客户端并记录原因
            conn.info.state = "rejected"
            conn.info.wait_s = 0.0
            conn.info.error = (
                "rejected: concurrency limit reached (waiting disabled)"
                if cfg.max_waiting <= 0 else
                f"rejected: waiting queue full ({cfg.max_waiting} waiting)")
            conn.info.ended_at = time.time()
            self.history.appendleft(conn.info)
            self.active.pop(cid, None)
            self._close_client(conn)
            return
        task = asyncio.create_task(conn.run(), name=f"conn-{cid}")
        self._tasks.add(task)
        task.add_done_callback(lambda t: (self._tasks.discard(t), self._finish(cid)))

    def _grant(self, conn: Connection):
        """放行一条连接（调用方负责先增加 _in_slot）。"""
        now = time.time()
        conn.slot_held = True
        conn.info.state = "active"  # 已获名额、即将连接目标
        if conn.info.admitted_at is None:
            conn.info.admitted_at = now
        if conn._enqueued_at is not None:
            conn.info.wait_s = round(now - conn.info.started_at, 3)
        if conn._admit is None or conn._admit.done():
            conn._admit = asyncio.get_running_loop().create_future()
        conn._admit.set_result(True)

    def _dispatch(self):
        """按接入顺序放行等待连接，直到没有空闲名额或队列为空。"""
        while self._waiting and self._in_slot < self.cfg.max_active:
            conn = self._waiting.popleft()
            self._in_slot += 1
            self._grant(conn)

    @staticmethod
    def _close_client(conn: Connection):
        try:
            conn.client_writer.close()
        except Exception:
            pass

    def _finish(self, cid: int):
        conn = self.active.pop(cid, None)
        if conn is None:
            return
        self.history.appendleft(conn.info)
        if conn.released:
            return
        conn.released = True
        if conn.slot_held:
            conn.slot_held = False
            self._in_slot = max(0, self._in_slot - 1)
            self._dispatch()  # 名额释放后让后续设备入场

    async def shutdown(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
            self.server = None
        tasks = list(self._tasks)
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def snapshot(self) -> dict:
        def conn_dict(info: ConnInfo) -> dict:
            return {
                "id": info.id,
                "client": info.client,
                "state": info.state,
                "error": info.error,
                "target": f"{info.cfg.target_host}:{info.cfg.target_port}",
                "up_delay_ms": info.cfg.up_delay_ms,
                "down_delay_ms": info.cfg.down_delay_ms,
                "started_at": info.started_at,
                "admitted_at": info.admitted_at,
                "ended_at": info.ended_at,
                "wait_s": info.wait_s,
                "up": dataclasses.asdict(info.up),
                "down": dataclasses.asdict(info.down),
                "receipt": info.downlink_tail.decode("utf-8", "replace"),
            }

        active_infos = [c.info for c in self.active.values()]
        waiting_infos = sorted(
            (i for i in active_infos if i.state == "waiting"),
            key=lambda i: i.id)  # 接入顺序即 id 顺序
        queue_pos = {i.id: pos for pos, i in enumerate(waiting_infos, start=1)}
        return {
            "listening": self.listening,
            "listen_error": self.listen_error,
            "config": dataclasses.asdict(self.cfg),
            "in_slot": self._in_slot,
            "waiting_count": len(waiting_infos),
            "queue_pos": queue_pos,
            "active": [conn_dict(c.info) for c in self.active.values()],
            "history": [conn_dict(i) for i in self.history],
        }
