"""接收端：UDP 重组 + HTTP 查询/下载。

- UDP 收到数据段后按原字节位置写入缓冲区，重叠部分只计一次，并回 ACK；
- GET /tiles/{id}/status            返回已收的不重复字节数、重复字节数、区间等；
- GET /tiles/{id}/download          仅当重组完整时返回原图块（默认方式，照旧）；
- GET /tiles/{id}/download?stream=1 流式输出：从字节 0 起按位置输出连续数据，
  缺口补齐才继续，重叠数据只输出一次；整块传完即正常结束。

流式下载的每个连接都有固定上限的待发缓冲（DOWNLOAD_BUFFER_BYTES）。
慢客户端只会让该连接的取数线程等待，UDP 收包线程从不等待 HTTP 消费端。
"""
import os
import socket
import threading
from collections import deque
from contextlib import asynccontextmanager

import anyio
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response, StreamingResponse

from .intervals import IntervalSet
from .protocol import MAX_DATAGRAM, pack_ack, unpack_data

UDP_PORT = int(os.environ.get("UDP_PORT", "9000"))
# 单图块重组缓冲区的上限（防止伪造 total 造成超大分配）
MAX_TILE_BYTES = int(os.environ.get("MAX_TILE_BYTES", str(4 * 1024 * 1024)))
# 每个流式下载连接允许积压的待发字节上限（固定上限）
DOWNLOAD_BUFFER_BYTES = max(1, int(os.environ.get("DOWNLOAD_BUFFER_BYTES", "8192")))
# 每次从重组缓冲区拷出的最大字节数，保证单块 <= 上限
DOWNLOAD_CHUNK_BYTES = max(1, min(4096, DOWNLOAD_BUFFER_BYTES))


class TileBuffer:
    """单个图块的重组缓冲区，支持按字节位置等待并读取连续数据。"""

    def __init__(self, total: int):
        self.total = total
        self.buf = bytearray(total)
        self.ranges = IntervalSet()
        self.datagrams = 0         # 收到的数据包总数（含重复）
        self.duplicate_bytes = 0   # 重叠部分累计字节数
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)

    def add(self, offset: int, payload: bytes):
        with self._cond:
            self.buf[offset:offset + len(payload)] = payload
            added = self.ranges.add(offset, offset + len(payload))
            self.duplicate_bytes += len(payload) - added
            self.datagrams += 1
            if added:
                # 唤醒正在等待该位置数据的流式下载
                self._cond.notify_all()

    def read_contiguous(self, pos: int, max_len: int, stop: threading.Event):
        """等待并返回从 pos 起连续的至多 max_len 字节；无法再前进时返回空 bytes。

        重叠/重复写入不会影响这里：只按绝对位置读取尚未输出过的区间。
        返回 b"" 表示已到末尾或调用方要求停止，调用方据此结束。
        """
        if pos >= self.total:
            return b""
        with self._cond:
            while True:
                end = self.ranges.contiguous_end(pos, self.total)
                if end > pos:
                    end = min(end, pos + max_len)
                    return bytes(self.buf[pos:end])
                if stop.is_set():
                    return b""
                self._cond.wait(0.25)

    def wake_waiters(self):
        with self._cond:
            self._cond.notify_all()

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "total": self.total,
                "unique_bytes": self.ranges.total(),
                "duplicate_bytes": self.duplicate_bytes,
                "datagrams": self.datagrams,
                "complete": self.ranges.total() >= self.total,
                "intervals": self.ranges.as_list(),
            }

    def as_bytes(self) -> bytes:
        with self._lock:
            return bytes(self.buf)


class BoundedByteQueue:
    """有固定字节上限的待发队列，供一个流式下载连接使用。

    put() 在积压达到上限时阻塞调用方（仅该连接的取数线程），
    因此慢客户端不会反压 UDP 收包。
    """

    def __init__(self, max_bytes: int):
        self.max_bytes = max_bytes
        self._items: deque[bytes] = deque()
        self._queued = 0
        self._finished = False
        self._closed = False
        self._cond = threading.Condition()

    @property
    def queued_bytes(self) -> int:
        with self._cond:
            return self._queued

    def put(self, data: bytes) -> bool:
        if not data:
            return True
        with self._cond:
            # 至少允许一块入队，避免块大于上限时死锁
            while not self._closed and self._queued and self._queued + len(data) > self.max_bytes:
                self._cond.wait()
            if self._closed:
                return False
            self._items.append(data)
            self._queued += len(data)
            self._cond.notify_all()
            return True

    def finish(self):
        with self._cond:
            self._finished = True
            self._cond.notify_all()

    def close(self):
        with self._cond:
            self._closed = True
            self._cond.notify_all()

    def get(self, timeout: float):
        """返回 ('data', bytes) | ('end', None) | ('closed', None) | ('timeout', None)。"""
        with self._cond:
            while not self._items and not self._finished and not self._closed:
                if not self._cond.wait(timeout):
                    return ("timeout", None)
            if self._items:
                data = self._items.popleft()
                self._queued -= len(data)
                self._cond.notify_all()
                return ("data", data)
            if self._closed:
                return ("closed", None)
            return ("end", None)


_active_queues: set[BoundedByteQueue] = set()
_active_lock = threading.Lock()


def stream_stats() -> dict:
    with _active_lock:
        active = len(_active_queues)
        queued = sum(q.queued_bytes for q in _active_queues)
    return {
        "active_downloads": active,
        "queued_bytes": queued,
        "buffer_limit_per_download": DOWNLOAD_BUFFER_BYTES,
        "chunk_bytes": DOWNLOAD_CHUNK_BYTES,
    }


def _pump_tile(tile: TileBuffer, queue: BoundedByteQueue, stop: threading.Event):
    """把 tile 的连续前缀按位置拷入有界队列；队列满时只阻塞本线程。"""
    pos = 0
    try:
        while pos < tile.total:
            data = tile.read_contiguous(pos, DOWNLOAD_CHUNK_BYTES, stop)
            if not data:
                return
            pos += len(data)
            if not queue.put(data):
                return
        queue.finish()
    finally:
        tile.wake_waiters()


class Reassembly:
    def __init__(self):
        self._tiles: dict[str, TileBuffer] = {}
        self._lock = threading.Lock()

    def add_segment(self, tile_id: str, total: int, offset: int, payload: bytes):
        if total <= 0 or total > MAX_TILE_BYTES:
            return None
        with self._lock:
            tile = self._tiles.get(tile_id)
            if tile is None:
                tile = self._tiles[tile_id] = TileBuffer(total)
            if tile.total != total:
                return None
        tile.add(offset, payload)
        return tile

    def get(self, tile_id: str):
        with self._lock:
            return self._tiles.get(tile_id)

    def ensure(self, tile_id: str, total: int):
        """确保存在该图块的缓冲区（流式下载可先于首个数据包到达）。

        已存在时返回现有缓冲区；total 不符返回 None。
        """
        if total <= 0 or total > MAX_TILE_BYTES:
            return None
        with self._lock:
            tile = self._tiles.get(tile_id)
            if tile is None:
                tile = self._tiles[tile_id] = TileBuffer(total)
            if tile.total != total:
                return None
            return tile


reasm = Reassembly()


def _udp_loop():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", UDP_PORT))
    while True:
        datagram, addr = sock.recvfrom(MAX_DATAGRAM)
        parsed = unpack_data(datagram)
        if parsed is None:
            continue
        tile_uuid, offset, total, seq, payload = parsed
        tile = reasm.add_segment(tile_uuid.hex, total, offset, payload)
        if tile is None:
            continue
        sock.sendto(pack_ack(tile_uuid, offset, len(payload), seq), addr)


@asynccontextmanager
async def lifespan(_app):
    threading.Thread(target=_udp_loop, daemon=True).start()
    yield


app = FastAPI(title="Tile Receiver", lifespan=lifespan)


@app.get("/tiles/{tile_id}/status")
def tile_status(tile_id: str):
    tile = reasm.get(tile_id)
    if tile is None:
        raise HTTPException(404, "unknown tile")
    return {"tile_id": tile_id, **tile.snapshot(), "stream": stream_stats()}


@app.post("/tiles/{tile_id}/ensure")
def tile_ensure(tile_id: str, total: int):
    """为流式下载预先建立重组缓冲区（可在首个数据包到达前调用）。"""
    if total <= 0:
        raise HTTPException(400, "total must be positive")
    if total > MAX_TILE_BYTES:
        raise HTTPException(413, f"total too large: {total} > {MAX_TILE_BYTES}")
    tile = reasm.ensure(tile_id, total)
    if tile is None:
        raise HTTPException(409, "total conflict or unsupported size")
    return {"tile_id": tile_id, "total": tile.total, **tile.snapshot()}


async def _stream_tile(tile: TileBuffer):
    """从字节 0 起按位置输出连续数据；每个连接独立的有界待发缓冲。"""
    queue = BoundedByteQueue(DOWNLOAD_BUFFER_BYTES)
    stop = threading.Event()
    with _active_lock:
        _active_queues.add(queue)
    pump = threading.Thread(
        target=_pump_tile, args=(tile, queue, stop), daemon=True, name="tile-stream")
    pump.start()
    try:
        while True:
            kind, data = await anyio.to_thread.run_sync(queue.get, 0.5)
            if kind == "data":
                yield data
            elif kind == "end":
                return
            elif kind == "closed":
                return
            # timeout: 继续等（客户端断开时本协程会被取消）
    finally:
        stop.set()
        queue.close()
        tile.wake_waiters()
        with _active_lock:
            _active_queues.discard(queue)


@app.get("/tiles/{tile_id}/download")
def tile_download(tile_id: str, stream: bool = False):
    tile = reasm.get(tile_id)
    if tile is None:
        raise HTTPException(404, "unknown tile")
    if not stream:
        # 默认下载方式照旧：必须已重组完整
        if not tile.snapshot()["complete"]:
            raise HTTPException(409, "tile incomplete")
        return Response(content=tile.as_bytes(), media_type="application/octet-stream")
    snap = tile.snapshot()
    headers = {
        "Content-Length": str(snap["total"]),
        "X-Tile-Total": str(snap["total"]),
        "X-Tile-Stream": "1",
        "Cache-Control": "no-store",
    }
    return StreamingResponse(
        _stream_tile(tile),
        media_type="application/octet-stream",
        headers=headers,
    )


@app.get("/health")
def health():
    return {"ok": True}
