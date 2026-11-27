"""图块传输 API（发送侧）。

- POST /tiles                上传图块（<=32 KiB），后台经 UDP 中继开始传输
- GET  /tiles/{id}/status    查询当前发包上限、传输状态及接收端已收的不重复字节数
- GET  /tiles/{id}/download  传输成功后取回接收端重组出的原图块（默认方式，照旧）
- GET  /tiles/{id}/download?stream=1
                             流式下载：立即返回文件头（Content-Length 等），
                             从字节 0 起按位置输出连续数据；发送端确认成功且
                             字节收齐才正常结束，失败/失联则截断响应体。
"""
import asyncio
import contextlib
import logging
import os
import threading
import time
import uuid

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response, StreamingResponse

from .sender import LARGE_LIMIT, TransferState, run_transfer

log = logging.getLogger("tile.download")

MAX_TILE_BYTES = 32 * 1024  # 一次上传最多 32 KiB
RELAY_ADDR = (os.environ.get("RELAY_HOST", "127.0.0.1"),
              int(os.environ.get("RELAY_PORT", "9999")))
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://127.0.0.1:9001").rstrip("/")
SEND_TIMEOUT_SEC = float(os.environ.get("SEND_TIMEOUT_SEC", "0.5"))
SEND_PACING_SEC = float(os.environ.get("SEND_PACING_SEC", "0"))  # 段间停顿，便于演示

# 流式下载：每个连接待发缓冲的固定字节上限（同时是 API 侧队列上限）
DOWNLOAD_QUEUE_BYTES = max(4096, int(os.environ.get("DOWNLOAD_QUEUE_BYTES", "16384")))
STREAM_CHUNK_BYTES = 4096
STREAM_POLL_SEC = 0.2
STREAM_IDLE_TIMEOUT_SEC = float(os.environ.get("STREAM_IDLE_TIMEOUT_SEC", "15"))

app = FastAPI(title="Tile Transfer API")
_transfers: dict[str, TransferState] = {}


class DownloadAborted(Exception):
    """流式下载无法完整交付：传输失败、接收端失联或字节未收齐。"""


@app.post("/tiles", status_code=201)
async def upload_tile(request: Request):
    body = await request.body()
    if not body:
        raise HTTPException(400, "empty tile body")
    if len(body) > MAX_TILE_BYTES:
        raise HTTPException(413, f"tile too large: {len(body)} bytes > {MAX_TILE_BYTES}")
    tile_id = uuid.uuid4().hex
    state = TransferState(tile_id, len(body))
    _transfers[tile_id] = state
    threading.Thread(
        target=run_transfer,
        args=(state, body, RELAY_ADDR, SEND_TIMEOUT_SEC, SEND_PACING_SEC),
        daemon=True,
    ).start()
    return {"tile_id": tile_id, "size": len(body), "send_limit": LARGE_LIMIT}


@app.get("/tiles/{tile_id}/status")
def tile_status(tile_id: str):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    snap = state.snapshot()
    receiver = None
    try:
        resp = httpx.get(f"{RECEIVER_URL}/tiles/{tile_id}/status", timeout=2.0)
        if resp.status_code == 200:
            receiver = resp.json()
    except httpx.HTTPError:
        pass
    return {**snap, "receiver": receiver}


async def _stream_download(state: TransferState, resp: httpx.Response,
                           client: httpx.AsyncClient):
    """把接收端的连续字节流转发给客户端，交付满 total 字节才算完整。

    - 始终保留最后 1 字节，直到发送端状态为 done 且接收端字节收齐；
    - 发送失败、接收端流中断/提前结束 -> 抛异常截断响应（Content-Length 不满足）；
    - 队列项数上限换算成固定字节上限，慢客户端只会让接收端流暂停读取。
    """
    total = state.snapshot()["total"]
    # 队列项数上限换算成字节上限：每项最多 STREAM_CHUNK_BYTES 字节
    max_items = max(1, DOWNLOAD_QUEUE_BYTES // STREAM_CHUNK_BYTES)
    queue: asyncio.Queue = asyncio.Queue(maxsize=max_items)
    progress = {"received": 0, "last": time.monotonic(), "ended": False}

    async def reader():
        try:
            async for chunk in resp.aiter_raw():
                for i in range(0, len(chunk), STREAM_CHUNK_BYTES):
                    part = chunk[i:i + STREAM_CHUNK_BYTES]
                    if part:
                        await queue.put(("data", part))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 接收端断流
            with contextlib.suppress(asyncio.CancelledError):
                await queue.put(("error", exc))
        else:
            with contextlib.suppress(asyncio.CancelledError):
                await queue.put(("end", None))

    reader_task = asyncio.create_task(reader())
    held = b""
    try:
        while True:
            snap = state.snapshot()
            if snap["state"] == "failed":
                raise DownloadAborted(f"transfer failed: {snap['error']}")
            if (progress["ended"] and progress["received"] >= total
                    and snap["state"] == "done"):
                # 发送端已报成功且接收端字节收齐，响应可以完整结束
                break
            try:
                kind, payload = await asyncio.wait_for(
                    queue.get(), STREAM_POLL_SEC)
            except asyncio.TimeoutError:
                if time.monotonic() - progress["last"] > STREAM_IDLE_TIMEOUT_SEC:
                    raise DownloadAborted(
                        f"stalled at {progress['received']}/{total} bytes "
                        f"(state={snap['state']})")
                continue
            progress["last"] = time.monotonic()
            if kind == "data":
                progress["received"] += len(payload)
                if progress["received"] > total:
                    raise DownloadAborted(
                        f"receiver sent more than expected "
                        f"({progress['received']}/{total} bytes)")
                held += payload
                if len(held) > 1:
                    # 交付除最后 1 字节外的数据；最后 1 字节留到确认成功
                    yield held[:-1]
                    held = held[-1:]
            elif kind == "end":
                if progress["received"] != total:
                    raise DownloadAborted(
                        f"receiver stream ended early "
                        f"({progress['received']}/{total} bytes)")
                progress["ended"] = True
                progress["last"] = time.monotonic()  # 收齐后重新计时，等待发送端终态
            elif kind == "error":
                raise DownloadAborted(f"receiver stream lost: {payload}")
        yield held  # 发送端确认成功且字节收齐，最后 1 字节放行，响应完整
    finally:
        reader_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await reader_task
        with contextlib.suppress(Exception):
            await resp.aclose()
        with contextlib.suppress(Exception):
            await client.aclose()


class AbortableStreamingResponse(StreamingResponse):
    """流式响应；允许在已发出响应头后主动中止。

    ASGI 不允许显式"发送失败"，约定做法是不发结束帧并关闭连接：
    HTTP/1.1 下声明了 Content-Length 却提前断开，客户端（curl/httpx 等）
    会判定响应不完整；这里把这个预期内的中止降为一条警告日志，
    不再把服务端内部异常作为 500 处理。
    """

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        except DownloadAborted as exc:
            client = scope.get("client")
            log.warning("stream aborted for %s: %s", client, exc)


@app.get("/tiles/{tile_id}/download")
async def tile_download(tile_id: str, stream: bool = False):
    state = _transfers.get(tile_id)
    if state is None:
        raise HTTPException(404, "unknown tile_id")
    snap = state.snapshot()

    if not stream:
        # 默认下载方式照旧：传输成功后一次性取回
        if snap["state"] != "done":
            raise HTTPException(409, f"transfer not complete (state={snap['state']})")
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                resp = await client.get(f"{RECEIVER_URL}/tiles/{tile_id}/download")
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"receiver unreachable: {exc}")
        if resp.status_code != 200:
            raise HTTPException(502, f"receiver refused download: HTTP {resp.status_code}")
        return Response(content=resp.content, media_type="application/octet-stream")

    # 流式模式：先与接收端建立流，再立即返回响应头（Content-Length 等），
    # 这样客户端在整块传完前就能读取文件头并开始收首段。
    if snap["state"] == "failed":
        raise HTTPException(409, f"transfer failed ({snap['error']})")
    # 接收端可能还没收到首个数据包；先按已知 total 建立重组缓冲区，
    # 使其能立即回 200 + 文件头，随后按位置等待数据。
    try:
        async with httpx.AsyncClient(timeout=3.0) as pre:
            pre_resp = await pre.post(f"{RECEIVER_URL}/tiles/{tile_id}/ensure",
                                      params={"total": snap["total"]})
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"receiver unreachable: {exc}")
    if pre_resp.status_code == 409:
        raise HTTPException(409, "receiver has conflicting total for this tile")
    if pre_resp.status_code != 200:
        raise HTTPException(502, f"receiver refused stream setup: "
                                 f"HTTP {pre_resp.status_code}")
    client = httpx.AsyncClient(
        timeout=httpx.Timeout(connect=5.0, read=None, write=10.0, pool=5.0))
    try:
        req = client.build_request(
            "GET", f"{RECEIVER_URL}/tiles/{tile_id}/download", params={"stream": "1"})
        resp = await client.send(req, stream=True)
    except httpx.HTTPError as exc:
        await client.aclose()
        raise HTTPException(502, f"receiver unreachable: {exc}")
    if resp.status_code != 200:
        await resp.aclose()
        await client.aclose()
        if resp.status_code == 404:
            raise HTTPException(404, "receiver has no data for this tile")
        raise HTTPException(502, f"receiver refused stream: HTTP {resp.status_code}")

    headers = {
        "Content-Length": str(snap["total"]),
        "X-Tile-Id": tile_id,
        "X-Tile-Total": str(snap["total"]),
        "X-Tile-Stream": "1",
        "X-Tile-State": snap["state"],
        "Cache-Control": "no-store",
    }
    return AbortableStreamingResponse(
        _stream_download(state, resp, client),
        media_type="application/octet-stream",
        headers=headers,
    )


@app.get("/health")
def health():
    return {"ok": True}
