"""API 侧流式下载代理的单元测试（不启动网络服务）。

用假的 httpx.Response / TransferState 驱动 `_stream_download`，覆盖：
- 字节收齐且发送端 done 后才交付最后 1 字节（响应完整条件）；
- 接收端中途断流 -> 抛 DownloadAborted；
- 接收端提前正常结束但字节不足 -> DownloadAborted；
- 发送端失败 -> DownloadAborted。
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402

from app.api_main import DownloadAborted, _stream_download  # noqa: E402


class FakeState:
    def __init__(self, total: int):
        self.total = total
        self.status = "transferring"

    def snapshot(self):
        return {"total": self.total, "state": self.status, "error":
                None if self.status != "failed" else "boom"}


class FakeResponse:
    def __init__(self, chunks, finish=True, error=None):
        self._chunks = chunks
        self._finish = finish
        self._error = error
        self.closed = False

    async def aiter_raw(self):
        for c in self._chunks:
            yield c
            await asyncio.sleep(0)
        if self._error is not None:
            raise self._error

    async def aclose(self):
        self.closed = True


class FakeClient:
    def __init__(self):
        self.closed = False

    async def aclose(self):
        self.closed = True


def run(coro):
    return asyncio.run(asyncio.wait_for(coro, timeout=10))


async def collect(state, resp, on_first=None, on_chunk=None):
    out = bytearray()
    gen = _stream_download(state, resp, FakeClient())
    async for chunk in gen:
        if not out and on_first is not None:
            await on_first()
        if on_chunk is not None:
            on_chunk(bytes(chunk), bytes(out))
        out += chunk
    return bytes(out)


def test_complete_requires_sender_done():
    data = bytes(range(256)) * 4
    state = FakeState(len(data))
    resp = FakeResponse([data[:600], data[600:]])

    async def on_first():
        # 首段已交付时发送端还应在 transferring；随后置 done 才能完整结束
        assert state.status == "transferring"
        state.status = "done"

    out = run(collect(state, resp, on_first))
    assert out == data
    assert resp.closed


def test_receiver_stream_lost_midway():
    data = bytes(1024)
    state = FakeState(len(data))
    resp = FakeResponse([data[:300]], error=httpx.ReadError("connection reset"))
    try:
        run(collect(state, resp))
    except DownloadAborted as exc:
        assert "receiver stream lost" in str(exc)
    else:
        raise AssertionError("接收端断流应中止下载")


def test_receiver_ends_early():
    data = bytes(1024)
    state = FakeState(len(data))
    resp = FakeResponse([data[:300]], finish=False)   # 正常结束但只有 300 字节
    try:
        run(collect(state, resp))
    except DownloadAborted as exc:
        assert "ended early" in str(exc)
    else:
        raise AssertionError("字节不足应中止下载")


def test_sender_failure_aborts():
    data = bytes(1024)
    state = FakeState(len(data))
    state.status = "failed"
    resp = FakeResponse([data[:300]])

    try:
        run(collect(state, resp))
    except DownloadAborted as exc:
        assert "transfer failed" in str(exc)
    else:
        raise AssertionError("发送端失败应中止下载")


def test_last_byte_withheld_until_done():
    data = b"0123456789"
    state = FakeState(len(data))
    resp = FakeResponse([data])
    delivered = []

    def on_chunk(chunk, before):
        delivered.append(chunk)
        if len(delivered) == 1:
            # 首个交付块不含最后 1 字节；此时发送端仍是 transferring
            assert len(before) + len(chunk) < len(data)
            assert state.status == "transferring"
            state.status = "done"   # 发送端随后报成功，最后 1 字节才交付

    out = run(collect(state, resp, on_chunk=on_chunk))
    assert out == data
    # 交付块拼接等于全部数据；最后一块就是最后 1 字节
    assert b"".join(delivered) == data
    assert delivered[-1] == data[-1:]


def test_done_before_bytes_arrive_waits_for_full_body():
    data = bytes(range(256)) * 8
    state = FakeState(len(data))
    state.status = "done"       # 发送端已完成，但接收端流还没结束
    resp = FakeResponse([data[:1000], data[1000:]])

    def on_chunk(chunk, before):
        if state.status != "done":
            raise AssertionError("不应改变状态")

    out = run(collect(state, resp, on_chunk=on_chunk))
    assert out == data


def test_partial_output_before_failure():
    data = bytes(2048)
    state = FakeState(len(data))
    resp = FakeResponse([data[:1000]], error=httpx.ReadError("gone"))
    got = bytearray()
    try:
        async def go():
            async for chunk in _stream_download(state, resp, FakeClient()):
                got.extend(chunk)
        run(go())
    except DownloadAborted:
        pass
    else:
        raise AssertionError("应中止")
    # 已读到的数据已被交付（除最后 1 字节保留），但总量 < total
    assert 0 < len(got) <= 1000


if __name__ == "__main__":
    for name, fn in sorted(list(globals().items())):
        if name.startswith("test_"):
            fn()
            print(f"PASS {name}")
    print("all download proxy tests passed")
