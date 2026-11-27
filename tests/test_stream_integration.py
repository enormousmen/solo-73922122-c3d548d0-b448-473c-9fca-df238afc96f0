"""流式下载集成测试：单进程内起 receiver/relay/api，覆盖关键端到端场景。

用法（在项目根目录，需先 pip install -r requirements.txt）：
    python tests/test_stream_integration.py          # 全部场景
    python tests/test_stream_integration.py first    # 只跑首段提前到达

场景：
  first      整块传完前读到响应头与首段
  dedup      降档重发重叠只输出一次；默认下载照旧
  fail       中途发送失败 -> 客户端识别下载未完成；之后 409
  slow       慢客户端不阻塞 UDP；每个下载的待发缓冲有固定上限
  disconnect 客户端中途断开 -> 服务端清理，UDP 链路继续可用
  firstpkt   首个数据包到达前请求流式下载也能立即拿到文件头
"""
import os
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402
import uvicorn  # noqa: E402


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, app, port):
        config = uvicorn.Config(app, host="127.0.0.1", port=port,
                                log_level="warning", access_log=False)
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def start(self):
        self.thread.start()
        for _ in range(100):
            if self.server.started:
                return
            time.sleep(0.05)
        raise RuntimeError("server did not start")

    def stop(self):
        self.server.should_exit = True
        self.thread.join(timeout=10)


def build_stack():
    global UDP_PORT, RELAY_STATS_PORT, RECV_HTTP_PORT, API
    UDP_PORT, RELAY_PORT = free_port(), free_port()
    RELAY_STATS_PORT, RECV_HTTP_PORT, API_PORT = free_port(), free_port(), free_port()
    os.environ.update({
        "UDP_PORT": str(UDP_PORT),
        "DOWNLOAD_BUFFER_BYTES": "1024",
        "RELAY_LISTEN_PORT": str(RELAY_PORT),
        "RELAY_TARGET_HOST": "127.0.0.1",
        "RELAY_TARGET_PORT": str(UDP_PORT),
        "RELAY_DOWNGRADE_AFTER": "3",
        "RELAY_DROP_ACK_SEQ": "9",
        "RELAY_STATS_PORT": str(RELAY_STATS_PORT),
        "RELAY_HOST": "127.0.0.1",
        "RELAY_PORT": str(RELAY_PORT),
        "RECEIVER_URL": f"http://127.0.0.1:{RECV_HTTP_PORT}",
        "SEND_TIMEOUT_SEC": "0.3",
        "SEND_PACING_SEC": "0.05",
        "DOWNLOAD_QUEUE_BYTES": "8192",
        "STREAM_IDLE_TIMEOUT_SEC": "10",
    })
    import app.api_main as api_main
    import app.receiver_main as receiver_main
    import app.relay as relay_mod

    relay = relay_mod.Relay()
    relay_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    relay_sock.bind(("0.0.0.0", RELAY_PORT))
    threading.Thread(target=relay_mod._serve_stats, args=(relay,), daemon=True).start()

    def relay_loop():
        target = ("127.0.0.1", UDP_PORT)
        while True:
            try:
                datagram, addr = relay_sock.recvfrom(65535)
            except OSError:
                return
            relay.handle(datagram, addr, target, relay_sock)

    threading.Thread(target=relay_loop, daemon=True).start()
    receiver_server = Server(receiver_main.app, RECV_HTTP_PORT)
    api_server = Server(api_main.app, API_PORT)
    receiver_server.start()
    api_server.start()
    API = f"http://127.0.0.1:{API_PORT}"
    return receiver_server, api_server, relay, relay_sock


def upload(data: bytes) -> str:
    r = httpx.post(f"{API}/tiles", content=data, timeout=10)
    r.raise_for_status()
    return r.json()["tile_id"]


def status(tile_id: str) -> dict:
    return httpx.get(f"{API}/tiles/{tile_id}/status", timeout=10).json()


def get_stream(tile_id: str):
    return httpx.stream("GET", f"{API}/tiles/{tile_id}/download",
                        params={"stream": "1"}, timeout=30)


def scenario_first(data: bytes) -> bool:
    t0 = time.monotonic()
    tile_id = upload(data)
    with get_stream(tile_id) as resp:
        t_head = time.monotonic() - t0
        assert resp.status_code == 200, resp.text
        assert int(resp.headers["content-length"]) == len(data)
        assert resp.headers["x-tile-state"] in ("transferring", "done")
        chunks = resp.iter_raw()
        first = next(chunks)
        t_first = time.monotonic() - t0
        st = status(tile_id)
        print(f"响应头 t={t_head:.2f}s；首段 t={t_first:.2f}s len={len(first)} "
              f"state={st['state']} unique={st['receiver']['unique_bytes']}")
        assert st["state"] == "transferring" and st["receiver"]["unique_bytes"] < len(data)
        body = bytearray(first)
        for chunk in chunks:
            body += chunk
        t_end = time.monotonic() - t0
    print(f"结束 t={t_end:.2f}s，共 {len(body)} 字节，首段比整块早 {t_end - t_first:.2f}s")
    assert bytes(body) == data
    assert status(tile_id)["state"] == "done"
    return True


def scenario_dedup(data: bytes, relay) -> bool:
    relay._ack_dropped_once = False   # 丢 ACK 是全局一次性配置，这里重置以复现重叠
    tile_id = upload(data)
    for _ in range(200):
        st = status(tile_id)
        if st["state"] != "transferring":
            break
        time.sleep(0.05)
    snap = st["receiver"]
    print(f"state={st['state']} limit={st['send_limit']} "
          f"unique={snap['unique_bytes']} dup={snap['duplicate_bytes']}")
    assert st["state"] == "done" and snap["unique_bytes"] == len(data)
    assert snap["duplicate_bytes"] > 0, "降档重传应产生重叠，且重叠只计一次"
    r = httpx.get(f"{API}/tiles/{tile_id}/download", timeout=10)
    s = httpx.get(f"{API}/tiles/{tile_id}/download", params={"stream": "1"}, timeout=10)
    print(f"默认下载 {r.status_code} / 流式下载 {s.status_code}")
    assert r.status_code == s.status_code == 200
    assert r.content == s.content == data
    return True


def scenario_fail(data: bytes) -> bool:
    tile_id = upload(data)
    relay_limit = f"http://127.0.0.1:{RELAY_STATS_PORT}/limit"
    with get_stream(tile_id) as resp:
        assert resp.status_code == 200
        it = resp.iter_raw()
        got = bytearray(next(it))
        httpx.post(relay_limit, params={"value": 300}, timeout=5).raise_for_status()
        try:
            for chunk in it:
                got += chunk
            completed = True
        except httpx.HTTPError as exc:
            completed = False
            print(f"客户端识别到截断: {type(exc).__name__}: {exc}")
    httpx.post(relay_limit, params={"value": -1}, timeout=5).raise_for_status()
    st = status(tile_id)
    print(f"completed={completed} 收到 {len(got)}/{len(data)} 状态={st['state']} "
          f"error={st['error']}")
    assert not completed and len(got) < len(data) and st["state"] == "failed"
    r = httpx.get(f"{API}/tiles/{tile_id}/download", params={"stream": "1"}, timeout=10)
    d = httpx.get(f"{API}/tiles/{tile_id}/download", timeout=10)
    print(f"失败后 stream={r.status_code} default={d.status_code}")
    assert r.status_code == d.status_code == 409
    return True


def feed_fake_tile(tile_id: str, total: int, chunk: int = 1168):
    """直接向接收端 UDP 端口灌入合成图块（绕开 API 的 32 KiB 上传限制）。"""
    from app.protocol import pack_data
    tid = uuid.UUID(tile_id)
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    seq = 0
    for off in range(0, total, chunk):
        part = bytes([off & 0xFF]) * min(chunk, total - off)
        tx.sendto(pack_data(tid, off, total, seq, part), ("127.0.0.1", UDP_PORT))
        seq += 1
        time.sleep(0.001)
    tx.close()


def recv_status(tile_id: str) -> dict:
    return httpx.get(f"http://127.0.0.1:{RECV_HTTP_PORT}/tiles/{tile_id}/status",
                     timeout=5).json()


def scenario_slow() -> bool:
    total = 3 * 1024 * 1024   # 大于内核 socket 缓冲，确保能压满应用层待发缓冲
    tile_id = uuid.uuid4().hex
    feed_fake_tile(tile_id, total)
    for _ in range(100):
        st = recv_status(tile_id)
        if st["complete"]:
            break
        time.sleep(0.05)
    assert st["complete"]
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    sock.connect(("127.0.0.1", RECV_HTTP_PORT))
    sock.sendall(f"GET /tiles/{tile_id}/download?stream=1 HTTP/1.1\r\n"
                 f"Host: 127.0.0.1\r\n\r\n".encode())
    try:
        peak = limit = 0
        for _ in range(80):
            stream = recv_status(tile_id)["stream"]
            limit = stream["buffer_limit_per_download"]
            peak = max(peak, stream["queued_bytes"])
            active = stream["active_downloads"]
            if active and peak > 0:
                break
            time.sleep(0.1)
        print(f"慢客户端不读：队列峰值={peak} 上限={limit} active={active}")
        # 慢客户端挂起时，正常客户端经 API 传小图块仍需完成
        small = os.urandom(4096)
        t0 = time.monotonic()
        small_id = upload(small)
        for _ in range(200):
            sst = status(small_id)
            if sst["state"] != "transferring":
                break
            time.sleep(0.05)
        print(f"慢客户端挂起期间另一图块 state={sst['state']} "
              f"用时 {time.monotonic() - t0:.2f}s")
        assert sst["state"] == "done", "慢客户端不应拖住 UDP 收包"
    finally:
        sock.close()
    for _ in range(50):
        stream = recv_status(tile_id)["stream"]
        if stream["active_downloads"] == 0:
            break
        time.sleep(0.2)
    assert stream["active_downloads"] == 0
    assert 0 < peak <= limit, f"待发缓冲受固定上限约束 (peak={peak}, limit={limit})"
    return True


def scenario_disconnect() -> bool:
    tile_id = upload(os.urandom(16384))
    with get_stream(tile_id) as resp:
        it = resp.iter_raw()
        got = len(next(it)) + len(next(it))
        print(f"读取 {got} 字节后主动断开")
        resp.close()
    for _ in range(50):
        stream = status(tile_id)["receiver"]["stream"]
        if stream["active_downloads"] == 0:
            break
        time.sleep(0.2)
    print(f"断开后 active_downloads={stream['active_downloads']}")
    assert stream["active_downloads"] == 0
    data2 = os.urandom(4096)
    t2 = upload(data2)
    for _ in range(200):
        st = status(t2)
        if st["state"] != "transferring":
            break
        time.sleep(0.05)
    assert st["state"] == "done"
    assert httpx.get(f"{API}/tiles/{t2}/download", params={"stream": "1"},
                     timeout=10).content == data2
    return True


def scenario_firstpkt() -> bool:
    data = os.urandom(3000)
    t0 = time.monotonic()
    tile_id = upload(data)
    with get_stream(tile_id) as resp:
        t_head = time.monotonic() - t0
        assert resp.status_code == 200
        print(f"首包前请求：响应头 t={t_head:.2f}s "
              f"content-length={resp.headers['content-length']}")
        body = b"".join(resp.iter_raw())
    assert body == data
    return True


SCENARIOS = {
    "first": lambda ctx: scenario_first(os.urandom(8192)),
    "dedup": lambda ctx: scenario_dedup(os.urandom(8192), ctx[2]),
    "fail": lambda ctx: scenario_fail(os.urandom(8192)),
    "slow": lambda ctx: scenario_slow(),
    "disconnect": lambda ctx: scenario_disconnect(),
    "firstpkt": lambda ctx: scenario_firstpkt(),
}


def main(argv) -> int:
    selected = [a for a in argv[1:] if not a.startswith("-")] or list(SCENARIOS)
    unknown = [s for s in selected if s not in SCENARIOS]
    if unknown:
        print(f"未知场景: {unknown}；可选: {list(SCENARIOS)}")
        return 2
    if any(a in ("-h", "--help") for a in argv[1:]):
        print(__doc__)
        return 0
    stack = build_stack()
    api_server, receiver_server, relay_sock = stack[1], stack[0], stack[3]
    results = {}
    try:
        for name in selected:
            print(f"\n== 场景 {name} ==")
            results[name] = SCENARIOS[name](stack)
    finally:
        api_server.stop()
        receiver_server.stop()
        relay_sock.close()
    print(f"\n结果: {results}")
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
