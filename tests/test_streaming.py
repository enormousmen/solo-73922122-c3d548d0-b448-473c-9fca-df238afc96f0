"""流式下载的缓冲与按位置输出单元测试（需要 requirements.txt 中的 fastapi）。

覆盖：
- IntervalSet 的连续前缀计算（见 test_intervals.py）；
- TileBuffer 乱序/重叠写入后只按位置输出连续前缀一次；
- BoundedByteQueue 的固定字节上限与阻塞语义；
- _pump_tile 在缺口处等待、补齐后继续。

端到端场景（起真实服务）见 tests/test_stream_integration.py。
"""
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.receiver_main import (  # noqa: E402
    BoundedByteQueue,
    TileBuffer,
    _pump_tile,
)


def test_tile_reads_contiguous_prefix_once():
    tile = TileBuffer(1000)
    tile.add(200, b"b" * 300)              # 先到后面一段 200..500
    stop = threading.Event()
    stop.set()                             # 缺口处不等待，直接返回 None
    assert tile.read_contiguous(0, 100, stop) == b""  # 有缺口
    stop.clear()
    assert tile.read_contiguous(200, 100, stop) == b"b" * 100
    tile.add(0, b"a" * 200)                # 补齐缺口 0..200
    tile.add(500, b"c" * 500)              # 尾段 500..1000
    assert tile.read_contiguous(0, 1000, stop) == b"a" * 200 + b"b" * 300 + b"c" * 500
    # 重叠重发不改变输出：已读过的位置不会被重复读出
    tile.add(100, b"z" * 200)
    assert tile.read_contiguous(500, 1000, stop) == b"c" * 500
    assert tile.read_contiguous(900, 1000, stop) == b"c" * 100
    assert tile.read_contiguous(1000, 1000, stop) == b""  # 到末尾


def test_tile_read_blocks_until_gap_filled():
    tile = TileBuffer(10)
    tile.add(5, b"56789")       # 后段先到，0..5 缺失
    stop = threading.Event()
    result = {}

    def reader():
        result["data"] = tile.read_contiguous(0, 10, stop)

    t = threading.Thread(target=reader)
    t.start()
    time.sleep(0.1)
    assert "data" not in result  # 缺口未补齐，仍在等待
    tile.add(0, b"01234")
    t.join(timeout=2)
    assert result["data"] == b"0123456789"


def test_bounded_queue_caps_bytes_and_blocks():
    q = BoundedByteQueue(100)
    assert q.put(b"x" * 60)
    done = threading.Event()

    def producer():
        assert q.put(b"y" * 60)   # 60+60 > 100，必须等消费者取走
        done.set()

    t = threading.Thread(target=producer)
    t.start()
    time.sleep(0.1)
    assert not done.is_set()               # 已到上限，生产者被阻塞
    assert q.queued_bytes == 60
    assert q.get(0.1) == ("data", b"x" * 60)
    assert done.wait(2)                    # 取走后生产者继续
    assert q.get(0.1) == ("data", b"y" * 60)
    q.finish()
    assert q.get(0.1) == ("end", None)
    q.close()
    assert not q.put(b"z")


def test_pump_tile_waits_for_gaps_and_dedups():
    tile = TileBuffer(12)
    queue = BoundedByteQueue(4)
    stop = threading.Event()
    pump = threading.Thread(target=_pump_tile, args=(tile, queue, stop), daemon=True)
    pump.start()
    tile.add(4, b"4567")        # 后段先到，pump 应停在缺口
    tile.add(0, b"01234567")    # 补齐并把后半段覆盖成相同内容（重叠）
    first = bytearray()
    while len(first) < 8:
        kind, data = queue.get(1.0)
        assert kind == "data", kind
        first += data
    assert bytes(first) == b"01234567"
    # 缺口 8..12 未到：pump 停在缺口，队列里不会再有数据
    assert queue.get(0.3) == ("timeout", None)
    tile.add(8, b"89:;")
    tail = bytearray()
    while True:
        kind, data = queue.get(1.0)
        if kind == "end":
            break
        assert kind == "data", kind
        tail += data
    pump.join(timeout=2)
    assert not pump.is_alive()
    assert bytes(tail) == b"89:;"       # 重叠段未重复输出


def test_pump_tile_stops_on_client_close():
    tile = TileBuffer(100)
    queue = BoundedByteQueue(1024)
    stop = threading.Event()
    pump = threading.Thread(target=_pump_tile, args=(tile, queue, stop), daemon=True)
    pump.start()
    time.sleep(0.1)
    stop.set()
    queue.close()
    tile.wake_waiters()
    pump.join(timeout=2)
    assert not pump.is_alive()


if __name__ == "__main__":
    for name, fn in sorted(list(globals().items())):
        if name.startswith("test_"):
            fn()
            print(f"PASS {name}")
    print("all streaming tests passed")
