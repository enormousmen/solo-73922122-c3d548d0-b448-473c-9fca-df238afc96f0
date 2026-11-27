"""UDP 中继：模拟隧道 MTU 调小。

- 静默丢弃超过当前上限的数据包（发送端 -> 接收端方向）；
- 转发指定数量的数据包后降档（上限由 RELAY_MAX_PAYLOAD 降为 RELAY_MAX_PAYLOAD_AFTER）；
- 可丢弃指定 seq 的一份确认（RELAY_DROP_ACK_SEQ，只丢一次）；
- GET /stats 暴露转发/丢弃计数与当前生效上限；
- POST /limit?value=N 运行时改写数据包上限（value<0 清除，恢复配置值），
  便于演示"传输中途隧道变窄导致发送失败"。
"""
import json
import os
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

from .protocol import MAX_DATAGRAM, unpack_ack

LISTEN_PORT = int(os.environ.get("RELAY_LISTEN_PORT", "9999"))
TARGET_HOST = os.environ.get("RELAY_TARGET_HOST", "127.0.0.1")
TARGET_PORT = int(os.environ.get("RELAY_TARGET_PORT", "9000"))
MAX_PAYLOAD = int(os.environ.get("RELAY_MAX_PAYLOAD", "1200"))
DOWNGRADE_AFTER = int(os.environ.get("RELAY_DOWNGRADE_AFTER", "-1"))  # <0 表示不降档
MAX_PAYLOAD_AFTER = int(os.environ.get("RELAY_MAX_PAYLOAD_AFTER", "600"))
DROP_ACK_SEQ = int(os.environ.get("RELAY_DROP_ACK_SEQ", "-1"))        # <0 表示不丢
STATS_PORT = int(os.environ.get("RELAY_STATS_PORT", "9100"))


class Relay:
    def __init__(self):
        self.data_forwarded = 0    # 已转发的数据包数（发送端 -> 接收端）
        self.ack_forwarded = 0     # 已转发的确认数
        self.dropped_oversize = 0  # 超限被静默丢弃的数据包数
        self.dropped_acks = 0      # 被丢弃的确认数
        self.sender_addr = None
        self._ack_dropped_once = False
        self._forced_limit = None   # 运行时覆盖（POST /limit）；None 表示用配置
        self._lock = threading.Lock()

    def current_limit(self) -> int:
        if self._forced_limit is not None:
            return self._forced_limit
        if 0 <= DOWNGRADE_AFTER <= self.data_forwarded:
            return MAX_PAYLOAD_AFTER
        return MAX_PAYLOAD

    def set_forced_limit(self, value: int | None):
        with self._lock:
            self._forced_limit = value

    def handle(self, datagram: bytes, addr, target, sock: socket.socket):
        if addr == target:
            # 接收端 -> 发送端（确认方向）
            parsed = unpack_ack(datagram)
            if parsed is not None:
                _tid, _off, _len, seq = parsed
                with self._lock:
                    if seq == DROP_ACK_SEQ and not self._ack_dropped_once:
                        self._ack_dropped_once = True
                        self.dropped_acks += 1
                        return  # 丢弃指定的一份确认
            if self.sender_addr is not None:
                sock.sendto(datagram, self.sender_addr)
                with self._lock:
                    self.ack_forwarded += 1
            return
        # 发送端 -> 接收端（数据方向）
        self.sender_addr = addr
        if len(datagram) > self.current_limit():
            with self._lock:
                self.dropped_oversize += 1
            return  # 静默丢弃超限数据包
        sock.sendto(datagram, target)
        with self._lock:
            self.data_forwarded += 1

    def stats(self) -> dict:
        with self._lock:
            return {
                "data_forwarded": self.data_forwarded,
                "ack_forwarded": self.ack_forwarded,
                "dropped_oversize": self.dropped_oversize,
                "dropped_acks": self.dropped_acks,
                "current_limit": self.current_limit(),
                "forced_limit": self._forced_limit,
                "config": {
                    "max_payload": MAX_PAYLOAD,
                    "downgrade_after": DOWNGRADE_AFTER,
                    "max_payload_after": MAX_PAYLOAD_AFTER,
                    "drop_ack_seq": DROP_ACK_SEQ,
                },
            }


def _serve_stats(relay: Relay, port: int | None = None):
    class Handler(BaseHTTPRequestHandler):
        def _json(self, code: int, payload: dict):
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if urlparse(self.path).path != "/stats":
                self._json(404, {"error": "not found"})
                return
            self._json(200, relay.stats())

        def do_POST(self):
            url = urlparse(self.path)
            if url.path != "/limit":
                self._json(404, {"error": "not found"})
                return
            try:
                value = int(parse_qs(url.query).get("value", ["-1"])[0])
            except ValueError:
                self._json(400, {"error": "value must be an integer"})
                return
            relay.set_forced_limit(None if value < 0 else value)
            self._json(200, relay.stats())

        def log_message(self, *_args):
            pass

    HTTPServer(("0.0.0.0", port or STATS_PORT), Handler).serve_forever()


def _resolve(host: str, attempts: int = 30) -> str:
    for _ in range(attempts):
        try:
            return socket.gethostbyname(host)
        except socket.gaierror:
            time.sleep(1)
    raise SystemExit(f"cannot resolve target host: {host}")


def main():
    target = (_resolve(TARGET_HOST), TARGET_PORT)
    relay = Relay()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", LISTEN_PORT))
    threading.Thread(target=_serve_stats, args=(relay,), daemon=True).start()
    print(f"relay udp:{LISTEN_PORT} -> {target[0]}:{target[1]} "
          f"limit={MAX_PAYLOAD} downgrade_after={DOWNGRADE_AFTER} "
          f"limit_after={MAX_PAYLOAD_AFTER} drop_ack_seq={DROP_ACK_SEQ}", flush=True)
    while True:
        datagram, addr = sock.recvfrom(MAX_DATAGRAM)
        relay.handle(datagram, addr, target, sock)


if __name__ == "__main__":
    main()
