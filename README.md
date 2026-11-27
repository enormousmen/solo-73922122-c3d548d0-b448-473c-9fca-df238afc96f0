# 图块传输 API（UDP 中继 + 隧道降档自适应 + 流式提前读取）

隧道上限调小后超限 UDP 包会被静默丢弃。本系统让测绘终端把正在传的图块送完：
发送端按确认情况自动把 UDP 载荷上限从 1200 字节降到 600 字节，只重传尚未确认的部分；
接收端按原字节位置重组，重叠只计一次；传输成功后才开放原图块下载。

拼图程序需要**提前读取图块文件头**：`GET /tiles/{id}/download` 增加可选的
`?stream=1` 流式模式，默认下载方式不变。流式模式下，接收端从字节 0 起收到连续
数据后，客户端在整块传完前即可读到响应头（`Content-Length` 等）和首个数据段；
之后按绝对字节位置输出，缺口补齐才继续，降档重发的重叠部分只输出一次。

## 拓扑

```
客户端 --HTTP--> api(8000) --UDP--> relay(9999) --UDP--> receiver(UDP 9000)
                     ^                              |
                     |________ ACK _________________|
                 receiver HTTP 9001（状态/下载）   relay HTTP 9100（/stats）
```

- **api**（`app/api_main.py`）：FastAPI。接收上传（≤32 KiB），后台线程按停等协议经中继分段发送（`app/sender.py`）。
- **relay**（`app/relay.py`）：UDP 中继。静默丢弃超限数据包；转发指定数量后降档；可丢弃指定 seq 的一份确认。
- **receiver**（`app/receiver_main.py`）：UDP 重组（`app/intervals.py` 区间合并去重）+ FastAPI 查询/下载。

## 协议

- 数据包：`magic(4) | tile_id(16) | offset(4) | total(4) | seq(4) | payload`，头部 32 字节；UDP 载荷上限（1200/600）含头部，故每档数据片分别为 1168 / 568 字节。
- 确认包：`magic(4) | tile_id(16) | offset(4) | length(4) | seq(4)`，32 字节，回执刚写入的字节区间。
- 发送端规则：同一段连续 2 次超时（默认 0.5 s）→ 降到 600 字节档，**只对未确认区间重新分段**（seq 继续递增）；600 档下同一段再连续 2 次超时 → 传输失败。
- 接收端规则：按 offset 写入缓冲区，区间合并统计不重复字节；重复/重叠段照收照 ACK，但只计一次。

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
```

compose 默认把 relay 配成：转发 3 个数据包后上限 1200→600（模拟隧道降档），并丢弃 seq=9 的一份确认（演示重传去重）；
api 设 `SEND_PACING_SEC=0.15`（段间停顿），使 8 KiB 演示中"首段先到""中途失败"易于观察。

### 本地（无 Docker）

```bash
pip install -r requirements.txt
UDP_PORT=9000 uvicorn app.receiver_main:app --port 9001 &
RELAY_TARGET_HOST=127.0.0.1 RELAY_DOWNGRADE_AFTER=3 RELAY_DROP_ACK_SEQ=9 python -m app.relay &
RELAY_HOST=127.0.0.1 RECEIVER_URL=http://127.0.0.1:9001 uvicorn app.api_main:app --port 8000 &
```

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/tiles` | 上传图块（body 为原始字节，≤32 KiB，超出 413，空 400），返回 `tile_id` |
| GET | `/tiles/{id}/status` | 当前发包上限 `send_limit`、状态、超时/降档计数，及接收端 `unique_bytes`（不重复字节数）、`duplicate_bytes`、区间列表、流式下载队列统计 |
| GET | `/tiles/{id}/download` | 默认方式：传输成功（`state=done`）才开放，否则 409；一次返回整块 |
| GET | `/tiles/{id}/download?stream=1` | 流式方式：立即返回响应头，按字节位置连续输出；成功后正常结束，失败则截断 |
| GET | `/health` | 健康检查 |

接收端（9001）：`GET /tiles/{id}/status`、`GET /tiles/{id}/download[?stream=1]`（默认方式不完整 409）、
`POST /tiles/{id}/ensure?total=N`（供 API 在首包前建立流式缓冲区）。
中继（9100）：`GET /stats`（转发/丢弃计数、当前生效上限）、`POST /limit?value=N`（运行时改上限，`<0` 恢复配置值）。

### 流式下载语义

- **提前读文件头**：API 先与接收端建立流，然后立刻返回 `200` + `Content-Length`、
  `X-Tile-Id`、`X-Tile-Total`、`X-Tile-Stream: 1`、`X-Tile-State`，此时传输通常仍在
  `transferring`。客户端可据此在整块传完前解析文件头。
- **按位置输出、缺口补齐才继续**：接收端从偏移 0 开始，只有 `[0, pos)` 已连续时才输出；
  中间缺一段就等待，补齐后接着输出；同一字节位置已经输出过就不会再输出
  （降档重发/丢 ACK 重传的重叠部分只出现一次）。
- **响应完整才算成功**：API 始终保留最后 1 字节，直到「发送端 `state=done` 且接收端
  字节收齐」才交付并结束响应。因此客户端收到恰好 `Content-Length` 字节即代表发送端
  报成功且数据完整。
- **失败可识别**：发送失败、接收端失联/提前结束、等待超时（`STREAM_IDLE_TIMEOUT_SEC`）
  时，API 不发送结束帧并断开连接。HTTP/1.1 下响应声明了 `Content-Length` 却提前断开，
  `curl`（退出码 18）、`httpx`（`RemoteProtocolError`）等客户端会判定下载未完成。
  失败后再次请求流式/默认下载均返回 409。
- **慢客户端不拖住 UDP**：每个流式下载连接有固定上限的待发缓冲
  （接收端 `DOWNLOAD_BUFFER_BYTES`，默认 8 KiB；API 侧 `DOWNLOAD_QUEUE_BYTES`，默认
  16 KiB）。缓冲满时只会阻塞该连接的取数线程/协程，UDP 收包线程从不等待 HTTP 客户端，
  其他图块的传输不受影响。

### 流式下载请求示例

```bash
TILE_ID=$(curl -sf -X POST --data-binary @tile.bin http://localhost:8000/tiles | jq -r .tile_id)

# 立即返回响应头（传输尚未完成），随后持续输出连续数据
curl -sN -D headers.txt -o early.bin \
  "http://localhost:8000/tiles/$TILE_ID/download?stream=1"
grep -iE '^(HTTP/|content-length|x-tile-)' headers.txt
# HTTP/1.1 200 OK
# content-length: 8192
# x-tile-id: <tile_id>
# x-tile-total: 8192
# x-tile-stream: 1
# x-tile-state: transferring      <- 整块尚未传完

# 只读前 512 字节做文件头解析，然后断开（服务端会清理该下载的缓冲）
curl -sN "http://localhost:8000/tiles/$TILE_ID/download?stream=1" | head -c 512
```

Python（httpx）示例：

```python
import httpx

with httpx.stream("GET", f"http://localhost:8000/tiles/{tile_id}/download",
                  params={"stream": 1}, timeout=30) as r:
    assert r.status_code == 200
    total = int(r.headers["content-length"])       # 文件头在整块传完前就可读
    received = 0
    for chunk in r.iter_raw():
        received += len(chunk)                     # 连续、不重复的字节
    assert received == total, "收到满 total 字节才说明发送端成功且数据完整"
```

传输中途失败时，上面的循环会抛 `httpx.RemoteProtocolError`（连接在
`Content-Length` 满足前被关闭）；`curl` 对应退出码 18。


## 示例

```bash
./examples/stream_early_read.sh     # 整块传完前读到文件头与首段
./examples/stream_failure.sh        # 中途传输失败，客户端识别下载未完成
./examples/retrieve_after_downgrade.sh   # 降档后取回原件并校验
```

- `stream_early_read.sh`：上传 8 KiB 图块后立刻 `?stream=1` 下载，打印响应头（此时
  `x-tile-state: transferring`）、首字节时间与整块时间，证明首段早于整块结束，并校验
  下载内容与原件一致。
- `stream_failure.sh`：开始流式下载并读到首段后，用 `POST /limit?value=300` 把中继上限
  压到 300 字节（600 档也过不去）。发送端判失败后 API 截断响应体；脚本校验 `curl`
  退出码为 18、收到字节数 < 总长，且之后请求返回 409。
- `retrieve_after_downgrade.sh`：生成 8 KiB 图块 → 上传 → 轮询状态（可见 `send_limit`
  由 1200 降为 600）→ 查看中继统计 → 默认方式下载并 `sha256sum`/`cmp` 校验。

等价手工命令：

```bash
TILE_ID=$(curl -sf -X POST --data-binary @tile.bin http://localhost:8000/tiles | jq -r .tile_id)
curl -s http://localhost:8000/tiles/$TILE_ID/status | jq .   # 等到 state=done
curl -sf http://localhost:8000/tiles/$TILE_ID/download -o out.bin && cmp tile.bin out.bin
curl -sN http://localhost:8000/tiles/$TILE_ID/download?stream=1 -o early.bin  # 流式
```

## 配置（环境变量）

**api**：`RELAY_HOST`/`RELAY_PORT`（中继地址）、`RECEIVER_URL`、`SEND_TIMEOUT_SEC`
（确认超时，默认 0.5）、`SEND_PACING_SEC`（段间停顿，默认 0；compose 设为 0.15 便于观察
流式效果）、`DOWNLOAD_QUEUE_BYTES`（每个流式下载连接的待发队列上限，默认 16384）、
`STREAM_IDLE_TIMEOUT_SEC`（流式下载无进展多久判定不可完成，默认 15）。
**relay**：`RELAY_MAX_PAYLOAD`（初始上限 1200）、`RELAY_DOWNGRADE_AFTER`（转发 N 个数据包后降档，<0 关闭）、`RELAY_MAX_PAYLOAD_AFTER`（降档后上限 600）、`RELAY_DROP_ACK_SEQ`（丢弃指定 seq 的一份确认，仅一次，<0 关闭）、`RELAY_STATS_PORT`。
**receiver**：`UDP_PORT`（默认 9000）、`DOWNLOAD_BUFFER_BYTES`（每个流式下载连接的待发缓冲上限，默认 8192）、`MAX_TILE_BYTES`（单个图块缓冲区上限，默认 4 MiB，防止伪造 `total` 造成超大分配）。

## 测试

```bash
# 单元测试（test_streaming / test_download_proxy 需要 requirements.txt 依赖）
python tests/test_intervals.py
python tests/test_protocol.py
python tests/test_streaming.py
python tests/test_download_proxy.py

# 端到端集成测试：单进程内起 receiver/relay/api，跑完整关键场景
python tests/test_stream_integration.py
# 也可只跑单个场景：first / dedup / fail / slow / disconnect / firstpkt
python tests/test_stream_integration.py first fail
```

## 实测结果（本机 Python 3.11，三进程与 compose 同配置）

单元测试：`tests/test_intervals.py`、`tests/test_protocol.py`、`tests/test_streaming.py`、
`tests/test_download_proxy.py` 全部通过（下载代理测试覆盖"收齐且 done 才交付最后 1 字节"、
接收端断流、提前结束、发送失败、空闲超时）。

集成测试（`tests/test_stream_integration.py`，8 KiB / 3 MiB 合成数据，relay 转发 3 个后
1200→600，丢 seq=9 的 ACK）：

```
first       响应头 t=0.42s；首段 t=0.42s len=1023 state=transferring unique=3504
            结束 t=1.79s，共 8192 字节；首段比整块早 1.37s；内容与原件一致
dedup       state=done limit=600 unique=8192 dup=568；默认下载与流式下载内容一致
fail        已收 1135/8192 字节时读取失败 RemoteProtocolError；state=failed；之后 409
slow        慢客户端不读时队列峰值=1024，上限=1024；另一图块 state=done（1.40s）
disconnect  读取 1135 字节后断开；active_downloads=0；后续传输正常
firstpkt    首包到达前请求：响应头 t=0.37s content-length=3000；内容一致
```

示例脚本（curl 端到端）：

```
stream_early_read.sh:  time_starttransfer=0.24s time_total=3.04s size=8192
                       content-length: 8192 / x-tile-state: transferring
                       首字节比整块结束早 2.80s；sha256 与原件一致
stream_failure.sh:     curl 退出码=18，已收 3975/8192 字节
                       state=failed, error="segment at offset 3976 timed out 2x at 600-byte tier"
                       之后 stream=1 与默认下载均 409
```


## 限制与未完成项

- 本环境无 Docker，`docker-compose.yml`/`Dockerfile` 经 YAML 解析与人工核对但未实际
  构建；三服务已用同一配置在本机进程级实测（含集成测试与示例脚本）。
- 流式模式不支持 HTTP `Range`，也不能中途切换字节区间；只能从 0 起顺序读取。
  提前读文件头后若不需要整块，直接断开连接即可（服务端会清理该下载缓冲）。
- 失败通过「不发结束帧 + 断开」表达，HTTP/1.1 依赖 `Content-Length` 不符来识别；
  未使用 HTTP trailers 或 chunked+尾部状态码（uvicorn h11 无 trailer 支持）。
  服务端日志会留一条 "ASGI callable returned without completing response." 属预期。
- 流式下载的进度没有持久化：接收端重启后已收字节丢失，进行中的流式响应会被截断，
  客户端需重新上传/请求。
- 状态全部在内存：api/receiver/relay 重启即丢失，未做持久化与断点续传。
- relay 只记录最近一个发送端地址，多客户端并发经同一中继会互相抢回包地址（演示为单传输场景设计）。
- 停等协议（一次一段），未做滑动窗口/拥塞控制；32 KiB 量级下足够。
- 无鉴权、无 TLS，仅限可信内网；上传内容类型不校验（按字节流处理）。
- relay 的丢 ACK 配置是全局一次性（`RELAY_DROP_ACK_SEQ` 命中一次后即失效），不按 tile 区分；
  `POST /limit` 同样作用于所有传输。
