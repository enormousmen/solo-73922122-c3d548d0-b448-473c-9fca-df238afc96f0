#!/usr/bin/env bash
# 演示：流式下载途中发送端失败，客户端能识别"下载未完成"。
#
# 流程：
#   1. 上传 8 KiB 图块，立刻以 ?stream=1 开始下载；
#   2. 收到首段响应后，把中继上限压到 300 字节（600 档也发不出去）；
#   3. 发送端两次超时后判失败，API 截断响应体；
#   4. 校验 curl 退出非零、收到的字节数 < 总长度，再请求一次得到 409。
set -uo pipefail

API=${API_URL:-http://localhost:8000}
RELAY=${RELAY_STATS_URL:-http://localhost:9100}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

head -c 8192 /dev/urandom > "$WORK/tile.bin"
TILE_ID=$(curl -sf -X POST --data-binary @"$WORK/tile.bin" \
  -H 'Content-Type: application/octet-stream' "$API/tiles" | jq -r .tile_id)
echo "tile_id=$TILE_ID"

echo "== 1. 开始流式下载，读到首段后触发隧道变窄 =="
# --max-time 防止极端情况下挂住；-N 不缓冲
( sleep 2; curl -sf -X POST "$RELAY/limit?value=300" >/dev/null \
    && echo "relay 上限已压到 300 字节" ) &
curl -sN -o "$WORK/partial.bin" -w '%{http_code}\n' \
  --max-time 30 "$API/tiles/$TILE_ID/download?stream=1" > "$WORK/code.txt"
CURL_RC=$?
wait

GET_CODE=$(cat "$WORK/code.txt" 2>/dev/null || echo "")
RECEIVED=$(stat -c%s "$WORK/partial.bin" 2>/dev/null || echo 0)
echo "curl 退出码=$CURL_RC（18=传输不完整/被截断） 已收字节=$RECEIVED 总长=$(stat -c%s "$WORK/tile.bin")"
echo "HTTP 状态行=$GET_CODE"

echo "== 2. 发送端状态 =="
curl -s "$API/tiles/$TILE_ID/status" \
  | jq -c '{state, send_limit, timeouts, downgrades, error}'

echo "== 3. 恢复中继上限后重新请求：传输已失败，拒绝下载 =="
curl -sf -X POST "$RELAY/limit?value=-1" >/dev/null
curl -s -o /dev/null -w 'stream=1 -> HTTP %{http_code}\n' \
  "$API/tiles/$TILE_ID/download?stream=1" || true
curl -s -o /dev/null -w 'default  -> HTTP %{http_code}\n' \
  "$API/tiles/$TILE_ID/download" || true

python3 - "$CURL_RC" "$RECEIVED" <<'PY'
import sys
rc, received = int(sys.argv[1]), int(sys.argv[2])
assert rc != 0, "客户端应判定下载未完成（非零退出码）"
assert received < 8192, "收到的字节数应小于总长度"
print(f"OK: 客户端识别到下载未完成 —— 退出码 {rc}，仅收到 {received}/8192 字节")
PY
