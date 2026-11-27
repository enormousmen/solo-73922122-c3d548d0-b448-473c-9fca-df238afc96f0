#!/usr/bin/env bash
# 演示：流式下载在整块传完前就能读到响应头与首段数据。
# 用法：先启动服务（docker compose up），然后运行本脚本。
#   ./examples/stream_early_read.sh
set -euo pipefail

API=${API_URL:-http://localhost:8000}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

echo "== 1. 生成 8 KiB 测试图块 =="
head -c 8192 /dev/urandom > "$WORK/tile.bin"
sha256sum "$WORK/tile.bin"

echo "== 2. 上传图块 =="
TILE_ID=$(curl -sf -X POST --data-binary @"$WORK/tile.bin" \
  -H 'Content-Type: application/octet-stream' "$API/tiles" | jq -r .tile_id)
echo "tile_id=$TILE_ID"

echo "== 3. 流式下载：输出响应头，并记录首字节/整块耗时 =="
# -N 关闭缓冲；-D 保存响应头；%{time_starttransfer} 是首字节时间
curl -sN -D "$WORK/headers.txt" -o "$WORK/out.bin" \
  -w 'time_starttransfer=%{time_starttransfer}s time_total=%{time_total}s size=%{size_download}\n' \
  "$API/tiles/$TILE_ID/download?stream=1" | tee "$WORK/timing.txt"

echo "-- 响应头（上传后立即返回，此时整块尚未传完）--"
grep -iE '^(HTTP/|content-length|x-tile-)' "$WORK/headers.txt"

echo "== 4. 校验完整性 =="
sha256sum "$WORK/out.bin"
cmp "$WORK/tile.bin" "$WORK/out.bin"
echo "OK: 流式下载内容与原件一致"

python3 - "$WORK/timing.txt" <<'PY'
import re, sys
text = open(sys.argv[1]).read()
first = float(re.search(r"time_starttransfer=([\d.]+)", text).group(1))
total = float(re.search(r"time_total=([\d.]+)", text).group(1))
print(f"首字节比整块结束早 {total - first:.2f}s —— 说明首段在整块传完前已可读")
assert first < total, "首字节应早于整块结束"
PY

echo "== 5. 传输完成后的状态 =="
curl -s "$API/tiles/$TILE_ID/status" | jq -c '{state, send_limit, uniq: .receiver.unique_bytes}'
