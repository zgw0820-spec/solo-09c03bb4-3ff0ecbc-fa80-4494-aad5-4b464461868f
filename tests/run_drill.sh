#!/usr/bin/env bash
# 本地（无 Docker）演练：起 mock + web 两个进程，跑黑盒测试后收尾。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PY="$ROOT/.venv/bin/python"
LOGDIR="$ROOT/.run-logs"
mkdir -p "$LOGDIR"

cleanup() {
  [[ -n "${WEB_PID:-}" ]] && kill "$WEB_PID" 2>/dev/null || true
  [[ -n "${MOCK_PID:-}" ]] && kill "$MOCK_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "== 启动 mock (9091) =="
MOCK_QUERY_URL=http://127.0.0.1:9091/query \
  "$PY" -m app.mock >"$LOGDIR/mock.log" 2>&1 &
MOCK_PID=$!

echo "== 启动 web (8080，关闭自动采样避免干扰断言) =="
# 注：T11-T13 调度专项由 test_drill.py 自行拉起 8081 自动采样实例（SAMPLE_INTERVAL=1）
MOCK_QUERY_URL=http://127.0.0.1:9091/query \
MOCK_CONFIG_URL=http://127.0.0.1:9091/config \
DATA_DIR="$ROOT/data" SAMPLE_INTERVAL=0 PORT=8080 \
  "$PY" -m app.web >"$LOGDIR/web.log" 2>&1 &
WEB_PID=$!

"$PY" tests/test_drill.py
