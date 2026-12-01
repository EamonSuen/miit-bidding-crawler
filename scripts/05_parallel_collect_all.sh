#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# [实验性脚本] 三窗口分栏目并行全量采集（每个窗口使用独立浏览器目录并错位平铺）
# 注意：实测工信部站点在同 IP 多窗口并发请求与验证时容易出现服务端验证冲突，
# 日常使用推荐改为单窗口两步解耦模式（assist --list-only + details），详见 README.md。
# 窗口 1：中标候选人公示（自动从断点页续采）
# 窗口 2：中标结果公示 -> 中标业绩公示
# 窗口 3：招标公告 -> 资格预审公告 -> 招标终止公告
# 按 Ctrl+C 将同时安全终止三个采集窗口并保留断点

cleanup() {
  echo ""
  echo "正在安全停止 3 个采集窗口..."
  kill "${PID1:-}" "${PID2:-}" "${PID3:-}" 2>/dev/null || true
  wait 2>/dev/null || true
}
trap cleanup INT TERM

PYTHONUNBUFFERED=1 .venv/bin/miit-crawler assist \
  --target candidate_publicity --max-pages 0 \
  --profile-name w1-cand --window-pos 20,40 --window-size 920,820 \
  > logs/w1_cand.log 2>&1 &
PID1=$!

PYTHONUNBUFFERED=1 .venv/bin/miit-crawler assist \
  --target result_publicity,performance_publicity --max-pages 0 \
  --profile-name w2-res --window-pos 340,80 --window-size 920,820 \
  > logs/w2_res.log 2>&1 &
PID2=$!

PYTHONUNBUFFERED=1 .venv/bin/miit-crawler assist \
  --target bid --max-pages 0 \
  --profile-name w3-bid --window-pos 660,120 --window-size 920,820 \
  > logs/w3_bid.log 2>&1 &
PID3=$!

echo "已启动 3 个并行采集窗口："
echo "  [窗口1 PID=$PID1] 中标候选人公示 (日志: logs/w1_cand.log)"
echo "  [窗口2 PID=$PID2] 中标结果公示 + 中标业绩公示 (日志: logs/w2_res.log)"
echo "  [窗口3 PID=$PID3] 招标公告 + 资格预审 + 招标终止 (日志: logs/w3_bid.log)"
echo "随时按 Ctrl+C 可安全暂停并保留断点。"
wait
