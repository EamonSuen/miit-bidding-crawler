#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# 优先采集中标信息（中标候选人公示 / 中标结果公示 / 中标业绩公示）
# 可通过额外参数覆盖，例如：./scripts/01_collect_awards.sh --target candidate_publicity --max-pages 50
.venv/bin/miit-crawler assist --target award --max-pages 30 "$@"
