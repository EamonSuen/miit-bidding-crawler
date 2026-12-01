#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# 对已获取 UUID 但未拉取详情的记录进行礼貌补采（默认优先中标信息）
.venv/bin/miit-tenders details --target award --limit 500 "$@"
