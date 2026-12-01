#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# 清洗所有已采集的原始公告数据并导出 SQLite / CSV / Parquet / Excel
.venv/bin/miit-tenders clean "$@"
