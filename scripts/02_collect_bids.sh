#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# 采集招标信息（招标公告 / 资格预审公告 / 招标终止公告）
.venv/bin/miit-crawler assist --target bid --max-pages 30 "$@"
