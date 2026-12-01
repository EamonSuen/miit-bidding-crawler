"""列表请求单页条数改写。

站点前端把列表请求体的 ``limit`` 固定为 15，本模块仅调整这一个分页参数，
以便用更少的请求覆盖同样的数据量。它不解析、不操作、也不影响任何人机验证：
每个列表请求仍会照常触发滑块，仍需人工完成。
"""

from __future__ import annotations

import json

#: 站点前端固定值，作为未改写时的参照
DEFAULT_SITE_LIMIT = 15

#: 允许请求的上限；实际能用多大由服务端决定，这里只做客户端保护
MAX_LIST_LIMIT = 1000

#: 会被改写的列表接口（与 config/categories.yaml 中 ignore 段保持同步）
LIST_LIMIT_URL_PATTERNS = (
    "**/gatewayPublicity/*List**",
    "**/gatewayPublicity/publicityScroll**",
)


def rewrite_limit_body(post_data: str | None, limit: int) -> str | None:
    """把列表请求体中的 ``limit`` 改写为目标值；无需改写时返回 ``None``。

    仅处理 JSON 对象请求体，其余形态一律原样放行，避免误伤其他接口。
    """
    if not post_data or limit <= 0:
        return None
    try:
        payload = json.loads(post_data)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict) or "limit" not in payload:
        return None
    if payload.get("limit") == limit:
        return None
    payload["limit"] = limit
    return json.dumps(payload, ensure_ascii=False)
