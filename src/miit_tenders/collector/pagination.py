"""列表分页参数与随页大小自适应的超时、节奏计算。"""

from __future__ import annotations

import json

#: 站点前端默认单页条数
DEFAULT_PAGE_SIZE = 15

#: 客户端允许设置的单页条数上限
MAX_PAGE_SIZE = 1000

#: 匹配的列表接口路径模式（覆盖招中标列表与滚动列表接口）
LIST_ENDPOINT_PATTERNS = (
    "**/gatewayPublicity/*List**",
    "**/gatewayPublicity/publicityScroll**",
)


def apply_page_size(post_data: str | None, page_size: int) -> str | None:
    """将列表请求 JSON 体中的 ``limit`` 设为目标每页条数；无需调整时返回 ``None``。"""
    if not post_data or page_size <= 0:
        return None
    try:
        payload = json.loads(post_data)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict) or "limit" not in payload:
        return None
    if payload.get("limit") == page_size:
        return None
    payload["limit"] = page_size
    return json.dumps(payload, ensure_ascii=False)


def list_load_timeout(page_size: int) -> float:
    """按单页条数动态计算列表接口等待超时（秒）。

    大页响应体积与服务端查询耗时线性增长；该超时仅作上限保护，响应一旦到达即立刻返回。
    """
    eff = max(int(page_size or DEFAULT_PAGE_SIZE), DEFAULT_PAGE_SIZE)
    if eff <= DEFAULT_PAGE_SIZE:
        return 8.0
    return min(45.0, round(8.0 + (eff / 100.0) * 2.5, 2))


def dom_ready_timeout_ms(page_size: int) -> int:
    """按单页条数动态计算分页控件可见等待超时（毫秒），防止大页 DOM 渲染阻塞误判。"""
    eff = max(int(page_size or DEFAULT_PAGE_SIZE), DEFAULT_PAGE_SIZE)
    if eff <= 50:
        return 3_000
    return min(10_000, 3_000 + eff * 5)


def transition_wait_timeout(page_size: int) -> float:
    """翻页或跳页后等待滑块弹窗/列表响应出现的时间窗口（秒）。"""
    eff = max(int(page_size or DEFAULT_PAGE_SIZE), DEFAULT_PAGE_SIZE)
    if eff <= DEFAULT_PAGE_SIZE:
        return 2.5
    return min(8.0, round(2.5 + eff / 200.0, 2))


def list_only_page_delay(
    page_size: int, base_min: float, base_max: float
) -> tuple[float, float]:
    """按单页条数平滑放宽翻页停顿区间，让大页 DOM 渲染与服务端查询保持平稳节奏。"""
    eff = max(int(page_size or DEFAULT_PAGE_SIZE), DEFAULT_PAGE_SIZE)
    if eff <= 50:
        return base_min, max(base_min, base_max)
    extra = min(0.8, (eff - 50) / 1200.0)
    low = round(base_min + extra, 3)
    high = round(max(base_min, base_max) + extra, 3)
    return low, high
