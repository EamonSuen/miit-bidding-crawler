"""列表分页参数与随页大小自适应的超时、节奏计算。"""

from __future__ import annotations

import json

#: 站点前端默认单页条数
DEFAULT_PAGE_SIZE = 15

#: 客户端允许设置的单页条数上限
MAX_PAGE_SIZE = 1000

#: 触发服务端 5MB JSON 长度上限（StreamConstraintsException）时，大页二分拆分的最小叶分片条数
OVERSIZED_MIN_SPLIT_SIZE = 25

#: 正式列表接口路径片段（用于精准识别列表响应，避免匹配预览 *ListDoor 接口）
LIST_ENDPOINT_PATHS = (
    "/gatewayPublicity/bidPublicityList",
    "/gatewayPublicity/bidBulletinList",
    "/gatewayExpert/getBidInformationList",
)

#: 匹配的正式列表接口路径模式（排除首页预览 *ListDoor 接口，避免其固定 10 条返回值触发页大小降级）
LIST_ENDPOINT_PATTERNS = (
    "**/gatewayPublicity/bidPublicityList",
    "**/gatewayPublicity/bidPublicityList?*",
    "**/gatewayPublicity/bidBulletinList",
    "**/gatewayPublicity/bidBulletinList?*",
    "**/gatewayExpert/getBidInformationList",
    "**/gatewayExpert/getBidInformationList?*",
)


def is_list_endpoint_url(url: str) -> bool:
    """判断 URL 是否属于正式分页列表接口（排除首页预览 *ListDoor）。"""
    path = url.split("?", 1)[0]
    if "listdoor" in path.lower():
        return False
    return any(path.endswith(suffix) for suffix in LIST_ENDPOINT_PATHS)


def is_stream_constraints_error(text: str) -> bool:
    """判断服务端错误响应是否命中 Jackson 5MB 字符串长度上限（StreamConstraintsException）。"""
    if not text:
        return False
    low = text.lower()
    return "streamconstraintsexception" in low or (
        "string length" in low and "exceeds the maximum length" in low
    )


def next_split_page_size(current_size: int) -> int | None:
    """返回 ``current_size`` 的最大真因数（<= 一半），保证拆分后的子页与原记录偏移严格对齐。

    例如：``1000 → 500 → 250 → 125 → 25 → 5 → 1``；``15 → 5 → 1``。
    """
    n = int(current_size or 0)
    if n <= 1:
        return None
    for d in range(n // 2, 0, -1):
        if n % d == 0:
            return d
    return 1


def sub_pages_for_range(
    start_offset: int, end_offset: int, sub_page_size: int
) -> list[int]:
    """将 0-based 记录偏移区间 ``[start_offset, end_offset)`` 换算为 1-based 子页号列表。"""
    if sub_page_size <= 0 or end_offset <= start_offset:
        return []
    first_page = start_offset // sub_page_size + 1
    last_page = (end_offset - 1) // sub_page_size + 1
    return list(range(first_page, last_page + 1))


def apply_list_override(
    post_data: str | None,
    page_size: int,
    *,
    page_num: int | None = None,
) -> str | None:
    """改写列表请求 JSON 体中的 ``limit``（以及可选的 ``page``/``pageNum``）；无需改动时返回 ``None``。"""
    if not post_data or (page_size <= 0 and page_num is None):
        return None
    try:
        payload = json.loads(post_data)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    changed = False
    if page_size > 0 and "limit" in payload and payload.get("limit") != page_size:
        payload["limit"] = page_size
        changed = True
    if page_num is not None and page_num > 0:
        for key in ("page", "pageNum"):
            if key in payload:
                if payload.get(key) != page_num:
                    payload[key] = page_num
                    changed = True
                break
    if not changed:
        return None
    return json.dumps(payload, ensure_ascii=False)


def apply_page_size(post_data: str | None, page_size: int) -> str | None:
    """将列表请求 JSON 体中的 ``limit`` 设为目标每页条数；无需调整时返回 ``None``。"""
    return apply_list_override(post_data, page_size)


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
