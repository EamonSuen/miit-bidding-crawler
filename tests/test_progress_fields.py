"""进度字段单元测试：真实页码与剩余页数应跟随最近一次列表响应。"""

from miit_tenders.collector.browser_collector import BrowserCollector
from miit_tenders.collector.response_router import ParsedResponse


def _collector_with(total_pages: int | None) -> BrowserCollector:
    collector = object.__new__(BrowserCollector)
    collector.last_list_event = (
        ParsedResponse(kind="list", url="u", total_pages=total_pages)
        if total_pages is not None
        else None
    )
    return collector


def test_fields_use_server_total_pages() -> None:
    fields = _collector_with(1200)._page_progress_fields(97)
    assert fields == {"page_pos": "第 97/1200 页", "remain": "剩 1104 页"}


def test_fields_without_server_total_pages() -> None:
    assert _collector_with(None)._page_progress_fields(5) == {
        "page_pos": "第 5 页",
        "remain": "剩 ? 页",
    }


def test_last_page_remaining_is_one() -> None:
    assert _collector_with(1200)._page_progress_fields(1200)["remain"] == "剩 1 页"
