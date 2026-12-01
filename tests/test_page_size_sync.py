"""服务端页大小同步与大页末页判定单元测试。"""

from rich.console import Console

from miit_tenders.collector.browser_collector import BrowserCollector
from miit_tenders.collector.response_router import ParsedResponse


def _collector(page_size: int) -> BrowserCollector:
    collector = object.__new__(BrowserCollector)
    collector.page_size = page_size
    collector._page_size_synced = False
    collector.session_stats = {"effective_page_size": 0}
    collector.console = Console(record=True)
    return collector


def test_adopts_requested_page_size() -> None:
    collector = _collector(500)
    collector._sync_server_page_size(ParsedResponse(kind="list", url="u", page_size=500))
    assert collector.page_size == 500
    assert collector.session_stats["effective_page_size"] == 500


def test_follows_server_clamp() -> None:
    collector = _collector(500)
    collector._sync_server_page_size(ParsedResponse(kind="list", url="u", page_size=200))
    assert collector.page_size == 200
    assert collector.session_stats["effective_page_size"] == 200


def test_ignores_missing_page_size() -> None:
    collector = _collector(500)
    collector._sync_server_page_size(ParsedResponse(kind="list", url="u", page_size=None))
    assert collector.page_size == 500
    assert collector._page_size_synced is False


def test_click_next_page_stops_at_server_total_pages() -> None:
    """大页模式下前端不会禁用下一页按钮，应在超过服务端总页数时直接返回 end。"""
    collector = _collector(1000)
    # 传入 None 作为 page：若试图访问 DOM 会立刻抛错，证明已提前截断
    assert collector._click_next_page(None, 121, "中标候选人公示", remote_total_pages=120) == "end"
