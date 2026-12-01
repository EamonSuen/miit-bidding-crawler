"""服务端页大小校验：被限制时按服务端实际值继续，而不是退回站点默认。"""

from rich.console import Console

from miit_crawler.collector.browser_collector import BrowserCollector
from miit_crawler.collector.response_router import ParsedResponse


def _collector(limit: int) -> BrowserCollector:
    collector = object.__new__(BrowserCollector)
    collector.list_limit = limit
    collector._list_limit_checked = False
    collector.session_stats = {"list_limit_effective": 0}
    collector.console = Console(record=True)
    return collector


def test_adopts_requested_limit() -> None:
    collector = _collector(500)
    collector._verify_list_limit(ParsedResponse(kind="list", url="u", page_size=500))
    assert collector.list_limit == 500
    assert collector.session_stats["list_limit_effective"] == 500


def test_follows_server_clamp() -> None:
    collector = _collector(500)
    collector._verify_list_limit(ParsedResponse(kind="list", url="u", page_size=200))
    assert collector.list_limit == 200
    assert collector.session_stats["list_limit_effective"] == 200


def test_ignores_missing_page_size() -> None:
    collector = _collector(500)
    collector._verify_list_limit(ParsedResponse(kind="list", url="u", page_size=None))
    assert collector.list_limit == 500
    assert collector._list_limit_checked is False
