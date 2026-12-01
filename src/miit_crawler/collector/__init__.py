"""合规有头浏览器采集子包（遇滑块验证自动暂停交由人工完成）。"""

from .browser_collector import BrowserCollector
from .captcha_guard import CaptchaGuard
from .response_router import ParsedResponse, ResponseRouter

__all__ = ["BrowserCollector", "CaptchaGuard", "ParsedResponse", "ResponseRouter"]
