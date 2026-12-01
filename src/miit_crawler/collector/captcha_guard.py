"""人工滑块验证守护模块：仅做被动检测与等待，绝不自动操作或绕过验证码。"""

from __future__ import annotations

import sys
import time
from typing import TYPE_CHECKING, Callable

from rich.console import Console
from rich.panel import Panel

from miit_crawler.config import RateLimitConfig

if TYPE_CHECKING:
    from playwright.sync_api import Page

CAPTCHA_MODAL_TEXT = "请拖动滑块完成拼图"


class CaptchaGuard:
    """检测人机滑块弹窗并暂停执行，等待用户在可见浏览器中手动完成验证。"""

    def __init__(self, rate_limit: RateLimitConfig, console: Console | None = None) -> None:
        self.rate_limit = rate_limit
        self.console = console or Console()
        self.captcha_triggered_flag = False
        self._shown_full_banner = False
        self.status_callback: Callable[[str], None] | None = None

    def mark_captcha_requested(self) -> None:
        self.captcha_triggered_flag = True

    def is_captcha_visible(self, page: Page) -> bool:
        try:
            # 仅做只读可见性检测，不点击、不拖动、不修改任何验证码 DOM
            locator = page.locator(f"text={CAPTCHA_MODAL_TEXT}").first
            return locator.is_visible(timeout=120)
        except Exception:
            return False

    def wait_for_human(self, page: Page, context_label: str = "") -> bool:
        """如果当前存在滑块验证码弹窗，暂停并提示用户手动滑块，直至验证完成。

        返回 True 表示本次确实经历并完成了人工验证；False 表示未出现验证码。
        """
        # 给前端留极短暂渲染窗口，确认刚触发的 slideCaptcha 是否已弹出模态框
        if self.captcha_triggered_flag and not self.is_captcha_visible(page):
            time.sleep(0.25)

        if not self.is_captcha_visible(page):
            self.captcha_triggered_flag = False
            return False

        # 轻响终端提示音，提醒用户切换到浏览器完成拼图
        sys.stdout.write("\a")
        sys.stdout.flush()

        if not self._shown_full_banner:
            self._shown_full_banner = True
            hint = f"当前环节：{context_label}\n" if context_label else ""
            self.console.print(
                Panel(
                    f"{hint}检测到目标站点弹出「{CAPTCHA_MODAL_TEXT}」人机验证。\n"
                    "脚本已自动暂停（本工具不包含任何验证码破解或绕过逻辑）。\n"
                    "[bold yellow]请在弹出的 Chrome 浏览器窗口中手动拖动滑块完成验证[/bold yellow]，"
                    "完成后脚本将自动继续（后续翻页将直接在进度条提示，不再重复刷屏）。",
                    title="等待人工完成滑块验证",
                    border_style="yellow",
                )
            )
        elif self.status_callback is not None:
            self.status_callback("[bold yellow]⏳ 请手动划滑块...[/bold yellow]")
        else:
            label = f"（{context_label}）" if context_label else ""
            self.console.print(f"[yellow]⏳ 请在 Chrome 中手动划滑块{label}...[/yellow]")

        deadline = time.monotonic() + self.rate_limit.captcha_wait_timeout
        while time.monotonic() < deadline:
            if not self.is_captcha_visible(page):
                self.captcha_triggered_flag = False
                # 极短缓冲，随后由事件驱动的 _wait_for_list_loaded 精确等待接口落地
                time.sleep(0.15)
                if self.status_callback is not None:
                    self.status_callback("[green]✓ 验证通过，拉取中[/green]")
                elif not self._shown_full_banner:
                    self.console.print("[green]✓ 检测到验证弹窗已关闭，继续执行。[/green]")
                return True
            time.sleep(self.rate_limit.captcha_poll_interval)

        raise TimeoutError(
            f"等待人工完成滑块验证超时（超过 {self.rate_limit.captcha_wait_timeout} 秒）。"
        )
