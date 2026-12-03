"""Playwright 有头浏览器采集器：支持 watch / assist / details 三种采集模式。"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import socket
import time
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.table import Table

from miit_tenders.config import AppConfig, SubtypeSpec
from miit_tenders.models import RawDetailRecord, utc_now_iso
from miit_tenders.storage import RawStore, StateDB
from miit_tenders.storage.state_db import compute_filter_hash

from .captcha_guard import CaptchaGuard
from .pagination import (
    DEFAULT_PAGE_SIZE,
    LIST_ENDPOINT_PATTERNS,
    MAX_PAGE_SIZE,
    OVERSIZED_MIN_SPLIT_SIZE,
    apply_list_override,
    apply_page_size,
    dom_ready_timeout_ms,
    is_list_endpoint_url,
    is_stream_constraints_error,
    list_load_timeout,
    list_only_page_delay,
    next_split_page_size,
    sub_pages_for_range,
    transition_wait_timeout,
)
from .response_router import ParsedResponse, ResponseRouter, _normalize_short_date

logger = logging.getLogger(__name__)


class BrowserCollector:
    """工信部通信工程招投标平台有头浏览器采集器。

    滑块验证环节均在可见浏览器中手动完成，采集器负责：
    1. 被动监听同源 JSON 响应并无损落盘；
    2. 列表翻页、全文同步拉取与页面异常自动恢复；
    3. 记录 SQLite 断点状态，支持随时 Ctrl+C 中断与续采。
    """

    def __init__(
        self,
        config: AppConfig,
        *,
        console: Console | None = None,
        browser_channel: str = "chrome",
        profile_name: str = "default",
        window_position: tuple[int, int] | None = None,
        window_size: tuple[int, int] = (960, 820),
        page_size: int = 0,
        proxy: str | None = None,
        worker_label: str = "",
        headless: bool = False,
    ) -> None:
        self.config = config
        self.config.ensure_dirs()
        self.console = console or Console()
        self.browser_channel = browser_channel
        self.profile_name = profile_name.strip() or "default"
        self.window_position = window_position
        self.window_size = window_size
        # 出口代理：socks5://127.0.0.1:21000 或 http://127.0.0.1:21100
        self.proxy = proxy or ""
        self.worker_label = worker_label.strip()
        self.headless = bool(headless)
        # 列表单页条数；0 表示保持站点默认 15 条
        if page_size > MAX_PAGE_SIZE:
            self.console.print(
                f"[yellow]单页条数已限制为上限 {MAX_PAGE_SIZE} 条。[/yellow]"
            )
        self.page_size = max(0, min(page_size, MAX_PAGE_SIZE))
        self._page_size_synced = False
        # 超限拆页恢复时的临时请求改写 (page_num, limit)；正常翻页时为 None
        self._route_list_override: tuple[int | None, int] | None = None
        self._oversized_seq: int = 0
        self._last_oversized_error: dict[str, Any] | None = None
        self.raw_store = RawStore(config.raw_dir)
        self.state_db = StateDB(config.state_db_path)
        self.router = ResponseRouter(config)
        self.captcha_guard = CaptchaGuard(config.rate_limit, console=self.console)

        # 运行期上下文（由 UI 导航或 DOM 检测更新）
        self.active_category: str = ""
        self.active_subtype: str = ""
        self.current_filter_hash: str = "default"
        self.last_list_event: ParsedResponse | None = None
        self.last_detail_record: RawDetailRecord | None = None
        self.last_detail_path: Path | None = None
        self.last_related_items: list[dict[str, Any]] = []
        self.pending_click_title: str = ""
        self.pending_click_date: str = ""
        self._quiet_detail_log: bool = False
        self._active_progress: Progress | None = None
        self._active_list_latest_date: str = ""
        # 进程内接口缓存，避免每页列表或每条公告重复读写 learned_endpoints 争抢 WAL 锁
        self._resolved_detail_endpoints: dict[str, str] = {}
        self._recorded_detail_endpoints: dict[str, str] = {}
        self._recorded_list_endpoints: dict[str, str] = {}
        self._subtype_list_pages: dict[tuple[str, str], int] = {}
        # 记录最近一次正式列表接口真实归属与整页重载序号，避免纯 DOM 样式误判“页面已刷新”
        self._nav_reset_seq: int = 0
        self._confirmed_list_pair: tuple[str, str] | None = None
        self._confirmed_list_nav_seq: int = -1

        # 本次会话统计
        self.session_stats = {
            "list_pages": 0,
            "new_items": 0,
            "details_saved": 0,
            "related_saved": 0,
            "captchas_waited": 0,
            "effective_page_size": 0,
        }

    @property
    def claim_owner(self) -> str:
        """全文补采任务领取者标识：主机:进程:工作进程标签。"""
        host = socket.gethostname().split(".")[0]
        suffix = self.worker_label or self.profile_name or "w0"
        return f"{host}:{os.getpid()}:{suffix}"

    def close(self) -> None:
        self.state_db.close()

    def __enter__(self) -> BrowserCollector:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # ------------------------------------------------------------------
    # 浏览器启动与被动响应监听
    # ------------------------------------------------------------------
    def _launch_context(self, playwright: Any) -> Any:
        profile_dir = (
            self.config.browser_profile_dir
            if self.profile_name == "default"
            else (self.config.browser_profile_dir / self.profile_name)
        )
        profile_dir.mkdir(parents=True, exist_ok=True)
        win_w, win_h = self.window_size
        chrome_args = [f"--window-size={win_w},{win_h}"]
        if self.window_position is not None:
            pos_x, pos_y = self.window_position
            chrome_args.append(f"--window-position={pos_x},{pos_y}")

        launch_kwargs: dict[str, Any] = {
            "user_data_dir": str(profile_dir),
            "headless": self.headless,
            "viewport": {"width": max(860, win_w - 20), "height": max(680, win_h - 100)},
            "locale": "zh-CN",
            "args": chrome_args,
        }
        if self.proxy:
            launch_kwargs["proxy"] = {"server": self.proxy}
        if self.browser_channel and self.browser_channel != "chromium":
            try:
                return playwright.chromium.launch_persistent_context(
                    channel=self.browser_channel, **launch_kwargs
                )
            except Exception as exc:
                self.console.print(
                    f"[yellow]未能启动 {self.browser_channel} 浏览器（{exc}），已改用内置 Chromium。[/yellow]"
                )
        return playwright.chromium.launch_persistent_context(**launch_kwargs)

    # ------------------------------------------------------------------
    # 列表单页条数设置
    # ------------------------------------------------------------------
    def _setup_page_size_route(self, context: Any) -> None:
        """在上下文级别挂载列表请求路由（支持自定义单页条数与 5MB 超限自动拆页恢复）。"""
        for pattern in LIST_ENDPOINT_PATTERNS:
            context.route(pattern, self._handle_list_route)
        if self.page_size > 0:
            self.console.print(
                f"[cyan]已设置每页 {self.page_size} 条（默认 {DEFAULT_PAGE_SIZE} 条），"
                "首屏加载后将以服务端实际返回为准。[/cyan]"
            )

    def _handle_list_route(self, route: Any) -> None:
        updated_body = None
        headers = None
        override = self._route_list_override
        if override is not None:
            target_page, target_limit = override
        else:
            target_page, target_limit = None, self.page_size
        if target_limit > 0 or target_page is not None:
            try:
                request = route.request
                updated_body = apply_list_override(
                    request.post_data, target_limit, page_num=target_page
                )
                if updated_body is not None:
                    # 请求体长度变化时避免沿用旧的 content-length
                    headers = {
                        k: v
                        for k, v in request.headers.items()
                        if k.lower() != "content-length"
                    }
            except Exception:
                updated_body = None
        if updated_body is None:
            route.continue_()
        else:
            route.continue_(post_data=updated_body, headers=headers)

    def _sync_server_page_size(self, parsed: ParsedResponse) -> None:
        """以服务端返回的 pageSize 为准：采纳则沿用，受限时按服务端实际值继续。"""
        if getattr(self, "_route_list_override", None) is not None:
            return
        if self.page_size <= 0 or self._page_size_synced:
            return
        if not parsed.page_size or parsed.page_size <= 0:
            return
        self._page_size_synced = True
        requested = self.page_size
        actual = parsed.page_size
        self.session_stats["effective_page_size"] = actual
        if actual >= requested:
            self.console.print(f"[green]已生效：当前每页 {actual} 条。[/green]")
            return
        # 服务端返回了更小的页大小：同步为实际值，后续页码换算与超时随之自适应
        self.page_size = actual
        self.console.print(
            f"[yellow]服务端返回每页 {actual} 条（请求 {requested} 条），"
            f"将按 {actual} 条/页继续。[/yellow]"
        )

    def _record_oversized_list_error(
        self,
        url: str,
        detail: str,
        *,
        request_body: Any = None,
    ) -> None:
        """捕获列表接口 5MB JSON 超限（StreamConstraintsException），立刻通知主循环拆页恢复。"""
        req_page: int | None = None
        req_limit: int | None = None
        if isinstance(request_body, dict):
            for key in ("page", "pageNum"):
                val = request_body.get(key)
                if val is not None:
                    try:
                        req_page = int(val)
                        break
                    except (TypeError, ValueError):
                        pass
            val_limit = request_body.get("limit")
            if val_limit is not None:
                try:
                    req_limit = int(val_limit)
                except (TypeError, ValueError):
                    pass
        if req_limit is None or req_limit <= 0:
            override = self._route_list_override
            req_limit = (
                override[1]
                if (override is not None and override[1] > 0)
                else self._effective_page_size()
            )
        self._oversized_seq += 1
        self._last_oversized_error = {
            "seq": self._oversized_seq,
            "url": url,
            "page_num": req_page,
            "page_size": req_limit,
            "detail": detail.strip()[:200],
        }
        out_console = (
            self._active_progress.console
            if self._active_progress is not None
            else self.console
        )
        pg_hint = f"第 {req_page} 页" if req_page else "当前页"
        out_console.print(
            f"[yellow]⚠ {pg_hint}（{req_limit} 条/页）触发服务端 5MB JSON 长度上限"
            f"（StreamConstraintsException），即将自动缩小页大小拆分采集…[/yellow]"
        )

    def _attach_response_listener(self, page: Any) -> None:
        def on_response(response: Any) -> None:
            url = response.url
            if self.config.base_url not in url:
                return

            is_list_ep = is_list_endpoint_url(url)
            request_body: Any = None
            try:
                post_data = response.request.post_data
                if post_data:
                    try:
                        request_body = json.loads(post_data)
                    except json.JSONDecodeError:
                        request_body = post_data
            except Exception:
                request_body = None

            if response.status != 200:
                if is_list_ep and "/gateway/list" in page.url:
                    try:
                        err_text = response.text()
                    except Exception:
                        err_text = ""
                    if is_stream_constraints_error(err_text):
                        self._record_oversized_list_error(
                            url, err_text, request_body=request_body
                        )
                return

            content_type = (response.headers.get("content-type") or "").lower()
            if "json" not in content_type and "text/plain" not in content_type:
                return

            try:
                payload = response.json()
            except Exception:
                return

            if (
                is_list_ep
                and "/gateway/list" in page.url
                and isinstance(payload, dict)
                and payload.get("code") not in (0, None)
            ):
                msg = str(payload.get("msg") or payload.get("message") or "")
                if is_stream_constraints_error(msg):
                    self._record_oversized_list_error(
                        url, msg, request_body=request_body
                    )
                    return

            parsed = self.router.classify_and_parse(
                url=url,
                payload=payload,
                request_body=request_body,
                active_category=self.active_category,
                active_subtype=self.active_subtype,
                active_page_url=page.url,
                fallback_title=self.pending_click_title,
                fallback_publish_date=self.pending_click_date,
            )
            # 在门户首页 (#/gateway) 的预览列表不写入正式分页断点
            if parsed.kind == "list" and "/gateway/list" not in page.url:
                return
            if parsed.kind == "list":
                self._sync_server_page_size(parsed)
            self._handle_parsed_response(parsed, request_body=request_body)

        page.on("response", on_response)

        def on_dom_loaded(*_args: Any) -> None:
            self._nav_reset_seq += 1

        try:
            page.on("domcontentloaded", on_dom_loaded)
        except Exception:
            pass

    def _handle_parsed_response(
        self, parsed: ParsedResponse, *, request_body: Any = None
    ) -> None:
        if parsed.kind == "captcha":
            self.captcha_guard.mark_captcha_requested()
            return

        if parsed.kind == "dictionary":
            self.raw_store.save_dictionary(
                parsed.dictionary_name, parsed.url, parsed.raw_payload
            )
            return

        if parsed.kind == "list":
            pair = (parsed.category, parsed.subtype)
            self._subtype_list_pages[pair] = self._subtype_list_pages.get(pair, 0) + 1
            self._confirmed_list_pair = pair
            self._confirmed_list_nav_seq = self._nav_reset_seq
            matches_active = (
                not self.active_subtype
                or (
                    parsed.category == self.active_category
                    and parsed.subtype == self.active_subtype
                )
            )
            if matches_active:
                self.last_list_event = parsed
            self.raw_store.append_list_page(
                category=parsed.category,
                subtype=parsed.subtype,
                request_url=parsed.url,
                request_body=request_body,
                page_num=parsed.page_num,
                total_count=parsed.total_count,
                total_pages=parsed.total_pages,
                response_json=parsed.raw_payload,
            )
            new_cnt, _ = self.state_db.upsert_list_items(parsed.list_items)
            if parsed.page_num is not None:
                self.state_db.record_list_page(
                    category=parsed.category,
                    subtype=parsed.subtype,
                    page_num=parsed.page_num,
                    total_count=parsed.total_count,
                    total_pages=parsed.total_pages,
                    item_count=len(parsed.list_items),
                    request_url=parsed.url,
                    request_body=request_body,
                    filter_hash=self.current_filter_hash,
                )
            if (
                parsed.subtype
                and parsed.subtype != "unknown"
                and self._recorded_list_endpoints.get(parsed.subtype) != parsed.url
            ):
                self.state_db.record_learned_endpoint(
                    subtype=parsed.subtype,
                    list_endpoint=parsed.url,
                    sample_request_json=request_body,
                )
                self._recorded_list_endpoints[parsed.subtype] = parsed.url
            self.session_stats["list_pages"] += 1
            self.session_stats["new_items"] += new_cnt
            dates = [it.publish_date for it in parsed.list_items if it.publish_date]
            if dates:
                date_span = dates[0] if dates[0] == dates[-1] else f"{dates[0]}~{dates[-1]}"
                if matches_active:
                    self._active_list_latest_date = dates[-1]
            else:
                date_span = "----"
            first_title = (parsed.list_items[0].title if parsed.list_items else "")[:40]
            done_cnt, pending_cnt = self.state_db.count_details_progress(
                [(parsed.category, parsed.subtype)]
            )
            indexed_total = done_cnt + pending_cnt
            out_console = (
                self._active_progress.console
                if self._active_progress is not None
                else self.console
            )
            out_console.print(
                f"[green]✓[/green] [bold cyan]第 {parsed.page_num or '?'} 页[/bold cyan] "
                f"| [dim]{date_span}[/dim] "
                f"| 本页 {len(parsed.list_items)} 条 ([green]+{new_cnt}[/green]) "
                f"| 累计 {indexed_total:,} 条"
                + (f" | {first_title}" if first_title else "")
            )
            return

        if parsed.kind == "detail" and parsed.detail_record is not None:
            rec = parsed.detail_record
            # 仅在关键元信息缺失时回查状态库，减少热路径冗余读取
            if (
                not rec.title
                or not rec.publish_date
                or rec.category == "unknown"
                or rec.subtype == "unknown"
            ):
                meta = self.state_db.get_announcement_meta(
                    rec.uuid,
                    category=rec.category if rec.category != "unknown" else None,
                    subtype=rec.subtype if rec.subtype != "unknown" else None,
                )
                if meta:
                    if not rec.title:
                        rec.title = str(meta.get("title") or "")
                    if not rec.publish_date:
                        rec.publish_date = _normalize_short_date(
                            str(meta.get("publish_date") or "")
                        )
                    if rec.category == "unknown" and meta.get("category"):
                        rec.category = str(meta["category"])
                    if rec.subtype == "unknown" and meta.get("subtype"):
                        rec.subtype = str(meta["subtype"])

            saved_path = self.raw_store.save_detail(rec)
            self.last_detail_record = rec
            self.last_detail_path = saved_path
            endpoint_base = rec.source_url.split("?", 1)[0]
            self.state_db.mark_detail_fetched(
                uuid=rec.uuid,
                category=rec.category,
                subtype=rec.subtype,
                detail_file_path=str(saved_path.relative_to(self.config.root_dir)),
                title=rec.title,
                publish_date=rec.publish_date,
                bid_id=rec.bid_id,
                bid_package_id=rec.bid_package_id,
                detail_endpoint=endpoint_base,
            )
            if (
                rec.subtype
                and rec.subtype != "unknown"
                and endpoint_base
                and self._recorded_detail_endpoints.get(rec.subtype) != endpoint_base
            ):
                self.state_db.record_learned_endpoint(
                    subtype=rec.subtype,
                    detail_endpoint=endpoint_base,
                )
                self._recorded_detail_endpoints[rec.subtype] = endpoint_base
                self._resolved_detail_endpoints[rec.subtype] = endpoint_base
            self.session_stats["details_saved"] += 1
            if not self._quiet_detail_log:
                out_console = (
                    self._active_progress.console
                    if self._active_progress is not None
                    else self.console
                )
                out_console.print(
                    f"  [green]↳ 详情[/green] [dim]{rec.publish_date or '----'}[/dim] | {rec.title or rec.uuid}"
                )
            return

        if parsed.kind == "related" and parsed.related_items:
            self.last_related_items.extend(parsed.related_items)
            if self.last_detail_record is not None:
                added = self.state_db.upsert_related_links(
                    self.last_detail_record.uuid, parsed.related_items
                )
                self.last_detail_record.related_announcements.extend(parsed.related_items)
                self.raw_store.save_detail(self.last_detail_record)
                self.session_stats["related_saved"] += added

    # ------------------------------------------------------------------
    # 模式 1：watch（被动监听模式）
    # ------------------------------------------------------------------
    def run_watch(self) -> None:
        """打开真实浏览器，被动捕获用户浏览、翻页和点击的所有列表/详情响应。"""
        from playwright.sync_api import sync_playwright

        self.console.print(
            Panel(
                "已进入 [bold]被动监听模式（watch）[/bold]。\n"
                "1. 在浏览器中自由切换栏目、翻页或查看公告详情，响应数据会自动保存至 data/raw/ 与状态库；\n"
                "2. 遇到滑块验证直接手动完成即可；\n"
                "3. 按 [bold]Ctrl+C[/bold] 或关闭浏览器窗口即可安全退出并保留进度。",
                title="被动监听模式",
                border_style="blue",
            )
        )

        with sync_playwright() as pw:
            context = self._launch_context(pw)
            page = context.pages[0] if context.pages else context.new_page()
            self._attach_response_listener(page)
            page.goto(self.config.list_url, wait_until="domcontentloaded", timeout=60_000)

            try:
                while not page.is_closed():
                    self._sync_active_ui_context(page)
                    time.sleep(0.8)
            except KeyboardInterrupt:
                self.console.print("\n[yellow]正在保存进度并退出...[/yellow]")
            finally:
                try:
                    context.close()
                except Exception:
                    pass
        self._print_session_summary()

    # ------------------------------------------------------------------
    # 模式 2：assist（半自动引导采集模式）
    # ------------------------------------------------------------------
    def run_assist(
        self,
        *,
        target: str = "award",
        start_date: str = "",
        end_date: str = "",
        start_page: int = 1,
        max_pages: int = 20,
        resume: bool = True,
        fetch_details: bool = True,
        all_validity: bool = False,
    ) -> None:
        """引导打开目标栏目，遇滑块自动暂停等人工验证，每页加载后自动采集详情。"""
        from playwright.sync_api import sync_playwright

        specs = self.config.list_target_subtypes(target)
        filters = {
            "start_date": start_date,
            "end_date": end_date,
            "all_validity": all_validity,
        }
        self.current_filter_hash = compute_filter_hash(filters)

        pages_label = "不限（采至末页）" if max_pages <= 0 else f"{max_pages} 页"
        date_range = (
            f"{start_date or '不限'} ～ {end_date or '不限'}"
            if (start_date or end_date)
            else "不限"
        )
        mode_label = "列表 + 详情" if fetch_details else "仅列表索引"
        panel_title = (
            f"列表索引采集 [{self.profile_name}]"
            if not fetch_details
            else f"公告采集 [{self.profile_name}]"
        )
        self.console.print(
            Panel(
                f"采集目标：[bold]{'、'.join(s.label for s in specs)}[/bold]（{target}）\n"
                f"采集模式：{mode_label} | 页数上限：{pages_label} | 日期范围：{date_range}\n"
                f"每页条数：{self._page_size_label()}\n"
                "[dim]提示：出现滑块验证时将自动暂停，完成后继续；按 Ctrl+C 可随时保存断点并退出。[/dim]",
                title=panel_title,
                border_style="green",
            )
        )

        with sync_playwright() as pw:
            context = self._launch_context(pw)
            self._setup_page_size_route(context)
            page = context.pages[0] if context.pages else context.new_page()
            self._attach_response_listener(page)

            try:
                first_cat = specs[0].category if specs else "award"
                self._open_list_gateway(page, preferred_category=first_cat)
                for spec in specs:
                    self._collect_subtype(
                        page,
                        spec,
                        start_date=start_date,
                        end_date=end_date,
                        start_page=start_page,
                        max_pages=max_pages,
                        resume=resume,
                        fetch_details=fetch_details,
                        all_validity=all_validity,
                    )
            except KeyboardInterrupt:
                self.console.print("\n[yellow]已暂停采集并保存当前断点，下次运行将自动续采。[/yellow]")
            except Exception as exc:
                if "closed" in str(exc).lower() or page.is_closed():
                    self.console.print(
                        "\n[yellow]浏览器窗口已关闭，当前断点已保存（下次可自动续采）。[/yellow]"
                    )
                else:
                    raise
            finally:
                try:
                    context.close()
                except Exception:
                    pass
        self._print_session_summary()

    # ------------------------------------------------------------------
    # 模式 3：details（详情补采模式）
    # ------------------------------------------------------------------
    def run_details_backfill(
        self,
        *,
        target: str = "award",
        limit: int = 200,
        follow: bool = False,
        poll_interval: float = 5.0,
        concurrency: int = 1,
        delay_min: float = 0.8,
        delay_max: float = 1.2,
        retry_skipped: bool = False,
        reconcile: bool = False,
        solo_boost: bool = False,
        pace_scale: float = 1.0,
    ) -> int:
        """全文补采：领取式队列 + 前后重复检查，具体实现在 detail_worker。"""
        from .detail_worker import run_detail_backfill

        return run_detail_backfill(
            self,
            target=target,
            limit=limit,
            follow=follow,
            poll_interval=poll_interval,
            concurrency=concurrency,
            delay_min=delay_min,
            delay_max=delay_max,
            retry_skipped=retry_skipped,
            reconcile=reconcile,
            solo_boost=solo_boost,
            pace_scale=pace_scale,
        )

    # ------------------------------------------------------------------
    # 内部导航与页面采集细节
    # ------------------------------------------------------------------
    def _open_list_gateway(self, page: Any, preferred_category: str = "award") -> None:
        page.goto(self.config.gateway_url, wait_until="domcontentloaded", timeout=60_000)
        # 等待首页渲染出“更多>>”入口（最多 10 秒）
        try:
            page.locator("text=更多>>").first.wait_for(state="visible", timeout=10_000)
        except Exception:
            time.sleep(2.5)

        clicked = False
        if preferred_category == "award":
            try:
                award_more = page.evaluate(
                    """() => {
                        const allMore = Array.from(document.querySelectorAll('a, span, button, div')).filter(
                            el => el.children.length === 0 && (el.innerText || '').trim().includes('更多')
                        );
                        for (const m of allMore) {
                            let p = m.parentElement;
                            for (let d = 0; d < 4 && p; d++) {
                                const txt = (p.innerText || '').replace(/\\s+/g, '');
                                if (txt.includes('中标') && !txt.includes('招标公告')) {
                                    m.click();
                                    return true;
                                }
                                p = p.parentElement;
                            }
                        }
                        return false;
                    }"""
                )
                clicked = bool(award_more)
            except Exception:
                clicked = False

        if not clicked:
            more_link = page.locator("text=更多>>").first
            try:
                if more_link.is_visible(timeout=5_000):
                    more_link.click()
                    clicked = True
            except Exception:
                pass

        if not clicked and "/gateway/list" not in page.url:
            page.goto(self.config.list_url, wait_until="domcontentloaded", timeout=60_000)

        # 冷启动时按当前页大小放宽首屏等待上限，直到验证码弹窗或列表数据出现
        ready_deadline = time.monotonic() + max(
            10.0, list_load_timeout(self._effective_page_size())
        )
        while time.monotonic() < ready_deadline:
            if self.captcha_guard.is_captcha_visible(page) or self.captcha_guard.captcha_triggered_flag:
                break
            if self.session_stats["list_pages"] > 0:
                break
            time.sleep(0.35)

        if self.captcha_guard.wait_for_human(page, "进入公告列表页"):
            self.session_stats["captchas_waited"] += 1
        time.sleep(1.0)

    def _click_sidebar_category(self, page: Any, category: str) -> bool:
        """忽略换行与空白，精准点击左侧主栏目菜单项（避免误点顶部子标签容器）。"""
        keywords = (
            ["中标候选人公示", "中标结果公示"]
            if category == "award"
            else ["招标公告", "资格预审公告"]
        )
        try:
            return bool(
                page.evaluate(
                    """(kws) => {
                        const els = Array.from(document.querySelectorAll('li, div, a, span'));
                        let best = null;
                        let bestKey = null;
                        for (const el of els) {
                            const rect = el.getBoundingClientRect();
                            if (rect.width <= 0 || rect.height <= 0 || rect.left > 420) continue;
                            const txt = (el.innerText || '').replace(/\\s+/g, '');
                            if (!kws.every(k => txt.includes(k))) continue;
                            const hasSlash = txt.includes('/');
                            // 优先匹配左侧菜单带 "/" 的组合项且更靠左、文案最紧凑的节点
                            const key = [
                                hasSlash ? 0 : 1,
                                rect.left <= 280 ? 0 : 1,
                                txt.length,
                                Math.round(rect.left),
                            ];
                            const better = !bestKey || key.some((v, idx) => {
                                if (v !== bestKey[idx]) return v < bestKey[idx];
                                return false;
                            });
                            if (better) {
                                best = el;
                                bestKey = key;
                            }
                        }
                        if (best) {
                            best.click();
                            return true;
                        }
                        return false;
                    }""",
                    keywords,
                )
            )
        except Exception:
            return False

    def _subtab_label_context(self, spec_or_label: SubtypeSpec | str) -> dict[str, Any]:
        """构造顶部子标签定位上下文（目标文案、同大类兄弟标签、其他大类标签）。"""
        if isinstance(spec_or_label, SubtypeSpec):
            spec = spec_or_label
        else:
            spec = self.config.resolve_subtype_by_label(spec_or_label)
        if spec is None:
            label = str(spec_or_label).strip()
            return {
                "targetLabel": label,
                "siblingLabels": [label] if label else [],
                "otherCategoryLabels": [],
            }
        sibling_keys = self.config.category_subtypes.get(spec.category, ())
        sibling_labels = [
            self.config.subtypes[k].label
            for k in sibling_keys
            if k in self.config.subtypes and self.config.subtypes[k].label
        ]
        other_labels = [
            s.label
            for s in self.config.subtypes.values()
            if s.category != spec.category and s.label
        ]
        return {
            "targetLabel": spec.label,
            "siblingLabels": sibling_labels or [spec.label],
            "otherCategoryLabels": other_labels,
        }

    def _inspect_subtab(
        self, page: Any, spec_or_label: SubtypeSpec | str, *, mark_target: bool = False
    ) -> dict[str, Any]:
        """在主内容区顶部子标签栏精确定位目标子标签，避免误命中左侧导航栏或表格正文。"""
        ctx = self._subtab_label_context(spec_or_label)
        ctx["markTarget"] = bool(mark_target)
        try:
            res = page.evaluate(
                """({ targetLabel, siblingLabels, otherCategoryLabels, markTarget }) => {
                    if (markTarget) {
                        document.querySelectorAll('[data-miit-subtab-target]').forEach(
                            el => el.removeAttribute('data-miit-subtab-target')
                        );
                    }
                    const norm = (s) => (s || '').replace(/\\s+/g, '').trim();
                    const isVisible = (el) => {
                        if (!el || el.nodeType !== 1) return false;
                        const rect = el.getBoundingClientRect();
                        if (rect.width <= 0 || rect.height <= 0) return false;
                        const st = window.getComputedStyle(el);
                        if (st.display === 'none' || st.visibility === 'hidden' || Number(st.opacity) === 0) {
                            return false;
                        }
                        return true;
                    };
                    const isBlueColor = (raw) => {
                        const m = (raw || '').match(/rgba?\\((\\d+),\\s*(\\d+),\\s*(\\d+)(?:,\\s*([\\d.]+))?/);
                        if (!m) return false;
                        if (m[4] !== undefined && Number(m[4]) === 0) return false;
                        const r = Number(m[1]), g = Number(m[2]), b = Number(m[3]);
                        return b > 150 && r < 110 && (b - r) > 60;
                    };
                    const hasActiveSignal = (el) => {
                        const selfLabel = norm(el.innerText);
                        const nodes = [el];
                        if (el.parentElement && norm(el.parentElement.innerText) === selfLabel) {
                            nodes.push(el.parentElement);
                        }
                        for (const desc of el.querySelectorAll('*')) {
                            if (norm(desc.innerText) === selfLabel) nodes.push(desc);
                        }
                        for (const node of nodes) {
                            const cls = (node.className || '').toString().toLowerCase();
                            if (
                                cls.includes('active') ||
                                cls.includes('primary') ||
                                cls.includes('checked') ||
                                cls.includes('selected') ||
                                cls.includes('current') ||
                                node.getAttribute('aria-selected') === 'true'
                            ) {
                                return { active: true, kind: 'class' };
                            }
                            const st = window.getComputedStyle(node);
                            if (isBlueColor(st.backgroundColor)) {
                                return { active: true, kind: 'bg' };
                            }
                            if (isBlueColor(st.borderBottomColor) && parseFloat(st.borderBottomWidth || '0') >= 1.5) {
                                return { active: true, kind: 'border' };
                            }
                        }
                        return { active: false, kind: '' };
                    };
                    const hasBlueText = (el) => {
                        const selfLabel = norm(el.innerText);
                        if (isBlueColor(window.getComputedStyle(el).color)) return true;
                        for (const desc of el.querySelectorAll('*')) {
                            if (norm(desc.innerText) === selfLabel && isBlueColor(window.getComputedStyle(desc).color)) {
                                return true;
                            }
                        }
                        return false;
                    };

                    // 1. 收集所有非表格、非下拉项、且完整文本等于 targetLabel 的可见节点
                    const rawNodes = Array.from(
                        document.querySelectorAll('button, a, li, span, div, p, [role="tab"]')
                    ).filter(el => {
                        if (!isVisible(el)) return false;
                        if (el.closest('table, tbody, thead, tr, td, select, .el-select-dropdown, .el-picker-panel')) {
                            return false;
                        }
                        return norm(el.innerText) === targetLabel;
                    });

                    // 2. 向上合并至同文案最外层可点击/带样式容器（如 <button><span>招标终止公告</span></button>）
                    const seen = new Set();
                    const candidates = [];
                    for (const node of rawNodes) {
                        let cur = node;
                        for (let depth = 0; depth < 3 && cur.parentElement; depth++) {
                            const p = cur.parentElement;
                            if (norm(p.innerText) === targetLabel && isVisible(p)) {
                                cur = p;
                            } else {
                                break;
                            }
                        }
                        if (!seen.has(cur)) {
                            seen.add(cur);
                            candidates.push(cur);
                        }
                    }

                    const siblingSet = new Set(siblingLabels || [targetLabel]);
                    const otherList = otherCategoryLabels || [];

                    let best = null;
                    let bestScore = -Infinity;
                    let bestContainer = null;

                    for (const el of candidates) {
                        // 仅排除紧凑的左侧斜杠组合菜单（绝不能把外层含列表/日期斜杠的整页容器误判为侧栏）
                        let inSidebar = false;
                        const rectE = el.getBoundingClientRect();
                        let p = el.parentElement;
                        for (let d = 0; d < 3 && p; d++, p = p.parentElement) {
                            const ptxt = norm(p.innerText);
                            const rectP = p.getBoundingClientRect();
                            if (d <= 1 && ptxt.length <= 45 && ptxt.includes('/')) {
                                const sibInParent = Array.from(siblingSet).filter(l => ptxt.includes(l)).length;
                                if (sibInParent >= 2) {
                                    inSidebar = true;
                                    break;
                                }
                            }
                            if (
                                ptxt.length <= 220 &&
                                rectE.left < 260 &&
                                rectP.width > 0 &&
                                rectP.width < 320 &&
                                otherList.some(ol => ptxt.includes(ol))
                            ) {
                                inSidebar = true;
                                break;
                            }
                        }
                        if (inSidebar) continue;

                        // 查找包含同大类多个独立兄弟子标签的顶部栏容器
                        let matchedSiblings = 1;
                        let tabBar = null;
                        let anc = el.parentElement;
                        for (let d = 0; d < 4 && anc; d++, anc = anc.parentElement) {
                            const ancTxt = norm(anc.innerText);
                            if (ancTxt.length > 260 || otherList.some(ol => ancTxt.includes(ol))) break;
                            const found = new Set();
                            for (const sub of anc.querySelectorAll('button, a, li, span, div, p, [role="tab"]')) {
                                if (!isVisible(sub)) continue;
                                const t = norm(sub.innerText);
                                if (siblingSet.has(t)) found.add(t);
                            }
                            if (found.size >= 2) {
                                matchedSiblings = found.size;
                                tabBar = anc;
                                break;
                            }
                        }

                        const rect = el.getBoundingClientRect();
                        const docY = rect.top + window.scrollY;
                        let score = 0;
                        if (tabBar) {
                            score += 1000 + matchedSiblings * 100;
                        }
                        if (rect.left >= 160) score += 100;
                        if (docY < 650) score += 80;
                        if (rect.height <= 90 && rect.width <= 320) score += 40;
                        const tag = (el.tagName || '').toUpperCase();
                        const cls = (el.className || '').toString().toLowerCase();
                        if (
                            tag === 'BUTTON' ||
                            tag === 'LI' ||
                            tag === 'A' ||
                            el.getAttribute('role') === 'tab' ||
                            cls.includes('tab') ||
                            cls.includes('btn') ||
                            cls.includes('item')
                        ) {
                            score += 30;
                        }
                        if (score > bestScore) {
                            bestScore = score;
                            best = el;
                            bestContainer = tabBar;
                        }
                    }

                    if (!best) {
                        return { found: false, active: false, otherSiblingActive: false };
                    }
                    if (markTarget) {
                        best.setAttribute('data-miit-subtab-target', '1');
                    }

                    const sig = hasActiveSignal(best);
                    let active = sig.active;
                    let otherSiblingActive = false;

                    // 在同栏兄弟标签间交叉比对激活态与相对样式（避免依赖单一蓝色类名）
                    if (bestContainer) {
                        const bestBg = (window.getComputedStyle(best).backgroundColor || '').trim();
                        const isNeutralBg = (raw) => (
                            !raw ||
                            raw === 'transparent' ||
                            raw === 'rgba(0, 0, 0, 0)' ||
                            raw === 'rgb(255, 255, 255)'
                        );
                        const bestBlueText = hasBlueText(best);
                        let anyOtherNonBlue = false;
                        let anyOtherNeutralBg = false;
                        for (const sub of bestContainer.querySelectorAll('button, a, li, span, div, p, [role="tab"]')) {
                            if (!isVisible(sub)) continue;
                            const t = norm(sub.innerText);
                            if (t === targetLabel || !siblingSet.has(t)) continue;
                            if (hasActiveSignal(sub).active) otherSiblingActive = true;
                            if (!hasBlueText(sub)) anyOtherNonBlue = true;
                            if (isNeutralBg((window.getComputedStyle(sub).backgroundColor || '').trim())) {
                                anyOtherNeutralBg = true;
                            }
                        }
                        if (!active && !otherSiblingActive && ((bestBlueText && anyOtherNonBlue) || (!isNeutralBg(bestBg) && anyOtherNeutralBg))) {
                            active = true;
                        }
                    }

                    return { found: true, active, otherSiblingActive, score: bestScore };
                }""",
                ctx,
            )
            return (
                res
                if isinstance(res, dict)
                else {"found": False, "active": False, "otherSiblingActive": False}
            )
        except Exception:
            return {"found": False, "active": False, "otherSiblingActive": False}

    def _is_text_currently_visible(self, page: Any, text: str) -> bool:
        info = self._inspect_subtab(page, text)
        if info.get("found"):
            return True
        try:
            # 仅在 DOM 评估异常/非子标签文本时兜底回退 Playwright exact 定位
            return page.get_by_text(text, exact=True).first.is_visible(timeout=500)
        except Exception:
            return False

    def _is_subtab_active(self, page: Any, label: str | SubtypeSpec) -> bool:
        info = self._inspect_subtab(page, label)
        return bool(info.get("found") and info.get("active"))

    def _wait_loading_mask_clear(self, page: Any, timeout_s: float = 3.0) -> None:
        """短暂等待 Element-UI 加载遮罩消散，避免点击子标签或分页控件被遮罩吞掉。"""
        deadline = time.monotonic() + max(0.2, float(timeout_s))
        while time.monotonic() < deadline and not page.is_closed():
            try:
                mask = page.locator(".el-loading-mask").first
                if not mask.is_visible(timeout=150):
                    return
            except Exception:
                return
            time.sleep(0.15)

    def _click_subtab(self, page: Any, spec: SubtypeSpec, *, dom_timeout: int) -> bool:
        """精准点击主内容区顶部目标子标签（绝不误点左侧主栏目菜单）。"""
        self._wait_loading_mask_clear(page, timeout_s=3.0)
        try:
            page.evaluate("() => window.scrollTo(0, 0)")
        except Exception:
            pass

        info = self._inspect_subtab(page, spec, mark_target=True)
        if not info.get("found"):
            return False

        locator = page.locator('[data-miit-subtab-target="1"]').first
        clicked = False
        try:
            if locator.is_visible(timeout=min(dom_timeout, 5_000)):
                locator.scroll_into_view_if_needed(timeout=2_000)
                locator.click(timeout=5_000)
                clicked = True
        except Exception:
            clicked = False

        if not clicked:
            try:
                clicked = bool(
                    page.evaluate(
                        """() => {
                            const el = document.querySelector('[data-miit-subtab-target="1"]');
                            if (!el) return false;
                            el.scrollIntoView({ block: 'center', inline: 'center' });
                            el.click();
                            return true;
                        }"""
                    )
                )
            except Exception:
                clicked = False

        try:
            page.evaluate(
                """() => {
                    document.querySelectorAll('[data-miit-subtab-target]').forEach(
                        el => el.removeAttribute('data-miit-subtab-target')
                    );
                }"""
            )
        except Exception:
            pass
        return clicked

    def _wait_for_list_loaded(
        self,
        page: Any,
        prev_list_pages: int,
        timeout_s: float | None = None,
        *,
        expected_pair: tuple[str, str] | None = None,
        prev_oversized_seq: int | None = None,
        page_size_override: int | None = None,
    ) -> str:
        """等待列表响应落盘，返回 ``'ok'`` / ``'oversized'`` / ``'timeout'``。"""
        eff_size = page_size_override or self._effective_page_size()
        wait_s = (
            timeout_s
            if timeout_s is not None
            else list_load_timeout(eff_size)
        )
        base_oversized = (
            prev_oversized_seq if prev_oversized_seq is not None else self._oversized_seq
        )
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            current = (
                self._subtype_list_pages.get(expected_pair, 0)
                if expected_pair is not None
                else self.session_stats["list_pages"]
            )
            if current > prev_list_pages:
                return "ok"
            if self._oversized_seq > base_oversized:
                return "oversized"
            time.sleep(0.1)
        return "timeout"

    def _ensure_on_subtype(
        self,
        page: Any,
        spec: SubtypeSpec,
        *,
        start_date: str,
        end_date: str,
        all_validity: bool,
    ) -> bool:
        """确保浏览器停留在目标子栏目列表页（用于首次进入或刷新恢复）；返回是否已确认切到目标子栏目。"""
        if page.is_closed():
            return False
        if "/gateway/list" not in page.url:
            self._open_list_gateway(page, preferred_category=spec.category)

        # 1. 仅当顶部子标签栏尚未展示目标子栏目时才点击左侧主栏目
        eff_size = self._effective_page_size()
        switch_wait = max(6.0, transition_wait_timeout(eff_size))
        dom_timeout = max(5_000, dom_ready_timeout_ms(eff_size))
        if not self._inspect_subtab(page, spec).get("found"):
            prev_pages = self.session_stats["list_pages"]
            if self._click_sidebar_category(page, spec.category):
                deadline = time.monotonic() + switch_wait
                while time.monotonic() < deadline:
                    if (
                        self.captcha_guard.is_captcha_visible(page)
                        or self.session_stats["list_pages"] > prev_pages
                        or self._inspect_subtab(page, spec).get("found")
                    ):
                        break
                    time.sleep(0.25)
                if self.captcha_guard.wait_for_human(
                    page, f"切换主栏目（{spec.label}）"
                ):
                    self.session_stats["captchas_waited"] += 1
                self._wait_for_list_loaded(page, prev_pages)

        # 2. 精准点击主内容区顶部目标子标签，并在切换未生效时最多重试 3 次，杜绝静默停留在默认首栏
        target_pair = (spec.category, spec.key)
        for attempt in range(1, 4):
            if page.is_closed():
                return False
            if self._is_on_expected_subtype(page, spec):
                break
            prev_sub_pages = self._subtype_list_pages.get(target_pair, 0)
            prev_oversized = self._oversized_seq
            if not self._click_subtab(page, spec, dom_timeout=dom_timeout):
                if attempt < 3:
                    # 顶部子标签暂未渲染时补点一次左侧主栏目
                    self._click_sidebar_category(page, spec.category)
                    time.sleep(1.0)
                continue
            deadline = time.monotonic() + switch_wait
            while time.monotonic() < deadline:
                if (
                    self.captcha_guard.is_captcha_visible(page)
                    or self._subtype_list_pages.get(target_pair, 0) > prev_sub_pages
                    or self._oversized_seq > prev_oversized
                    or self._is_subtab_active(page, spec)
                ):
                    break
                time.sleep(0.25)
            if self.captcha_guard.wait_for_human(
                page,
                f"切换栏目：{spec.label}",
                abort_check=lambda: (
                    self._oversized_seq > prev_oversized
                    or self._subtype_list_pages.get(target_pair, 0) > prev_sub_pages
                ),
            ):
                self.session_stats["captchas_waited"] += 1
            load_st = self._wait_for_list_loaded(
                page,
                prev_sub_pages,
                expected_pair=target_pair,
                prev_oversized_seq=prev_oversized,
            )
            if load_st in ("ok", "oversized") or self._is_subtab_active(page, spec):
                break
            if attempt < 3 and not page.is_closed():
                time.sleep(0.8)

        on_target = self._is_on_expected_subtype(page, spec)
        if not on_target:
            return False

        # 3. 仅在用户显式指定筛选条件时才点“查询”
        self._apply_filters(
            page,
            start_date=start_date,
            end_date=end_date,
            all_validity=all_validity,
            label=spec.label,
        )
        return self._is_on_expected_subtype(page, spec)

    def _is_on_expected_subtype(self, page: Any, spec: SubtypeSpec) -> bool:
        if page.is_closed():
            return False
        try:
            if "/gateway/list" not in page.url:
                return False
            info = self._inspect_subtab(page, spec)
            if info.get("found") and info.get("active"):
                return True
            # 网络接口真值兜底：未发生整页刷新、最近一次列表接口确属目标子栏目（如 bulletinType=23），
            # 且顶部栏并未高亮其他兄弟子标签时，确认停留在目标栏目，杜绝误报“页面已刷新”
            expected = (spec.category, spec.key)
            if (
                self._confirmed_list_pair == expected
                and self._confirmed_list_nav_seq == self._nav_reset_seq
                and not info.get("otherSiblingActive")
            ):
                return True
            return False
        except Exception:
            return False

    def _resolve_total_pages(self) -> int:
        """优先读取服务端返回的 totalPage；若最近一次响应是超限拆页子页，则按当前主每页条数换算。"""
        ev = self.last_list_event
        if not ev:
            return 0
        eff_size = self._effective_page_size()
        if (
            ev.total_count
            and ev.total_count > 0
            and eff_size > 0
            and ev.page_size
            and ev.page_size != eff_size
        ):
            return math.ceil(ev.total_count / eff_size)
        if ev.total_pages and ev.total_pages > 0:
            return ev.total_pages
        if ev.total_count and ev.total_count > 0:
            size = ev.page_size or eff_size
            if size > 0:
                return math.ceil(ev.total_count / size)
        return 0

    def _page_progress_fields(self, current_page: int) -> dict[str, str]:
        """按服务端最近一次返回的 totalPage 实时给出真实页码与剩余页数。

        SPA 翻页不会刷新页面，总页数只能来自列表接口响应，因此每页都要重新取。
        """
        remote = self._resolve_total_pages()
        if remote:
            return {
                "page_pos": f"第 {current_page}/{remote} 页",
                "remain": f"剩 {max(remote - current_page + 1, 0)} 页",
            }
        return {"page_pos": f"第 {current_page} 页", "remain": "剩 ? 页"}

    def _collect_subtype(
        self,
        page: Any,
        spec: SubtypeSpec,
        *,
        start_date: str,
        end_date: str,
        start_page: int,
        max_pages: int,
        resume: bool,
        fetch_details: bool,
        all_validity: bool,
    ) -> None:
        self.active_category = spec.category
        self.active_subtype = spec.key
        self._active_list_latest_date = ""
        if self.last_list_event is not None and (
            self.last_list_event.category != spec.category
            or self.last_list_event.subtype != spec.key
        ):
            self.last_list_event = None
        self.console.print(
            f"\n[bold magenta]▶ 开始采集：{spec.label}[/bold magenta] "
            f"[dim]({spec.category} / {spec.key})[/dim]"
        )

        # 先在进入本次会话切换前读取已有断点，避免把刚加载的第 1 页误判为“已完成并跳过”
        prior_progress = (
            self.state_db.get_list_progress(
                spec.category, spec.key, self.current_filter_hash
            )
            if (resume and start_page == 1)
            else None
        )

        prev_oversized_before_enter = self._oversized_seq
        target_pair = (spec.category, spec.key)
        entered_subtype = self._ensure_on_subtype(
            page,
            spec,
            start_date=start_date,
            end_date=end_date,
            all_validity=all_validity,
        )

        # 4. 计算起始页（支持断点续采；页大小变化时按记录偏移换算，避免跳空）
        current_page_size = self._effective_page_size()
        # 显式指定起始页属于补采：刷新恢复时只重试当前页，不能被更高的历史断点带走
        explicit_backfill = start_page > 1
        effective_start = start_page
        if prior_progress and prior_progress.last_page >= 1:
            effective_start = max(prior_progress.covered // current_page_size + 1, 1)
            if prior_progress.page_size != current_page_size:
                self.console.print(
                    f"[cyan]续采换算：上次按 {prior_progress.page_size} 条/页采至第 "
                    f"{prior_progress.last_page} 页（已覆盖约 {prior_progress.covered:,} 条），"
                    f"本次 {current_page_size} 条/页，将从第 {effective_start} 页续采。[/cyan]"
                )
            else:
                self.console.print(
                    f"[cyan]检测到断点（上次已采至第 {prior_progress.last_page} 页），"
                    f"将自动跳至第 {effective_start} 页续采。[/cyan]"
                )

        remote_pages = self._resolve_total_pages()
        remote_total = (
            int(self.last_list_event.total_count)
            if self.last_list_event and self.last_list_event.total_count
            else 0
        )
        already_covered_all = bool(
            prior_progress
            and prior_progress.covered > 0
            and (
                (remote_total > 0 and prior_progress.covered >= remote_total)
                or (remote_pages > 0 and effective_start > remote_pages)
            )
        )
        if already_covered_all:
            done_hint = (
                f"全部 {remote_pages} 页（约 {remote_total:,} 条）"
                if remote_pages and remote_total
                else f"全部 {remote_pages} 页"
            )
            self.console.print(
                f"[green]✓ 「{spec.label}」历史断点已覆盖{done_hint}，跳过本栏目。[/green]"
            )
            return

        if effective_start == 1 and self._oversized_seq > prev_oversized_before_enter:
            self._recover_oversized_page(
                page,
                spec,
                failed_page=1,
                failed_page_size=current_page_size,
                total_count=remote_total or None,
            )
            effective_start = max(
                2,
                self._resume_page(spec.category, spec.key)
                if (resume and not explicit_backfill)
                else 2,
            )

        if effective_start > 1 and entered_subtype:
            while not page.is_closed():
                if remote_pages > 0 and effective_start > remote_pages:
                    self.console.print(
                        f"[green]✓ 「{spec.label}」已到达末页（共 {remote_pages} 页），本栏目采集完成。[/green]"
                    )
                    return
                jump_status = self._jump_to_page(
                    page, effective_start, spec.label, expected_pair=target_pair
                )
                remote_pages = self._resolve_total_pages() or remote_pages
                remote_total = (
                    int(self.last_list_event.total_count)
                    if self.last_list_event and self.last_list_event.total_count
                    else remote_total
                )
                if jump_status != "oversized":
                    break
                self._recover_oversized_page(
                    page,
                    spec,
                    failed_page=effective_start,
                    failed_page_size=self._effective_page_size(),
                    total_count=remote_total or None,
                )
                effective_start = max(
                    effective_start + 1,
                    self._resume_page(spec.category, spec.key)
                    if (resume and not explicit_backfill)
                    else effective_start + 1,
                )

        # 5. 逐页采集（max_pages <= 0 表示全量采至最后一页），支持手动刷新自愈恢复
        pages_processed = 0
        current_page = effective_start
        start_ts = time.monotonic()

        init_total = max_pages if max_pages > 0 else max(remote_pages, current_page, 1)
        init_completed = 0 if max_pages > 0 else max(current_page - 1, 0)

        progress = Progress(
            SpinnerColumn(),
            TextColumn("[bold cyan]{task.description}"),
            BarColumn(bar_width=20),
            TaskProgressColumn(),
            TextColumn("[magenta]{task.fields[page_pos]}"),
            TextColumn("[magenta]{task.fields[remain]}"),
            TextColumn("[green]{task.fields[rate]}"),
            TimeElapsedColumn(),
            TextColumn("预计"),
            TimeRemainingColumn(),
            TextColumn("[dim]{task.fields[date_pos]}"),
            TextColumn("{task.fields[status]}"),
            console=self.console,
            refresh_per_second=4,
        )

        self._active_progress = progress
        try:
            with progress:
                task_id = progress.add_task(
                    spec.label,
                    total=init_total,
                    completed=init_completed,
                    page_pos=f"第 {current_page} 页",
                    remain="剩 ? 页",
                    rate="0.0 页/分",
                    date_pos=self._active_list_latest_date or "----",
                    status="[cyan]准备中[/cyan]",
                )

                def _set_status(msg: str) -> None:
                    progress.update(task_id, status=msg)

                recover_failures = 0

                def _recover(reason: str, target_pg: int) -> int | None:
                    """检测到手动刷新或跳离当前子栏目时，确认切回目标子栏目后再跳回对应页码。

                    返回恢复后浏览器实际停留的目标页码；未能切回目标子栏目时返回 ``None``。
                    """
                    nonlocal recover_failures
                    # 补采时只重试当前页；正常采集时以状态库中已入库的下一页为准
                    db_next = (
                        target_pg
                        if explicit_backfill
                        else self._resume_page(spec.category, spec.key)
                    )
                    resume_pg = max(target_pg, db_next) if resume else target_pg
                    progress.console.print(
                        f"[yellow]↻ {reason}，正自动恢复至「{spec.label}」第 {resume_pg} 页...[/yellow]"
                    )
                    _set_status("[yellow]页面恢复中...[/yellow]")
                    time.sleep(1.2)
                    switched = self._ensure_on_subtype(
                        page,
                        spec,
                        start_date=start_date,
                        end_date=end_date,
                        all_validity=all_validity,
                    )
                    if not switched or not self._is_on_expected_subtype(page, spec):
                        # 严禁在未切回目标子栏目时贸然跳页，避免在默认首栏（如招标公告）上反复空转
                        recover_failures += 1
                        if recover_failures >= 2 and not page.is_closed():
                            progress.console.print(
                                f"[bold yellow]⚠ 自动切回「{spec.label}」未生效（第 {recover_failures} 次），"
                                f"请在浏览器中手动点击顶部的「{spec.label}」标签，检测到切换后将自动继续…[/bold yellow]"
                            )
                            _set_status(f"[yellow]请手动点「{spec.label}」[/yellow]")
                            wait_deadline = time.monotonic() + 25.0
                            while time.monotonic() < wait_deadline and not page.is_closed():
                                if self.captcha_guard.wait_for_human(
                                    page, f"切换栏目：{spec.label}"
                                ):
                                    self.session_stats["captchas_waited"] += 1
                                if self._is_on_expected_subtype(page, spec):
                                    switched = True
                                    break
                                time.sleep(0.5)
                        if not switched:
                            return None
                    recover_failures = 0
                    landed_pg = resume_pg
                    if resume_pg > 1 and not page.is_closed():
                        jump_st = self._jump_to_page(
                            page, resume_pg, spec.label, expected_pair=target_pair
                        )
                        if jump_st == "oversized":
                            self._recover_oversized_page(
                                page,
                                spec,
                                failed_page=resume_pg,
                                failed_page_size=self._effective_page_size(),
                                total_count=(
                                    int(self.last_list_event.total_count)
                                    if self.last_list_event and self.last_list_event.total_count
                                    else None
                                ),
                            )
                            next_after = max(
                                resume_pg + 1,
                                self._resume_page(spec.category, spec.key)
                                if (resume and not explicit_backfill)
                                else resume_pg + 1,
                            )
                            if not page.is_closed():
                                self._jump_to_page(
                                    page,
                                    next_after,
                                    spec.label,
                                    expected_pair=target_pair,
                                )
                            landed_pg = next_after
                    return landed_pg

                self.captcha_guard.status_callback = _set_status

                while max_pages <= 0 or pages_processed < max_pages:
                    if page.is_closed():
                        break
                    try:
                        # 检测是否因手动刷新离开了目标列表页
                        if not self._is_on_expected_subtype(page, spec):
                            landed = _recover("页面已刷新或离开目标栏目", current_page)
                            if landed is not None:
                                current_page = landed
                            continue

                        if self.captcha_guard.wait_for_human(
                            page, f"{spec.label} · 第 {current_page} 页"
                        ):
                            self.session_stats["captchas_waited"] += 1

                        if not self._is_on_expected_subtype(page, spec):
                            landed = _recover("验证期间页面发生刷新", current_page)
                            if landed is not None:
                                current_page = landed
                            continue

                        # 若列表尚未渲染出条目，按页大小动态等待目标栏目列表响应落地
                        if not (self.last_list_event and self.last_list_event.list_items):
                            self._wait_for_list_loaded(
                                page,
                                self._subtype_list_pages.get(target_pair, 0),
                                expected_pair=target_pair,
                            )

                        if fetch_details:
                            _set_status("[cyan]采集本页详情...[/cyan]")
                            time.sleep(0.6)
                            self._collect_current_page_details(page, spec)

                        pages_processed += 1
                        elapsed_min = max((time.monotonic() - start_ts) / 60.0, 1e-6)
                        page_rate = pages_processed / elapsed_min
                        resolved_total = self._resolve_total_pages()
                        if resolved_total:
                            remote_pages = resolved_total

                        if max_pages > 0:
                            bar_total = max_pages
                            bar_done = pages_processed
                        else:
                            bar_total = max(remote_pages, current_page, 1)
                            bar_done = min(current_page, bar_total)

                        progress.update(
                            task_id,
                            total=bar_total,
                            completed=bar_done,
                            rate=f"{page_rate:.1f} 页/分",
                            date_pos=self._active_list_latest_date or "----",
                            status="[green]本页完成[/green]",
                            **self._page_progress_fields(current_page),
                        )

                        if max_pages > 0 and pages_processed >= max_pages:
                            break

                        # 大页模式下前端分页器仍按默认 15 条算总页数，不会禁用“下一页”；以服务端总页数为准及时收尾
                        if remote_pages > 0 and current_page >= remote_pages:
                            progress.console.print(
                                f"[green]✓ 「{spec.label}」已到达末页（共 {remote_pages} 页），本栏目采集完成。[/green]"
                            )
                            break

                        if page.is_closed():
                            break

                        _set_status(f"[cyan]翻至第 {current_page + 1} 页...[/cyan]")
                        prev_sub_pages = self._subtype_list_pages.get(target_pair, 0)
                        prev_oversized = self._oversized_seq
                        next_state = self._click_next_page(
                            page,
                            current_page + 1,
                            spec.label,
                            prev_pages=prev_sub_pages,
                            remote_total_pages=remote_pages,
                            prev_oversized_seq=prev_oversized,
                            expected_pair=target_pair,
                        )
                        if next_state == "end":
                            progress.console.print(
                                f"[green]✓ 「{spec.label}」已到达末页，本栏目采集完成。[/green]"
                            )
                            break
                        if next_state == "lost":
                            landed = _recover("翻页时页面重载", current_page + 1)
                            if landed is not None:
                                current_page = landed
                            continue

                        load_status = self._wait_for_list_loaded(
                            page,
                            prev_sub_pages,
                            expected_pair=target_pair,
                            prev_oversized_seq=prev_oversized,
                        )
                        if load_status == "oversized":
                            _set_status(f"[yellow]第 {current_page + 1} 页超限拆页中...[/yellow]")
                            self._recover_oversized_page(
                                page,
                                spec,
                                failed_page=current_page + 1,
                                failed_page_size=self._effective_page_size(),
                                total_count=(
                                    int(self.last_list_event.total_count)
                                    if self.last_list_event and self.last_list_event.total_count
                                    else None
                                ),
                            )
                            next_pg = max(
                                current_page + 2,
                                self._resume_page(spec.category, spec.key)
                                if (resume and not explicit_backfill)
                                else current_page + 2,
                            )
                            resolved_total = self._resolve_total_pages()
                            if resolved_total:
                                remote_pages = resolved_total
                            if remote_pages > 0 and next_pg > remote_pages:
                                progress.console.print(
                                    f"[green]✓ 「{spec.label}」已到达末页（共 {remote_pages} 页），本栏目采集完成。[/green]"
                                )
                                break
                            self._jump_to_page(
                                page, next_pg, spec.label, expected_pair=target_pair
                            )
                            current_page = next_pg
                        elif load_status == "timeout":
                            reason = (
                                "翻页响应超时"
                                if self._is_on_expected_subtype(page, spec)
                                else "翻页后离开目标栏目"
                            )
                            landed = _recover(reason, current_page + 1)
                            if landed is not None:
                                current_page = landed
                            continue
                        else:
                            current_page += 1
                        progress.update(
                            task_id,
                            **self._page_progress_fields(current_page),
                            status="[cyan]已翻页[/cyan]",
                        )

                        if fetch_details:
                            self._sleep_interval(
                                self.config.rate_limit.page_delay_min,
                                self.config.rate_limit.page_delay_max,
                            )
                        else:
                            delay_low, delay_high = list_only_page_delay(
                                self._effective_page_size(),
                                self.config.rate_limit.list_only_page_delay_min,
                                self.config.rate_limit.list_only_page_delay_max,
                            )
                            self._sleep_interval(delay_low, delay_high)
                    except KeyboardInterrupt:
                        raise
                    except Exception as exc:
                        if page.is_closed() or "closed" in str(exc).lower():
                            break
                        logger.warning("单页循环捕获瞬时异常，尝试自愈恢复：%s", exc)
                        landed = _recover("页面上下文重载", current_page)
                        if landed is not None:
                            current_page = landed
        finally:
            self.captcha_guard.status_callback = None
            self._active_progress = None

    def _apply_filters(
        self,
        page: Any,
        *,
        start_date: str,
        end_date: str,
        all_validity: bool,
        label: str,
    ) -> None:
        need_query = False
        if all_validity:
            all_radio = page.locator("label.el-radio:has-text('全部')").first
            try:
                if all_radio.is_visible(timeout=1_500):
                    all_radio.click()
                    need_query = True
            except Exception:
                pass

        if start_date and end_date:
            try:
                start_input = page.locator("input[placeholder='开始日期']").first
                end_input = page.locator("input[placeholder='结束日期']").first
                if start_input.is_visible(timeout=1_500) and end_input.is_visible(timeout=1_500):
                    start_input.fill(start_date)
                    end_input.fill(end_date)
                    need_query = True
            except Exception:
                logger.warning("未能自动填入发布日期筛选，请在浏览器中手动设置。")

        if need_query:
            query_btn = page.locator("button:has-text('查询')").first
            try:
                if query_btn.is_visible(timeout=1_500):
                    query_btn.click()
                    time.sleep(1.0)
                    if self.captcha_guard.wait_for_human(page, f"{label} · 条件筛选"):
                        self.session_stats["captchas_waited"] += 1
            except Exception:
                pass

    def _recover_oversized_page(
        self,
        page: Any,
        spec: SubtypeSpec,
        *,
        failed_page: int,
        failed_page_size: int,
        total_count: int | None = None,
    ) -> dict[str, int]:
        """对触发服务端 5MB JSON 上限的列表页执行二分缩小页大小拆页采集。

        - 若是整页 1000 条累计超限：拆为 2 个 500 条子页即可 100% 完整找回；
        - 若是页内含个别 >5MB 坏记录：沿整除链（1000→500→250→125→25）精准隔离，
          自动找回其余 975+ 条记录，并将无法序列化的最小叶分片标记覆盖，避免续采死循环。
        """
        out_console = (
            self._active_progress.console
            if self._active_progress is not None
            else self.console
        )
        base_size = max(1, int(failed_page_size or self._effective_page_size()))
        start_offset = max(0, (int(failed_page) - 1) * base_size)
        end_offset = start_offset + base_size
        min_split = (
            OVERSIZED_MIN_SPLIT_SIZE if base_size > OVERSIZED_MIN_SPLIT_SIZE else 1
        )
        pending_ranges: list[tuple[int, int]] = [(start_offset, end_offset)]
        recovered_items = 0
        skipped_items = 0
        sub_pages_ok = 0

        try:
            while pending_ranges and not page.is_closed():
                seg_start, seg_end = pending_ranges.pop(0)
                seg_size = seg_end - seg_start
                sub_limit = next_split_page_size(seg_size)
                if sub_limit is None or sub_limit < min_split:
                    leaf_page = seg_start // seg_size + 1
                    self.state_db.record_skipped_list_slice(
                        category=spec.category,
                        subtype=spec.key,
                        filter_hash=self.current_filter_hash,
                        page_size=seg_size,
                        page_num=leaf_page,
                        total_count=total_count,
                    )
                    skipped_items += seg_size
                    out_console.print(
                        f"[yellow]⚠ 偏移 {seg_start:,}~{seg_end:,}（{seg_size} 条）包含服务端 "
                        f">5MB 超限坏记录，已跳过该最小分片以防续采死循环。[/yellow]"
                    )
                    continue

                sub_pages = sub_pages_for_range(seg_start, seg_end, sub_limit)
                out_console.print(
                    f"[cyan]↳ 自动拆页恢复：偏移 {seg_start:,}~{seg_end:,} 降为 {sub_limit} 条/页"
                    f"（第 {sub_pages[0]}~{sub_pages[-1]} 页，共 {len(sub_pages)} 页）…[/cyan]"
                )
                failed_sub_ranges: list[tuple[int, int]] = []
                for sub_pg in sub_pages:
                    if page.is_closed():
                        break
                    if self.state_db.has_list_page_coverage(
                        category=spec.category,
                        subtype=spec.key,
                        filter_hash=self.current_filter_hash,
                        page_size=sub_limit,
                        page_num=sub_pg,
                    ):
                        continue
                    self._route_list_override = (sub_pg, sub_limit)
                    before_new = self.session_stats["new_items"]
                    status = self._jump_to_page(
                        page,
                        sub_pg,
                        f"{spec.label} · 拆页({sub_limit}条/页)",
                        page_size_override=sub_limit,
                    )
                    if status in ("timeout", "error") and not page.is_closed():
                        time.sleep(1.2)
                        status = self._jump_to_page(
                            page,
                            sub_pg,
                            f"{spec.label} · 拆页重试({sub_limit}条/页)",
                            page_size_override=sub_limit,
                        )
                    if status == "ok":
                        sub_pages_ok += 1
                        got = max(
                            self.session_stats["new_items"] - before_new,
                            len(self.last_list_event.list_items)
                            if self.last_list_event
                            else 0,
                        )
                        recovered_items += got
                        delay_low, delay_high = list_only_page_delay(
                            sub_limit,
                            self.config.rate_limit.list_only_page_delay_min,
                            self.config.rate_limit.list_only_page_delay_max,
                        )
                        self._sleep_interval(delay_low, delay_high)
                    elif status == "oversized":
                        failed_sub_ranges.append(
                            ((sub_pg - 1) * sub_limit, sub_pg * sub_limit)
                        )
                    else:
                        out_console.print(
                            f"[yellow]拆页第 {sub_pg} 页（{sub_limit} 条/页）未能完成（{status}），保留缺口待下次补采。[/yellow]"
                        )
                if failed_sub_ranges:
                    pending_ranges = failed_sub_ranges + pending_ranges
        finally:
            self._route_list_override = None
            self._dismiss_captcha_modal(page)

        skip_note = f"，跳过 {skipped_items} 条服务端 >5MB 坏片" if skipped_items else ""
        out_console.print(
            f"[green]✓ 第 {failed_page} 页超限拆页完成：成功 {sub_pages_ok} 个子页"
            f"（覆盖约 {recovered_items:,} 条{skip_note}），"
            f"恢复 {self._effective_page_size()} 条/页继续采集。[/green]"
        )
        return {
            "sub_pages_ok": sub_pages_ok,
            "recovered_items": recovered_items,
            "skipped_items": skipped_items,
        }

    def _dismiss_captcha_modal(self, page: Any) -> None:
        """尝试关闭因服务端 500 报错残留的滑块弹窗，避免遮挡后续分页输入框。"""
        if page is None or page.is_closed():
            return
        if not self.captcha_guard.is_captcha_visible(page):
            return
        for selector in (
            ".verifybox-close",
            ".verify-close",
            ".el-dialog__headerbtn",
            "button[aria-label='Close']",
            ".icon-close",
        ):
            try:
                btn = page.locator(selector).first
                if btn.is_visible(timeout=400):
                    btn.click(timeout=1_000)
                    time.sleep(0.25)
                    if not self.captcha_guard.is_captcha_visible(page):
                        return
            except Exception:
                continue
        try:
            page.keyboard.press("Escape")
            time.sleep(0.25)
        except Exception:
            pass

    def _jump_to_page(
        self,
        page: Any,
        target_page: int,
        label: str,
        *,
        page_size_override: int | None = None,
        expected_pair: tuple[str, str] | None = None,
    ) -> str:
        eff_size = page_size_override or self._effective_page_size()

        def _page_counter() -> int:
            return (
                self._subtype_list_pages.get(expected_pair, 0)
                if expected_pair is not None
                else self.session_stats["list_pages"]
            )

        try:
            prev_pages = _page_counter()
            prev_oversized = self._oversized_seq

            # 若拆页期间滑块弹窗因上一次 500 超限仍停留在页面上，直接复用该弹窗等待用户滑块：
            # _route_list_override 已就位，滑块通过后请求会自动改写为目标 (sub_page, sub_limit)，
            # 无需穿透遮罩点击被挡住的分页输入框。
            if (
                self._route_list_override is not None
                and self.captcha_guard.is_captcha_visible(page)
            ):
                if self.captcha_guard.wait_for_human(
                    page,
                    f"{label} · 跳转至第 {target_page} 页",
                    abort_check=lambda: (
                        self._oversized_seq > prev_oversized
                        or _page_counter() > prev_pages
                    ),
                ):
                    self.session_stats["captchas_waited"] += 1
                if self._oversized_seq > prev_oversized:
                    return "oversized"
                return self._wait_for_list_loaded(
                    page,
                    prev_pages,
                    expected_pair=expected_pair,
                    prev_oversized_seq=prev_oversized,
                    page_size_override=eff_size,
                )

            jump_input = page.locator(".el-pagination__editor input").first
            if jump_input.is_visible(timeout=dom_ready_timeout_ms(eff_size)):
                current_val = ""
                try:
                    current_val = (jump_input.input_value(timeout=1_000) or "").strip()
                except Exception:
                    current_val = ""
                triggered = False
                # 仅在超限拆页路由改写生效或目标就是第 1 页时才点“查询”触发重发；
                # 普通跳页（target_page > 1 且无路由改写）点“查询”会被前端重置回第 1 页！
                if current_val == str(target_page):
                    if self._route_list_override is not None or target_page == 1:
                        query_btn = page.locator("button:has-text('查询')").first
                        try:
                            if query_btn.is_visible(timeout=1_000):
                                query_btn.click()
                                triggered = True
                        except Exception:
                            triggered = False
                    elif (
                        expected_pair is not None
                        and self.last_list_event is not None
                        and (self.last_list_event.category, self.last_list_event.subtype)
                        == expected_pair
                        and self.last_list_event.page_num == target_page
                    ):
                        return "ok"
                    else:
                        try:
                            jump_input.click()
                            jump_input.fill("")
                            jump_input.fill(str(target_page))
                            jump_input.press("Enter")
                            triggered = True
                        except Exception:
                            triggered = False
                if not triggered:
                    jump_input.fill(str(target_page))
                    jump_input.press("Enter")
                deadline = time.monotonic() + transition_wait_timeout(eff_size)
                while time.monotonic() < deadline:
                    if (
                        self.captcha_guard.is_captcha_visible(page)
                        or _page_counter() > prev_pages
                        or self._oversized_seq > prev_oversized
                    ):
                        break
                    time.sleep(0.1)
                if self.captcha_guard.wait_for_human(
                    page,
                    f"{label} · 跳转至第 {target_page} 页",
                    abort_check=lambda: (
                        self._oversized_seq > prev_oversized
                        or _page_counter() > prev_pages
                    ),
                ):
                    self.session_stats["captchas_waited"] += 1
                if self._oversized_seq > prev_oversized:
                    return "oversized"
                return self._wait_for_list_loaded(
                    page,
                    prev_pages,
                    expected_pair=expected_pair,
                    prev_oversized_seq=prev_oversized,
                    page_size_override=eff_size,
                )
            return "error"
        except Exception as exc:
            out_console = (
                self._active_progress.console if self._active_progress is not None else self.console
            )
            out_console.print(
                f"[yellow]自动跳转至第 {target_page} 页失败（{exc}），请在浏览器中手动翻至目标页。[/yellow]"
            )
            return "error"

    def _click_next_page(
        self,
        page: Any,
        next_page_num: int,
        label: str,
        *,
        prev_pages: int | None = None,
        remote_total_pages: int = 0,
        prev_oversized_seq: int | None = None,
        expected_pair: tuple[str, str] | None = None,
    ) -> str:
        """点击下一页，返回 'clicked' / 'end'（确认到达真实末页） / 'lost'（刷新或页面脱离）。"""
        # 自定义单页条数时，前端分页控件仍按默认 15 条推算总页数，必须先按服务端总页数截断
        if remote_total_pages > 0 and next_page_num > remote_total_pages:
            return "end"
        eff_size = self._effective_page_size()
        next_btn = page.locator("button.btn-next").first

        def _page_counter() -> int:
            return (
                self._subtype_list_pages.get(expected_pair, 0)
                if expected_pair is not None
                else self.session_stats["list_pages"]
            )

        try:
            if not next_btn.is_visible(timeout=dom_ready_timeout_ms(eff_size)):
                return "lost"
            if next_btn.is_disabled():
                if remote_total_pages == 0 and self.last_list_event and self.last_list_event.list_items:
                    return "end"
                return "lost"
            base_pages = prev_pages if prev_pages is not None else _page_counter()
            base_oversized = (
                prev_oversized_seq if prev_oversized_seq is not None else self._oversized_seq
            )
            next_btn.click()
            # 事件驱动等待：滑块弹窗、新页列表或 5MB 超限报错一出现即立刻继续
            deadline = time.monotonic() + transition_wait_timeout(eff_size)
            while time.monotonic() < deadline:
                if (
                    self.captcha_guard.is_captcha_visible(page)
                    or _page_counter() > base_pages
                    or self._oversized_seq > base_oversized
                ):
                    break
                time.sleep(0.1)
            if self.captcha_guard.wait_for_human(
                page,
                f"{label} · 翻至第 {next_page_num} 页",
                abort_check=lambda: (
                    self._oversized_seq > base_oversized
                    or _page_counter() > base_pages
                ),
            ):
                self.session_stats["captchas_waited"] += 1
            if "/gateway/list" not in page.url:
                return "lost"
            return "clicked"
        except Exception:
            return "lost"

    def _collect_current_page_details(self, page: Any, spec: SubtypeSpec) -> None:
        """逐条点击当前列表页上的公告以采集详情与关联公告（实测详情页不触发验证码）。"""
        # 优先根据最近捕获的列表项判断哪些 UUID 尚未拉取详情
        current_items = (
            list(self.last_list_event.list_items)
            if self.last_list_event and self.last_list_event.list_items
            else []
        )

        # 查找页面中的公告条目行（兼容 ul/li 或 div 列表结构）
        row_count = (
            len(current_items)
            if current_items
            else self._effective_page_size()
        )
        for idx in range(row_count):
            expected_item = current_items[idx] if idx < len(current_items) else None
            if expected_item and self.state_db.is_detail_fetched(
                expected_item.uuid,
                category=expected_item.category,
                subtype=expected_item.subtype,
            ):
                continue

            row_locator = self._locate_list_row(page, expected_item.title if expected_item else "", idx)
            if row_locator is None:
                continue

            self.pending_click_title = expected_item.title if expected_item else ""
            self.pending_click_date = expected_item.publish_date if expected_item else ""
            self.last_detail_record = None
            self.last_related_items = []

            try:
                row_locator.click(timeout=5_000)
                # 等待详情接口响应或页面跳转完成（最多 6 秒）
                wait_deadline = time.monotonic() + 6.0
                while time.monotonic() < wait_deadline:
                    if self.last_detail_record is not None:
                        # 给关联公告接口留少量落盘时间
                        time.sleep(0.8)
                        break
                    if self.captcha_guard.is_captcha_visible(page):
                        break
                    time.sleep(0.25)

                if self.captcha_guard.wait_for_human(page, f"打开详情：{self.pending_click_title[:30]}"):
                    self.session_stats["captchas_waited"] += 1

                # 兜底补充 DOM 渲染后的正文 HTML（防止某些子类型接口字段不同）
                if self.last_detail_record is not None:
                    try:
                        article_html = page.locator("article").first.inner_html(timeout=1_500)
                        if article_html and not self.last_detail_record.html_content:
                            self.last_detail_record.dom_fallback_html = article_html
                            self.raw_store.save_detail(self.last_detail_record)
                    except Exception:
                        pass

                # 返回列表页（实测 go_back 返回列表页不触发验证码）
                if "/gateway/list" not in page.url:
                    page.go_back(wait_until="domcontentloaded", timeout=15_000)
                    time.sleep(1.2)
            except Exception as exc:
                logger.warning("采集第 %d 条详情时出错：%s", idx + 1, exc)
                if "/gateway/list" not in page.url:
                    try:
                        page.go_back(wait_until="domcontentloaded", timeout=10_000)
                    except Exception:
                        pass

            self._sleep_interval(
                self.config.rate_limit.detail_delay_min,
                self.config.rate_limit.detail_delay_max,
            )

    def _locate_list_row(self, page: Any, title: str, index: int) -> Any | None:
        if title:
            for length in (34, 22, 14):
                prefix = title[:length].strip()
                if not prefix:
                    continue
                candidate = page.locator(f"text={prefix}").first
                try:
                    if candidate.is_visible(timeout=1_500):
                        return candidate
                except Exception:
                    continue
        # 兜底按列表项序号定位（匹配含日期的条目容器）
        rows = page.locator(".list-content li, .el-table__row, .gateway-list li")
        try:
            if rows.count() > index:
                return rows.nth(index)
        except Exception:
            pass
        return None

    def _sync_active_ui_context(self, page: Any) -> None:
        """在 watch 模式下尽量从当前 DOM 激活按钮识别所在子栏目。"""
        try:
            active_text = page.evaluate(
                """() => {
                    const activeEls = document.querySelectorAll(
                        '.is-active, .active, [class*="active"]'
                    );
                    return Array.from(activeEls)
                        .map(el => (el.innerText || '').trim())
                        .filter(Boolean)
                        .join(' | ');
                }"""
            )
            if active_text:
                spec = self.config.resolve_subtype_by_label(active_text)
                if spec is not None:
                    self.active_category = spec.category
                    self.active_subtype = spec.key
        except Exception:
            pass

    def _resolve_detail_endpoint(self, subtype: str) -> str | None:
        cached = self._resolved_detail_endpoints.get(subtype)
        if cached:
            return cached
        learned = self.state_db.get_learned_detail_endpoint(subtype)
        if learned:
            self._resolved_detail_endpoints[subtype] = learned
            return learned
        spec = self.config.subtypes.get(subtype)
        if spec and spec.known_detail_endpoints:
            path = spec.known_detail_endpoints[0]
            resolved = path if path.startswith("http") else f"{self.config.base_url}{path}"
            self._resolved_detail_endpoints[subtype] = resolved
            return resolved
        return None

    @staticmethod
    def _sleep_interval(min_s: float, max_s: float) -> None:
        time.sleep(random.uniform(min_s, max_s))

    def _effective_page_size(self) -> int:
        stats = getattr(self, "session_stats", None) or {}
        effective = stats.get("effective_page_size") or 0
        if effective > 0:
            return int(effective)
        configured = getattr(self, "page_size", 0) or 0
        if configured > 0:
            return int(configured)
        cfg = getattr(self, "config", None)
        if cfg is not None and getattr(cfg, "page_size", 0) > 0:
            return int(cfg.page_size)
        return DEFAULT_PAGE_SIZE

    def _resume_page(self, category: str, subtype: str) -> int:
        """按已覆盖记录数换算成当前页大小下的下一页，避免改页大小后跳空。"""
        progress = self.state_db.get_list_progress(
            category, subtype, self.current_filter_hash
        )
        if progress is None or progress.last_page < 1:
            return 1
        current_page_size = self._effective_page_size()
        return max(progress.covered // current_page_size + 1, 1)

    def _page_size_label(self) -> str:
        effective = self.session_stats.get("effective_page_size") or 0
        if effective:
            return f"{effective} 条/页"
        if self.page_size <= 0:
            return f"{DEFAULT_PAGE_SIZE} 条/页（默认）"
        return f"{self.page_size} 条/页（待首屏确认）"

    def _print_session_summary(self) -> None:
        table = Table(title="本次采集汇总")
        table.add_column("指标", style="cyan")
        table.add_column("数值", justify="right", style="green")
        table.add_row("已采列表页数", str(self.session_stats["list_pages"]))
        table.add_row("每页条数", self._page_size_label())
        table.add_row("新增公告索引", str(self.session_stats["new_items"]))
        table.add_row("已存公告全文", str(self.session_stats["details_saved"]))
        table.add_row("已存关联公告", str(self.session_stats["related_saved"]))
        table.add_row("滑块验证次数", str(self.session_stats["captchas_waited"]))
        self.console.print(table)
