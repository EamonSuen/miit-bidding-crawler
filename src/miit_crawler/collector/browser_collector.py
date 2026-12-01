"""Playwright 有头浏览器采集器：支持 watch / assist / details 三种合规采集模式。"""

from __future__ import annotations

import json
import logging
import random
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

from miit_crawler.config import AppConfig, SubtypeSpec
from miit_crawler.models import RawDetailRecord, utc_now_iso
from miit_crawler.storage import RawStore, StateDB
from miit_crawler.storage.state_db import compute_filter_hash

from .captcha_guard import CaptchaGuard
from .list_limit import (
    DEFAULT_SITE_LIMIT,
    LIST_LIMIT_URL_PATTERNS,
    MAX_LIST_LIMIT,
    rewrite_limit_body,
)
from .response_router import ParsedResponse, ResponseRouter, _normalize_short_date

logger = logging.getLogger(__name__)


class BrowserCollector:
    """工信部通信招标投标平台人机协同采集器。

    所有涉及人机验证码的环节均由用户在可见浏览器中手动完成，本采集器仅负责：
    1. 被动监听同源 JSON 响应并无损落盘；
    2. 在用户完成列表页验证后，礼貌地自动采集当前页详情与关联公告；
    3. 记录 SQLite 断点状态，支持随时 Ctrl+C 中断与下次续采。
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
        list_limit: int = 0,
    ) -> None:
        self.config = config
        self.config.ensure_dirs()
        self.console = console or Console()
        self.browser_channel = browser_channel
        self.profile_name = profile_name.strip() or "default"
        self.window_position = window_position
        self.window_size = window_size
        # 改写列表请求单页条数；0 表示保持站点前端固定的 15 条
        self.list_limit = max(0, min(list_limit, MAX_LIST_LIMIT))
        self._list_limit_context: Any = None
        self._list_limit_checked = False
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

        # 本次会话统计
        self.session_stats = {
            "list_pages": 0,
            "new_items": 0,
            "details_saved": 0,
            "related_saved": 0,
            "captchas_waited": 0,
            "list_limit_effective": 0,
        }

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
            "headless": False,
            "viewport": {"width": max(860, win_w - 20), "height": max(680, win_h - 100)},
            "locale": "zh-CN",
            "args": chrome_args,
        }
        if self.browser_channel and self.browser_channel != "chromium":
            try:
                return playwright.chromium.launch_persistent_context(
                    channel=self.browser_channel, **launch_kwargs
                )
            except Exception as exc:
                self.console.print(
                    f"[yellow]无法使用通道 '{self.browser_channel}' ({exc})，回退到内置 Chromium。[/yellow]"
                )
        return playwright.chromium.launch_persistent_context(**launch_kwargs)

    # ------------------------------------------------------------------
    # 列表单页条数改写（不涉及验证码）
    # ------------------------------------------------------------------
    def _install_list_limit_route(self, context: Any) -> None:
        """在上下文级别改写列表请求的 limit，使同样的数据量需要更少的分页请求。"""
        if self.list_limit <= 0:
            return
        self._list_limit_context = context
        for pattern in LIST_LIMIT_URL_PATTERNS:
            context.route(pattern, self._on_list_route)
        self.console.print(
            f"[cyan]单页条数改写已启用：列表请求 limit -> {self.list_limit}"
            f"（站点默认 {DEFAULT_SITE_LIMIT}）。服务端若不采纳，会在首页响应后自动回退。[/cyan]"
        )

    def _on_list_route(self, route: Any) -> None:
        rewritten = None
        headers = None
        try:
            request = route.request
            rewritten = rewrite_limit_body(request.post_data, self.list_limit)
            if rewritten is not None:
                # 请求体长度变化时避免沿用旧的 content-length
                headers = {
                    k: v for k, v in request.headers.items() if k.lower() != "content-length"
                }
        except Exception:
            rewritten = None
        if rewritten is None:
            route.continue_()
        else:
            route.continue_(post_data=rewritten, headers=headers)

    def _verify_list_limit(self, parsed: ParsedResponse) -> None:
        """以服务端返回的 pageSize 为准校验改写是否生效，不生效则立即停止改写。"""
        if self.list_limit <= 0 or self._list_limit_checked:
            return
        if not parsed.page_size:
            return
        self._list_limit_checked = True
        if parsed.page_size >= self.list_limit:
            self.session_stats["list_limit_effective"] = parsed.page_size
            self.console.print(
                f"[green]服务端已采纳单页 {parsed.page_size} 条，"
                "同样的数据量所需翻页（及滑块）次数相应减少。[/green]"
            )
            return
        self.console.print(
            f"[yellow]服务端未采纳 {self.list_limit} 条/页（实际返回 {parsed.page_size}），"
            "已自动停止改写并恢复站点默认分页。[/yellow]"
        )
        self.session_stats["list_limit_effective"] = parsed.page_size
        self.list_limit = 0
        context = self._list_limit_context
        if context is None:
            return
        for pattern in LIST_LIMIT_URL_PATTERNS:
            try:
                context.unroute(pattern)
            except Exception:
                pass

    def _attach_response_listener(self, page: Any) -> None:
        def on_response(response: Any) -> None:
            url = response.url
            if self.config.base_url not in url:
                return
            if response.status != 200:
                return

            content_type = (response.headers.get("content-type") or "").lower()
            if "json" not in content_type and "text/plain" not in content_type:
                return

            try:
                payload = response.json()
            except Exception:
                return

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
                self._verify_list_limit(parsed)
            self._handle_parsed_response(parsed, request_body=request_body)

        page.on("response", on_response)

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
            if parsed.subtype and parsed.subtype != "unknown":
                self.state_db.record_learned_endpoint(
                    subtype=parsed.subtype,
                    list_endpoint=parsed.url,
                    sample_request_json=request_body,
                )
            self.session_stats["list_pages"] += 1
            self.session_stats["new_items"] += new_cnt
            dates = [it.publish_date for it in parsed.list_items if it.publish_date]
            if dates:
                date_span = dates[0] if dates[0] == dates[-1] else f"{dates[0]}~{dates[-1]}"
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
                f"| 本页 {len(parsed.list_items)} ([green]+{new_cnt}[/green]) "
                f"| 累计 {indexed_total:,} 条"
                + (f" | {first_title}" if first_title else "")
            )
            return

        if parsed.kind == "detail" and parsed.detail_record is not None:
            rec = parsed.detail_record
            # 从状态库补齐标题和发布日期（如详情接口不返回 title/publishDate）
            meta = self.state_db.get_announcement_meta(rec.uuid)
            if meta:
                if not rec.title:
                    rec.title = str(meta.get("title") or "")
                if not rec.publish_date:
                    rec.publish_date = _normalize_short_date(str(meta.get("publish_date") or ""))
                if rec.category == "unknown" and meta.get("category"):
                    rec.category = str(meta["category"])
                if rec.subtype == "unknown" and meta.get("subtype"):
                    rec.subtype = str(meta["subtype"])

            saved_path = self.raw_store.save_detail(rec)
            self.last_detail_record = rec
            self.last_detail_path = saved_path
            self.state_db.mark_detail_fetched(
                uuid=rec.uuid,
                category=rec.category,
                subtype=rec.subtype,
                detail_file_path=str(saved_path.relative_to(self.config.root_dir)),
                title=rec.title,
                publish_date=rec.publish_date,
                bid_id=rec.bid_id,
                bid_package_id=rec.bid_package_id,
                detail_endpoint=rec.source_url.split("?", 1)[0],
            )
            if rec.subtype and rec.subtype != "unknown":
                self.state_db.record_learned_endpoint(
                    subtype=rec.subtype,
                    detail_endpoint=rec.source_url.split("?", 1)[0],
                )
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
                "已启动 [bold]被动监听采集模式 (watch)[/bold]。\n"
                "1. 请在弹出的浏览器中自由点击「中标候选人公示/中标结果公示/中标业绩公示」或「招标公告」等栏目；\n"
                "2. 遇到滑块验证时直接手动完成，翻页与点击详情都会被自动无损落盘至 data/raw/ 与 SQLite；\n"
                "3. 随时在终端按 [bold]Ctrl+C[/bold] 或关闭浏览器即可安全退出并保留断点。",
                title="MIIT 招投标平台被动监听采集",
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
                self.console.print("\n[yellow]收到中断信号，正在安全收尾...[/yellow]")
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

        pages_label = "不限（采至末页）" if max_pages <= 0 else str(max_pages)
        self.console.print(
            Panel(
                f"窗口标识：[bold]{self.profile_name}[/bold] | 采集目标：[bold]{target}[/bold] -> "
                f"{', '.join(s.label for s in specs)}\n"
                f"时间范围：{start_date or '不限'} ~ {end_date or '不限'} | "
                f"每子栏目最多页数：{pages_label} | 自动采集本页详情：{'是' if fetch_details else '否'}\n"
                f"单页请求条数：{self._list_limit_label()}\n"
                "合规说明：每次切换栏目或翻页触发滑块验证码时，脚本都会自动暂停等待您手动完成。",
                title=f"MIIT 招投标平台人机协同采集 [{self.profile_name}]",
                border_style="green",
            )
        )

        with sync_playwright() as pw:
            context = self._launch_context(pw)
            self._install_list_limit_route(context)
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
                self.console.print("\n[yellow]收到中断信号，已保存当前断点，下次可继续采。[/yellow]")
            except Exception as exc:
                if "closed" in str(exc).lower() or page.is_closed():
                    self.console.print(
                        f"\n[yellow][{self.profile_name}] 检测到浏览器窗口已关闭，已安全保存当前断点。[/yellow]"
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
        delay_min: float = 0.7,
        delay_max: float = 1.1,
    ) -> None:
        """对状态库中已有 UUID 但未抓详情的记录进行礼貌补采（默认严格串行避免触发网关并发限流）。"""
        from playwright.sync_api import sync_playwright

        batch_size = max(1, min(int(concurrency), 4))
        eff_delay_min = max(0.4, float(delay_min))
        eff_delay_max = max(eff_delay_min, float(delay_max))

        specs = self.config.list_target_subtypes(target)
        target_pairs = [(s.category, s.key) for s in specs]
        skipped_uuids: set[str] = set()

        def _fetch_batch(max_remaining: int | None) -> list[dict[str, Any]]:
            fetch_cap = (
                max(batch_size * 4, 40)
                if max_remaining is None
                else min(max_remaining + len(skipped_uuids), max(batch_size * 4, 40))
            )
            batch: list[dict[str, Any]] = []
            for spec in specs:
                rows = self.state_db.get_pending_details(
                    category=spec.category, subtype=spec.key, limit=fetch_cap
                )
                for row in rows:
                    if row["uuid"] not in skipped_uuids:
                        batch.append(row)
                        if max_remaining is not None and len(batch) >= max_remaining:
                            return batch
                        if len(batch) >= max(batch_size * 4, 20):
                            return batch
            return batch

        initial_limit = limit if limit > 0 else None
        pending = _fetch_batch(initial_limit)
        if not pending and not follow:
            self.console.print("[green]没有待补采的公告详情记录。[/green]")
            return

        mode_hint = (
            f"持续监听 (--follow，轮询 {poll_interval:.0f}s)"
            if follow
            else "单次补采"
        )
        self.console.print(
            f"[cyan]详情补采已启动：{mode_hint} | 并发 {batch_size} | 间隔 "
            f"{eff_delay_min:.2f}~{eff_delay_max:.2f}s（按 Ctrl+C 随时安全退出）[/cyan]"
        )

        with sync_playwright() as pw:
            context = self._launch_context(pw)
            page = context.pages[0] if context.pages else context.new_page()
            page.goto(self.config.gateway_url, wait_until="load", timeout=60_000)
            time.sleep(2.0)

            fetched_count = 0
            start_ts = time.monotonic()
            stop_requested = False
            self._quiet_detail_log = True

            done_now, pending_now = self.state_db.count_details_progress(target_pairs)
            init_total = (
                min(done_now + limit, done_now + pending_now)
                if limit > 0
                else max(done_now + pending_now - len(skipped_uuids), done_now)
            )

            progress = Progress(
                SpinnerColumn(),
                TextColumn("[bold cyan]{task.description}"),
                BarColumn(bar_width=28),
                TaskProgressColumn(),
                MofNCompleteColumn(),
                TextColumn("[green]{task.fields[rate]}"),
                TimeElapsedColumn(),
                TextColumn("剩余"),
                TimeRemainingColumn(),
                console=self.console,
                refresh_per_second=4,
            )

            try:
                with progress:
                    task_id = progress.add_task(
                        "全文补采",
                        total=max(init_total, 1),
                        completed=done_now,
                        rate="0 条/分",
                    )
                    while not page.is_closed() and not stop_requested:
                        rem_limit = (limit - fetched_count) if limit > 0 else None
                        if rem_limit is not None and rem_limit <= 0:
                            break
                        pending = _fetch_batch(rem_limit)
                        if not pending:
                            done_now, pending_now = self.state_db.count_details_progress(target_pairs)
                            eff_total = max(done_now + pending_now - len(skipped_uuids), done_now, 1)
                            progress.update(
                                task_id,
                                description="等待新页" if follow else "全部完成",
                                total=eff_total,
                                completed=done_now,
                            )
                            if not follow:
                                break
                            time.sleep(poll_interval)
                            continue

                        progress.update(task_id, description="全文补采")
                        for offset in range(0, len(pending), batch_size):
                            if page.is_closed() or stop_requested:
                                break
                            chunk = pending[offset : offset + batch_size]
                            if limit > 0:
                                chunk = chunk[: max(0, limit - fetched_count)]
                                if not chunk:
                                    stop_requested = True
                                    break

                            req_items: list[dict[str, Any]] = []
                            row_by_uuid: dict[str, tuple[dict[str, Any], str]] = {}
                            for row in chunk:
                                subtype = row["subtype"]
                                uuid = row["uuid"]
                                endpoint = self._resolve_detail_endpoint(subtype)
                                if not endpoint:
                                    progress.console.print(
                                        f"[yellow]跳过 {subtype}（尚未学习到该子栏目的详情接口）。[/yellow]"
                                    )
                                    skipped_uuids.add(uuid)
                                    continue
                                req_url = (
                                    f"{endpoint}&uuid={uuid}"
                                    if "?" in endpoint
                                    else f"{endpoint}?uuid={uuid}"
                                )
                                req_items.append({"uuid": uuid, "url": req_url})
                                row_by_uuid[uuid] = (row, req_url)

                            if not req_items:
                                continue

                            results = page.evaluate(
                                """async (items) => {
                                    return await Promise.all(items.map(async (item) => {
                                        try {
                                            const resp = await fetch(item.url, {
                                                credentials: 'include',
                                                headers: { 'Accept': 'application/json, text/plain, */*' }
                                            });
                                            const text = await resp.text();
                                            const contentType = resp.headers.get('content-type') || '';
                                            return {
                                                uuid: item.uuid,
                                                status: resp.status,
                                                contentType,
                                                text,
                                                error: ''
                                            };
                                        } catch (e) {
                                            return {
                                                uuid: item.uuid,
                                                status: 0,
                                                contentType: '',
                                                text: '',
                                                error: String(e)
                                            };
                                        }
                                    }));
                                }""",
                                req_items,
                            )

                            for res in results:
                                uuid = res["uuid"]
                                row, req_url = row_by_uuid[uuid]
                                subtype = row["subtype"]

                                if res.get("error"):
                                    progress.console.print(
                                        f"[red]请求异常 ({res['error']})，已立即停止补采以保护连接。[/red]"
                                    )
                                    stop_requested = True
                                    break

                                if res["status"] != 200:
                                    if (
                                        res["status"] == 500
                                        and "StreamConstraintsException" in (res.get("text") or "")
                                    ):
                                        progress.console.print(
                                            f"[yellow]跳过超长公告 UUID={uuid}（服务端 5MB JSON 上限报错）。[/yellow]"
                                        )
                                        skipped_uuids.add(uuid)
                                        continue
                                    snippet = (res.get("text") or "").strip().replace("\n", " ")[:120]
                                    progress.console.print(
                                        f"[red]接口返回 HTTP {res['status']} ({res.get('contentType', '')}) | "
                                        f"摘要: {snippet or '<空>'} — 已立即停止补采以遵守站点限制。[/red]"
                                    )
                                    stop_requested = True
                                    break

                                try:
                                    payload = json.loads(res["text"])
                                except json.JSONDecodeError:
                                    snippet = (res.get("text") or "").strip().replace("\n", " ")[:120]
                                    progress.console.print(
                                        f"[red]响应非 JSON（status=200, type={res.get('contentType', '')}, "
                                        f"摘要={snippet or '<空响应>'}）——可能触发限流或会话未就绪，已立即停止。[/red]"
                                    )
                                    stop_requested = True
                                    break

                                if not isinstance(payload, dict) or payload.get("code") != 0:
                                    progress.console.print(
                                        f"[red]接口返回非成功状态（code={payload.get('code') if isinstance(payload, dict) else '?'}），"
                                        "已立即停止补采。[/red]"
                                    )
                                    stop_requested = True
                                    break

                                self.active_category = row["category"]
                                self.active_subtype = subtype
                                self.pending_click_title = row.get("title") or ""
                                self.pending_click_date = row.get("publish_date") or ""
                                parsed = self.router.classify_and_parse(
                                    url=req_url,
                                    payload=payload,
                                    active_category=row["category"],
                                    active_subtype=subtype,
                                    active_page_url=page.url,
                                    fallback_title=self.pending_click_title,
                                    fallback_publish_date=self.pending_click_date,
                                )
                                if parsed.kind == "detail":
                                    self._handle_parsed_response(parsed)
                                    fetched_count += 1
                                    rec = parsed.detail_record
                                    if rec is not None:
                                        dt_txt = rec.publish_date or "----"
                                        progress.console.print(
                                            f"[green]✓[/green] [dim]{dt_txt}[/dim] | {rec.title or rec.uuid}"
                                        )
                                else:
                                    skipped_uuids.add(uuid)

                            done_now, pending_now = self.state_db.count_details_progress(target_pairs)
                            elapsed_min = max((time.monotonic() - start_ts) / 60.0, 1e-6)
                            rate_val = fetched_count / elapsed_min
                            eff_total = (
                                min(done_now + max(0, limit - fetched_count), done_now + pending_now)
                                if limit > 0
                                else max(done_now + pending_now - len(skipped_uuids), done_now, 1)
                            )
                            progress.update(
                                task_id,
                                total=eff_total,
                                completed=done_now,
                                rate=f"{rate_val:.0f} 条/分",
                            )

                            if not stop_requested:
                                self._polite_sleep(eff_delay_min, eff_delay_max)
            except KeyboardInterrupt:
                self.console.print("\n[yellow]收到中断信号，已保存当前补采进度。[/yellow]")
            finally:
                self._quiet_detail_log = False
                try:
                    context.close()
                except Exception:
                    pass

        self.console.print(
            f"[green]本次补采完成：新增保存 {fetched_count} 条详情（跳过无效记录 {len(skipped_uuids)} 条）。[/green]"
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

        # 冷启动时等待最多 10 秒，直到验证码弹窗或列表数据出现，避免抢跑判空
        ready_deadline = time.monotonic() + 10.0
        while time.monotonic() < ready_deadline:
            if self.captcha_guard.is_captcha_visible(page) or self.captcha_guard.captcha_triggered_flag:
                break
            if self.session_stats["list_pages"] > 0:
                break
            time.sleep(0.35)

        if self.captcha_guard.wait_for_human(page, f"[{self.profile_name}] 首次进入公告列表页"):
            self.session_stats["captchas_waited"] += 1
        time.sleep(1.0)

    def _click_sidebar_category(self, page: Any, category: str) -> bool:
        """忽略换行与空白，精准点击左侧主栏目菜单项。"""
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
                        let bestLen = Infinity;
                        for (const el of els) {
                            const rect = el.getBoundingClientRect();
                            if (rect.width <= 0 || rect.height <= 0 || rect.left > 450) continue;
                            const txt = (el.innerText || '').replace(/\\s+/g, '');
                            if (kws.every(k => txt.includes(k)) && txt.length < bestLen) {
                                best = el;
                                bestLen = txt.length;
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

    def _is_text_currently_visible(self, page: Any, text: str) -> bool:
        try:
            # 使用 exact=True 仅匹配顶部独立子标签，避免误匹配左侧主栏目组合文案
            return page.get_by_text(text, exact=True).first.is_visible(timeout=800)
        except Exception:
            return False

    def _is_subtab_active(self, page: Any, label: str) -> bool:
        try:
            return bool(
                page.evaluate(
                    """(targetLabel) => {
                        const candidates = Array.from(document.querySelectorAll('button, div, span, li, a'))
                            .filter(el => (el.innerText || '').trim() === targetLabel);
                        for (const el of candidates) {
                            const cls = (el.className || '').toString().toLowerCase();
                            const bg = window.getComputedStyle(el).backgroundColor || '';
                            if (cls.includes('active') || cls.includes('primary') || cls.includes('checked')) {
                                return true;
                            }
                            // 蓝色高亮激活胶囊按钮（rgb 中 B 分量显著高于 R）
                            const m = bg.match(/rgba?\\((\\d+),\\s*(\\d+),\\s*(\\d+)/);
                            if (m && Number(m[3]) > 160 && Number(m[1]) < 100) {
                                return true;
                            }
                        }
                        return false;
                    }""",
                    label,
                )
            )
        except Exception:
            return False

    def _wait_for_list_loaded(self, page: Any, prev_list_pages: int, timeout_s: float = 8.0) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if self.session_stats["list_pages"] > prev_list_pages:
                return
            time.sleep(0.1)

    def _ensure_on_subtype(
        self,
        page: Any,
        spec: SubtypeSpec,
        *,
        start_date: str,
        end_date: str,
        all_validity: bool,
    ) -> None:
        """确保浏览器停留在目标子栏目列表页（用于首次进入或手动刷新后的自愈恢复）。"""
        if page.is_closed():
            return
        if "/gateway/list" not in page.url:
            self._open_list_gateway(page, preferred_category=spec.category)

        # 1. 仅当当前未处于该主栏目时才点击左侧主栏目（忽略换行精准点击）
        if not self._is_text_currently_visible(page, spec.label):
            prev_pages = self.session_stats["list_pages"]
            if self._click_sidebar_category(page, spec.category):
                deadline = time.monotonic() + 6.0
                while time.monotonic() < deadline:
                    if (
                        self.captcha_guard.is_captcha_visible(page)
                        or self.session_stats["list_pages"] > prev_pages
                    ):
                        break
                    time.sleep(0.25)
                if self.captcha_guard.wait_for_human(
                    page, f"[{self.profile_name}] 切换主栏目：{spec.sidebar_label}"
                ):
                    self.session_stats["captchas_waited"] += 1
                self._wait_for_list_loaded(page, prev_pages)

        # 2. 仅当目标子标签尚未高亮激活时才点击切换子标签（exact=True 防误点左侧栏）
        if not self._is_subtab_active(page, spec.label):
            prev_pages = self.session_stats["list_pages"]
            subtab = page.get_by_text(spec.label, exact=True).first
            if subtab.is_visible(timeout=5_000):
                subtab.click()
                deadline = time.monotonic() + 6.0
                while time.monotonic() < deadline:
                    if (
                        self.captcha_guard.is_captcha_visible(page)
                        or self.session_stats["list_pages"] > prev_pages
                    ):
                        break
                    time.sleep(0.25)
                if self.captcha_guard.wait_for_human(
                    page, f"[{self.profile_name}] 切换子标签：{spec.label}"
                ):
                    self.session_stats["captchas_waited"] += 1
                self._wait_for_list_loaded(page, prev_pages)

        # 3. 仅在用户显式指定筛选条件时才点“查询”
        self._apply_filters(
            page,
            start_date=start_date,
            end_date=end_date,
            all_validity=all_validity,
            label=spec.label,
        )

    def _is_on_expected_subtype(self, page: Any, spec: SubtypeSpec) -> bool:
        if page.is_closed():
            return False
        try:
            if "/gateway/list" not in page.url:
                return False
            return self._is_text_currently_visible(page, spec.label) and self._is_subtab_active(
                page, spec.label
            )
        except Exception:
            return False

    def _page_progress_fields(self, current_page: int) -> dict[str, str]:
        """按服务端最近一次返回的 totalPage 实时给出真实页码与剩余页数。

        SPA 翻页不会刷新页面，总页数只能来自列表接口响应，因此每页都要重新取。
        """
        remote = (
            self.last_list_event.total_pages
            if (self.last_list_event and self.last_list_event.total_pages)
            else 0
        )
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
        self.console.print(
            f"\n[bold magenta]=== 开始采集：{spec.category} / {spec.label} ===[/bold magenta]"
        )

        # 先在进入本次会话切换前读取已有断点，避免把刚加载的第 1 页误判为“已完成并跳过”
        prior_progress = (
            self.state_db.get_list_progress(
                spec.category, spec.key, self.current_filter_hash
            )
            if (resume and start_page == 1)
            else None
        )

        self._ensure_on_subtype(
            page,
            spec,
            start_date=start_date,
            end_date=end_date,
            all_validity=all_validity,
        )

        # 4. 计算起始页（支持断点续采；页大小变化时按记录偏移换算，避免跳空）
        limit_now = self.list_limit or DEFAULT_SITE_LIMIT
        # 显式指定起始页属于补采：刷新恢复时只重试当前页，不能被更高的历史断点带走
        explicit_backfill = start_page > 1
        effective_start = start_page
        if prior_progress and prior_progress.last_page >= 1:
            effective_start = max(prior_progress.covered // limit_now + 1, 1)
            if prior_progress.page_size != limit_now:
                self.console.print(
                    f"[cyan][{self.profile_name}] 上次按 {prior_progress.page_size} 条/页采至第 "
                    f"{prior_progress.last_page} 页（约 {prior_progress.covered} 条），本次 "
                    f"{limit_now} 条/页，已换算为第 {effective_start} 页继续，避免页边界错位。[/cyan]"
                )
            else:
                self.console.print(
                    f"[cyan][{self.profile_name}] 检测到断点记录（上次已采至第 "
                    f"{prior_progress.last_page} 页），将跳至第 {effective_start} 页继续。[/cyan]"
                )

        if effective_start > 1:
            self._jump_to_page(page, effective_start, spec.label)

        # 5. 逐页采集（max_pages <= 0 表示全量采至最后一页），支持手动刷新自愈恢复
        pages_processed = 0
        current_page = effective_start
        start_ts = time.monotonic()

        remote_pages = (
            self.last_list_event.total_pages
            if (self.last_list_event and self.last_list_event.total_pages)
            else 0
        )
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
                    status="[cyan]就绪[/cyan]",
                )

                def _set_status(msg: str) -> None:
                    progress.update(task_id, status=msg)

                def _recover(reason: str, target_pg: int) -> None:
                    """检测到手动刷新或跳离当前子栏目时，自动回到目标栏目并跳回对应页码。"""
                    # 补采时只重试当前页；正常采集时以状态库中已入库的下一页为准
                    db_next = (
                        target_pg
                        if explicit_backfill
                        else self._resume_page(spec.category, spec.key)
                    )
                    resume_pg = max(target_pg, db_next) if resume else target_pg
                    progress.console.print(
                        f"[yellow]↻ {reason}，正在自动恢复至「{spec.label}」第 {resume_pg} 页...[/yellow]"
                    )
                    _set_status("[yellow]刷新恢复中...[/yellow]")
                    time.sleep(1.2)
                    self._ensure_on_subtype(
                        page,
                        spec,
                        start_date=start_date,
                        end_date=end_date,
                        all_validity=all_validity,
                    )
                    if resume_pg > 1 and not page.is_closed():
                        self._jump_to_page(page, resume_pg, spec.label)

                self.captcha_guard.status_callback = _set_status

                while max_pages <= 0 or pages_processed < max_pages:
                    if page.is_closed():
                        break
                    try:
                        # 检测是否因手动刷新离开了目标列表页
                        if not self._is_on_expected_subtype(page, spec):
                            _recover("检测到页面刷新或离开当前栏目", current_page)
                            current_page = (
                                max(current_page, self._resume_page(spec.category, spec.key))
                                if (resume and not explicit_backfill)
                                else current_page
                            )
                            continue

                        if self.captcha_guard.wait_for_human(
                            page, f"[{self.profile_name}] {spec.label} 第 {current_page} 页"
                        ):
                            self.session_stats["captchas_waited"] += 1

                        if not self._is_on_expected_subtype(page, spec):
                            _recover("验证期间检测到页面刷新", current_page)
                            continue

                        # 若列表尚未渲染出条目，最多再等 6 秒避免过早判空
                        if not (self.last_list_event and self.last_list_event.list_items):
                            self._wait_for_list_loaded(
                                page, self.session_stats["list_pages"] - 1, timeout_s=6.0
                            )

                        if fetch_details:
                            _set_status("[cyan]采本页详情...[/cyan]")
                            time.sleep(0.6)
                            self._collect_current_page_details(page, spec)

                        pages_processed += 1
                        elapsed_min = max((time.monotonic() - start_ts) / 60.0, 1e-6)
                        page_rate = pages_processed / elapsed_min
                        if self.last_list_event and self.last_list_event.total_pages:
                            remote_pages = self.last_list_event.total_pages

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

                        if page.is_closed():
                            break

                        _set_status(f"[cyan]翻至第 {current_page + 1} 页...[/cyan]")
                        prev_pages = self.session_stats["list_pages"]
                        next_state = self._click_next_page(
                            page,
                            current_page + 1,
                            spec.label,
                            prev_pages=prev_pages,
                            remote_total_pages=remote_pages,
                        )
                        if next_state == "end":
                            progress.console.print(
                                f"[green][{self.profile_name}] {spec.label} 已到达最后一页，本子栏目采集结束。[/green]"
                            )
                            break
                        if next_state == "lost":
                            _recover("翻页时检测到页面刷新或元素重载", current_page + 1)
                            continue

                        self._wait_for_list_loaded(page, prev_pages)
                        current_page += 1
                        progress.update(
                            task_id,
                            **self._page_progress_fields(current_page),
                            status="[cyan]已翻页[/cyan]",
                        )

                        if fetch_details:
                            self._polite_sleep(
                                self.config.rate_limit.page_delay_min,
                                self.config.rate_limit.page_delay_max,
                            )
                        else:
                            self._polite_sleep(
                                self.config.rate_limit.list_only_page_delay_min,
                                self.config.rate_limit.list_only_page_delay_max,
                            )
                    except KeyboardInterrupt:
                        raise
                    except Exception as exc:
                        if page.is_closed() or "closed" in str(exc).lower():
                            break
                        logger.warning("单页循环捕获瞬时异常，尝试自愈恢复：%s", exc)
                        _recover("页面刷新导致上下文重建", current_page)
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
                    if self.captcha_guard.wait_for_human(page, f"{label} 条件查询"):
                        self.session_stats["captchas_waited"] += 1
            except Exception:
                pass

    def _jump_to_page(self, page: Any, target_page: int, label: str) -> None:
        try:
            jump_input = page.locator(".el-pagination__editor input").first
            if jump_input.is_visible(timeout=3_000):
                prev_pages = self.session_stats["list_pages"]
                jump_input.fill(str(target_page))
                jump_input.press("Enter")
                deadline = time.monotonic() + 2.5
                while time.monotonic() < deadline:
                    if (
                        self.captcha_guard.is_captcha_visible(page)
                        or self.session_stats["list_pages"] > prev_pages
                    ):
                        break
                    time.sleep(0.1)
                if self.captcha_guard.wait_for_human(page, f"{label} 跳转至第 {target_page} 页"):
                    self.session_stats["captchas_waited"] += 1
                self._wait_for_list_loaded(page, prev_pages)
        except Exception as exc:
            out_console = (
                self._active_progress.console if self._active_progress is not None else self.console
            )
            out_console.print(f"[yellow]自动跳页失败 ({exc})，请直接在浏览器翻到目标页。[/yellow]")

    def _click_next_page(
        self,
        page: Any,
        next_page_num: int,
        label: str,
        *,
        prev_pages: int | None = None,
        remote_total_pages: int = 0,
    ) -> str:
        """点击下一页，返回 'clicked' / 'end'（确认到达真实末页） / 'lost'（刷新或页面脱离）。"""
        next_btn = page.locator("button.btn-next").first
        try:
            if not next_btn.is_visible(timeout=3_000):
                return "lost"
            if next_btn.is_disabled():
                # 仅当确实已到达远端总页数时才判定为末页；否则视为刷新清空状态触发自愈
                if remote_total_pages > 0 and next_page_num > remote_total_pages:
                    return "end"
                if remote_total_pages == 0 and self.last_list_event and self.last_list_event.list_items:
                    return "end"
                return "lost"
            base_pages = prev_pages if prev_pages is not None else self.session_stats["list_pages"]
            next_btn.click()
            # 事件驱动等待：滑块弹窗或新页列表一出现即立刻继续
            deadline = time.monotonic() + 2.5
            while time.monotonic() < deadline:
                if (
                    self.captcha_guard.is_captcha_visible(page)
                    or self.session_stats["list_pages"] > base_pages
                ):
                    break
                time.sleep(0.1)
            if self.captcha_guard.wait_for_human(page, f"{label} 翻至第 {next_page_num} 页"):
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
            else (self.list_limit or self.config.page_size)
        )
        for idx in range(row_count):
            expected_item = current_items[idx] if idx < len(current_items) else None
            if expected_item and self.state_db.is_detail_fetched(expected_item.uuid):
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

            self._polite_sleep(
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
        learned = self.state_db.get_learned_detail_endpoint(subtype)
        if learned:
            return learned
        spec = self.config.subtypes.get(subtype)
        if spec and spec.known_detail_endpoints:
            path = spec.known_detail_endpoints[0]
            return path if path.startswith("http") else f"{self.config.base_url}{path}"
        return None

    @staticmethod
    def _polite_sleep(min_s: float, max_s: float) -> None:
        time.sleep(random.uniform(min_s, max_s))

    def _resume_page(self, category: str, subtype: str) -> int:
        """按已覆盖记录数换算成当前页大小下的下一页，避免改页大小后跳空。"""
        progress = self.state_db.get_list_progress(
            category, subtype, self.current_filter_hash
        )
        if progress is None or progress.last_page < 1:
            return 1
        limit_now = self.list_limit or DEFAULT_SITE_LIMIT
        return max(progress.covered // limit_now + 1, 1)

    def _list_limit_label(self) -> str:
        effective = self.session_stats.get("list_limit_effective") or 0
        if effective:
            return f"{effective} 条（服务端实际返回）"
        if self.list_limit <= 0:
            return f"站点默认 {DEFAULT_SITE_LIMIT} 条"
        return f"改写为 {self.list_limit} 条（待首屏响应确认）"

    def _print_session_summary(self) -> None:
        table = Table(title="本次采集会话汇总")
        table.add_column("指标", style="cyan")
        table.add_column("数量", justify="right", style="green")
        table.add_row("捕获列表页数", str(self.session_stats["list_pages"]))
        table.add_row("单页请求条数", self._list_limit_label())
        table.add_row("新增索引条数", str(self.session_stats["new_items"]))
        table.add_row("保存详情条数", str(self.session_stats["details_saved"]))
        table.add_row("关联公告条数", str(self.session_stats["related_saved"]))
        table.add_row("人工验证次数", str(self.session_stats["captchas_waited"]))
        self.console.print(table)
