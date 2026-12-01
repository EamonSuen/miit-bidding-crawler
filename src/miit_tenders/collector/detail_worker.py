"""步骤二（全文补采）的工作循环：领取任务、请求、落库、去重。

浏览器交互仍由 :class:`BrowserCollector` 提供，这里只负责排队与去重：

1. **下载前**：领取任务时跳过已采/已永久跳过的记录；领取到的记录若本地
   ``data/raw/details`` 里已有同 UUID 文件，直接补标记，不再联网。
2. **下载中**：SQLite ``BEGIN IMMEDIATE`` 领取 + 租约，保证同一条公告在同一时刻
   只属于一个进程；本进程异常退出后租约到期自动可被其他进程接手。
3. **下载后**：落盘 + 标记一次完成；无法解析或超长的记录写入持久跳过标记，
   下一轮（以及其他并行进程）都不会再重复下载。
"""

from __future__ import annotations

import json
import os
import socket
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable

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

if TYPE_CHECKING:  # pragma: no cover - 仅用于类型提示
    from .browser_collector import BrowserCollector

CLAIM_LEASE_SECONDS = 300.0
CLAIM_RENEW_INTERVAL_SECONDS = 90.0
MAX_CONSECUTIVE_FAILURES = 5
RATE_LIMIT_BACKOFF_SECONDS = 15.0
SOFT_LIMIT_BACKOFF_SECONDS = 10.0
RETRY_BACKOFF_SECONDS = 5.0
FETCH_TIMEOUT_MS = 25_000
HEARTBEAT_INTERVAL_SECONDS = 20.0
RATE_LIMIT_STATUS = {403, 409, 429, 502, 503, 504}
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_CAPTCHA = 3
EXIT_INTERRUPTED = 130


@dataclass
class _AdaptivePacer:
    """单节点自适应节拍器（按请求起止周期控频 + AIMD 拥塞控制）。

    核心思路：
    1. 用「起止周期（start-to-start）」替代「完成后固定休眠」：
       - 慢节点（海外高延迟代理）不再在 1.5s 网络往返后又固定白睡 1s，吞吐更高；
       - 快节点（本地直连/低延迟代理）被平滑限制在合理周期内，不会以 2 倍 QPS 冲穿单 IP 限流墙。
    2. 根据节点实时反馈执行 AIMD 自适应：
       - 命中限流或非 JSON 拦截时乘性降速，并记住安全下界，避免反复退出重启；
       - 连续稳定成功一定批次后缓慢回探提速，自动收敛到该 IP 的最高稳定速率。
    """

    delay_min: float
    delay_max: float
    batch_size: int = 1
    min_post_gap: float = 0.0
    floor_cycle: float = 0.0
    max_cycle: float = 0.0
    target_cycle: float = 0.0
    learned_floor: float = 0.0
    clean_streak: int = 0
    long_clean_streak: int = 0
    throttle_events: int = 0

    def __post_init__(self) -> None:
        d_min = max(0.4, float(self.delay_min))
        d_max = max(d_min, float(self.delay_max))
        self.delay_min = d_min
        self.delay_max = d_max
        scale = 1.0 + 0.55 * max(0, int(self.batch_size) - 1)
        self.min_post_gap = round(max(0.25, min(0.45, d_min * 0.4)), 3)
        self.floor_cycle = round(max(d_min * 1.5, d_max * 1.15) * scale, 3)
        self.target_cycle = round(max(d_min * 1.9, d_max * 1.35) * scale, 3)
        self.max_cycle = round(max(6.0 * scale, self.target_cycle * 3.5), 3)
        self.learned_floor = self.floor_cycle

    def on_success(self, count: int = 1) -> None:
        inc = max(1, int(count))
        self.clean_streak += inc
        self.long_clean_streak += inc
        if self.long_clean_streak >= 120 and self.learned_floor > self.floor_cycle:
            self.learned_floor = round(
                max(self.floor_cycle, self.learned_floor - 0.08), 3
            )
            self.long_clean_streak = 0
        if self.clean_streak >= 20:
            self.clean_streak = 0
            if self.target_cycle > self.learned_floor:
                step = max(0.06, (self.target_cycle - self.learned_floor) * 0.15)
                self.target_cycle = round(
                    max(self.learned_floor, self.target_cycle - step), 3
                )

    def on_throttle(self, *, severe: bool = True) -> float:
        prev = self.target_cycle
        self.clean_streak = 0
        self.long_clean_streak = 0
        self.throttle_events += 1
        factor = 1.5 if severe else 1.35
        floor_margin = 1.18 if severe else 1.12
        self.learned_floor = round(
            min(self.max_cycle, max(self.learned_floor, prev * floor_margin)), 3
        )
        self.target_cycle = round(
            min(self.max_cycle, max(self.learned_floor, prev * factor)), 3
        )
        return self.target_cycle

    def sleep_range(self, elapsed: float) -> tuple[float, float]:
        elapsed_s = max(0.0, float(elapsed))
        lo_cycle = self.target_cycle * 0.85
        hi_cycle = self.target_cycle * 1.15
        sleep_min = max(self.min_post_gap, lo_cycle - elapsed_s)
        sleep_max = max(sleep_min + 0.12, hi_cycle - elapsed_s)
        return round(sleep_min, 3), round(sleep_max, 3)


def _backoff_seconds(consecutive_failures: int, outcome: str) -> float:
    """按连续失败次数与异常类型计算指数退避秒数。"""
    step = max(0, int(consecutive_failures) - 1)
    if outcome == "backoff":
        return float(min(90.0, RATE_LIMIT_BACKOFF_SECONDS * (2**step)))
    if outcome == "soft_limit":
        return float(min(75.0, SOFT_LIMIT_BACKOFF_SECONDS * (2**step)))
    return float(min(45.0, RETRY_BACKOFF_SECONDS * (2.2**step)))


def _sleep_with_heartbeat(
    seconds: float,
    touch_fn: Callable[[], None],
    *,
    step: float = HEARTBEAT_INTERVAL_SECONDS,
) -> None:
    """分段休眠并在长退避期间持续刷新心跳（按步长扣减，兼容单测 mock time.sleep）。"""
    remaining = max(0.0, float(seconds))
    chunk_s = max(1.0, float(step))
    while remaining > 0.0:
        nap = min(remaining, chunk_s)
        time.sleep(nap)
        remaining -= nap
        if remaining > 0.0:
            touch_fn()

_FETCH_JS = """
async ({ items, timeoutMs }) => {
    const limitMs = Math.max(3000, Number(timeoutMs) || 25000);
    return await Promise.all(items.map(async (item) => {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), limitMs);
        try {
            const resp = await fetch(item.url, {
                credentials: 'include',
                signal: controller.signal,
                headers: { 'Accept': 'application/json, text/plain, */*' }
            });
            const text = await resp.text();
            const contentType = resp.headers.get('content-type') || '';
            return { uuid: item.uuid, status: resp.status, contentType, text, error: '' };
        } catch (e) {
            const msg = (e && e.name === 'AbortError')
                ? `请求超时 (${Math.round(limitMs / 1000)}s)`
                : String(e);
            return { uuid: item.uuid, status: 0, contentType: '', text: '', error: msg };
        } finally {
            clearTimeout(timer);
        }
    }));
}
"""


def run_detail_backfill(
    collector: "BrowserCollector",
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
) -> int:
    """在单个浏览器上下文里跑全文补采；可与其他进程并行。返回退出码（0 正常，1 异常中止，130 中断）。"""
    from playwright.sync_api import sync_playwright

    console = collector.console
    state_db = collector.state_db
    raw_store = collector.raw_store
    config = collector.config
    owner = collector.claim_owner

    batch_size = max(1, min(int(concurrency), 4))
    delay_min_s = max(0.4, float(delay_min))
    delay_max_s = max(delay_min_s, float(delay_max))
    pacer = _AdaptivePacer(delay_min_s, delay_max_s, batch_size=batch_size)
    claim_size = max(batch_size * 4, 12)
    plain = not console.is_terminal

    specs = config.list_target_subtypes(target)
    target_pairs = [(spec.category, spec.key) for spec in specs]

    if retry_skipped:
        cleared = state_db.clear_detail_skips(target_pairs)
        console.print(f"[yellow]已重置 {cleared} 条历史跳过记录，本轮会重新尝试。[/yellow]")
    if reconcile:
        stats = state_db.reconcile_detail_state(raw_store, target_pairs)
        console.print(
            f"[cyan]对账完成：raw 已有但库未标记 → 补标记 {stats['absorbed_existing_file']} 条；"
            f"库标记已采但文件缺失 → 退回待采 {stats['reset_missing_file']} 条。[/cyan]"
        )

    # 清掉本进程名（host:pid:worker）上次残留的领取，避免异常退出后长期占坑
    state_db.release_detail_claims(owner)

    done_now, pending_now, skipped_total = state_db.count_details_summary(target_pairs)
    pending_effective = max(pending_now - skipped_total, 0)
    if pending_effective == 0 and not follow:
        console.print("[green]当前没有待补采的公告全文。[/green]")
        return 0

    mode_hint = f"持续监听（每 {poll_interval:.0f}s 轮询）" if follow else "单次补采"
    proxy_hint = f" | 出口 {collector.proxy}" if collector.proxy else ""
    console.print(
        f"[cyan]全文补采已启动 | 模式：{mode_hint} | 并发：{batch_size} | 自适应周期："
        f"~{pacer.target_cycle:.2f}s/批（基准 {delay_min_s:.2f}～{delay_max_s:.2f}s）"
        f"{proxy_hint}（Ctrl+C 可安全退出）[/cyan]"
    )

    progress: Progress | None = None
    task_id: Any = None
    if not plain:
        progress = Progress(
            SpinnerColumn(),
            TextColumn("[bold cyan]{task.description}"),
            BarColumn(bar_width=28),
            TaskProgressColumn(),
            MofNCompleteColumn(),
            TextColumn("[green]{task.fields[rate]}"),
            TimeElapsedColumn(),
            TextColumn("预计"),
            TimeRemainingColumn(),
            console=console,
            refresh_per_second=4,
        )
        progress.start()
        init_total = done_now + (
            min(limit, pending_effective) if limit > 0 else pending_effective
        )
        task_id = progress.add_task(
            "拉取全文", total=max(init_total, 1), completed=done_now, rate="0 条/分"
        )

    def report(message: str) -> None:
        (progress.console if progress is not None else console).print(message)

    def refresh_progress(description: str | None = None, extra_rate: str | None = None) -> None:
        if progress is None or task_id is None:
            return
        done_cnt, pending_cnt, skip_cnt = state_db.count_details_summary(target_pairs)
        eff_total = max(done_cnt + pending_cnt - skip_cnt, done_cnt, 1)
        fields: dict[str, Any] = {}
        if description:
            fields["description"] = description
        if extra_rate:
            fields["rate"] = extra_rate
        progress.update(task_id, total=eff_total, completed=done_cnt, **fields)

    fetched_count = 0
    absorbed_count = 0
    skipped_count = 0
    start_ts = time.monotonic()
    local_blocked: set[str] = set()

    def absorb_existing(row: dict[str, Any]) -> bool:
        """本地已有该 UUID 的 raw 文件 → 直接补标记，跳过联网。"""
        candidates = [raw_store.detail_path_for(row["category"], row["subtype"], row["uuid"])]
        recorded = str(row.get("detail_file_path") or "").strip()
        if recorded:
            rec_path = config.root_dir / recorded if not os.path.isabs(recorded) else config.root_dir.joinpath(recorded)
            if rec_path not in candidates:
                candidates.append(rec_path)
        path = next((p for p in candidates if p.exists()), None)
        if path is None:
            return False
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return False
        if str(payload.get("uuid") or "") != str(row["uuid"]):
            return False
        try:
            stored = str(path.relative_to(config.root_dir))
        except ValueError:
            stored = str(path)
        state_db.mark_detail_fetched(
            uuid=str(row["uuid"]),
            category=str(row["category"]),
            subtype=str(row["subtype"]),
            detail_file_path=stored,
            title=str(row.get("title") or ""),
            publish_date=str(row.get("publish_date") or ""),
            bid_id=str(row.get("bid_id") or ""),
            bid_package_id=str(row.get("bid_package_id") or ""),
        )
        return True

    def open_origin(page: Any) -> bool:
        """进入平台首页以建立同源 fetch 上下文（代理链路较慢时自动重试）。"""
        for attempt in range(1, 4):
            try:
                page.goto(config.gateway_url, wait_until="domcontentloaded", timeout=45_000)
                time.sleep(0.8)
                return True
            except Exception as exc:  # noqa: BLE001
                report(
                    f"[yellow]打开站点首页失败（第 {attempt}/3 次）：{str(exc).splitlines()[0][:120]}[/yellow]"
                )
                if attempt < 3 and not page.is_closed():
                    time.sleep(3.0 * attempt)
        return False

    def process_chunk(page: Any, chunk: list[dict[str, Any]]) -> str:
        """处理一批（≤4 条）请求，返回 ok / backoff / soft_limit / retry / captcha / fatal。"""
        nonlocal fetched_count, skipped_count

        chunk_uuids = [str(row["uuid"]) for row in chunk]

        req_items: list[dict[str, str]] = []
        row_by_uuid: dict[str, tuple[dict[str, Any], str]] = {}
        for row in chunk:
            endpoint = collector._resolve_detail_endpoint(str(row["subtype"]))
            if not endpoint:
                state_db.release_detail_claims(owner, [str(row["uuid"])])
                local_blocked.add(str(row["uuid"]))
                report(
                    f"[yellow]跳过 {row['subtype']}：尚未获取该栏目的详情接口地址。[/yellow]"
                )
                continue
            req_url = (
                f"{endpoint}&uuid={row['uuid']}"
                if "?" in endpoint
                else f"{endpoint}?uuid={row['uuid']}"
            )
            req_items.append({"uuid": str(row["uuid"]), "url": req_url})
            row_by_uuid[str(row["uuid"])] = (row, req_url)

        if not req_items:
            return "ok"

        try:
            results = page.evaluate(
                _FETCH_JS, {"items": req_items, "timeoutMs": FETCH_TIMEOUT_MS}
            )
        except Exception as exc:  # noqa: BLE001
            state_db.release_detail_claims(owner, chunk_uuids)
            msg = str(exc).splitlines()[0][:140]
            if page.is_closed() or "closed" in msg.lower():
                report(f"[red]浏览器上下文已断开（{msg}），释放任务并退出。[/red]")
                return "fatal"
            report(f"[yellow]页面执行请求异常（{msg}），释放任务准备重试。[/yellow]")
            return "retry"

        retry_uuids: list[str] = []
        backoff = False
        soft_limit = False
        need_retry = False
        captcha_hit = False
        for res in results:
            uuid = str(res.get("uuid") or "")
            if uuid not in row_by_uuid:
                continue
            row, req_url = row_by_uuid[uuid]
            subtype = str(row["subtype"])

            if res.get("error"):
                report(f"[yellow]请求异常（{res['error']}），已释放该条任务等待重试。[/yellow]")
                retry_uuids.append(uuid)
                need_retry = True
                continue

            status = int(res.get("status") or 0)
            text = res.get("text") or ""

            if status == 500 and "StreamConstraintsException" in text:
                state_db.mark_detail_skipped(uuid, "服务端单条响应超过 5MB 上限")
                skipped_count += 1
                report(f"[yellow]已永久跳过超长公告（UUID: {uuid}）。[/yellow]")
                continue

            if status in RATE_LIMIT_STATUS:
                retry_uuids.append(uuid)
                backoff = True
                report(
                    f"[yellow]出口被限流（HTTP {status}），释放任务并降速退避。[/yellow]"
                )
                continue

            if status != 200:
                snippet = text.strip().replace("\n", " ")[:120]
                fail_cnt, auto_skipped = state_db.record_detail_failure(
                    owner, uuid, f"HTTP {status}"
                )
                if auto_skipped:
                    skipped_count += 1
                    report(
                        f"[yellow]公告连续 {fail_cnt} 次返回异常（HTTP {status}），已自动跳过（UUID: {uuid}）。[/yellow]"
                    )
                else:
                    defer_note = f"（第 {fail_cnt} 次，已延后重试）" if fail_cnt >= 2 else ""
                    report(
                        f"[yellow]接口异常（HTTP {status}，{res.get('contentType', '')}）| "
                        f"返回摘要：{snippet or '<空>'}，已释放任务等待重试{defer_note}。[/yellow]"
                    )
                    need_retry = True
                continue

            try:
                payload = json.loads(text)
            except json.JSONDecodeError:
                snippet = text.strip().replace("\n", " ")[:120]
                report(
                    f"[yellow]返回内容非 JSON（HTTP 200，type={res.get('contentType', '')}，"
                    f"摘要：{snippet or '<空>'}），可能会话失效或限流，释放任务并降速重试。[/yellow]"
                )
                retry_uuids.append(uuid)
                soft_limit = True
                continue

            if not isinstance(payload, dict) or payload.get("code") != 0:
                code = payload.get("code") if isinstance(payload, dict) else "?"
                report(
                    f"[yellow]接口返回异常状态码（code={code}），释放任务并降速重试。[/yellow]"
                )
                retry_uuids.append(uuid)
                soft_limit = True
                continue

            collector.active_category = str(row["category"])
            collector.active_subtype = subtype
            collector.pending_click_title = str(row.get("title") or "")
            collector.pending_click_date = str(row.get("publish_date") or "")
            parsed = collector.router.classify_and_parse(
                url=req_url,
                payload=payload,
                active_category=str(row["category"]),
                active_subtype=subtype,
                active_page_url=page.url,
                fallback_title=collector.pending_click_title,
                fallback_publish_date=collector.pending_click_date,
            )
            if parsed.kind == "captcha":
                retry_uuids.append(uuid)
                report(
                    "[yellow]触发滑块验证：本进程停止，请人工完成验证后重新运行。[/yellow]"
                )
                captcha_hit = True
                continue

            if parsed.kind == "detail" and parsed.detail_record is not None:
                # 保持落盘目录与状态库 (category, subtype) 一致，杜绝跨目录重复文件
                if parsed.detail_record.category == str(row["category"]):
                    parsed.detail_record.subtype = subtype
                collector._handle_parsed_response(parsed)
                fetched_count += 1
                rec = parsed.detail_record
                if plain:
                    report(f"✓ [dim]{rec.publish_date or '----'}[/dim] | {rec.title or rec.uuid}")
            else:
                state_db.mark_detail_skipped(uuid, f"详情接口未返回正文（{parsed.kind}）")
                skipped_count += 1
                report(
                    f"[yellow]已永久跳过无正文公告（UUID: {uuid}，kind={parsed.kind}）。[/yellow]"
                )

        if retry_uuids:
            state_db.release_detail_claims(owner, retry_uuids)
        if captcha_hit:
            return "captcha"
        if backoff:
            return "backoff"
        if soft_limit:
            return "soft_limit"
        if need_retry:
            return "retry"
        return "ok"

    stop_requested = False
    aborted = False
    captcha_aborted = False
    interrupted = False
    consecutive_failures = 0
    last_heartbeat = 0.0

    def maybe_touch(force: bool = False) -> None:
        nonlocal last_heartbeat
        now = time.monotonic()
        if force or (now - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS):
            state_db.touch_detail_worker(owner)
            last_heartbeat = now

    # 心跳登记：让其他进程/编队能识别「这是新版领取式进程」，可与它安全共存
    state_db.register_detail_worker(owner, pid=os.getpid(), host=socket.gethostname())
    last_heartbeat = time.monotonic()
    try:
        with sync_playwright() as pw:
            context = collector._launch_context(pw)
            try:
                def _block_heavy_assets(route: Any) -> None:
                    if route.request.resource_type in ("image", "media", "font", "stylesheet"):
                        route.abort()
                    else:
                        route.continue_()

                context.route("**/*", _block_heavy_assets)
            except Exception:  # noqa: BLE001
                pass
            page = context.pages[0] if context.pages else context.new_page()
            collector._quiet_detail_log = True

            try:
                if not open_origin(page):
                    report("[red]无法连接到平台首页，本工作进程退出。[/red]")
                    aborted = True
                    stop_requested = True

                while not stop_requested and not page.is_closed():
                    maybe_touch()
                    remaining = (limit - fetched_count) if limit > 0 else None
                    if remaining is not None and remaining <= 0:
                        break
                    want = claim_size if remaining is None else min(claim_size, remaining)
                    rows = state_db.claim_details(
                        owner, target_pairs, limit=want, lease_seconds=CLAIM_LEASE_SECONDS
                    )
                    if not rows:
                        refresh_progress("等待新记录" if follow else "全部完成")
                        if not follow:
                            break
                        time.sleep(max(1.0, float(poll_interval)))
                        continue

                    claim_renewed_at = time.monotonic()
                    force_renew = False
                    pending_rows = []
                    absorbed_now = 0
                    for row in rows:
                        if absorb_existing(row):
                            absorbed_now += 1
                        else:
                            pending_rows.append(row)
                    absorbed_count += absorbed_now
                    if absorbed_now:
                        refresh_progress()
                    if not pending_rows:
                        continue

                    processed_upto = 0
                    for offset in range(0, len(pending_rows), batch_size):
                        if stop_requested or page.is_closed():
                            break
                        # 仅在租约临近续期间隔或退避休眠后才续租，减少热路径 WAL 写锁竞争
                        if force_renew or (
                            time.monotonic() - claim_renewed_at >= CLAIM_RENEW_INTERVAL_SECONDS
                        ):
                            remaining_uuids = [str(r["uuid"]) for r in pending_rows[offset:]]
                            if (
                                state_db.renew_detail_claims(
                                    owner,
                                    remaining_uuids,
                                    lease_seconds=CLAIM_LEASE_SECONDS,
                                )
                                < len(remaining_uuids)
                            ):
                                state_db.release_detail_claims(owner, remaining_uuids)
                                processed_upto = len(pending_rows)
                                break
                            claim_renewed_at = time.monotonic()
                            force_renew = False

                        chunk = pending_rows[offset : offset + batch_size]
                        if limit > 0:
                            chunk = chunk[: max(0, limit - fetched_count)]
                            if not chunk:
                                break
                        chunk_started = time.monotonic()
                        outcome = process_chunk(page, chunk)
                        chunk_elapsed = time.monotonic() - chunk_started
                        processed_upto = offset + len(chunk)
                        maybe_touch()
                        elapsed_min = max((time.monotonic() - start_ts) / 60.0, 1e-6)
                        refresh_progress(
                            "拉取全文", extra_rate=f"{fetched_count / elapsed_min:.0f} 条/分"
                        )
                        if outcome in ("captcha", "fatal"):
                            stop_requested = True
                            aborted = True
                            if outcome == "captcha":
                                captcha_aborted = True
                            break
                        if outcome in ("retry", "soft_limit", "backoff"):
                            consecutive_failures += 1
                            if outcome in ("backoff", "soft_limit"):
                                new_cycle = pacer.on_throttle(
                                    severe=(outcome == "backoff")
                                )
                            else:
                                new_cycle = pacer.target_cycle
                            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                                report(
                                    f"[red]连续失败 {consecutive_failures} 次，本工作进程退出并释放剩余任务。[/red]"
                                )
                                stop_requested = True
                                aborted = True
                                break
                            wait_s = _backoff_seconds(consecutive_failures, outcome)
                            if outcome in ("backoff", "soft_limit"):
                                report(
                                    f"[yellow]第 {consecutive_failures}/{MAX_CONSECUTIVE_FAILURES} 次退避："
                                    f"等待 {wait_s:.0f}s，并将本节点节拍放缓至 {new_cycle:.2f}s/批。[/yellow]"
                                )
                            _sleep_with_heartbeat(
                                wait_s, lambda: maybe_touch(force=True)
                            )
                            force_renew = True
                            if consecutive_failures == 2 and not page.is_closed():
                                open_origin(page)
                        else:
                            consecutive_failures = 0
                            pacer.on_success(len(chunk))
                            if limit > 0 and fetched_count >= limit:
                                break
                            sleep_min, sleep_max = pacer.sleep_range(chunk_elapsed)
                            collector._sleep_interval(sleep_min, sleep_max)

                    # 提前退出或达到上限时，立刻释放本批尚未处理的领取
                    if processed_upto < len(pending_rows):
                        leftover = [str(r["uuid"]) for r in pending_rows[processed_upto:]]
                        state_db.release_detail_claims(owner, leftover)
                    if stop_requested:
                        break
            except KeyboardInterrupt:
                interrupted = True
                console.print(
                    "\n[yellow]已暂停补采，任务领取已释放，下次运行将自动继续。[/yellow]"
                )
            finally:
                collector._quiet_detail_log = False
                try:
                    state_db.release_detail_claims(owner)
                except Exception:  # noqa: BLE001 - 退出阶段不掩盖原始异常
                    pass
                try:
                    context.close()
                except Exception:  # noqa: BLE001
                    pass
    except KeyboardInterrupt:
        interrupted = True
        console.print("\n[yellow]已暂停补采，任务领取已释放。[/yellow]")
    finally:
        try:
            state_db.unregister_detail_worker(owner)
        except Exception:  # noqa: BLE001 - 退出阶段不掩盖原始异常
            pass
        if progress is not None:
            progress.stop()

    skip_note = f"，永久跳过 {skipped_count} 条" if skipped_count else ""
    absorb_note = f"，本地已存在补标记 {absorbed_count} 条" if absorbed_count else ""
    console.print(
        f"[green]全文补采结束：本次新增保存 {fetched_count} 条公告"
        f"{absorb_note}{skip_note}。[/green]"
    )
    if interrupted:
        return EXIT_INTERRUPTED
    if captcha_aborted:
        return EXIT_CAPTCHA
    return EXIT_ERROR if aborted else EXIT_OK
