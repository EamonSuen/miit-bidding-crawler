"""步骤二的一键并行编队：一个出口网关 + 每条链路一个 details 工作进程。

用法（由 CLI ``details --links`` 调用）::

    miit-tenders details --target all --limit 0 --follow --links links.txt

每个工作进程：

* 独立浏览器配置目录（``data/browser_profile/details-worker-wN``）；
* 独立 SOCKS5 端口 → 独立 VLESS 出口 IP；
* 通过 SQLite 领取任务（``claim_details``），同一条公告只会被一个进程下载。
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any

from rich.console import Group
from rich.live import Live
from rich.markup import escape as rich_escape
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
from rich.text import Text

from miit_tenders.config import AppConfig
from miit_tenders.models import utc_now_iso
from miit_tenders.net import EgressGateway, EgressSlot, GatewayError, render_slots
from miit_tenders.net.socks_probe import DIRECT_IP_ECHO_URLS, IP_ECHO_URLS, fetch_egress_ip
from miit_tenders.net.vless import ProxyEndpoint
from miit_tenders.storage import RawStore, StateDB

from .detail_worker import EXIT_CAPTCHA

BASE_RESTART_COOLDOWN_S = 30.0
CAPTCHA_RESTART_COOLDOWN_S = 120.0
MAX_RESTART_COOLDOWN_S = 300.0
MAX_CAPTCHA_COOLDOWN_S = 600.0
HEALTHY_RESET_SECONDS = 120.0
ALL_DEAD_FAILURE_LIMIT = 5


def _next_cooldown(consecutive_failures: int, *, is_captcha: bool = False) -> float:
    """按连续失败次数指数退避计算冷却秒数；验证码命中时拉长冷却时间。"""
    base = CAPTCHA_RESTART_COOLDOWN_S if is_captcha else BASE_RESTART_COOLDOWN_S
    cap = MAX_CAPTCHA_COOLDOWN_S if is_captcha else MAX_RESTART_COOLDOWN_S
    step = max(0, int(consecutive_failures) - 1)
    return float(min(cap, base * (2**step)))


def _next_delay_scale(
    current_scale: float,
    *,
    is_captcha: bool = False,
    throttled: bool = False,
    ran_for: float = 0.0,
) -> float:
    """节点异常重启时计算下次启动的节拍倍率，避免快节点复活后立刻再次撞上限流线。"""
    scale = max(1.0, float(current_scale))
    if is_captcha:
        return round(min(3.0, scale * 1.5), 2)
    if throttled:
        factor = 1.2 if ran_for >= HEALTHY_RESET_SECONDS * 2 else 1.35
        return round(min(2.5, scale * factor), 2)
    if ran_for >= HEALTHY_RESET_SECONDS * 3 and scale > 1.0:
        return round(max(1.0, scale * 0.9), 2)
    return round(scale, 2)


@dataclass
class _WorkerState:
    """单条出口链路对应的工作进程监督状态。"""

    index: int
    prefix: str
    slot: EgressSlot
    quota: int
    proc: subprocess.Popen[str] | None = None
    started_at: float = 0.0
    status: str = "running"  # running | cooling | probing | done | abandoned
    consecutive_failures: int = 0
    total_restarts: int = 0
    next_retry_at: float = 0.0
    probe_result: tuple[bool, str] | None = None
    fetched: int = 0
    last_ok_at: float = 0.0
    health: str = "starting"  # starting | ok | warn
    health_note: str = ""
    delay_scale: float = 1.0
    last_throttle_at: float = 0.0


def _update_worker_health_from_line(ws: _WorkerState, line: str) -> None:
    """根据子进程实时日志更新该节点的连接状态与本轮计数。"""
    stripped = line.strip()
    if not stripped:
        return
    if stripped.startswith("✓ "):
        ws.fetched += 1
        ws.last_ok_at = time.monotonic()
        ws.health = "ok"
        ws.health_note = ""
        return
    if "出口被限流" in stripped:
        ws.health = "warn"
        ws.health_note = "限流退避"
        ws.last_throttle_at = time.monotonic()
    elif "返回内容非 JSON" in stripped:
        ws.health = "warn"
        ws.health_note = "非JSON重试"
        ws.last_throttle_at = time.monotonic()
    elif "触发滑块验证" in stripped:
        ws.health = "warn"
        ws.health_note = "触发验证"
        ws.last_throttle_at = time.monotonic()
    elif "节拍放缓至" in stripped:
        ws.health = "warn"
        ws.last_throttle_at = time.monotonic()
    elif "打开站点首页失败" in stripped:
        ws.health = "warn"
        ws.health_note = "连站重试"
    elif any(
        kw in stripped
        for kw in ("请求异常", "接口异常", "接口返回异常状态码", "页面执行请求异常")
    ):
        ws.health = "warn"
        ws.health_note = "请求重试"


def _format_node_badge(ws: _WorkerState, now: float) -> tuple[str, str]:
    """返回节点状态徽章文本与附注说明。"""
    if ws.status == "running":
        if ws.health == "warn":
            badge = f"[yellow]▲ {rich_escape(ws.health_note or '重试中')}[/yellow]"
        elif ws.fetched == 0 and ws.last_ok_at <= 0:
            badge = "[cyan]◌ 启动中[/cyan]"
        else:
            badge = "[green]● 正常[/green]"
        parts: list[str] = []
        if ws.last_ok_at > 0:
            age = max(0, int(now - ws.last_ok_at))
            parts.append(f"{age}s前")
        elif ws.slot.name:
            parts.append(ws.slot.name[:24])
        if ws.total_restarts > 0:
            parts.append(f"重连#{ws.total_restarts}")
        if ws.delay_scale > 1.05:
            parts.append(f"降速{ws.delay_scale:.1f}x")
        return badge, " · ".join(parts)

    if ws.status == "cooling":
        rem = max(0, int(round(ws.next_retry_at - now)))
        badge = f"[yellow]◔ 冷却 {rem}s[/yellow]"
        parts = [ws.health_note] if ws.health_note else []
        parts.append(f"第{ws.total_restarts + 1}次恢复")
        return badge, " · ".join(parts)

    if ws.status == "probing":
        return "[cyan]↻ 探测中[/cyan]", ws.health_note or "检查链路连通性"

    if ws.status == "done":
        return "[dim]✓ 已结束[/dim]", ""

    return "[red]✗ 已放弃[/red]", ws.health_note or "持续不可用"


def _render_nodes_panel(worker_states: list[_WorkerState], now: float) -> Any:
    """渲染固定显示在总进度条下方的各节点实时连接状态栏。"""
    if not worker_states:
        return Text("")

    # 节点数 > 10 时改用紧凑多列折叠文本，避免占满终端高度
    if len(worker_states) > 10:
        segments: list[str] = []
        for ws in worker_states:
            badge, _note = _format_node_badge(ws, now)
            ip = ws.slot.egress_ip or f":{ws.slot.socks_port}"
            segments.append(
                f"[bold cyan]w{ws.index}[/bold cyan]({rich_escape(ip)}) {badge} +{ws.fetched}"
            )
        return Text.from_markup("  " + "  │  ".join(segments))

    grid = Table.grid(padding=(0, 2))
    grid.add_column(style="bold cyan", no_wrap=True)
    grid.add_column(no_wrap=True)
    grid.add_column(style="white", no_wrap=True)
    grid.add_column(justify="right", no_wrap=True)
    grid.add_column(style="dim", overflow="ellipsis", max_width=36)

    for ws in worker_states:
        badge, note = _format_node_badge(ws, now)
        endpoint_str = f"{ws.slot.egress_ip or '-'} (:{ws.slot.socks_port})"
        count_str = f"[green]+{ws.fetched:,} 条[/green]" if ws.fetched > 0 else "[dim]+0 条[/dim]"
        grid.add_row(f"  w{ws.index}", badge, endpoint_str, count_str, rich_escape(note))
    return grid


class _FleetFooter:
    """组合总进度条与节点状态栏，供 Rich Live 固定刷新于终端底部。"""

    def __init__(self, progress: Progress, worker_states: list[_WorkerState]) -> None:
        self.progress = progress
        self.worker_states = worker_states

    def __rich__(self) -> Group:
        return Group(self.progress, _render_nodes_panel(self.worker_states, time.monotonic()))


def _worker_command(
    cfg: AppConfig,
    *,
    slot: EgressSlot,
    worker_index: int,
    target: str,
    limit: int,
    follow: bool,
    poll_interval: float,
    concurrency: int,
    delay_min: float,
    delay_max: float,
    channel: str,
    headless: bool = True,
) -> list[str]:
    cmd = [
        sys.executable,
        "-m",
        "miit_tenders.cli",
        "--root",
        str(cfg.root_dir),
        "details",
        "--target",
        target,
        "--limit",
        str(limit),
        "--poll-interval",
        str(poll_interval),
        "--concurrency",
        str(concurrency),
        "--delay-min",
        str(delay_min),
        "--delay-max",
        str(delay_max),
        "--channel",
        channel,
        "--profile-name",
        f"details-worker-w{worker_index}",
        "--worker-label",
        f"w{worker_index}",
        "--proxy",
        slot.socks_url,
    ]
    if follow:
        cmd.append("--follow")
    if headless:
        cmd.append("--headless")
    return cmd


def _dedupe_slots_by_ip(slots: list[EgressSlot]) -> tuple[list[EgressSlot], list[EgressSlot]]:
    """按出口 IP 去重（同一 IP 保留延迟更低的链路），避免多进程共用同一 IP 触发限流。"""
    unique: list[EgressSlot] = []
    skipped: list[EgressSlot] = []
    by_ip: dict[str, int] = {}
    for slot in slots:
        ip = (slot.egress_ip or "").strip()
        if not ip:
            unique.append(slot)
            continue
        if ip not in by_ip:
            by_ip[ip] = len(unique)
            unique.append(slot)
        else:
            prev_idx = by_ip[ip]
            prev = unique[prev_idx]
            if slot.latency_ms and (not prev.latency_ms or slot.latency_ms < prev.latency_ms):
                skipped.append(prev)
                unique[prev_idx] = slot
            else:
                skipped.append(slot)
    return unique, skipped


def _pump(
    proc: subprocess.Popen[str],
    prefix: str,
    console: Any,
    worker_state: _WorkerState | None = None,
) -> None:
    assert proc.stdout is not None
    for line in proc.stdout:
        if worker_state is not None:
            _update_worker_health_from_line(worker_state, line)
        console.print(
            Text(prefix, style="dim") + Text(" " + line.rstrip(), style="default"),
            soft_wrap=True,
        )


def run_fleet(
    cfg: AppConfig,
    console: Any,
    *,
    endpoints: list[ProxyEndpoint],
    workers: int = 0,
    target: str = "award",
    limit: int = 0,
    follow: bool = False,
    poll_interval: float = 5.0,
    concurrency: int = 1,
    delay_min: float = 0.8,
    delay_max: float = 1.2,
    retry_skipped: bool = False,
    reconcile: bool = False,
    base_port: int = 21000,
    keep_gateway: bool = False,
    channel: str = "chrome",
    headed: bool = False,
) -> int:
    if not endpoints:
        console.print("[red]没有可用的 VLESS 链接。[/red]")
        return 2

    specs = cfg.list_target_subtypes(target)
    pairs = [(spec.category, spec.key) for spec in specs]

    # 并行模式依赖「领取租约」去重；若还有旧版单进程 details 在跑，它不认领取，
    # 两个进程会抢同一条公告 → 这里先探测并拒绝启动，避免重复下载。
    with StateDB(cfg.state_db_path) as probe_db:
        active_workers = probe_db.active_detail_workers(120.0)
        # 有新版工作进程在跑时它持有领取租约，可安全共存；只有找不到心跳的写入者才拦截
        concurrent_writer = (
            False if active_workers else probe_db.detect_concurrent_writer(3.0)
        )
    if active_workers:
        console.print(
            f"[cyan]检测到 {len(active_workers)} 个补采进程在运行，它们使用领取租约，"
            "可以安全共用同一队列。[/cyan]"
        )
    if concurrent_writer:
        console.print(
            "[red]检测到另一个进程正在写入状态库[/red]（很可能是仍在运行的旧版单进程 "
            "`details`，它不使用任务领取）。\n"
            "并行模式会与它重复下载同一条公告，已中止。请先停掉那个进程"
            "（在其终端按 Ctrl+C，或 `kill -INT <pid>`），等它退出后再重试。"
        )
        return 2

    # 一次性对账 / 重置跳过在启动网关前完成（无需联网，避免对账阶段中断残留网关）
    with StateDB(cfg.state_db_path) as db:
        if retry_skipped:
            cleared = db.clear_detail_skips(pairs)
            if cleared:
                console.print(f"[yellow]已重置 {cleared} 条历史跳过记录。[/yellow]")
        if reconcile:
            stats = db.reconcile_detail_state(RawStore(cfg.raw_dir), pairs)
            console.print(
                f"[cyan]对账完成：补标记 {stats['absorbed_existing_file']} 条，"
                f"退回待采 {stats['reset_missing_file']} 条。[/cyan]"
            )
        start_done, _start_pending = db.count_details_progress(pairs)

    state = EgressGateway.running_state(cfg.root_dir)
    owned_gateway = False
    gateway = EgressGateway(cfg.root_dir, endpoints, base_port=base_port, console=console)

    # 捕获 SIGTERM / SIGHUP（如直接关终端窗口或 kill），统一走优雅收尾，避免 xray 与子进程残留后台
    prev_handlers: dict[int, Any] = {}

    def _handle_term(signum: int, _frame: Any) -> None:
        raise KeyboardInterrupt(f"signal {signum}")

    for sig_name in ("SIGTERM", "SIGHUP"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                prev_handlers[int(sig)] = signal.signal(sig, _handle_term)
            except (OSError, ValueError):
                pass

    worker_states: list[_WorkerState] = []
    pump_threads: list[threading.Thread] = []
    progress: Progress | None = None
    live: Live | None = None
    monitor_db: StateDB | None = None
    exit_code = 0
    try:
        if state is not None and str(state.get("links_hash") or "") != gateway.links_hash:
            console.print(
                "[yellow]正在运行的网关与本次 links 不一致，按新链接重启网关"
                "（补采结束后网关会随之停止，--keep-gateway 可保留）…[/yellow]"
            )
            EgressGateway.stop_state(cfg.root_dir)
            state = None

        if state is not None:
            console.print("[cyan]复用已在运行的出口网关。[/cyan]")
            gateway.base_port = int(state.get("base_port") or gateway.base_port)
            existing_owner = str(state.get("owner") or "manual")
            # 若此前是编队拉起后意外残留的网关，本轮退出时一并回收，不留后台进程
            if existing_owner == "fleet":
                owned_gateway = True
            slots = EgressGateway.probe_state(state)
            gateway.save_state(  # 刷新探测结果，供 egress status 查看
                slots,
                pid=int(state.get("pid") or 0),
                binary=str(state.get("binary") or ""),
                started_at=str(state.get("started_at") or "") or None,
                owner=existing_owner,
            )
        else:
            try:
                slots = gateway.start(probe=True)
            except GatewayError as exc:
                console.print(f"[red]出口网关启动失败：{exc}[/red]")
                return 2
            owned_gateway = True
            st_now = EgressGateway.read_state(cfg.root_dir) or {}
            if st_now.get("pid"):
                gateway.save_state(
                    slots,
                    pid=int(st_now["pid"]),
                    binary=str(st_now.get("binary") or ""),
                    started_at=str(st_now.get("started_at") or "") or None,
                    owner="fleet",
                )

        healthy = [slot for slot in slots if slot.ok]
        console.print(render_slots(slots, title=f"出口链路（{len(healthy)}/{len(slots)} 可用）"))
        if not healthy:
            console.print("[red]所有链路探测均失败，请检查 VLESS 链接是否可用。[/red]")
            return 2

        unique_healthy, dup_ip_slots = _dedupe_slots_by_ip(healthy)
        if dup_ip_slots:
            dup_ips = ", ".join(sorted({s.egress_ip for s in dup_ip_slots if s.egress_ip}))
            console.print(
                f"[yellow]已跳过 {len(dup_ip_slots)} 条出口 IP 重复的链路（{dup_ips}），"
                "避免多进程共用同一出口 IP 触发限流。[/yellow]"
            )

        worker_count = workers if workers and workers > 0 else len(unique_healthy)
        worker_count = max(1, min(worker_count, len(unique_healthy)))
        if limit > 0:
            worker_count = max(1, min(worker_count, limit))
        if worker_count < len(unique_healthy):
            ranked = sorted(
                unique_healthy,
                key=lambda s: (s.latency_ms <= 0, s.latency_ms or float("inf")),
            )
            chosen = ranked[:worker_count]
        else:
            chosen = unique_healthy[:worker_count]

        # 平均分配本次条数上限（0 表示不限）
        limits: list[int] = [0] * len(chosen)
        if limit > 0:
            base, extra = divmod(limit, len(chosen))
            limits = [base + (1 if index < extra else 0) for index in range(len(chosen))]

        mode_label = "有头窗口" if headed else "后台无头"
        console.print(
            f"[cyan]启动 {len(chosen)} 个全文补采工作进程（{mode_label}，每进程独立出口 IP 与浏览器配置）…[/cyan]"
        )
        env = dict(os.environ)
        env.pop("MIIT_EGRESS_LINKS", None)
        env.update(
            {
                "PYTHONUNBUFFERED": "1",
                "NO_COLOR": "1",
                "TERM": "dumb",
                # 子进程只跑单个代理工作进程，禁止再自动发现 links.txt 或读取 MIIT_EGRESS_LINKS
                "MIIT_FLEET_CHILD": "1",
            }
        )

        fleet_started = time.monotonic()
        last_summary_ts = fleet_started
        last_bar_ts = 0.0
        monitor_db = StateDB(cfg.state_db_path)

        def _remaining_work() -> tuple[int, int]:
            """返回 (当前总已采, 剩余有效待采条数)；复用单一连接执行单次聚合只读查询。"""
            assert monitor_db is not None
            done_now, pending_now, skip_now = monitor_db.count_details_summary(pairs)
            return done_now, max(pending_now - skip_now, 0)

        task_id: Any = None
        if console.is_terminal:
            init_done, init_pending = _remaining_work()
            init_total = (
                (start_done + limit)
                if limit > 0
                else max(init_done + init_pending, init_done, 1)
            )
            progress = Progress(
                SpinnerColumn(),
                TextColumn("[bold cyan]{task.description}"),
                BarColumn(bar_width=24),
                TaskProgressColumn(),
                MofNCompleteColumn(),
                TextColumn("[green]{task.fields[rate]}"),
                TextColumn("[magenta]{task.fields[nodes]}"),
                TimeElapsedColumn(),
                TextColumn("预计"),
                TimeRemainingColumn(),
                console=console,
                refresh_per_second=4,
            )
            task_id = progress.add_task(
                "并行拉取全文",
                total=max(init_total, 1),
                completed=init_done,
                rate="0 条/分",
                nodes=f"活跃 {len(chosen)}/{len(chosen)}",
            )
            live = Live(
                _FleetFooter(progress, worker_states),
                console=console,
                refresh_per_second=4,
            )
            live.start()

        out = live.console if live is not None else console

        def _refresh_bar(now_ts: float, *, force: bool = False) -> None:
            nonlocal last_bar_ts
            if progress is None or task_id is None:
                return
            if not force and (now_ts - last_bar_ts < 2.0):
                return
            last_bar_ts = now_ts
            done_now, eff_pending = _remaining_work()
            delta = max(done_now - start_done, 0)
            elapsed_min = max((now_ts - fleet_started) / 60.0, 1e-6)
            eff_total = (
                (start_done + limit)
                if limit > 0
                else max(done_now + eff_pending, done_now, 1)
            )
            alive = sum(1 for ws in worker_states if ws.status == "running")
            cooling = sum(1 for ws in worker_states if ws.status in ("cooling", "probing"))
            nodes_text = f"活跃 {alive}/{len(worker_states)}"
            if cooling:
                nodes_text += f" · 冷却 {cooling}"
            desc = "等待新记录" if (follow and eff_pending == 0) else "并行拉取全文"
            progress.update(
                task_id,
                description=desc,
                total=max(eff_total, done_now, 1),
                completed=done_now,
                rate=f"{delta / elapsed_min:.0f} 条/分",
                nodes=nodes_text,
            )

        def _spawn_worker(ws: _WorkerState, worker_limit: int) -> None:
            eff_delay_min = round(delay_min * ws.delay_scale, 2)
            eff_delay_max = round(delay_max * ws.delay_scale, 2)
            command = _worker_command(
                cfg,
                slot=ws.slot,
                worker_index=ws.index,
                target=target,
                limit=worker_limit,
                follow=follow,
                poll_interval=poll_interval,
                concurrency=concurrency,
                delay_min=eff_delay_min,
                delay_max=eff_delay_max,
                channel=channel,
                headless=not headed,
            )
            proc = subprocess.Popen(
                command,
                cwd=str(cfg.root_dir),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
                # 独立进程组：终端 Ctrl+C 只发给编队父进程，由父进程发一次 SIGINT 优雅收尾，
                # 避免子进程连续收到两次 SIGINT 打断 finally 中的租约释放与浏览器关闭。
                start_new_session=True,
            )
            ws.proc = proc
            ws.started_at = time.monotonic()
            ws.status = "running"
            ws.health = "starting"
            ws.health_note = ""
            thread = threading.Thread(
                target=_pump, args=(proc, ws.prefix, out, ws), daemon=True
            )
            thread.start()
            pump_threads.append(thread)

        def _start_probe(ws: _WorkerState) -> None:
            ws.status = "probing"
            ws.probe_result = None

            def _do_probe() -> None:
                try:
                    urls = DIRECT_IP_ECHO_URLS if ws.slot.is_direct else IP_ECHO_URLS
                    res = fetch_egress_ip(
                        "127.0.0.1", ws.slot.socks_port, urls=urls, timeout=10.0
                    )
                    ws.probe_result = (True, res.ip)
                except Exception as exc:  # noqa: BLE001
                    ws.probe_result = (False, str(exc))

            threading.Thread(target=_do_probe, daemon=True).start()

        for index, slot in enumerate(chosen, start=1):
            ws = _WorkerState(
                index=index,
                prefix=f"[w{index}]",
                slot=slot,
                quota=limits[index - 1],
            )
            out.print(
                f"[dim]  {rich_escape(ws.prefix)} {rich_escape(slot.name)} → {slot.socks_url} "
                f"（出口 {slot.egress_ip or '未知'}，本次上限 "
                f"{ws.quota if limit > 0 else '不限'} 条）[/dim]"
            )
            _spawn_worker(ws, ws.quota)
            worker_states.append(ws)
            if index < len(chosen):
                time.sleep(1.0)

        while any(ws.status not in ("done", "abandoned") for ws in worker_states):
            now = time.monotonic()

            # 1) 检查运行中进程的退出状态：异常退出自动进入退避冷却并准备恢复
            for ws in worker_states:
                if ws.status != "running" or ws.proc is None:
                    continue
                code = ws.proc.poll()
                if code is None:
                    continue
                ws.proc = None
                if code in (0, 130):
                    ws.status = "done"
                    out.print(f"[dim]{rich_escape(ws.prefix)} 已正常结束。[/dim]")
                    continue

                ran_for = now - ws.started_at
                if ran_for >= HEALTHY_RESET_SECONDS:
                    ws.consecutive_failures = 1
                else:
                    ws.consecutive_failures += 1

                done_now, eff_pending = _remaining_work()
                global_done_delta = max(done_now - start_done, 0)
                if not follow and eff_pending <= 0:
                    ws.status = "done"
                    out.print(
                        f"[dim]{rich_escape(ws.prefix)} 异常退出（退出码 {code}），队列已清空，不再重启。[/dim]"
                    )
                    continue
                if limit > 0 and global_done_delta >= limit:
                    ws.status = "done"
                    continue

                others_running = any(
                    o is not ws and o.status == "running" for o in worker_states
                )
                if (
                    not follow
                    and not others_running
                    and ws.consecutive_failures >= ALL_DEAD_FAILURE_LIMIT
                ):
                    ws.status = "abandoned"
                    exit_code = 1
                    out.print(
                        f"[red]{rich_escape(ws.prefix)} 连续异常 {ws.consecutive_failures} 次且无其他活跃节点，已停止重试。[/red]"
                    )
                    continue

                is_captcha = code == EXIT_CAPTCHA
                recently_throttled = (
                    ws.health_note in ("限流退避", "非JSON重试", "触发验证")
                    or (ws.last_throttle_at > 0 and (now - ws.last_throttle_at) <= 240.0)
                )
                prev_scale = ws.delay_scale
                ws.delay_scale = _next_delay_scale(
                    ws.delay_scale,
                    is_captcha=is_captcha,
                    throttled=recently_throttled,
                    ran_for=ran_for,
                )
                cooldown = _next_cooldown(ws.consecutive_failures, is_captcha=is_captcha)
                ws.status = "cooling"
                ws.next_retry_at = now + cooldown
                reason = "触发验证" if is_captcha else f"异常退出（退出码 {code}）"
                if is_captcha:
                    ws.health_note = "触发验证"
                elif not ws.health_note:
                    ws.health_note = f"退出码 {code}"
                pace_hint = (
                    f"，复活后节拍降速至 {ws.delay_scale:.2f}x"
                    if ws.delay_scale > prev_scale
                    else ""
                )
                out.print(
                    f"[yellow]{rich_escape(ws.prefix)} {reason}，任务已释放；"
                    f"{cooldown:.0f}s 后重新探测并自动拉起（第 {ws.total_restarts + 1} 次恢复{pace_hint}）…[/yellow]"
                )

            # 2) 冷却到期的节点发起轻量 SOCKS5 探测（链路未通不浪费启动浏览器）
            for ws in worker_states:
                if ws.status == "cooling" and now >= ws.next_retry_at:
                    done_now, eff_pending = _remaining_work()
                    if not follow and eff_pending <= 0:
                        ws.status = "done"
                        continue
                    if limit > 0 and max(done_now - start_done, 0) >= limit:
                        ws.status = "done"
                        continue
                    _start_probe(ws)

            # 3) 处理探测结果：通则自动重启重新投入采集，不通则继续退避等待恢复
            for ws in worker_states:
                if ws.status != "probing" or ws.probe_result is None:
                    continue
                ok, info = ws.probe_result
                ws.probe_result = None
                if ok:
                    done_now, eff_pending = _remaining_work()
                    if not follow and eff_pending <= 0:
                        ws.status = "done"
                        continue
                    conflict = next(
                        (
                            o
                            for o in worker_states
                            if o is not ws
                            and o.status == "running"
                            and info
                            and o.slot.egress_ip == info
                        ),
                        None,
                    )
                    if conflict is not None:
                        cooldown = _next_cooldown(max(1, ws.consecutive_failures))
                        ws.status = "cooling"
                        ws.next_retry_at = now + cooldown
                        ws.health_note = f"与w{conflict.index}同IP"
                        out.print(
                            f"[yellow]{rich_escape(ws.prefix)} 探测出口 IP（{info}）与活跃节点 "
                            f"{rich_escape(conflict.prefix)} 冲突，暂缓拉起，{cooldown:.0f}s 后复测…[/yellow]"
                        )
                        continue
                    next_limit = 0
                    if limit > 0:
                        remain_global = max(0, limit - max(done_now - start_done, 0))
                        if remain_global <= 0:
                            ws.status = "done"
                            continue
                        if ws.quota > 0:
                            remain_self = max(0, ws.quota - ws.fetched)
                            next_limit = (
                                min(remain_self, remain_global)
                                if remain_self > 0
                                else remain_global
                            )
                        else:
                            next_limit = remain_global
                    ws.slot.egress_ip = info
                    ws.total_restarts += 1
                    pace_note = (
                        f"，节拍 {ws.delay_scale:.2f}x" if ws.delay_scale > 1.05 else ""
                    )
                    out.print(
                        f"[green]{rich_escape(ws.prefix)} 链路已恢复（出口 {info}{pace_note}），"
                        f"重新拉起工作进程（第 {ws.total_restarts} 次恢复）…[/green]"
                    )
                    _spawn_worker(ws, next_limit)
                else:
                    ws.consecutive_failures += 1
                    others_running = any(
                        o is not ws and o.status == "running" for o in worker_states
                    )
                    if (
                        not follow
                        and not others_running
                        and ws.consecutive_failures >= ALL_DEAD_FAILURE_LIMIT
                    ):
                        ws.status = "abandoned"
                        exit_code = 1
                        out.print(
                            f"[red]{rich_escape(ws.prefix)} 链路持续不可用（{info[:60]}），已放弃。[/red]"
                        )
                    else:
                        cooldown = _next_cooldown(ws.consecutive_failures)
                        ws.status = "cooling"
                        ws.next_retry_at = now + cooldown
                        ws.health_note = "链路不可用"
                        out.print(
                            f"[yellow]{rich_escape(ws.prefix)} 链路暂不可用（{info[:60]}），"
                            f"{cooldown:.0f}s 后再次探测…[/yellow]"
                        )

            _refresh_bar(now)

            if not any(ws.status not in ("done", "abandoned") for ws in worker_states):
                break

            if progress is None and now - last_summary_ts >= 30.0:
                last_summary_ts = now
                done_now, eff_pending = _remaining_work()
                delta = max(done_now - start_done, 0)
                elapsed_min = max((now - fleet_started) / 60.0, 1e-6)
                alive = sum(1 for ws in worker_states if ws.status == "running")
                cooling = sum(1 for ws in worker_states if ws.status in ("cooling", "probing"))
                cool_note = f"，冷却恢复中 {cooling}" if cooling else ""
                out.print(
                    f"[bold cyan]▶ 编队进度：已采 {done_now:,} / 待采 {eff_pending:,}"
                    f"（本轮 +{delta:,}，{delta / elapsed_min:.0f} 条/分，"
                    f"活跃 {alive}/{len(worker_states)}{cool_note}）[/bold cyan]"
                )
            time.sleep(0.5)
        _refresh_bar(time.monotonic(), force=True)
    except KeyboardInterrupt:
        (live.console if live is not None else console).print(
            "\n[yellow]正在停止所有工作进程（任务领取会自动释放）…[/yellow]"
        )
        active_procs = [ws.proc for ws in worker_states if ws.proc is not None and ws.proc.poll() is None]
        for proc in active_procs:
            try:
                proc.send_signal(signal.SIGINT)
            except OSError:
                pass
        deadline = time.monotonic() + 20.0
        for proc in active_procs:
            if proc.poll() is not None:
                continue
            remain = max(0.1, deadline - time.monotonic())
            try:
                proc.wait(timeout=remain)
            except subprocess.TimeoutExpired:
                try:
                    proc.terminate()
                except OSError:
                    pass
        for proc in active_procs:
            if proc.poll() is None:
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    try:
                        proc.kill()
                    except OSError:
                        pass
        exit_code = 130
    finally:
        for sig_num, old_handler in prev_handlers.items():
            try:
                signal.signal(sig_num, old_handler)
            except (OSError, ValueError):
                pass
        for thread in pump_threads:
            thread.join(timeout=5.0)
        if live is not None:
            live.stop()
        if monitor_db is not None:
            monitor_db.close()
        if owned_gateway and not keep_gateway:
            try:
                gateway.stop()
            except Exception as exc:  # noqa: BLE001 - 退出阶段不掩盖原始异常
                console.print(f"[yellow]停止出口网关时出错：{exc}[/yellow]")
        elif owned_gateway:
            console.print(
                "[cyan]出口网关保持运行：`miit-tenders egress status` 查看，"
                "`miit-tenders egress down` 停止。[/cyan]"
            )

    with StateDB(cfg.state_db_path) as db:
        done, pending = db.count_details_progress(pairs)
        skipped = db.count_detail_skips(pairs)
    console.print(
        f"[green]本轮结束（{utc_now_iso()}）：已采全文 {done:,} 条，"
        f"待采 {max(pending - skipped, 0):,} 条，永久跳过 {skipped:,} 条。[/green]"
    )
    return exit_code
