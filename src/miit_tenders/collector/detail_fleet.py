"""步骤二的一键并行编队：一个出口网关 + 每条链路一个 details 工作进程。

用法（由 CLI ``details --links`` 调用）::

    miit-tenders details --target all --limit 0 --follow --links links.txt

每个工作进程：

* 独立浏览器配置目录（``data/browser_profile/details-worker-wN``）；
* 独立 SOCKS5 端口 → 独立 VLESS 出口 IP；
* 通过 SQLite 领取任务（``claim_details``），同一条公告只会被一个进程下载。
"""

from __future__ import annotations

import math
import os
import random
import re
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
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
)
from rich.table import Table
from rich.text import Text

from miit_tenders.config import AppConfig
from miit_tenders.models import utc_now_iso
from miit_tenders.net import EgressGateway, EgressSlot, GatewayError, render_slots
from miit_tenders.net.socks_probe import DIRECT_IP_ECHO_URLS, IP_ECHO_URLS, fetch_egress_ip
from miit_tenders.net.vless import ProxyEndpoint
from miit_tenders.storage import RawStore, StateDB

from .detail_worker import (
    EXIT_CAPTCHA,
    _EtaColumn,
    _ProgressTracker,
    _SafeCountColumn,
    _SafePercentColumn,
)

BASE_RESTART_COOLDOWN_S = 30.0
CAPTCHA_RESTART_COOLDOWN_S = 120.0
MAX_RESTART_COOLDOWN_S = 300.0
MAX_CAPTCHA_COOLDOWN_S = 600.0
STANDBY_INITIAL_PROBE_S = 15.0
DIRECT_STANDBY_INITIAL_PROBE_S = 5.0
STANDBY_MAX_PROBE_S = 180.0
STARVED_MAX_PROBE_S = 60.0
DUP_IP_REPROBE_S = 90.0
STARTUP_STALL_SECONDS = 120.0
RUNTIME_STALL_SECONDS = 180.0
MAX_CONCURRENT_PROBES = 4
REPROBE_TIMEOUT_S = 6.0
HEALTHY_RESET_SECONDS = 120.0
ONLINE_SCALE_DECAY_SECONDS = 90.0
ONLINE_SCALE_DECAY_ITEMS = 20
SITE_STORM_WINDOW_S = 45.0
ALL_DEAD_FAILURE_LIMIT = 5
_PACE_SCALE_RE = re.compile(r"(\d+(?:\.\d+)?)x")


def _next_cooldown(
    consecutive_failures: int, *, is_captcha: bool = False, jitter: bool = False
) -> float:
    """按连续失败次数指数退避计算冷却秒数；验证码命中时拉长冷却时间，可选 ±15% 抖动。"""
    base = CAPTCHA_RESTART_COOLDOWN_S if is_captcha else BASE_RESTART_COOLDOWN_S
    cap = MAX_CAPTCHA_COOLDOWN_S if is_captcha else MAX_RESTART_COOLDOWN_S
    step = max(0, int(consecutive_failures) - 1)
    val = float(min(cap, base * (2**step)))
    if jitter and val > 0.0:
        val = max(0.01, val * random.uniform(0.85, 1.15))
    return round(val, 2)


def _next_standby_cooldown(consecutive_failures: int, *, starved: bool = False) -> float:
    """离线/备选节点的自动探测退避周期；活跃节点 ≤ 1 时主动加快复测以便及时补位。"""
    cap = STARVED_MAX_PROBE_S if starved else STANDBY_MAX_PROBE_S
    step = max(0, int(consecutive_failures) - 1)
    return float(min(cap, STANDBY_INITIAL_PROBE_S * (2**step)))


def _is_worker_stalled(
    ws: "_WorkerState", now: float, *, has_pending: bool
) -> tuple[bool, float]:
    """检测运行中但因节点波动卡死的工作进程（启动卡死或长时无成功产出）。"""
    if not has_pending or ws.status != "running" or ws.proc is None:
        return False, 0.0
    if ws.run_fetched == 0:
        idle = max(0.0, now - ws.started_at)
        return idle >= STARTUP_STALL_SECONDS, idle
    ref = max(ws.last_ok_at, ws.started_at)
    idle = max(0.0, now - ref)
    return idle >= RUNTIME_STALL_SECONDS, idle


def _stop_worker_proc(proc: subprocess.Popen[str], grace: float = 3.0) -> None:
    """优雅终止单个卡死或超额工作进程。"""
    if proc.poll() is not None:
        return
    try:
        proc.send_signal(signal.SIGINT)
    except OSError:
        return
    try:
        proc.wait(timeout=max(0.2, grace))
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        proc.terminate()
    except OSError:
        return
    try:
        proc.wait(timeout=1.5)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        proc.kill()
    except OSError:
        pass


def _next_delay_scale(
    current_scale: float,
    *,
    is_captcha: bool = False,
    throttled: bool = False,
    ran_for: float = 0.0,
    site_wide_storm: bool = False,
) -> float:
    """节点异常重启时计算下次启动的起步节拍倍率（不改基准下界，子进程可在线回探至 1.0x）。"""
    scale = max(1.0, float(current_scale))
    if site_wide_storm and not is_captcha:
        # 多节点不同出口 IP 同时异常属站点侧波动，不给单节点叠加速率惩罚
        return round(scale, 2)
    if is_captcha:
        return round(min(2.5, scale * 1.5), 2)
    if throttled:
        factor = 1.15 if ran_for >= HEALTHY_RESET_SECONDS * 2 else 1.25
        return round(min(2.2, scale * factor), 2)
    if ran_for >= HEALTHY_RESET_SECONDS * 2 and scale > 1.0:
        decayed = scale - max(0.15, (scale - 1.0) * 0.4)
        return 1.0 if decayed <= 1.04 else round(max(1.0, decayed), 2)
    return round(scale, 2)


def _decay_worker_delay_scale(ws: "_WorkerState", now: float) -> bool:
    """运行中节点持续健康产出时在线衰减降速倍率，避免状态栏与重连倍率永久锁死。"""
    if (
        ws.status != "running"
        or ws.delay_scale <= 1.0
        or ws.health != "ok"
        or ws.warn_streak > 0
    ):
        return False
    ref = max(
        ws.last_hard_throttle_at,
        ws.last_throttle_at,
        ws.last_scale_decay_at,
        ws.started_at,
    )
    if (now - ref) < ONLINE_SCALE_DECAY_SECONDS:
        return False
    if ws.fetched_since_throttle < ONLINE_SCALE_DECAY_ITEMS:
        return False
    decayed = ws.delay_scale - max(0.10, (ws.delay_scale - 1.0) * 0.35)
    ws.delay_scale = 1.0 if decayed <= 1.04 else round(max(1.0, decayed), 2)
    ws.last_scale_decay_at = now
    return True


def _is_site_wide_storm(
    worker_states: list["_WorkerState"],
    current_ws: "_WorkerState",
    now: float,
) -> bool:
    """识别多节点不同出口 IP 在短窗口内同时异常的站点级波动，避免误罚所有节点。"""
    pool = [
        w
        for w in worker_states
        if w.status == "running"
        or (w.last_exit_at > 0 and (now - w.last_exit_at) <= SITE_STORM_WINDOW_S)
        or (w.last_throttle_at > 0 and (now - w.last_throttle_at) <= SITE_STORM_WINDOW_S)
    ]
    distinct_pool_ips = {
        (w.slot.egress_ip or f"port:{w.slot.socks_port}") for w in pool
    }
    if len(distinct_pool_ips) < 3:
        return False
    affected_ips: set[str] = set()
    for w in pool:
        is_self = w is current_ws
        recently_hit = (
            (w.last_throttle_at > 0 and (now - w.last_throttle_at) <= SITE_STORM_WINDOW_S)
            or (
                w.last_exit_at > 0
                and not w.last_exit_captcha
                and (now - w.last_exit_at) <= SITE_STORM_WINDOW_S
            )
        )
        if is_self or recently_hit:
            affected_ips.add(w.slot.egress_ip or f"port:{w.slot.socks_port}")
    threshold = max(2, math.ceil(len(distinct_pool_ips) * 0.5))
    return len(affected_ips) >= threshold


@dataclass
class _WorkerState:
    """单条出口链路对应的工作进程监督状态。"""

    index: int
    prefix: str
    slot: EgressSlot
    quota: int
    proc: subprocess.Popen[str] | None = None
    started_at: float = 0.0
    status: str = "running"  # running | cooling | standby | probing | done | abandoned
    standby_reason: str = ""  # "" | offline | dup_ip | capacity
    ever_started: bool = False
    consecutive_failures: int = 0
    total_restarts: int = 0
    next_retry_at: float = 0.0
    probe_result: tuple[bool, str, float] | None = None
    fetched: int = 0
    run_fetched: int = 0
    fetched_since_throttle: int = 0
    last_ok_at: float = 0.0
    last_activity_at: float = 0.0
    warn_streak: int = 0
    health: str = "starting"  # starting | ok | warn
    health_note: str = ""
    delay_scale: float = 1.0
    spawn_delay_scale: float = 1.0
    last_throttle_at: float = 0.0
    last_hard_throttle_at: float = 0.0
    last_scale_decay_at: float = 0.0
    last_exit_at: float = 0.0
    last_exit_captcha: bool = False
    solo_active: bool = False


def _parse_pace_scale_from_line(text: str) -> float | None:
    match = _PACE_SCALE_RE.search(text)
    if not match:
        return None
    try:
        val = float(match.group(1))
    except ValueError:
        return None
    if val <= 1.03:
        return 1.0
    return round(min(3.0, max(1.0, val)), 2)


def _update_worker_health_from_line(ws: _WorkerState, line: str) -> None:
    """根据子进程实时日志更新该节点的连接状态、真实节拍倍率与本轮计数。"""
    stripped = line.strip()
    if not stripped:
        return
    now = time.monotonic()
    ws.last_activity_at = now
    if stripped.startswith("✓ "):
        ws.fetched += 1
        ws.run_fetched += 1
        ws.fetched_since_throttle += 1
        ws.last_ok_at = now
        ws.warn_streak = 0
        ws.health = "ok"
        ws.health_note = ""
        return
    if "单节点免分配提速模式" in stripped:
        ws.solo_active = True
        return
    if "多节点领取争夺模式" in stripped:
        ws.solo_active = False
        return
    if "节拍回探恢复至" in stripped:
        parsed_scale = _parse_pace_scale_from_line(stripped)
        if parsed_scale is not None:
            ws.delay_scale = parsed_scale
            ws.last_scale_decay_at = now
        return
    if "出口被限流" in stripped:
        ws.health = "warn"
        ws.health_note = "限流退避"
        ws.warn_streak += 1
        ws.last_throttle_at = now
        ws.last_hard_throttle_at = now
        ws.fetched_since_throttle = 0
    elif "上游/代理网关波动" in stripped:
        ws.health = "warn"
        ws.health_note = "网关波动"
        ws.warn_streak += 1
        ws.last_throttle_at = now
    elif "疑似会话失效" in stripped:
        ws.health = "warn"
        ws.health_note = "刷新会话"
        ws.warn_streak += 1
    elif "返回内容非 JSON" in stripped:
        ws.health = "warn"
        ws.health_note = "非JSON重试"
        ws.warn_streak += 1
        ws.last_throttle_at = now
    elif "触发滑块验证" in stripped:
        ws.health = "warn"
        ws.health_note = "触发验证"
        ws.warn_streak += 1
        ws.last_throttle_at = now
        ws.last_hard_throttle_at = now
        ws.fetched_since_throttle = 0
    elif "节拍放缓至" in stripped or "节拍调整为" in stripped:
        ws.health = "warn"
        ws.warn_streak += 1
        ws.last_throttle_at = now
        ws.last_hard_throttle_at = now
        ws.fetched_since_throttle = 0
        parsed_scale = _parse_pace_scale_from_line(stripped)
        if parsed_scale is not None:
            ws.delay_scale = parsed_scale
    elif "打开站点首页失败" in stripped:
        ws.health = "warn"
        ws.health_note = "连站重试"
        ws.warn_streak += 1
    elif any(
        kw in stripped
        for kw in ("请求异常", "接口异常", "接口返回异常状态码", "页面执行请求异常")
    ):
        ws.health = "warn"
        ws.health_note = "请求重试"
        ws.warn_streak += 1


def _format_node_badge(
    ws: _WorkerState, now: float, *, solo_mode: bool = False
) -> tuple[str, str]:
    """返回节点状态徽章文本与附注说明。"""
    if ws.status == "running":
        if ws.health == "warn":
            badge = f"[yellow]▲ {rich_escape(ws.health_note or '重试中')}[/yellow]"
        elif ws.fetched == 0 and ws.last_ok_at <= 0:
            badge = "[cyan]◌ 启动中[/cyan]"
        else:
            badge = "[green]● 正常[/green]"
        parts: list[str] = []
        if solo_mode or ws.solo_active:
            parts.append("单节点免分配提速")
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

    if ws.status == "standby":
        rem = max(0, int(round(ws.next_retry_at - now)))
        badge = f"[dim]◎ 待测 {rem}s[/dim]" if rem > 0 else "[dim]◎ 待命[/dim]"
        note = ws.health_note or (
            "同IP备选"
            if ws.standby_reason == "dup_ip"
            else "容量备选"
            if ws.standby_reason == "capacity"
            else "待恢复·自动加入"
        )
        return badge, note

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

    running_count = sum(1 for w in worker_states if w.status == "running")

    # 节点数 > 10 时改用紧凑多列折叠文本，避免占满终端高度
    if len(worker_states) > 10:
        segments: list[str] = []
        for ws in worker_states:
            badge, _note = _format_node_badge(
                ws, now, solo_mode=(running_count == 1 and ws.status == "running")
            )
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
    grid.add_column(style="dim", overflow="ellipsis", max_width=40)

    for ws in worker_states:
        badge, note = _format_node_badge(
            ws, now, solo_mode=(running_count == 1 and ws.status == "running")
        )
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
    solo_boost: bool = True,
    pace_scale: float = 1.0,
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
    if pace_scale > 1.01:
        cmd.extend(["--pace-scale", f"{pace_scale:.2f}"])
    if follow:
        cmd.append("--follow")
    if headless:
        cmd.append("--headless")
    cmd.append("--solo-boost" if solo_boost else "--no-solo-boost")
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
    solo_boost: bool = True,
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

    state = EgressGateway.running_state(cfg.root_dir)
    owned_gateway = False
    gateway = EgressGateway(cfg.root_dir, endpoints, base_port=base_port, console=console)
    gateway.direct_fallback_url = cfg.gateway_url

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
            slots = EgressGateway.probe_state(
                state, direct_fallback_url=cfg.gateway_url
            )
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
        offline_slots = [slot for slot in slots if not slot.ok]
        console.print(render_slots(slots, title=f"出口链路（{len(healthy)}/{len(slots)} 可用）"))
        if not healthy and not follow:
            console.print("[red]所有链路探测均失败，请检查代理链接或本机网络是否可用。[/red]")
            return 2

        unique_healthy, dup_ip_slots = _dedupe_slots_by_ip(healthy)
        if dup_ip_slots:
            dup_ips = ", ".join(sorted({s.egress_ip for s in dup_ip_slots if s.egress_ip}))
            console.print(
                f"[yellow]已将 {len(dup_ip_slots)} 条出口 IP 重复的链路（{dup_ips}）转入热备池，"
                "待主节点异常或 IP 轮换后自动补位。[/yellow]"
            )

        max_workers = (
            max(1, min(workers, len(slots))) if (workers and workers > 0) else len(slots)
        )
        if limit > 0:
            max_workers = max(1, min(max_workers, limit))

        ranked_healthy = sorted(
            unique_healthy,
            key=lambda s: (not s.is_direct, s.latency_ms <= 0, s.latency_ms or float("inf")),
        )
        chosen = ranked_healthy[:max_workers]
        cap_standby_slots = ranked_healthy[max_workers:]

        # 不再按节点数静态均分 quota：动态共享全局 limit，且单节点时免去分配直接拉满
        mode_label = "有头窗口" if headed else "后台无头"
        standby_total = len(offline_slots) + len(dup_ip_slots) + len(cap_standby_slots)
        if not chosen:
            console.print(
                f"[yellow]当前暂无可用节点，已将全部 {standby_total} 条链路纳入后台自动探测池，"
                "一旦任意节点恢复将实时加入采集…[/yellow]"
            )
        elif len(chosen) == 1:
            standby_hint = (
                f"，同时后台持续自动探测其余 {standby_total} 个节点实时加入争夺"
                if standby_total > 0
                else ""
            )
            solo_hint = "（单节点免分配提速" if solo_boost else "（单节点模式"
            console.print(
                f"[cyan]当前仅 1 个可用节点，启动单工作进程{solo_hint}，{mode_label}）"
                f"{standby_hint}…[/cyan]"
            )
        else:
            standby_hint = (
                f"（另有 {standby_total} 个备选/离线节点在后台自动探测补位）"
                if standby_total > 0
                else ""
            )
            console.print(
                f"[cyan]启动 {len(chosen)} 个全文补采工作进程（{mode_label}，"
                f"每进程独立出口 IP 与浏览器配置）{standby_hint}…[/cyan]"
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

        init_done, init_pending = _remaining_work()
        start_done = init_done
        tracker = _ProgressTracker(
            session_start_done=start_done,
            started_at=fleet_started,
            limit=limit,
            follow=follow,
        )

        def _format_nodes_summary() -> str:
            alive = sum(1 for ws in worker_states if ws.status == "running")
            cooling = sum(1 for ws in worker_states if ws.status == "cooling")
            standby = sum(1 for ws in worker_states if ws.status == "standby")
            probing = sum(1 for ws in worker_states if ws.status == "probing")
            total_nodes = len(worker_states) or len(slots)
            text = f"活跃 {alive}/{total_nodes}"
            if alive == 1 and solo_boost:
                text += " (单节点提速)"
            wait_cnt = standby + probing
            if wait_cnt:
                text += f" · 待恢复 {wait_cnt}"
            if cooling:
                text += f" · 冷却 {cooling}"
            return text

        task_id: Any = None
        if console.is_terminal:
            init_snap = tracker.snapshot(init_done, init_pending, fleet_started)
            progress = Progress(
                SpinnerColumn(),
                TextColumn("[bold cyan]{task.description}"),
                BarColumn(bar_width=20),
                _SafePercentColumn(),
                _SafeCountColumn(),
                TextColumn("[dim]累计 {task.fields[total_done]}"),
                TextColumn("[green]{task.fields[rate]}"),
                TextColumn("[magenta]{task.fields[nodes]}"),
                TimeElapsedColumn(),
                _EtaColumn(),
                console=console,
                refresh_per_second=4,
            )
            init_desc = "等待新记录" if init_snap.idle else "并行拉取全文"
            task_id = progress.add_task(
                init_desc,
                total=init_snap.total,
                completed=init_snap.completed,
                total_done=f"{init_done:,}",
                rate="待命" if init_snap.idle else "0 条/分",
                nodes=f"活跃 {len(chosen)}/{len(slots)}",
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
            snap = tracker.snapshot(done_now, eff_pending, now_ts)
            nodes_text = _format_nodes_summary()
            desc = "等待新记录" if snap.idle else "并行拉取全文"
            rate_text = "待命" if snap.idle else f"{snap.rate_per_min:.0f} 条/分"
            if snap.reset_task:
                progress.reset(
                    task_id,
                    total=snap.total,
                    completed=snap.completed,
                    description=desc,
                    total_done=f"{done_now:,}",
                    rate=rate_text,
                    nodes=nodes_text,
                )
            else:
                progress.update(
                    task_id,
                    description=desc,
                    total=snap.total,
                    completed=snap.completed,
                    total_done=f"{done_now:,}",
                    rate=rate_text,
                    nodes=nodes_text,
                )

        def _spawn_worker(ws: _WorkerState, worker_limit: int) -> None:
            command = _worker_command(
                cfg,
                slot=ws.slot,
                worker_index=ws.index,
                target=target,
                limit=worker_limit,
                follow=follow,
                poll_interval=poll_interval,
                concurrency=concurrency,
                delay_min=delay_min,
                delay_max=delay_max,
                channel=channel,
                headless=not headed,
                solo_boost=solo_boost,
                pace_scale=ws.delay_scale,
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
            now_spawn = time.monotonic()
            ws.proc = proc
            ws.started_at = now_spawn
            ws.last_activity_at = now_spawn
            ws.last_scale_decay_at = now_spawn
            ws.spawn_delay_scale = ws.delay_scale
            ws.run_fetched = 0
            ws.fetched_since_throttle = 0
            ws.warn_streak = 0
            ws.last_exit_captcha = False
            ws.ever_started = True
            ws.standby_reason = ""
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
                    kwargs: dict[str, Any] = {"urls": urls, "timeout": REPROBE_TIMEOUT_S}
                    if ws.slot.is_direct:
                        kwargs["fallback_target_url"] = cfg.gateway_url
                        kwargs["fallback_ip"] = "direct"
                    res = fetch_egress_ip("127.0.0.1", ws.slot.socks_port, **kwargs)
                    ws.probe_result = (True, res.ip, float(res.latency_ms))
                except Exception as exc:  # noqa: BLE001
                    ws.probe_result = (False, str(exc), 0.0)

            threading.Thread(target=_do_probe, daemon=True).start()

        def _wake_standby_spares(now_ts: float, *, freed_ip: str = "") -> None:
            """活跃节点掉线时立刻唤醒热备节点（容量备选/同IP备选/优先直连）补位。"""
            for spare in worker_states:
                if spare.status != "standby":
                    continue
                if spare.standby_reason == "capacity":
                    spare.next_retry_at = min(spare.next_retry_at, now_ts)
                elif spare.standby_reason == "dup_ip" and (
                    not freed_ip or spare.slot.egress_ip == freed_ip
                ):
                    spare.next_retry_at = min(spare.next_retry_at, now_ts)
                elif spare.slot.is_direct:
                    spare.next_retry_at = min(spare.next_retry_at, now_ts + 2.0)

        # 1) 启动首轮可用节点，并将所有离线/同IP/超额节点全部保留在动态探测池中
        next_idx = 1
        for slot in chosen:
            ws = _WorkerState(
                index=next_idx,
                prefix=f"[w{next_idx}]",
                slot=slot,
                quota=limit if limit > 0 else 0,
            )
            out.print(
                f"[dim]  {rich_escape(ws.prefix)} {rich_escape(slot.name)} → {slot.socks_url} "
                f"（出口 {slot.egress_ip or '未知'}，本次上限 "
                f"{limit if limit > 0 else '不限'} 条）[/dim]"
            )
            _spawn_worker(ws, limit if limit > 0 else 0)
            worker_states.append(ws)
            next_idx += 1
            if next_idx <= len(chosen):
                time.sleep(1.0)

        init_now = time.monotonic()
        for slot in cap_standby_slots:
            ws = _WorkerState(
                index=next_idx,
                prefix=f"[w{next_idx}]",
                slot=slot,
                quota=0,
                status="standby",
                standby_reason="capacity",
                next_retry_at=init_now + 30.0,
                health_note="容量备选",
            )
            worker_states.append(ws)
            next_idx += 1

        for slot in dup_ip_slots:
            ws = _WorkerState(
                index=next_idx,
                prefix=f"[w{next_idx}]",
                slot=slot,
                quota=0,
                status="standby",
                standby_reason="dup_ip",
                next_retry_at=init_now + DUP_IP_REPROBE_S,
                health_note="同IP备选",
            )
            worker_states.append(ws)
            next_idx += 1

        # 离线节点按直连优先排入待测池，短延迟后自动探测并在恢复瞬间实时加入争夺
        for slot in sorted(offline_slots, key=lambda s: (not s.is_direct, s.index)):
            first_wait = (
                DIRECT_STANDBY_INITIAL_PROBE_S
                if slot.is_direct
                else STANDBY_INITIAL_PROBE_S
            )
            ws = _WorkerState(
                index=next_idx,
                prefix=f"[w{next_idx}]",
                slot=slot,
                quota=0,
                status="standby",
                standby_reason="offline",
                next_retry_at=init_now + first_wait,
                health_note="初始离线·自动探测",
            )
            worker_states.append(ws)
            next_idx += 1

        while any(ws.status not in ("done", "abandoned") for ws in worker_states):
            now = time.monotonic()
            done_now, eff_pending = _remaining_work()
            global_done_delta = max(done_now - start_done, 0)
            queue_exhausted = (not follow and eff_pending <= 0) or (
                limit > 0 and global_done_delta >= limit
            )

            # 全局上限已达标或非 follow 队列已清空：停止所有待命/冷却节点并优雅收敛运行中节点
            if queue_exhausted:
                for ws in worker_states:
                    if ws.status in ("standby", "cooling", "probing"):
                        ws.status = "done"
                    elif (
                        limit > 0
                        and global_done_delta >= limit
                        and ws.status == "running"
                        and ws.proc is not None
                        and ws.proc.poll() is None
                    ):
                        _stop_worker_proc(ws.proc, grace=2.0)

            # 1) 检查运行中进程的退出状态与卡死看门狗
            alive_loop_cnt = sum(1 for w in worker_states if w.status == "running")
            for ws in worker_states:
                if ws.status != "running" or ws.proc is None:
                    continue
                code = ws.proc.poll()
                if code is None:
                    # 持续稳定运行的节点在线衰减降速倍率，避免状态栏永久挂着历史惩罚
                    _decay_worker_delay_scale(ws, now)
                    # 节点稳定性波动看门狗：队列有充足未领任务（或该节点连续告警）且长期无产出时自动摘除
                    enough_work = (
                        eff_pending > max(12, alive_loop_cnt * 12) or ws.warn_streak >= 3
                    )
                    stalled, idle_s = _is_worker_stalled(
                        ws,
                        now,
                        has_pending=(eff_pending > 0 and not queue_exhausted and enough_work),
                    )
                    if not stalled:
                        continue
                    stale_pid = ws.proc.pid
                    _stop_worker_proc(ws.proc, grace=3.0)
                    if monitor_db is not None and stale_pid:
                        try:
                            monitor_db.unregister_detail_worker_by_pid(stale_pid)
                        except Exception:  # noqa: BLE001
                            pass
                    ws.proc = None
                    ws.consecutive_failures += 1
                    ws.last_exit_at = now
                    ws.last_exit_captcha = False
                    # 仅当卡死前确实命中硬限流/验证才叠加速率惩罚，纯网络/代理假死不误伤
                    stall_throttled = ws.health_note in ("限流退避", "触发验证") or (
                        ws.last_hard_throttle_at > 0
                        and (now - ws.last_hard_throttle_at) <= 120.0
                        and ws.fetched_since_throttle < 5
                    )
                    storm = _is_site_wide_storm(worker_states, ws, now)
                    base_scale = (
                        min(ws.delay_scale, ws.spawn_delay_scale)
                        if stall_throttled
                        else ws.delay_scale
                    )
                    ws.delay_scale = _next_delay_scale(
                        base_scale,
                        throttled=stall_throttled,
                        ran_for=now - ws.started_at,
                        site_wide_storm=storm,
                    )
                    if stall_throttled and not storm:
                        ws.delay_scale = round(min(2.2, max(ws.delay_scale, ws.spawn_delay_scale)), 2)
                    cooldown = _next_cooldown(ws.consecutive_failures, jitter=True)
                    ws.status = "cooling"
                    ws.next_retry_at = now + cooldown
                    ws.health_note = f"卡死摘除({int(idle_s)}s)"
                    out.print(
                        f"[yellow]{rich_escape(ws.prefix)} 连续 {int(idle_s)}s 无新入库（节点疑似卡死），"
                        f"已自动摘除并释放任务，{cooldown:.0f}s 后重探测…[/yellow]"
                    )
                    _wake_standby_spares(now, freed_ip=ws.slot.egress_ip)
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

                others_alive_or_ready = any(
                    o is not ws and o.status in ("running", "standby", "probing")
                    for o in worker_states
                )
                if (
                    not follow
                    and not others_alive_or_ready
                    and ws.consecutive_failures >= ALL_DEAD_FAILURE_LIMIT
                ):
                    ws.status = "abandoned"
                    exit_code = 1
                    out.print(
                        f"[red]{rich_escape(ws.prefix)} 连续异常 {ws.consecutive_failures} 次且无其他可用节点，已停止重试。[/red]"
                    )
                    continue

                is_captcha = code == EXIT_CAPTCHA
                ws.last_exit_at = now
                ws.last_exit_captcha = is_captcha
                recently_throttled = ws.health_note in ("限流退避", "触发验证") or (
                    ws.last_hard_throttle_at > 0
                    and (now - ws.last_hard_throttle_at) <= 90.0
                    and ws.fetched_since_throttle < 5
                )
                storm = _is_site_wide_storm(worker_states, ws, now)
                prev_scale = ws.delay_scale
                if is_captcha:
                    ws.delay_scale = _next_delay_scale(
                        max(ws.spawn_delay_scale, ws.delay_scale),
                        is_captcha=True,
                        ran_for=ran_for,
                        site_wide_storm=storm,
                    )
                elif recently_throttled:
                    # 避免子进程 AIMD 已降速 + 编队重启再叠乘的双重惩罚
                    from_spawn = _next_delay_scale(
                        ws.spawn_delay_scale,
                        throttled=True,
                        ran_for=ran_for,
                        site_wide_storm=storm,
                    )
                    ws.delay_scale = (
                        round(min(2.2, max(ws.delay_scale, from_spawn)), 2)
                        if not storm
                        else round(ws.spawn_delay_scale, 2)
                    )
                else:
                    ws.delay_scale = _next_delay_scale(
                        ws.delay_scale,
                        throttled=False,
                        ran_for=ran_for,
                        site_wide_storm=storm,
                    )
                cooldown = _next_cooldown(
                    ws.consecutive_failures, is_captcha=is_captcha, jitter=True
                )
                ws.status = "cooling"
                ws.next_retry_at = now + cooldown
                reason = "触发验证" if is_captcha else f"异常退出（退出码 {code}）"
                if is_captcha:
                    ws.health_note = "触发验证"
                elif not ws.health_note:
                    ws.health_note = f"退出码 {code}"
                if storm and not is_captcha and recently_throttled:
                    pace_hint = "，检测到多节点同时波动，暂不叠加降速"
                elif ws.delay_scale > prev_scale:
                    pace_hint = f"，复活后起步节拍 {ws.delay_scale:.2f}x（稳定后自动回探）"
                elif ws.delay_scale < prev_scale:
                    pace_hint = f"，复活后节拍回探至 {ws.delay_scale:.2f}x"
                else:
                    pace_hint = ""
                out.print(
                    f"[yellow]{rich_escape(ws.prefix)} {reason}，任务已释放；"
                    f"{cooldown:.0f}s 后重新探测并自动拉起（第 {ws.total_restarts + 1} 次恢复{pace_hint}）…[/yellow]"
                )
                _wake_standby_spares(now, freed_ip=ws.slot.egress_ip)

            # 非 follow 模式下若所有曾启动节点均正常结束且没有冷却恢复节点，则结束备选等待
            if not follow:
                has_active_or_cooling = any(
                    ws.status in ("running", "cooling", "probing") for ws in worker_states
                )
                has_done_worker = any(ws.status == "done" for ws in worker_states)
                if not has_active_or_cooling and has_done_worker:
                    for ws in worker_states:
                        if ws.status == "standby":
                            ws.status = "done"

            # 2) 对冷却到期与离线/备选节点发起后台轻量探测（直连优先、并发限流）
            alive_now = sum(1 for ws in worker_states if ws.status == "running")
            probing_now = sum(1 for ws in worker_states if ws.status == "probing")
            ready_to_probe = [
                ws
                for ws in worker_states
                if ws.status in ("cooling", "standby") and now >= ws.next_retry_at
            ]
            # 直连节点、容量/同IP热备优先，离线备选次之
            ready_to_probe.sort(
                key=lambda w: (
                    not w.slot.is_direct,
                    0 if w.standby_reason in ("capacity", "dup_ip") else 1,
                    0 if w.status == "cooling" else 1,
                    w.index,
                )
            )
            for ws in ready_to_probe:
                if probing_now >= MAX_CONCURRENT_PROBES:
                    break
                done_now, eff_pending = _remaining_work()
                if not follow and eff_pending <= 0:
                    ws.status = "done"
                    continue
                if limit > 0 and max(done_now - start_done, 0) >= limit:
                    ws.status = "done"
                    continue
                if ws.standby_reason == "capacity" and alive_now >= max_workers:
                    ws.next_retry_at = now + 30.0
                    continue
                _start_probe(ws)
                probing_now += 1

            # 3) 处理后台探测结果：可用则实时拉起加入队列争夺，不可用则按退避周期继续守候
            for ws in worker_states:
                if ws.status != "probing" or ws.probe_result is None:
                    continue
                ok, info, lat_ms = ws.probe_result
                ws.probe_result = None
                if ok:
                    done_now, eff_pending = _remaining_work()
                    if not follow and eff_pending <= 0:
                        ws.status = "done"
                        continue
                    alive_now = sum(1 for o in worker_states if o.status == "running")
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
                        cooldown = (
                            DUP_IP_REPROBE_S
                            if not ws.ever_started
                            else _next_cooldown(max(1, ws.consecutive_failures))
                        )
                        ws.status = "standby" if not ws.ever_started else "cooling"
                        ws.standby_reason = "dup_ip" if not ws.ever_started else ""
                        ws.next_retry_at = now + cooldown
                        ws.slot.egress_ip = info
                        ws.health_note = f"与w{conflict.index}同IP"
                        out.print(
                            f"[yellow]{rich_escape(ws.prefix)} 探测出口 IP（{info}）与活跃节点 "
                            f"{rich_escape(conflict.prefix)} 冲突，暂缓拉起，{cooldown:.0f}s 后复测…[/yellow]"
                        )
                        continue
                    if alive_now >= max_workers:
                        ws.status = "standby"
                        ws.standby_reason = "capacity"
                        ws.next_retry_at = now + 30.0
                        ws.slot.egress_ip = info
                        ws.slot.latency_ms = round(lat_ms, 1)
                        ws.slot.ok = True
                        ws.health_note = "容量备选"
                        continue

                    next_limit = 0
                    if limit > 0:
                        remain_global = max(0, limit - max(done_now - start_done, 0))
                        if remain_global <= 0:
                            ws.status = "done"
                            continue
                        next_limit = remain_global

                    prev_ip = (ws.slot.egress_ip or "").strip()
                    ip_rotated = bool(prev_ip and info and info != prev_ip)
                    ws.slot.egress_ip = info
                    ws.slot.latency_ms = round(lat_ms, 1)
                    ws.slot.ok = True
                    ws.slot.error = ""
                    ws.consecutive_failures = 0
                    reset_by_ip = False
                    if ip_rotated and ws.delay_scale > 1.0:
                        ws.delay_scale = 1.0
                        ws.last_throttle_at = 0.0
                        ws.last_hard_throttle_at = 0.0
                        ws.fetched_since_throttle = 0
                        reset_by_ip = True
                    lat_note = f"，{lat_ms:.0f}ms" if lat_ms > 0 else ""
                    if not ws.ever_started:
                        out.print(
                            f"[green]{rich_escape(ws.prefix)} 探测可用（出口 {info}{lat_note}），"
                            f"实时加入队列争夺！[/green]"
                        )
                    else:
                        ws.total_restarts += 1
                        if reset_by_ip:
                            pace_note = "，IP已轮换·节拍重置为 1.0x"
                        elif ws.delay_scale > 1.05:
                            pace_note = f"，起步节拍 {ws.delay_scale:.2f}x"
                        else:
                            pace_note = ""
                        out.print(
                            f"[green]{rich_escape(ws.prefix)} 链路已恢复（出口 {info}{pace_note}），"
                            f"重新拉起工作进程（第 {ws.total_restarts} 次恢复）…[/green]"
                        )
                    _spawn_worker(ws, next_limit)
                else:
                    ws.consecutive_failures += 1
                    alive_now = sum(1 for o in worker_states if o.status == "running")
                    others_active_or_recovering = any(
                        o is not ws and o.status in ("running", "cooling", "probing")
                        for o in worker_states
                    )
                    if (
                        not follow
                        and not others_active_or_recovering
                        and ws.consecutive_failures >= ALL_DEAD_FAILURE_LIMIT
                    ):
                        ws.status = "abandoned"
                        if ws.ever_started or not any(
                            o.status == "done" for o in worker_states
                        ):
                            exit_code = 1
                        out.print(
                            f"[red]{rich_escape(ws.prefix)} 链路持续不可用（{info[:60]}），已放弃。[/red]"
                        )
                    elif not ws.ever_started:
                        cooldown = _next_standby_cooldown(
                            ws.consecutive_failures, starved=(alive_now <= 1)
                        )
                        ws.status = "standby"
                        ws.standby_reason = "offline"
                        ws.next_retry_at = now + cooldown
                        ws.health_note = "待恢复"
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
                out.print(
                    f"[bold cyan]▶ 编队进度：已采 {done_now:,} / 待采 {eff_pending:,}"
                    f"（本轮 +{delta:,}，{delta / elapsed_min:.0f} 条/分，"
                    f"{_format_nodes_summary()}）[/bold cyan]"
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
