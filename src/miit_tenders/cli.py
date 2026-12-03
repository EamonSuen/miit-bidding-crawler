"""统一命令行入口：miit-tenders (watch / assist / details / clean / status)。"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path

from rich.console import Console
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

from miit_tenders.cleaning import CleaningPipeline
from miit_tenders.collector import BrowserCollector
from miit_tenders.config import AppConfig, load_config
from miit_tenders.net import (
    DEFAULT_BASE_PORT,
    EgressGateway,
    GatewayError,
    render_slots,
)
from miit_tenders.net.socks_probe import fetch_egress_ip
from miit_tenders.net.vless import (
    DirectEndpoint,
    ProxyEndpoint,
    load_links_file,
    merge_endpoints,
    parse_links,
)
from miit_tenders.storage import StateDB


def _setup_logging(log_dir: Path, verbose: bool) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[
            logging.FileHandler(log_dir / "miit_tenders.log", encoding="utf-8"),
        ],
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="miit-tenders",
        description="工信部通信工程建设项目招标投标管理信息平台公告采集与结构化清洗工具",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=None,
        help="项目根目录路径（默认自动定位包含 pyproject.toml 的目录）",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="输出详细运行日志")

    subparsers = parser.add_subparsers(dest="command", required=True)

    # 1. watch: 被动监听模式
    p_watch = subparsers.add_parser(
        "watch",
        help="打开浏览器被动监听并保存手动浏览的所有列表与详情数据",
    )
    p_watch.add_argument(
        "--channel",
        default="chrome",
        help="浏览器通道（默认 chrome，复用系统 Chrome；也可设为 chromium）",
    )
    p_watch.add_argument("--profile-name", default="default", help="浏览器独立配置目录名")

    # 2. assist: 列表/引导采集模式
    p_assist = subparsers.add_parser(
        "assist",
        help="列表索引与公告采集（遇滑块验证自动暂停，完成后继续）",
    )
    p_assist.add_argument(
        "--target",
        default="award",
        help="采集目标：all / award / bid / 单个或多个逗号分隔子栏目名",
    )
    p_assist.add_argument("--start-date", default="", help="发布开始日期，格式 YYYY-MM-DD")
    p_assist.add_argument("--end-date", default="", help="发布结束日期，格式 YYYY-MM-DD")
    p_assist.add_argument("--start-page", type=int, default=1, help="起始页码（默认 1）")
    p_assist.add_argument(
        "--max-pages",
        type=int,
        default=20,
        help="每个子栏目本次最多采集页数（设为 0 表示采至末页）",
    )
    p_assist.add_argument(
        "--no-resume",
        action="store_true",
        help="忽略 SQLite 历史断点，强制从 --start-page 开始",
    )
    p_assist.add_argument(
        "--list-only",
        action="store_true",
        help="仅采集列表索引与 UUID，配合 details --follow 同步拉取全文",
    )
    p_assist.add_argument(
        "--all-validity",
        action="store_true",
        help="显式勾选“全部”有效期并点击查询（默认关闭）",
    )
    p_assist.add_argument("--channel", default="chrome", help="浏览器通道（默认 chrome）")
    p_assist.add_argument(
        "--profile-name",
        default="default",
        help="浏览器独立配置目录名",
    )
    p_assist.add_argument(
        "--window-pos",
        default="",
        help="浏览器窗口初始坐标，格式 X,Y（如 20,40）",
    )
    p_assist.add_argument(
        "--window-size",
        default="960,820",
        help="浏览器窗口初始宽高，格式 W,H（默认 960,820）",
    )
    p_assist.add_argument(
        "--page-size",
        "--list-limit",
        dest="page_size",
        type=int,
        default=0,
        help="自定义列表每页条数（0 表示使用站点默认，实际以服务端返回为准）",
    )

    # 3. details: 详情补采模式
    p_details = subparsers.add_parser(
        "details",
        help="拉取状态库中已有 UUID 但尚未采集正文的公告全文",
    )
    p_details.add_argument(
        "--target",
        default="award",
        help="拉取目标：all / award / bid / 单个子栏目名（默认 award）",
    )
    p_details.add_argument(
        "--limit",
        type=int,
        default=200,
        help="本次最多拉取条数（默认 200，设为 0 表示不限）",
    )
    p_details.add_argument("--channel", default="chrome", help="浏览器通道（默认 chrome）")
    p_details.add_argument("--profile-name", default="details-worker", help="浏览器独立配置目录名")
    p_details.add_argument(
        "--follow",
        action="store_true",
        help="持续监听模式：定期轮询 SQLite 新入库记录，适合与 assist --list-only 并行运行",
    )
    p_details.add_argument(
        "--poll-interval",
        type=float,
        default=5.0,
        help="--follow 模式下的轮询间隔秒数（默认 5.0）",
    )
    p_details.add_argument(
        "--concurrency",
        type=int,
        default=1,
        help="每批并发拉取条数（默认 1 串行拉取，上限 4）",
    )
    p_details.add_argument(
        "--delay-min",
        type=float,
        default=0.8,
        help="每次请求后的最小间隔秒数（默认 0.8，下限 0.4）",
    )
    p_details.add_argument(
        "--delay-max",
        type=float,
        default=1.2,
        help="每次请求后的最大间隔秒数（默认 1.2）",
    )
    p_details.add_argument(
        "--proxy",
        default="",
        help="出口代理（如 socks5://127.0.0.1:21000），单进程补采时使用",
    )
    p_details.add_argument(
        "--links",
        default="",
        help="代理链接文件（每行一条 vless:// 或 ss://）：自动启动出口网关并按链路数并行补采",
    )
    p_details.add_argument(
        "--link",
        action="append",
        default=None,
        help="直接给出一条 vless:// 或 ss:// 链接，可重复传入（与 --links 等价）",
    )
    p_details.add_argument(
        "--workers",
        type=int,
        default=0,
        help="并行工作进程数（默认等于可用链路数，每条链路一个出口 IP）",
    )
    p_details.add_argument(
        "--base-port",
        type=int,
        default=DEFAULT_BASE_PORT,
        help=f"出口网关 SOCKS5 起始端口（默认 {DEFAULT_BASE_PORT}）",
    )
    p_details.add_argument(
        "--keep-gateway",
        action="store_true",
        help="并行补采结束后保留出口网关，便于复用或人工检查",
    )
    p_details.add_argument(
        "--retry-skipped",
        action="store_true",
        help="重新尝试历史上被永久跳过的公告（如超过 5MB 的记录）",
    )
    p_details.add_argument(
        "--reconcile",
        action="store_true",
        help="补采前对账：本地已有 raw 文件直接补标记，库里标记已采但文件缺失的退回待采",
    )
    p_details.add_argument(
        "--direct",
        action="store_true",
        help="强制使用本机直连（忽略 links.txt 与 MIIT_EGRESS_LINKS），可与代理编队同时运行共享队列",
    )
    p_details.add_argument(
        "--with-direct",
        action="store_true",
        help="并行编队时把本机直连（大陆 IP）也加入作为一个独立工作节点（等价于在 links.txt 中添加 direct://#本地直连）",
    )
    p_details.add_argument(
        "--headless",
        action="store_true",
        help="无头后台运行浏览器（并行编队默认开启）",
    )
    p_details.add_argument(
        "--headed",
        action="store_true",
        help="并行编队模式下仍显示浏览器窗口",
    )
    p_details.add_argument(
        "--solo-boost",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="仅单一节点在线时自动免去多节点领取分配并提高并发与节奏（默认开启，--no-solo-boost 可关闭）",
    )
    p_details.add_argument("--worker-label", default="", help=argparse.SUPPRESS)
    p_details.add_argument("--pace-scale", type=float, default=1.0, help=argparse.SUPPRESS)

    # 4. clean: 结构化清洗导出
    p_clean = subparsers.add_parser(
        "clean",
        help="将 data/raw/ 原始数据清洗并导出为 SQLite / CSV / Parquet / Excel",
    )
    p_clean.add_argument(
        "--category",
        choices=["award", "bid"],
        default=None,
        help="仅清洗指定大类（省略则清洗全部已采集数据）",
    )
    p_clean.add_argument("--subtype", default=None, help="仅清洗指定子栏目")
    p_clean.add_argument(
        "--include-list-only",
        action="store_true",
        help="将仅采集列表、尚未拉取全文的记录也写入主表",
    )
    p_clean.add_argument("--no-xlsx", action="store_true", help="跳过 Excel 汇总簿导出")
    p_clean.add_argument("--no-parquet", action="store_true", help="跳过 Parquet 文件导出")

    # 5. status: 采集状态看板
    subparsers.add_parser("status", help="查看各栏目已索引数量、全文进度与断点页码")

    # 6. egress: 多链路出口网关
    p_egress = subparsers.add_parser(
        "egress",
        help="把 VLESS 链接变成本地多组 SOCKS5/HTTP 端口，供任意程序按 IP 分流",
    )
    egress_sub = p_egress.add_subparsers(dest="egress_cmd", required=True)
    p_egress_up = egress_sub.add_parser(
        "up", help="启动出口网关（每条链路一个出口 IP，对应一组本地端口）"
    )
    p_egress_up.add_argument(
        "--links", default="", help="VLESS 链接文件（每行一条，支持 # 注释）"
    )
    p_egress_up.add_argument(
        "--link", action="append", default=None, help="直接给出一条 VLESS 链接，可重复传入"
    )
    p_egress_up.add_argument(
        "--base-port",
        type=int,
        default=DEFAULT_BASE_PORT,
        help=f"SOCKS5 起始端口（HTTP 端口为起始端口 +1000，默认 {DEFAULT_BASE_PORT}）",
    )
    p_egress_status = egress_sub.add_parser("status", help="查看网关状态与各链路出口 IP")
    p_egress_status.add_argument("--probe", action="store_true", help="重新探测出口 IP")
    egress_sub.add_parser("down", help="停止出口网关")

    return parser


def _cmd_status(root: Path | None, console: Console) -> int:
    cfg = load_config(root)
    if not cfg.state_db_path.exists():
        console.print("[yellow]暂无采集记录（状态库尚未创建）。[/yellow]")
        return 0

    with StateDB(cfg.state_db_path) as db:
        rows = db.get_summary_stats()

    if not rows:
        console.print("[yellow]状态库为空，尚未采集任何公告。[/yellow]")
        return 0

    table = Table(title="公告采集进度看板")
    table.add_column("大类", style="cyan")
    table.add_column("子栏目", style="magenta")
    table.add_column("已索引", justify="right")
    table.add_column("已采全文", justify="right", style="green")
    table.add_column("待采全文", justify="right", style="yellow")
    table.add_column("列表进度", justify="right")
    table.add_column("远端总数", justify="right")
    table.add_column("日期范围")

    for r in rows:
        date_span = f"{r['min_publish_date'] or '-'} ~ {r['max_publish_date'] or '-'}"
        cur_page = r.get("current_page")
        cur_total = r.get("current_total_pages")
        if cur_page and cur_total:
            page_progress = f"{cur_page}/{cur_total} 页"
        elif cur_page:
            page_progress = f"第 {cur_page} 页"
        elif r.get("max_page_captured"):
            page_progress = f"第 {r['max_page_captured']} 页"
        else:
            page_progress = "-"
        remote_total = (
            f"{int(r['remote_total_count']):,}"
            if r.get("remote_total_count")
            else "-"
        )
        table.add_row(
            str(r["category"]),
            str(r["subtype"]),
            f"{int(r['total_indexed']):,}",
            f"{int(r['detail_fetched']):,}",
            f"{int(r['detail_pending']):,}",
            page_progress,
            remote_total,
            date_span,
        )
    console.print(table)
    return 0


# ----------------------------------------------------------------------
# 出口网关（VLESS → 本地 SOCKS5/HTTP）
# ----------------------------------------------------------------------
DEFAULT_LINK_FILES: tuple[str, ...] = ("links.txt", "config/links.txt")


def _collect_endpoints(
    args: argparse.Namespace,
    console: Console,
    root: Path | None = None,
    *,
    auto_discover: bool = True,
) -> tuple[list[ProxyEndpoint], list[str]]:
    """从 --links 文件、--link 参数、MIIT_EGRESS_LINKS 或默认 links.txt 收集链接。"""
    endpoints: list[ProxyEndpoint] = []
    errors: list[str] = []

    links_path = str(
        getattr(args, "links", "") or os.environ.get("MIIT_EGRESS_LINKS", "") or ""
    ).strip()
    if (
        not links_path
        and root is not None
        and auto_discover
        and not os.environ.get("MIIT_FLEET_CHILD")
    ):
        for candidate in DEFAULT_LINK_FILES:
            path = root / candidate
            if path.exists():
                links_path = str(path)
                console.print(f"[dim]使用链接文件：{path}[/dim]")
                break
    if links_path:
        try:
            loaded, errs = load_links_file(Path(links_path).expanduser())
        except (FileNotFoundError, OSError) as exc:
            console.print(f"[red]{exc}[/red]")
            loaded, errs = [], []
        endpoints.extend(loaded)
        errors.extend(errs)

    raw_links = getattr(args, "link", None) or []
    if raw_links:
        loaded, errs = parse_links("\n".join(raw_links))
        endpoints.extend(loaded)
        errors.extend(errs)

    return merge_endpoints(endpoints), errors


def _report_proxy_egress(proxy: str, console: Console) -> None:
    """单进程使用 --proxy 时，先探测一下这个代理的出口 IP。"""
    from urllib.parse import urlsplit

    if not proxy.lower().startswith(("socks5://", "socks5h://")):
        return
    try:
        parts = urlsplit(proxy)
        host = parts.hostname or "127.0.0.1"
        port = parts.port or 1080
        result = fetch_egress_ip(host, port, timeout=10.0)
    except Exception as exc:  # noqa: BLE001 - 探测失败不阻塞补采
        console.print(f"[yellow]出口探测失败（{exc}），仍按指定代理继续。[/yellow]")
        return
    console.print(
        f"[green]当前出口 IP：{result.ip}[/green]（{result.latency_ms:.0f} ms，{proxy}）"
    )


def _cmd_egress(args: argparse.Namespace, cfg: AppConfig, console: Console) -> int:
    action = getattr(args, "egress_cmd", "")

    if action == "down":
        if EgressGateway.stop_state(cfg.root_dir):
            console.print("[green]出口网关已停止。[/green]")
        else:
            console.print("[yellow]出口网关未在运行。[/yellow]")
        return 0

    if action == "status":
        state = EgressGateway.running_state(cfg.root_dir)
        if state is None:
            console.print(
                "[yellow]出口网关未在运行。用 `miit-tenders egress up --links links.txt` 启动。[/yellow]"
            )
            return 0
        slots = EgressGateway.slots_from_state(state)
        if args.probe:
            slots = EgressGateway.probe_state(state)
            state["slots"] = [slot.to_dict() for slot in slots]
            (
                cfg.root_dir / "data" / "state" / "egress" / "state.json"
            ).write_text(
                json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        console.print(
            f"[cyan]出口网关运行中（pid {state.get('pid')}，"
            f"启动于 {state.get('started_at', '-')}）[/cyan]"
        )
        console.print(render_slots(slots, title="出口链路"))
        return 0

    # up
    endpoints, errors = _collect_endpoints(args, console, cfg.root_dir)
    for err in errors[:5]:
        console.print(f"[yellow]忽略无效链接：{err}[/yellow]")
    if not endpoints:
        console.print(
            f"[red]没有解析到可用的 VLESS 链接：把链接每行一条写进 "
            f"{cfg.root_dir / 'links.txt'}，或用 --links/--link 指定。[/red]"
        )
        return 2
    gateway = EgressGateway(
        cfg.root_dir, endpoints, base_port=args.base_port, console=console
    )
    try:
        slots = gateway.start(probe=True)
    except GatewayError as exc:
        console.print(f"[red]{exc}[/red]")
        return 2
    console.print(render_slots(slots, title="出口链路"))
    console.print("[bold]任意程序接入方式：[/bold]")
    for slot in slots[:2]:
        console.print(f"  export ALL_PROXY={slot.socks_url}")
    console.print(
        "  `miit-tenders egress status` 查看，`miit-tenders egress down` 停止。"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    console = Console(soft_wrap=bool(os.environ.get("MIIT_FLEET_CHILD")))
    cfg = load_config(args.root)
    _setup_logging(cfg.logs_dir, args.verbose)

    if args.command == "status":
        return _cmd_status(args.root, console)

    if args.command == "egress":
        return _cmd_egress(args, cfg, console)

    def _parse_pair(raw: str) -> tuple[int, int] | None:
        if not raw or "," not in raw:
            return None
        parts = [p.strip() for p in raw.split(",", 1)]
        try:
            return int(parts[0]), int(parts[1])
        except ValueError:
            return None

    if args.command == "watch":
        with BrowserCollector(
            cfg, console=console, browser_channel=args.channel, profile_name=args.profile_name
        ) as collector:
            collector.run_watch()
        return 0

    if args.command == "assist":
        win_size = _parse_pair(args.window_size) or (960, 820)
        win_pos = _parse_pair(args.window_pos)
        with BrowserCollector(
            cfg,
            console=console,
            browser_channel=args.channel,
            profile_name=args.profile_name,
            window_position=win_pos,
            window_size=win_size,
            page_size=args.page_size,
        ) as collector:
            collector.run_assist(
                target=args.target,
                start_date=args.start_date,
                end_date=args.end_date,
                start_page=args.start_page,
                max_pages=args.max_pages,
                resume=not args.no_resume,
                fetch_details=not args.list_only,
                all_validity=args.all_validity,
            )
        return 0

    if args.command == "details":
        is_fleet_child = bool(os.environ.get("MIIT_FLEET_CHILD"))
        proxy = (args.proxy or "").strip()
        explicit_links = bool(args.links or args.link)
        if not args.direct and not is_fleet_child and (explicit_links or not proxy):
            endpoints, errors = _collect_endpoints(
                args, console, cfg.root_dir, auto_discover=not proxy
            )
            for err in errors[:5]:
                console.print(f"[yellow]忽略无效链接：{err}[/yellow]")
            if not endpoints and explicit_links:
                console.print(
                    "[red]--links/--link 中没有解析出可用的 VLESS 链接，已中止（不会退回直连）。[/red]"
                )
                return 2
            if endpoints:
                if args.with_direct and not any(getattr(ep, "is_direct", False) for ep in endpoints):
                    endpoints = [DirectEndpoint(), *endpoints]
                from miit_tenders.collector.detail_fleet import run_fleet

                return run_fleet(
                    cfg,
                    console,
                    endpoints=endpoints,
                    workers=args.workers,
                    target=args.target,
                    limit=args.limit,
                    follow=args.follow,
                    poll_interval=args.poll_interval,
                    concurrency=args.concurrency,
                    delay_min=args.delay_min,
                    delay_max=args.delay_max,
                    retry_skipped=args.retry_skipped,
                    reconcile=args.reconcile,
                    base_port=args.base_port,
                    keep_gateway=args.keep_gateway,
                    channel=args.channel,
                    headed=args.headed,
                    solo_boost=args.solo_boost,
                )

        if proxy and not is_fleet_child:
            _report_proxy_egress(proxy, console)
        with BrowserCollector(
            cfg,
            console=console,
            browser_channel=args.channel,
            profile_name=args.profile_name,
            proxy=proxy or None,
            worker_label=args.worker_label,
            headless=bool(args.headless and not args.headed),
        ) as collector:
            return collector.run_details_backfill(
                target=args.target,
                limit=args.limit,
                follow=args.follow,
                poll_interval=args.poll_interval,
                concurrency=args.concurrency,
                delay_min=args.delay_min,
                delay_max=args.delay_max,
                retry_skipped=args.retry_skipped,
                reconcile=args.reconcile,
                solo_boost=args.solo_boost,
                pace_scale=args.pace_scale,
            )

    if args.command == "clean":
        pipeline = CleaningPipeline(cfg)
        with Progress(
            SpinnerColumn(),
            TextColumn("[bold cyan]{task.description}"),
            BarColumn(bar_width=28),
            TaskProgressColumn(),
            MofNCompleteColumn(),
            TimeElapsedColumn(),
            TextColumn("预计"),
            TimeRemainingColumn(),
            console=console,
            refresh_per_second=6,
        ) as progress:
            task_id = progress.add_task("结构化清洗", total=1)

            def _on_clean_progress(done: int, total: int, stage: str) -> None:
                progress.update(task_id, description=stage, total=max(total, 1), completed=done)

            report = pipeline.run(
                category=args.category,
                subtype=args.subtype,
                include_list_only=args.include_list_only,
                export_xlsx=not args.no_xlsx,
                export_parquet=not args.no_parquet,
                progress_callback=_on_clean_progress,
            )
            progress.update(task_id, description="导出完成")
        table = Table(title="数据清洗与导出汇总")
        table.add_column("项目", style="cyan")
        table.add_column("数量", justify="right", style="green")
        table.add_row("公告总数", str(report.total_announcements))
        table.add_row("中标公告", str(report.award_announcements))
        table.add_row("中标候选人/中标人明细", str(report.candidate_rows))
        table.add_row("招标公告", str(report.bid_announcements))
        table.add_row("关联公告", str(report.related_rows))
        table.add_row("附件记录", str(report.attachment_rows))
        table.add_row("含解析告警公告", str(report.warnings_count))
        console.print(table)
        console.print("[bold]导出文件：[/bold]")
        for path in report.output_files:
            console.print(f"  - {path}")
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
