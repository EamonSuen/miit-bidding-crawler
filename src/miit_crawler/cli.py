"""统一命令行入口：miit-crawler (watch / assist / details / clean / status)。"""

from __future__ import annotations

import argparse
import logging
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

from miit_crawler.cleaning import CleaningPipeline
from miit_crawler.collector import BrowserCollector
from miit_crawler.config import load_config
from miit_crawler.storage import StateDB


def _setup_logging(log_dir: Path, verbose: bool) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=[
            logging.FileHandler(log_dir / "miit_crawler.log", encoding="utf-8"),
        ],
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="miit-crawler",
        description="工信部通信工程建设项目招标投标管理信息平台：合规人机协同采集与结构化清洗工具",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=None,
        help="项目根目录路径（默认自动定位包含 pyproject.toml 的目录）",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="输出更详细的运行日志")

    subparsers = parser.add_subparsers(dest="command", required=True)

    # 1. watch: 被动监听模式
    p_watch = subparsers.add_parser(
        "watch",
        help="打开可见 Chrome 被动监听并无损落盘用户手动浏览的所有列表与详情响应",
    )
    p_watch.add_argument(
        "--channel",
        default="chrome",
        help="Playwright 浏览器通道（默认 chrome，复用系统 Chrome；也可设为 chromium）",
    )
    p_watch.add_argument("--profile-name", default="default", help="独立浏览器配置目录名（多窗口并行时区分）")

    # 2. assist: 半自动引导模式
    p_assist = subparsers.add_parser(
        "assist",
        help="半自动引导采集（默认优先中标信息；遇滑块自动暂停等人工验证，每页自动抓详情）",
    )
    p_assist.add_argument(
        "--target",
        default="award",
        help="采集目标：award / bid / all / 单个或多个逗号分隔子类型名",
    )
    p_assist.add_argument("--start-date", default="", help="筛选发布开始日期，如 2025-01-01")
    p_assist.add_argument("--end-date", default="", help="筛选发布结束日期，如 2025-12-31")
    p_assist.add_argument("--start-page", type=int, default=1, help="起始页码（默认 1）")
    p_assist.add_argument(
        "--max-pages",
        type=int,
        default=20,
        help="本次会话每个子栏目最多采集页数（设为 0 表示不限，全量采至最后一页）",
    )
    p_assist.add_argument(
        "--no-resume",
        action="store_true",
        help="不从 SQLite 断点页继续，强制从 --start-page 开始",
    )
    p_assist.add_argument(
        "--list-only",
        action="store_true",
        help="仅采集列表索引，不自动逐条点击本页详情（后续可用 details 命令补采）",
    )
    p_assist.add_argument(
        "--all-validity",
        action="store_true",
        help="显式勾选“全部”有效期并点击查询（默认跳过，以免页面已返回全量历史时多触发一次验证码）",
    )
    p_assist.add_argument("--channel", default="chrome", help="浏览器通道（默认 chrome）")
    p_assist.add_argument(
        "--profile-name",
        default="default",
        help="独立浏览器配置目录名（多窗口并行时为每个窗口指定不同名称）",
    )
    p_assist.add_argument(
        "--window-pos",
        default="",
        help="浏览器窗口初始屏幕坐标，格式 X,Y（如 20,40，用于多窗口并排平铺）",
    )
    p_assist.add_argument(
        "--window-size",
        default="960,820",
        help="浏览器窗口初始宽高，格式 W,H（默认 960,820）",
    )
    p_assist.add_argument(
        "--list-limit",
        type=int,
        default=0,
        help=(
            "实验性：改写列表请求的单页条数（0=保持站点默认 15，上限 100）。"
            "仅调整分页参数以减少翻页次数，仍会逐次触发滑块并由人工完成；"
            "服务端若不采纳会自动回退"
        ),
    )

    # 3. details: 详情补采模式
    p_details = subparsers.add_parser(
        "details",
        help="对状态库中已有 UUID 但尚未采集详情的公告进行礼貌补采",
    )
    p_details.add_argument(
        "--target",
        default="award",
        help="补采目标：award / bid / all / 单个子类型名（默认 award）",
    )
    p_details.add_argument(
        "--limit",
        type=int,
        default=200,
        help="本次最多补采条数（默认 200，设为 0 表示不限）",
    )
    p_details.add_argument("--channel", default="chrome", help="浏览器通道（默认 chrome）")
    p_details.add_argument("--profile-name", default="details-worker", help="独立浏览器配置目录名")
    p_details.add_argument(
        "--follow",
        action="store_true",
        help="持续监听模式：队列空时不退出，定期轮询 SQLite 新入库 UUID，适合与第一步 --list-only 同时运行",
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
        help="单浏览器内每批拉取详情条数（默认 1 严格串行避免触发网关并发限流，上限 4）",
    )
    p_details.add_argument(
        "--delay-min",
        type=float,
        default=0.7,
        help="每次详情拉取后的最小礼貌间隔秒数（默认 0.7，下限 0.4）",
    )
    p_details.add_argument(
        "--delay-max",
        type=float,
        default=1.1,
        help="每次详情拉取后的最大礼貌间隔秒数（默认 1.1）",
    )

    # 4. clean: 结构化清洗导出
    p_clean = subparsers.add_parser(
        "clean",
        help="将 data/raw/ 下的原始 JSON/HTML 清洗为 SQLite / CSV / Parquet / Excel 结构化数据",
    )
    p_clean.add_argument(
        "--category",
        choices=["award", "bid"],
        default=None,
        help="仅清洗指定大类（省略则清洗全部已采集数据）",
    )
    p_clean.add_argument("--subtype", default=None, help="仅清洗指定子类型")
    p_clean.add_argument(
        "--include-list-only",
        action="store_true",
        help="将仅采集列表、尚未抓详情的记录也输出到主表",
    )
    p_clean.add_argument("--no-xlsx", action="store_true", help="不生成 Excel 汇总簿")
    p_clean.add_argument("--no-parquet", action="store_true", help="不生成 Parquet 文件")

    # 5. status: 采集状态看板
    subparsers.add_parser("status", help="查看本地各栏目已采列表数、详情进度与断点页码")

    return parser


def _cmd_status(root: Path | None, console: Console) -> int:
    cfg = load_config(root)
    if not cfg.state_db_path.exists():
        console.print("[yellow]尚未产生采集记录（data/state/crawl_state.db 暂不存在）。[/yellow]")
        return 0

    with StateDB(cfg.state_db_path) as db:
        rows = db.get_summary_stats()

    if not rows:
        console.print("[yellow]状态库为空，尚无已采集公告。[/yellow]")
        return 0

    table = Table(title="MIIT 招投标采集进度看板")
    table.add_column("大类", style="cyan")
    table.add_column("子类型", style="magenta")
    table.add_column("已索引(条)", justify="right")
    table.add_column("已采详情", justify="right", style="green")
    table.add_column("待采详情", justify="right", style="yellow")
    table.add_column("已采最大页", justify="right")
    table.add_column("远端总数", justify="right")
    table.add_column("发布日期范围")

    for r in rows:
        date_span = f"{r['min_publish_date'] or '-'} ~ {r['max_publish_date'] or '-'}"
        table.add_row(
            str(r["category"]),
            str(r["subtype"]),
            str(r["total_indexed"]),
            str(r["detail_fetched"]),
            str(r["detail_pending"]),
            str(r["max_page_captured"] or "-"),
            str(r["remote_total_count"] or "-"),
            date_span,
        )
    console.print(table)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    console = Console()
    cfg = load_config(args.root)
    _setup_logging(cfg.logs_dir, args.verbose)

    if args.command == "status":
        return _cmd_status(args.root, console)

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
            list_limit=args.list_limit,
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
        with BrowserCollector(
            cfg, console=console, browser_channel=args.channel, profile_name=args.profile_name
        ) as collector:
            collector.run_details_backfill(
                target=args.target,
                limit=args.limit,
                follow=args.follow,
                poll_interval=args.poll_interval,
                concurrency=args.concurrency,
                delay_min=args.delay_min,
                delay_max=args.delay_max,
            )
        return 0

    if args.command == "clean":
        pipeline = CleaningPipeline(cfg)
        with Progress(
            SpinnerColumn(),
            TextColumn("[bold cyan]{task.description}"),
            BarColumn(bar_width=28),
            TaskProgressColumn(),
            MofNCompleteColumn(),
            TimeElapsedColumn(),
            TextColumn("剩余"),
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
        table = Table(title="结构化清洗与导出结果")
        table.add_column("项目", style="cyan")
        table.add_column("数量", justify="right", style="green")
        table.add_row("清洗公告总数", str(report.total_announcements))
        table.add_row("中标信息公告数", str(report.award_announcements))
        table.add_row("中标候选人/中标人明细", str(report.candidate_rows))
        table.add_row("招标信息公告数", str(report.bid_announcements))
        table.add_row("关联公告数", str(report.related_rows))
        table.add_row("附件记录数", str(report.attachment_rows))
        table.add_row("含解析告警公告数", str(report.warnings_count))
        console.print(table)
        console.print("[bold]输出文件：[/bold]")
        for path in report.output_files:
            console.print(f"  - {path}")
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
