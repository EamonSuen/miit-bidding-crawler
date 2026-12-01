"""统一命令行入口：miit-tenders (watch / assist / details / clean / status)。"""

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

from miit_tenders.cleaning import CleaningPipeline
from miit_tenders.collector import BrowserCollector
from miit_tenders.config import load_config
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
