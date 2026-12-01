"""存储层与端到端清洗导出管道集成测试（含 XLSX 作者元数据核验）。"""

from __future__ import annotations

import shutil
import sqlite3
import zipfile
from pathlib import Path

import pandas as pd

from miit_tenders.cleaning.pipeline import CleaningPipeline
from miit_tenders.config import load_config
from miit_tenders.models import RawDetailRecord, RawListItem
from miit_tenders.storage import RawStore, StateDB
from tests.test_award_extractor import SAMPLE_PARAGRAPH_HTML
from tests.test_bid_extractor import SAMPLE_BID_HTML


def test_end_to_end_storage_and_cleaning(tmp_path: Path) -> None:
    project_root = Path(__file__).resolve().parents[1]
    (tmp_path / "config").mkdir()
    shutil.copy(project_root / "config" / "categories.yaml", tmp_path / "config" / "categories.yaml")
    (tmp_path / "pyproject.toml").write_text("[project]\nname='test'\n", encoding="utf-8")

    cfg = load_config(tmp_path)
    cfg.ensure_dirs()

    raw_store = RawStore(cfg.raw_dir)
    with StateDB(cfg.state_db_path) as db:
        inserted, updated = db.upsert_list_items(
            [
                RawListItem(
                    uuid="award-u1",
                    category="award",
                    subtype="candidate_publicity",
                    title="2026年中国联通福建省分公司WLAN设备公开招标集中采购中标候选人公示",
                    publish_date="2026-12-01",
                    page_num=1,
                ),
                RawListItem(
                    uuid="bid-u1",
                    category="bid",
                    subtype="bid_bulletin",
                    title="2026年中国电信江苏省分公司光缆线路施工公开招标公告",
                    publish_date="2026-11-10",
                    page_num=1,
                ),
                RawListItem(
                    uuid="award-pending",
                    category="award",
                    subtype="result_publicity",
                    title="仅采集列表未采详情的中标结果公示",
                    publish_date="2026-11-29",
                    page_num=1,
                ),
            ]
        )
        assert (inserted, updated) == (3, 0)
        db.record_list_page(
            category="award",
            subtype="candidate_publicity",
            page_num=1,
            total_count=119910,
            total_pages=7994,
            item_count=15,
        )
        assert db.get_last_captured_page("award", "candidate_publicity") == 1

        p_award = raw_store.save_detail(
            RawDetailRecord(
                uuid="award-u1",
                category="award",
                subtype="candidate_publicity",
                title="2026年中国联通福建省分公司WLAN设备公开招标集中采购中标候选人公示",
                publish_date="2026-12-01",
                html_content=SAMPLE_PARAGRAPH_HTML,
            )
        )
        p_bid = raw_store.save_detail(
            RawDetailRecord(
                uuid="bid-u1",
                category="bid",
                subtype="bid_bulletin",
                title="2026年中国电信江苏省分公司光缆线路施工公开招标公告",
                publish_date="2026-11-10",
                html_content=SAMPLE_BID_HTML,
            )
        )
        db.mark_detail_fetched(
            uuid="award-u1",
            category="award",
            subtype="candidate_publicity",
            detail_file_path=str(p_award.relative_to(tmp_path)),
        )
        db.mark_detail_fetched(
            uuid="bid-u1",
            category="bid",
            subtype="bid_bulletin",
            detail_file_path=str(p_bid.relative_to(tmp_path)),
        )
        pending = db.get_pending_details(category="award")
        assert len(pending) == 1
        assert pending[0]["uuid"] == "award-pending"

        stats = db.get_summary_stats()
        assert len(stats) == 3

    pipeline = CleaningPipeline(cfg)
    report = pipeline.run(include_list_only=False, export_xlsx=True, export_parquet=True)
    assert report.total_announcements == 2
    assert report.award_announcements == 1
    assert report.bid_announcements == 1
    assert report.candidate_rows == 2

    # 校验结构化 SQLite
    conn = sqlite3.connect(str(cfg.structured_db_path))
    ann_cnt = conn.execute("SELECT COUNT(*) FROM announcements").fetchone()[0]
    cand_cnt = conn.execute("SELECT COUNT(*) FROM award_candidates").fetchone()[0]
    conn.close()
    assert ann_cnt == 2
    assert cand_cnt == 2

    # 校验 CSV 与 Parquet
    df_csv = pd.read_csv(cfg.processed_dir / "award_candidates.csv")
    df_pq = pd.read_parquet(cfg.processed_dir / "award_candidates.parquet")
    assert len(df_csv) == 2
    assert len(df_pq) == 2

    # 校验 Excel 元数据归属“孙翊铭”且不含第三方 AI 字样
    xlsx_path = cfg.processed_dir / "structured_announcements.xlsx"
    assert xlsx_path.exists()
    with zipfile.ZipFile(xlsx_path, "r") as zf:
        core_xml = zf.read("docProps/core.xml").decode("utf-8")
        app_xml = zf.read("docProps/app.xml").decode("utf-8")
    assert "孙翊铭" in core_xml
    assert "孙翊铭" in app_xml
    for xml_text in (core_xml, app_xml):
        assert "Claude" not in xml_text
        assert "Anthropic" not in xml_text
