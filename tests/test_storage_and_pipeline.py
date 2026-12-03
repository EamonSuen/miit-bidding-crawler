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


def test_cleaning_pipeline_preserves_same_uuid_across_subtypes(tmp_path: Path) -> None:
    """不同子栏目共享相同 20 位数字 UUID 时，清洗管道不得互相去重吞掉。"""
    project_root = Path(__file__).resolve().parents[1]
    (tmp_path / "config").mkdir()
    shutil.copy(project_root / "config" / "categories.yaml", tmp_path / "config" / "categories.yaml")
    (tmp_path / "pyproject.toml").write_text("[project]\nname='test'\n", encoding="utf-8")

    cfg = load_config(tmp_path)
    cfg.ensure_dirs()
    raw_store = RawStore(cfg.raw_dir)
    shared_uid = "00000000000000050337"

    raw_store.save_detail(
        RawDetailRecord(
            uuid=shared_uid,
            category="award",
            subtype="candidate_publicity",
            title="2017年候选人公示项目",
            publish_date="2017-09-28",
            html_content=SAMPLE_PARAGRAPH_HTML,
        )
    )
    raw_store.save_detail(
        RawDetailRecord(
            uuid=shared_uid,
            category="bid",
            subtype="bid_bulletin",
            title="2018年招标公告项目",
            publish_date="2018-05-01",
            html_content=SAMPLE_BID_HTML,
        )
    )
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid=shared_uid,
                    category="award",
                    subtype="performance_publicity",
                    title="2020年中标业绩公示项目",
                    publish_date="2020-09-29",
                )
            ]
        )

    report = CleaningPipeline(cfg).run(
        include_list_only=True, export_xlsx=False, export_parquet=False
    )
    assert report.total_announcements == 3
    assert report.award_announcements == 2
    assert report.bid_announcements == 1


def test_repair_step1_data_and_canonical_cleaning(tmp_path: Path) -> None:
    """验证 repair_step1_data 无损归位串栏公告与错位详情文件、清理脏数据并修正占位日期，且清洗管道去重不串栏。"""
    import json

    project_root = Path(__file__).resolve().parents[1]
    (tmp_path / "config").mkdir()
    shutil.copy(project_root / "config" / "categories.yaml", tmp_path / "config" / "categories.yaml")
    (tmp_path / "pyproject.toml").write_text("[project]\nname='test'\n", encoding="utf-8")

    cfg = load_config(tmp_path)
    cfg.ensure_dirs()
    raw_store = RawStore(cfg.raw_dir)

    # 1) 构造 pages.jsonl 权威列表快照
    raw_store.append_list_page(
        category="award",
        subtype="candidate_publicity",
        request_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
        request_body={"page": 1, "limit": 1000, "publicityType": "11"},
        page_num=1,
        total_count=2,
        total_pages=1,
        response_json={
            "code": 0,
            "page": {
                "currPage": 1,
                "pageSize": 1000,
                "totalCount": 2,
                "totalPage": 1,
                "list": [
                    {
                        "uuid": "cand-misrouted",
                        "publicityTitle": "2014年某项目中标结果公示",
                        "publishTime": "2014-08-29",
                    },
                    {
                        "uuid": "cand-overlap",
                        "publicityTitle": "2014年重叠项目中标结果公告",
                        "publishTime": "2014-10-16",
                    },
                    {
                        "uuid": "cand-collided-clob",
                        "publicityTitle": "2014年曾与法规通知撞号的真实候选人公示",
                        "publishTime": "2014-11-01",
                    },
                ],
            },
        },
    )
    raw_store.append_list_page(
        category="award",
        subtype="result_publicity",
        request_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
        request_body={"page": 1, "limit": 1000, "publicityType": "12"},
        page_num=1,
        total_count=1,
        total_pages=1,
        response_json={
            "code": 0,
            "page": {
                "currPage": 1,
                "pageSize": 1000,
                "totalCount": 1,
                "totalPage": 1,
                "list": [
                    {
                        "uuid": "res-real",
                        "publicityTitle": "2026年真实中标结果公示",
                        "publishTime": "2026-12-01",
                    }
                ],
            },
        },
    )

    # 2) 写入错位详情文件（存放在 result_publicity 下，但 raw_json.data.publicityType == '11'）
    for uid in ("cand-misrouted", "cand-overlap"):
        raw_store.save_detail(
            RawDetailRecord(
                uuid=uid,
                category="award",
                subtype="result_publicity",
                title="2014年某项目中标结果公示",
                publish_date="2014-08-29",
                html_content=SAMPLE_PARAGRAPH_HTML,
                source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityInfo",
                raw_json={"code": 0, "data": {"uuid": uid, "publicityType": "11"}},
            )
        )
    raw_store.save_detail(
        RawDetailRecord(
            uuid="res-real",
            category="award",
            subtype="result_publicity",
            title="2026年真实中标结果公示",
            publish_date="2026-12-01",
            html_content=SAMPLE_PARAGRAPH_HTML,
            source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityInfo",
            raw_json={"code": 0, "data": {"uuid": "res-real", "publicityType": "12"}},
        )
    )

    # 3) 写入脏状态库：含串栏记录、重叠记录、专家库脏记录、1970 占位日期与忽略 list_pages
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="cand-misrouted",
                    category="award",
                    subtype="result_publicity",
                    title="2014年某项目中标结果公示",
                    publish_date="2014-08-29",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
                    raw_json={"uuid": "cand-misrouted", "publishTime": "2014-08-29"},
                ),
                RawListItem(
                    uuid="cand-overlap",
                    category="award",
                    subtype="result_publicity",
                    title="2014年重叠项目中标结果公告",
                    publish_date="2014-10-16",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
                    raw_json={"uuid": "cand-overlap", "publishTime": "2014-10-16"},
                ),
                RawListItem(
                    uuid="cand-overlap",
                    category="award",
                    subtype="candidate_publicity",
                    title="2014年重叠项目中标结果公告",
                    publish_date="2014-10-16",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
                    raw_json={"uuid": "cand-overlap", "publishTime": "2014-10-16"},
                ),
                RawListItem(
                    uuid="res-real",
                    category="award",
                    subtype="result_publicity",
                    title="2026年真实中标结果公示",
                    publish_date="2026-12-01",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
                    raw_json={"uuid": "res-real", "publishTime": "2026-12-01"},
                ),
                RawListItem(
                    uuid="cand-collided-clob",
                    category="award",
                    subtype="candidate_publicity",
                    title="2014年曾与法规通知撞号的真实候选人公示",
                    publish_date="2014-11-01",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
                    raw_json={"uuid": "cand-collided-clob", "contentClob": "<p>旧法规残留</p>"},
                ),
                RawListItem(
                    uuid="dirty-expert",
                    category="award",
                    subtype="candidate_publicity",
                    title="",
                    publish_date="",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getExpertWarehousingList",
                    raw_json={"uuid": "dirty-expert", "expertSetCode": "1-2026"},
                ),
                RawListItem(
                    uuid="ach-1970",
                    category="award",
                    subtype="performance_publicity",
                    title="2016年外市电工程",
                    publish_date="1970-01-01",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getBidInformationList",
                    raw_json={
                        "uuid": "ach-1970",
                        "extend3": "1970-01-01 00:00:00",
                        "bidPublishDate": "2016-07-04 00:00:00",
                    },
                ),
            ]
        )
        db.mark_detail_fetched(
            uuid="cand-misrouted",
            category="award",
            subtype="result_publicity",
            detail_file_path=str(
                raw_store.detail_path_for("award", "result_publicity", "cand-misrouted").relative_to(tmp_path)
            ),
        )
        db.mark_detail_fetched(
            uuid="cand-overlap",
            category="award",
            subtype="result_publicity",
            detail_file_path=str(
                raw_store.detail_path_for("award", "result_publicity", "cand-overlap").relative_to(tmp_path)
            ),
        )
        db.mark_detail_fetched(
            uuid="res-real",
            category="award",
            subtype="result_publicity",
            detail_file_path=str(
                raw_store.detail_path_for("award", "result_publicity", "res-real").relative_to(tmp_path)
            ),
        )
        db.record_list_page(
            category="award",
            subtype="candidate_publicity",
            page_num=1,
            total_count=426,
            total_pages=43,
            item_count=10,
            request_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getExpertWarehousingList",
            filter_hash="expert_dirty",
        )
        db.record_list_page(
            category="bid",
            subtype="bid_bulletin",
            page_num=1,
            total_count=50,
            total_pages=1,
            item_count=50,
            request_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
            request_body={"page": 1, "limit": 50, "bulletinType": "23"},
        )

        stats = db.repair_step1_data(lists_dir=raw_store.lists_dir, raw_store=raw_store)
        assert stats["list_pages_ignored_removed"] == 1
        assert stats["list_pages_rehomed"] == 1
        assert stats["detail_files_copied"] == 2
        assert stats["detail_files_retagged"] == 2
        assert stats["announcements_rehomed"] == 1
        assert stats["dirty_deleted"] == 1
        assert stats["misrouted_deleted"] == 2
        assert stats["dates_fixed"] == 1
        assert stats["details_relinked"] == 1
        assert stats["raw_json_repaired"] == 1

        # 幂等复跑应全为 0
        stats2 = db.repair_step1_data(lists_dir=raw_store.lists_dir, raw_store=raw_store)
        assert all(v == 0 for v in stats2.values())

        # 校验数据库最终状态
        cand_rows = db.conn.execute(
            "SELECT uuid, detail_fetched, detail_file_path, raw_list_json FROM announcements WHERE category='award' AND subtype='candidate_publicity' ORDER BY uuid"
        ).fetchall()
        assert [(r["uuid"], r["detail_fetched"]) for r in cand_rows] == [
            ("cand-collided-clob", 0),
            ("cand-misrouted", 1),
            ("cand-overlap", 1),
        ]
        clob_row = next(r for r in cand_rows if r["uuid"] == "cand-collided-clob")
        assert "contentClob" not in clob_row["raw_list_json"]
        assert "publicityTitle" in clob_row["raw_list_json"]
        assert all(
            "award/candidate_publicity/" in r["detail_file_path"]
            for r in cand_rows
            if r["detail_fetched"] == 1
        )

        res_rows = db.conn.execute(
            "SELECT uuid FROM announcements WHERE category='award' AND subtype='result_publicity'"
        ).fetchall()
        assert [r["uuid"] for r in res_rows] == ["res-real"]

        ach_pub = db.conn.execute(
            "SELECT publish_date FROM announcements WHERE uuid='ach-1970'"
        ).fetchone()["publish_date"]
        assert ach_pub == "2016-07-04"

    # 4) 验证原错位文件未被删除且元数据已改标，清洗全量与按 subtype 过滤均零重复、零串栏
    old_copy = raw_store.detail_path_for("award", "result_publicity", "cand-misrouted")
    assert old_copy.exists()
    assert json.loads(old_copy.read_text(encoding="utf-8"))["subtype"] == "candidate_publicity"

    report_all = CleaningPipeline(cfg).run(
        include_list_only=False, export_xlsx=False, export_parquet=False
    )
    assert report_all.total_announcements == 3
    report_res = CleaningPipeline(cfg).run(
        category="award",
        subtype="result_publicity",
        include_list_only=False,
        export_xlsx=False,
        export_parquet=False,
    )
    assert report_res.total_announcements == 1
    report_cand = CleaningPipeline(cfg).run(
        category="award",
        subtype="candidate_publicity",
        include_list_only=False,
        export_xlsx=False,
        export_parquet=False,
    )
    assert report_cand.total_announcements == 2
