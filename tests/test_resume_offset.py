"""断点换算单元测试：页号必须结合页大小换算成记录偏移，改页大小后不能跳空。"""

from pathlib import Path

from miit_tenders.storage.state_db import StateDB


def _record(db: StateDB, page: int, items: int, limit: int | None) -> None:
    body = {"limit": limit, "page": page} if limit is not None else None
    db.record_list_page(
        category="award",
        subtype="candidate_publicity",
        page_num=page,
        total_count=10000,
        total_pages=10,
        item_count=items,
        request_body=body,
    )


def test_progress_reports_page_and_size(tmp_path: Path) -> None:
    with StateDB(tmp_path / "s.db") as db:
        for page in range(1, 11):
            _record(db, page, 15, 15)
        progress = db.get_list_progress("award", "candidate_publicity")
        assert progress is not None
        assert (progress.last_page, progress.page_size, progress.covered) == (10, 15, 150)


def test_page_size_change_keeps_record_offset(tmp_path: Path) -> None:
    """15 条/页采到第 10 页后改成 100 条/页，应从第 2 页续采而不是第 11 页。"""
    with StateDB(tmp_path / "s.db") as db:
        for page in range(1, 11):
            _record(db, page, 15, 15)
        progress = db.get_list_progress("award", "candidate_publicity")
        assert progress is not None

        next_page = progress.covered // 100 + 1
        assert next_page == 2

        _record(db, next_page, 100, 100)
        after = db.get_list_progress("award", "candidate_publicity")
        assert after is not None
        assert (after.last_page, after.page_size, after.covered) == (2, 100, 200)


def test_missing_request_body_falls_back_to_item_count(tmp_path: Path) -> None:
    with StateDB(tmp_path / "s.db") as db:
        for page in range(1, 4):
            _record(db, page, 15, None)
        progress = db.get_list_progress("award", "candidate_publicity")
        assert progress is not None
        assert (progress.last_page, progress.page_size, progress.covered) == (3, 15, 45)


def test_progress_is_isolated_by_filter_hash(tmp_path: Path) -> None:
    with StateDB(tmp_path / "s.db") as db:
        _record(db, 5, 15, 15)
        assert db.get_list_progress("award", "candidate_publicity") is not None
        assert db.get_list_progress("award", "candidate_publicity", "other") is None


def test_summary_stats_tracks_latest_page_size_progress(tmp_path: Path) -> None:
    from miit_tenders.models import RawListItem

    with StateDB(tmp_path / "s.db") as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="u1",
                    category="award",
                    subtype="candidate_publicity",
                    title="测试公告",
                    publish_date="2026-11-30",
                    raw_json={},
                )
            ]
        )
        # 先按 15 条/页采到第 500 页（覆盖 7,500 条），再按 1000 条/页采到第 28 页（覆盖 28,000 条）
        db.record_list_page(
            category="award",
            subtype="candidate_publicity",
            page_num=500,
            total_count=119918,
            total_pages=7995,
            item_count=15,
            request_body={"limit": 15, "page": 500},
        )
        db.record_list_page(
            category="award",
            subtype="candidate_publicity",
            page_num=28,
            total_count=119918,
            total_pages=120,
            item_count=1000,
            request_body={"limit": 1000, "page": 28},
        )
        stats = db.get_summary_stats()
        assert len(stats) == 1
        assert stats[0]["current_page"] == 28
        assert stats[0]["current_page_size"] == 1000
        assert stats[0]["current_total_pages"] == 120
        assert stats[0]["covered_items"] == 28000


def test_progress_stops_at_first_gap_instead_of_isolated_island(tmp_path: Path) -> None:
    """连续覆盖 [0, 28000) 后存在测试留下的孤岛页时，断点应停在 28000 而非跳过缺口。"""
    with StateDB(tmp_path / "s.db") as db:
        for page in range(1, 29):
            _record(db, page, 1000, 1000)
        # 制造两个孤岛偏移：[29500, 29550) 和 [59200, 59400)
        _record(db, 591, 50, 50)
        _record(db, 297, 200, 200)

        progress = db.get_list_progress("award", "candidate_publicity")
        assert progress is not None
        assert (progress.last_page, progress.page_size, progress.covered) == (28, 1000, 28000)


def test_progress_stops_before_missing_middle_pages(tmp_path: Path) -> None:
    """仅采了第 1、7、8 页时，连续覆盖前沿应停在第 1 页，续采从第 2 页补齐缺失页。"""
    with StateDB(tmp_path / "s.db") as db:
        _record(db, 1, 15, 15)
        _record(db, 7, 15, 15)
        _record(db, 8, 15, 15)

        progress = db.get_list_progress("award", "candidate_publicity")
        assert progress is not None
        assert (progress.last_page, progress.page_size, progress.covered) == (1, 15, 15)


def test_large_page_numbers_do_not_clobber_smaller_page_size_coverage(tmp_path: Path) -> None:
    """1000 条/页翻到第 37~41 页或第 89~110 页时，不得覆盖历史 300/100 条/页记录导致断点回退。"""
    with StateDB(tmp_path / "s.db") as db:
        for p in range(1, 591):
            _record(db, p, 15, 15)
        for p in range(89, 111):
            _record(db, p, 100, 100)
        for p in range(37, 50):
            _record(db, p, 300, 300)
        _record(db, 1, 1000, 1000)
        for p in range(15, 42):
            _record(db, p, 1000, 1000)

        p1 = db.get_list_progress("award", "candidate_publicity")
        assert p1 is not None
        assert (p1.last_page, p1.page_size, p1.covered) == (41, 1000, 41000)

        # 继续翻到第 115 页（与 100 条/页的 89~110 页同页号）也不能倒退
        for p in range(42, 116):
            _record(db, p, 1000, 1000)

        p2 = db.get_list_progress("award", "candidate_publicity")
        assert p2 is not None
        assert (p2.last_page, p2.page_size, p2.covered) == (115, 1000, 115000)


def test_isolated_high_page_without_page_one_does_not_skip_subtype(tmp_path: Path) -> None:
    """仅有孤岛高页（如 112 页）而缺少第 1 页时，断点应返回 covered=0 从第 1 页起采。"""
    with StateDB(tmp_path / "s.db") as db:
        db.record_list_page(
            category="award",
            subtype="result_publicity",
            page_num=112,
            total_count=119920,
            total_pages=120,
            item_count=1000,
            request_body={"limit": 1000, "page": 112, "publicityType": "11"},
        )
        prog = db.get_list_progress("award", "result_publicity")
        assert prog is not None
        assert prog.last_page == 0 and prog.covered == 0


def test_repair_misrouted_list_pages_and_summary_stats_uses_latest_remote_total(
    tmp_path: Path,
) -> None:
    """修复串栏 list_pages 后，candidate_publicity 补齐 112 页，result_publicity 显示 1/25 页与 24,918。"""
    from miit_tenders.models import RawListItem

    with StateDB(tmp_path / "s.db") as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="r1",
                    category="award",
                    subtype="result_publicity",
                    title="中标结果",
                    publish_date="2026-12-02",
                    raw_json={},
                )
            ]
        )
        # 历史误落入 result_publicity 的 publicityType=11 第 112 页 + 真实的第 1 页（24,918 条 / 25 页）
        db.record_list_page(
            category="award",
            subtype="result_publicity",
            page_num=112,
            total_count=119920,
            total_pages=120,
            item_count=1000,
            request_body={"limit": 1000, "page": 112, "publicityType": "11"},
        )
        db.record_list_page(
            category="award",
            subtype="result_publicity",
            page_num=1,
            total_count=24918,
            total_pages=25,
            item_count=1000,
            request_body={"limit": 1000, "page": 1, "publicityType": "12"},
        )
        # 即使在清理前，看板也应自动忽略超过最新总页数(25)的 112 页，并展示最新远端总数 24,918
        stats_before = db.get_summary_stats()
        assert stats_before[0]["current_page"] == 1
        assert stats_before[0]["current_total_pages"] == 25
        assert stats_before[0]["remote_total_count"] == 24918

        # 执行一次性迁移修复：把 112 页归还给 candidate_publicity
        res = db.repair_misrouted_list_pages()
        assert res == {"rehomed": 1, "removed": 1}
        assert db.repair_misrouted_list_pages() == {"rehomed": 0, "removed": 0}
        assert db.get_list_progress("award", "result_publicity") is not None
        assert db.get_list_progress("award", "result_publicity").last_page == 1  # type: ignore[union-attr]
        cand_rows = db.conn.execute(
            "SELECT page_num FROM list_page_coverage WHERE subtype='candidate_publicity' AND page_size=1000"
        ).fetchall()
        assert [int(r["page_num"]) for r in cand_rows] == [112]
