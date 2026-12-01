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
