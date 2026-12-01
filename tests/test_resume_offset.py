"""断点换算单元测试：页号必须结合页大小换算成记录偏移，改页大小后不能跳空。"""

from pathlib import Path

from miit_crawler.storage.state_db import StateDB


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
