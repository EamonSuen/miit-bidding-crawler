"""全文补采的去重：领取隔离、租约回收、持久跳过与对账。"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path

from miit_tenders.models import RawDetailRecord, RawListItem
from miit_tenders.storage import RawStore, StateDB

PAIRS = [("award", "candidate_publicity")]


def _seed(db: StateDB, count: int = 8) -> None:
    db.upsert_list_items(
        [
            RawListItem(
                uuid=f"uuid-{index:03d}",
                category="award",
                subtype="candidate_publicity",
                title=f"公告 {index}",
                publish_date=f"2026-01-{index:02d}",
            )
            for index in range(1, count + 1)
        ]
    )


def test_claims_are_isolated_between_workers(tmp_path: Path) -> None:
    with StateDB(tmp_path / "state.db") as db:
        _seed(db)
        first = db.claim_details("w1", PAIRS, limit=3)
        second = db.claim_details("w2", PAIRS, limit=3)
        assert len(first) == 3
        assert len(second) == 3
        assert not {row["uuid"] for row in first} & {row["uuid"] for row in second}

        # 同一进程重复领取只会拿到还没被领走的
        third = db.claim_details("w1", PAIRS, limit=10)
        assert not {row["uuid"] for row in first} & {row["uuid"] for row in third}
        assert len({row["uuid"] for row in first + second + third}) == 8


def test_release_returns_tasks_to_the_queue(tmp_path: Path) -> None:
    with StateDB(tmp_path / "state.db") as db:
        _seed(db)
        claimed = db.claim_details("w1", PAIRS, limit=2)
        uuids = [row["uuid"] for row in claimed]
        assert db.release_detail_claims("w1", uuids) == 2
        again = db.claim_details("w2", PAIRS, limit=2)
        assert {row["uuid"] for row in again} == set(uuids)


def test_expired_lease_can_be_taken_over(tmp_path: Path) -> None:
    with StateDB(tmp_path / "state.db") as db:
        _seed(db, 2)
        claimed = db.claim_details("crashed-worker", PAIRS, limit=2, lease_seconds=0.05)
        assert len(claimed) == 2
        assert db.claim_details("w2", PAIRS, limit=2, lease_seconds=60) == []
        time.sleep(0.1)
        taken = db.claim_details("w2", PAIRS, limit=2, lease_seconds=60)
        assert {row["uuid"] for row in taken} == {row["uuid"] for row in claimed}


def test_renew_extends_the_lease(tmp_path: Path) -> None:
    with StateDB(tmp_path / "state.db") as db:
        _seed(db, 1)
        claimed = db.claim_details("w1", PAIRS, limit=1, lease_seconds=0.2)
        uuid = claimed[0]["uuid"]
        assert db.renew_detail_claims("w1", [uuid]) == 1
        assert db.claim_details("w2", PAIRS, limit=1, lease_seconds=0.2) == []


def test_skipped_rows_are_never_claimed_again(tmp_path: Path) -> None:
    with StateDB(tmp_path / "state.db") as db:
        _seed(db, 3)
        claimed = db.claim_details("w1", PAIRS, limit=3)
        db.mark_detail_skipped(claimed[0]["uuid"], "服务端单条响应超过 5MB 上限")

        assert db.count_detail_skips(PAIRS) == 1
        rest = db.claim_details("w2", PAIRS, limit=10)
        assert claimed[0]["uuid"] not in {row["uuid"] for row in rest}

        # 本轮结束后 pending 依然包含它，但不会再被领取
        db.release_detail_claims("w2")
        db.release_detail_claims("w1")
        assert db.claim_details("w3", PAIRS, limit=10) != []
        db.release_detail_claims("w3")
        assert db.clear_detail_skips(PAIRS) == 1
        retry = db.claim_details("w4", PAIRS, limit=10)
        assert claimed[0]["uuid"] in {row["uuid"] for row in retry}


def test_mark_fetched_clears_claim_and_skip(tmp_path: Path) -> None:
    with StateDB(tmp_path / "state.db") as db:
        _seed(db, 1)
        row = db.claim_details("w1", PAIRS, limit=1)[0]
        db.mark_detail_skipped(row["uuid"], "临时跳过")
        db.mark_detail_fetched(
            uuid=row["uuid"],
            category=row["category"],
            subtype=row["subtype"],
            detail_file_path="data/raw/details/award/candidate_publicity/uu/uuid-001.json",
        )
        meta = db.get_announcement_meta(row["uuid"])
        assert meta is not None
        assert meta["detail_fetched"] == 1
        assert meta["detail_claim_owner"] == ""
        assert meta["detail_skipped_reason"] == ""
        assert db.claim_details("w2", PAIRS, limit=5) == []


def test_reconcile_absorbs_saved_files_and_resets_missing_ones(tmp_path: Path) -> None:
    root = tmp_path
    (root / "data" / "state").mkdir(parents=True)
    raw = RawStore(root / "data" / "raw")
    with StateDB(root / "data" / "state" / "crawl_state.db") as db:
        _seed(db, 2)
        # 1) 文件已落盘但库里还没有标记（上次保存后被 kill）
        record = RawDetailRecord(
            uuid="uuid-001", category="award", subtype="candidate_publicity", title="公告 1"
        )
        saved = raw.save_detail(record)
        # 2) 库里标记已采但文件被删/丢失
        db.mark_detail_fetched(
            uuid="uuid-002",
            category="award",
            subtype="candidate_publicity",
            detail_file_path="data/raw/details/award/candidate_publicity/missing.json",
        )

        stats = db.reconcile_detail_state(raw, PAIRS)
        assert stats == {"reset_missing_file": 1, "absorbed_existing_file": 1}

        meta = db.get_announcement_meta("uuid-001")
        assert meta is not None and meta["detail_fetched"] == 1
        assert json.loads(saved.read_text(encoding="utf-8"))["uuid"] == "uuid-001"

        meta = db.get_announcement_meta("uuid-002")
        assert meta is not None and meta["detail_fetched"] == 0
        pending = {row["uuid"] for row in db.claim_details("w1", PAIRS, limit=10)}
        assert pending == {"uuid-002"}


def test_concurrent_claims_never_duplicate(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    with StateDB(db_path) as db:
        _seed(db, 40)

    claimed: list[str] = []
    lock = threading.Lock()

    def worker(name: str) -> None:
        with StateDB(db_path) as db:
            for _ in range(30):
                rows = db.claim_details(name, PAIRS, limit=2, lease_seconds=60)
                if not rows:
                    return
                with lock:
                    claimed.extend(row["uuid"] for row in rows)

    threads = [threading.Thread(target=worker, args=(f"w{index}",)) for index in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(claimed) == 40
    assert len(set(claimed)) == 40


def test_old_database_is_upgraded_in_place(tmp_path: Path) -> None:
    db_path = tmp_path / "crawl_state.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE announcements (
            uuid TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            subtype TEXT NOT NULL,
            title TEXT NOT NULL,
            publish_date TEXT DEFAULT '',
            bid_id TEXT DEFAULT '',
            bid_package_id TEXT DEFAULT '',
            list_page_num INTEGER,
            list_source_url TEXT DEFAULT '',
            detail_fetched INTEGER NOT NULL DEFAULT 0,
            detail_fetched_at TEXT DEFAULT '',
            detail_file_path TEXT DEFAULT '',
            detail_endpoint TEXT DEFAULT '',
            first_seen_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            raw_list_json TEXT NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT INTO announcements (uuid, category, subtype, title, first_seen_at, "
        "updated_at, raw_list_json) VALUES ('u1', 'award', 'candidate_publicity', "
        "'t', '2026-01-01', '2026-01-01', '{}')"
    )
    conn.commit()
    conn.close()

    with StateDB(db_path) as db:
        columns = {row["name"] for row in db.conn.execute("PRAGMA table_info(announcements)")}
        assert {
            "detail_claim_owner",
            "detail_claim_until",
            "detail_skipped_reason",
            "detail_skipped_at",
            "detail_fail_count",
            "detail_next_retry_at",
        } <= columns
        claimed = db.claim_details("w1", PAIRS, limit=5)
        assert [row["uuid"] for row in claimed] == ["u1"]


def test_detects_another_writer(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    with StateDB(db_path) as db:
        _seed(db, 2)

        def writer() -> None:
            time.sleep(0.3)
            with StateDB(db_path) as other:
                rows = other.claim_details("other", PAIRS, limit=1)
                other.mark_detail_skipped(rows[0]["uuid"], "并发写入")
            time.sleep(0.6)

        thread = threading.Thread(target=writer)
        thread.start()
        assert db.detect_concurrent_writer(1.2) is True
        thread.join()
        assert db.detect_concurrent_writer(0.6) is False


def test_list_writer_does_not_trigger_concurrent_detail_writer(tmp_path: Path) -> None:
    """步骤一（assist --list-only）持续写列表索引时，不应阻塞步骤二并行编队启动。"""
    db_path = tmp_path / "state.db"
    with StateDB(db_path) as db:
        _seed(db, 2)

        def list_writer() -> None:
            time.sleep(0.25)
            with StateDB(db_path) as other:
                other.upsert_list_items(
                    [
                        RawListItem(
                            uuid="list-new-001",
                            category="award",
                            subtype="candidate_publicity",
                            title="新列表项",
                            publish_date="2026-12-01",
                        )
                    ]
                )
                other.record_list_page(
                    category="award",
                    subtype="candidate_publicity",
                    page_num=2,
                    total_count=100,
                    total_pages=10,
                    item_count=1,
                )

        thread = threading.Thread(target=list_writer)
        thread.start()
        assert db.detect_concurrent_writer(1.0) is False
        thread.join()


def test_legacy_detail_fetcher_triggers_concurrent_writer(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    with StateDB(db_path) as db:
        _seed(db, 2)

        def legacy_details() -> None:
            time.sleep(0.25)
            with StateDB(db_path) as other:
                other.mark_detail_fetched(
                    uuid="uuid-001",
                    category="award",
                    subtype="candidate_publicity",
                    detail_file_path="data/raw/details/award/candidate_publicity/uu/uuid-001.json",
                )

        thread = threading.Thread(target=legacy_details)
        thread.start()
        assert db.detect_concurrent_writer(1.0) is True
        thread.join()


def test_record_detail_failure_defers_and_auto_skips_poison_pill(tmp_path: Path) -> None:
    """坏记录第 1 次立即释放给其他 IP 重试，第 2 次起延迟退避，超阈值自动跳过。"""
    with StateDB(tmp_path / "state.db") as db:
        _seed(db, 2)
        first = db.claim_details("w1", PAIRS, limit=1)
        bad_uuid = first[0]["uuid"]

        # 第 1 次失败：不延迟，其他健康节点可立刻接手
        cnt1, skipped1 = db.record_detail_failure("w1", bad_uuid, "HTTP 500", max_failures=3)
        assert (cnt1, skipped1) == (1, False)
        retry_rows = db.claim_details("w2", PAIRS, limit=2)
        assert bad_uuid in {r["uuid"] for r in retry_rows}

        # 第 2 次失败：写入退避时间，不再霸占队头
        cnt2, skipped2 = db.record_detail_failure("w2", bad_uuid, "HTTP 500", max_failures=3)
        assert (cnt2, skipped2) == (2, False)
        db.release_detail_claims("w2")
        after_defer = db.claim_details("w3", PAIRS, limit=5)
        assert bad_uuid not in {r["uuid"] for r in after_defer}

        # 第 3 次失败：达到阈值自动跳过
        cnt3, skipped3 = db.record_detail_failure("w3", bad_uuid, "HTTP 500", max_failures=3)
        assert (cnt3, skipped3) == (3, True)
        done, pending, skipped = db.count_details_summary(PAIRS)
        assert (done, pending, skipped) == (0, 2, 1)

        # --retry-skipped 应同时清零失败计数与延迟时间
        assert db.clear_detail_skips(PAIRS) == 1
        db.release_detail_claims("w3")
        reclaimed = db.claim_details("w4", PAIRS, limit=5)
        assert bad_uuid in {r["uuid"] for r in reclaimed}


def test_claim_details_uses_partial_index_without_temp_btree(tmp_path: Path) -> None:
    """claim_details 单栏目与多栏目查询都应命中部分索引，避免大表排序产生临时 B-Tree。"""
    with StateDB(tmp_path / "state.db") as db:
        _seed(db, 5)
        now = time.time()
        single_plan = db.conn.execute(
            """
            EXPLAIN QUERY PLAN
            SELECT uuid, category, subtype, title, publish_date, bid_id,
                   bid_package_id, detail_file_path
            FROM announcements
            WHERE detail_fetched = 0
              AND detail_skipped_reason = ''
              AND (detail_claim_owner = '' OR detail_claim_until < ?)
              AND detail_next_retry_at <= ?
              AND ((category = ? AND subtype = ?))
            ORDER BY publish_date DESC, first_seen_at ASC, uuid ASC
            LIMIT 12
            """,
            [now, now, "award", "candidate_publicity"],
        ).fetchall()
        single_details = " ".join(str(r["detail"]) for r in single_plan)
        assert "idx_announcements_claim_pair" in single_details
        assert "TEMP B-TREE" not in single_details.upper()

        multi_plan = db.conn.execute(
            """
            EXPLAIN QUERY PLAN
            SELECT uuid, category, subtype, title, publish_date, bid_id,
                   bid_package_id, detail_file_path
            FROM announcements
            WHERE detail_fetched = 0
              AND detail_skipped_reason = ''
              AND (detail_claim_owner = '' OR detail_claim_until < ?)
              AND detail_next_retry_at <= ?
              AND ((category = ? AND subtype = ?) OR (category = ? AND subtype = ?))
            ORDER BY publish_date DESC, first_seen_at ASC, uuid ASC
            LIMIT 12
            """,
            [now, now, "award", "candidate_publicity", "award", "result_publicity"],
        ).fetchall()
        multi_details = " ".join(str(r["detail"]) for r in multi_plan)
        assert "idx_announcements_claim_order" in multi_details
        assert "TEMP B-TREE" not in multi_details.upper()

        summary_plan = db.conn.execute(
            """
            EXPLAIN QUERY PLAN
            SELECT
                COALESCE(SUM(CASE WHEN detail_fetched = 1 THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN detail_fetched = 0 THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN detail_skipped_reason != '' THEN 1 ELSE 0 END), 0)
            FROM announcements
            WHERE (category = ? AND subtype = ?)
            """,
            ["award", "candidate_publicity"],
        ).fetchall()
        summary_details = " ".join(str(r["detail"]) for r in summary_plan).upper()
        assert "IDX_ANNOUNCEMENTS_SUMMARY" in summary_details
        assert "COVERING INDEX" in summary_details

        release_plan = db.conn.execute(
            """
            EXPLAIN QUERY PLAN
            UPDATE announcements
            SET detail_claim_owner = '', detail_claim_until = 0
            WHERE detail_claim_owner = ? AND detail_claim_owner != ''
            """,
            ["w1"],
        ).fetchall()
        release_details = " ".join(str(r["detail"]) for r in release_plan).upper()
        assert "IDX_ANNOUNCEMENTS_CLAIM_OWNER" in release_details


def test_shared_numeric_uuid_across_subtypes_is_isolated(tmp_path: Path) -> None:
    """2020 年底前不同业务表存在相同 20 位数字 ID，各子栏目读写/领取/跳过/对账必须完全隔离。"""
    shared_uid = "00000000000000050337"
    root = tmp_path
    (root / "data" / "state").mkdir(parents=True)
    raw = RawStore(root / "data" / "raw")

    with StateDB(root / "data" / "state" / "crawl_state.db") as db:
        ins1, upd1 = db.upsert_list_items(
            [
                RawListItem(
                    uuid=shared_uid,
                    category="award",
                    subtype="candidate_publicity",
                    title="2017年候选人公示项目",
                    publish_date="2017-09-28",
                    bid_id="00000000000000044466",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
                    raw_json={"uuid": shared_uid, "publicityTitle": "2017年候选人公示项目"},
                )
            ]
        )
        ins2, upd2 = db.upsert_list_items(
            [
                RawListItem(
                    uuid=shared_uid,
                    category="award",
                    subtype="performance_publicity",
                    title="2020年中标业绩公示项目",
                    publish_date="2020-09-29",
                    bid_id="00000000000000076193",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getBidInformationList",
                    raw_json={"uuid": shared_uid, "bidProjectName": "2020年中标业绩公示项目"},
                )
            ]
        )
        ins3, upd3 = db.upsert_list_items(
            [
                RawListItem(
                    uuid=shared_uid,
                    category="bid",
                    subtype="bid_bulletin",
                    title="2018年招标公告项目",
                    publish_date="2018-05-01",
                    source_url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
                    raw_json={"uuid": shared_uid, "bulletinTitle": "2018年招标公告项目"},
                )
            ]
        )
        assert (ins1, upd1) == (1, 0)
        assert (ins2, upd2) == (1, 0)
        assert (ins3, upd3) == (1, 0)

        # 原有记录元数据绝不被后续同 UUID 子栏目覆盖
        cand_meta = db.get_announcement_meta(
            shared_uid, category="award", subtype="candidate_publicity"
        )
        perf_meta = db.get_announcement_meta(
            shared_uid, category="award", subtype="performance_publicity"
        )
        assert cand_meta is not None and cand_meta["title"] == "2017年候选人公示项目"
        assert cand_meta["publish_date"] == "2017-09-28"
        assert perf_meta is not None and perf_meta["title"] == "2020年中标业绩公示项目"
        assert perf_meta["publish_date"] == "2020-09-29"

        # 仅完成 candidate_publicity 详情，不影响 performance_publicity 的待采与领取
        saved_cand = raw.save_detail(
            RawDetailRecord(
                uuid=shared_uid,
                category="award",
                subtype="candidate_publicity",
                title="2017年候选人公示项目",
            )
        )
        db.mark_detail_fetched(
            uuid=shared_uid,
            category="award",
            subtype="candidate_publicity",
            detail_file_path=str(saved_cand.relative_to(root)),
        )
        assert db.is_detail_fetched(shared_uid, category="award", subtype="candidate_publicity") is True
        assert db.is_detail_fetched(shared_uid, category="award", subtype="performance_publicity") is False

        # 同时领取 performance_publicity 和 bid_bulletin 的同 UUID 记录并独立续租/跳过/失败/释放
        claimed = db.claim_details(
            "w1",
            [("award", "performance_publicity"), ("bid", "bid_bulletin")],
            limit=10,
        )
        assert {(r["category"], r["subtype"], r["uuid"]) for r in claimed} == {
            ("award", "performance_publicity", shared_uid),
            ("bid", "bid_bulletin", shared_uid),
        }
        perf_key = ("award", "performance_publicity", shared_uid)
        bid_key = ("bid", "bid_bulletin", shared_uid)
        assert db.renew_detail_claims("w1", [perf_key]) == 1
        db.mark_detail_skipped(
            shared_uid, "仅跳过业绩", category="award", subtype="performance_publicity"
        )
        assert db.count_detail_skips([("award", "performance_publicity")]) == 1
        assert db.count_detail_skips([("bid", "bid_bulletin")]) == 0

        fail_cnt, auto_skip = db.record_detail_failure(
            "w1", shared_uid, "HTTP 500", max_failures=3, category="bid", subtype="bid_bulletin"
        )
        assert (fail_cnt, auto_skip) == (1, False)
        assert db.get_announcement_meta(shared_uid, category="bid", subtype="bid_bulletin")["detail_fail_count"] == 1
        assert db.get_announcement_meta(shared_uid, category="award", subtype="candidate_publicity")["detail_fail_count"] == 0

        # 对账应按 (category, subtype, uuid) 独立核验文件存在性
        stats = db.reconcile_detail_state(
            raw, [("award", "candidate_publicity"), ("award", "performance_publicity")]
        )
        assert stats == {"reset_missing_file": 0, "absorbed_existing_file": 0}
        assert db.release_detail_claims("w1", [bid_key]) == 0  # 已在 record_detail_failure 中释放


def test_old_bare_uuid_pk_migrates_to_composite_pk(tmp_path: Path) -> None:
    """旧库 uuid TEXT PRIMARY KEY 打开后应自动升级为 (category, subtype, uuid) 复合主键。"""
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE announcements (
            uuid TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            subtype TEXT NOT NULL,
            title TEXT NOT NULL,
            publish_date TEXT DEFAULT '',
            bid_id TEXT DEFAULT '',
            bid_package_id TEXT DEFAULT '',
            list_page_num INTEGER,
            list_source_url TEXT DEFAULT '',
            detail_fetched INTEGER NOT NULL DEFAULT 0,
            detail_fetched_at TEXT DEFAULT '',
            detail_file_path TEXT DEFAULT '',
            detail_endpoint TEXT DEFAULT '',
            first_seen_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            raw_list_json TEXT NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT INTO announcements (uuid, category, subtype, title, publish_date, "
        "first_seen_at, updated_at, raw_list_json) "
        "VALUES ('00000000000000000001', 'award', 'candidate_publicity', "
        "'老候选人', '2016-01-01', '2026-01-01', '2026-01-01', '{}')"
    )
    conn.commit()
    conn.close()

    with StateDB(db_path) as db:
        info = db.conn.execute("PRAGMA table_info(announcements)").fetchall()
        pk_cols = [
            str(r["name"])
            for _, r in sorted((int(r["pk"]), r) for r in info if int(r["pk"] or 0) > 0)
        ]
        assert pk_cols == ["category", "subtype", "uuid"]
        ins, upd = db.upsert_list_items(
            [
                RawListItem(
                    uuid="00000000000000000001",
                    category="award",
                    subtype="performance_publicity",
                    title="老中标业绩",
                    publish_date="2018-01-01",
                )
            ]
        )
        assert (ins, upd) == (1, 0)
        assert db.get_announcement_meta(
            "00000000000000000001", category="award", subtype="candidate_publicity"
        )["title"] == "老候选人"
        assert db.get_announcement_meta(
            "00000000000000000001", category="award", subtype="performance_publicity"
        )["title"] == "老中标业绩"
