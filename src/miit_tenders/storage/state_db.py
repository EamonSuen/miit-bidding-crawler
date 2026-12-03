"""SQLite 采集状态库：UUID 去重、分页进度记录与断点续传。"""

from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Sequence

from miit_tenders.models import RawListItem, utc_now_iso

AnnouncementKey = tuple[str, str, str]  # (category, subtype, uuid)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS announcements (
    uuid TEXT NOT NULL,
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
    detail_claim_owner TEXT DEFAULT '',
    detail_claim_until REAL DEFAULT 0,
    detail_skipped_reason TEXT DEFAULT '',
    detail_skipped_at TEXT DEFAULT '',
    detail_fail_count INTEGER NOT NULL DEFAULT 0,
    detail_next_retry_at REAL NOT NULL DEFAULT 0,
    first_seen_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    raw_list_json TEXT NOT NULL,
    PRIMARY KEY (category, subtype, uuid)
);

CREATE TABLE IF NOT EXISTS list_pages (
    category TEXT NOT NULL,
    subtype TEXT NOT NULL,
    filter_hash TEXT NOT NULL,
    page_num INTEGER NOT NULL,
    total_count INTEGER,
    total_pages INTEGER,
    item_count INTEGER NOT NULL DEFAULT 0,
    request_url TEXT DEFAULT '',
    request_body TEXT DEFAULT '',
    captured_at TEXT NOT NULL,
    PRIMARY KEY (category, subtype, filter_hash, page_num)
);

CREATE TABLE IF NOT EXISTS list_page_coverage (
    category TEXT NOT NULL,
    subtype TEXT NOT NULL,
    filter_hash TEXT NOT NULL,
    page_size INTEGER NOT NULL,
    page_num INTEGER NOT NULL,
    total_count INTEGER,
    total_pages INTEGER,
    item_count INTEGER NOT NULL DEFAULT 0,
    captured_at TEXT NOT NULL,
    PRIMARY KEY (category, subtype, filter_hash, page_size, page_num)
);

CREATE TABLE IF NOT EXISTS related_links (
    source_uuid TEXT NOT NULL,
    related_key TEXT NOT NULL,
    related_uuid TEXT DEFAULT '',
    related_type TEXT DEFAULT '',
    related_title TEXT DEFAULT '',
    related_publish_date TEXT DEFAULT '',
    bid_id TEXT DEFAULT '',
    bid_package_id TEXT DEFAULT '',
    raw_json TEXT NOT NULL,
    captured_at TEXT NOT NULL,
    PRIMARY KEY (source_uuid, related_key)
);

CREATE TABLE IF NOT EXISTS detail_workers (
    owner TEXT PRIMARY KEY,
    pid INTEGER,
    host TEXT DEFAULT '',
    started_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS learned_endpoints (
    subtype TEXT PRIMARY KEY,
    list_endpoint TEXT DEFAULT '',
    detail_endpoint TEXT DEFAULT '',
    sample_request_json TEXT DEFAULT '',
    updated_at TEXT NOT NULL
);
"""


def compute_filter_hash(filters: dict[str, Any] | None = None) -> str:
    if not filters:
        return "default"
    canonical = json.dumps(filters, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _page_size_from_request_body(body: str) -> int:
    """从列表请求体里取出 ``limit``；取不到返回 0。"""
    try:
        payload = json.loads(body or "")
    except (TypeError, ValueError):
        return 0
    if not isinstance(payload, dict):
        return 0
    limit = payload.get("limit")
    try:
        value = int(limit)
    except (TypeError, ValueError):
        return 0
    return value if value > 0 else 0


@dataclass(frozen=True)
class ListProgress:
    """列表断点：页号必须和页大小一起看，否则换算出的记录偏移会错位。"""

    last_page: int
    page_size: int
    covered: int
    total_pages: int | None = None
    total_count: int | None = None


class StateDB:
    """线程安全、支持 WAL 模式的 SQLite 断点续传状态库。"""

    # 老库升级：缺哪列补哪列，不动已有数据
    _MIGRATION_COLUMNS: tuple[tuple[str, str], ...] = (
        ("detail_claim_owner", "TEXT DEFAULT ''"),
        ("detail_claim_until", "REAL DEFAULT 0"),
        ("detail_skipped_reason", "TEXT DEFAULT ''"),
        ("detail_skipped_at", "TEXT DEFAULT ''"),
        ("detail_fail_count", "INTEGER NOT NULL DEFAULT 0"),
        ("detail_next_retry_at", "REAL NOT NULL DEFAULT 0"),
    )

    _CORE_TABLES: frozenset[str] = frozenset(
        {
            "announcements",
            "list_pages",
            "list_page_coverage",
            "related_links",
            "detail_workers",
            "learned_endpoints",
        }
    )

    _ANNOUNCEMENTS_PK: tuple[str, ...] = ("category", "subtype", "uuid")

    _ANNOUNCEMENTS_COLUMNS: tuple[str, ...] = (
        "uuid",
        "category",
        "subtype",
        "title",
        "publish_date",
        "bid_id",
        "bid_package_id",
        "list_page_num",
        "list_source_url",
        "detail_fetched",
        "detail_fetched_at",
        "detail_file_path",
        "detail_endpoint",
        "detail_claim_owner",
        "detail_claim_until",
        "detail_skipped_reason",
        "detail_skipped_at",
        "detail_fail_count",
        "detail_next_retry_at",
        "first_seen_at",
        "updated_at",
        "raw_list_json",
    )

    _ANNOUNCEMENTS_INDEX_DDLS: tuple[tuple[str, str], ...] = (
        (
            "idx_announcements_summary",
            "CREATE INDEX IF NOT EXISTS idx_announcements_summary "
            "ON announcements (category, subtype, detail_fetched, detail_skipped_reason, publish_date)",
        ),
        (
            "idx_announcements_uuid",
            "CREATE INDEX IF NOT EXISTS idx_announcements_uuid "
            "ON announcements (uuid)",
        ),
        (
            "idx_announcements_claim_owner",
            "CREATE INDEX IF NOT EXISTS idx_announcements_claim_owner "
            "ON announcements (detail_claim_owner, category, subtype, uuid) "
            "WHERE detail_claim_owner != ''",
        ),
        (
            "idx_announcements_claim_order",
            "CREATE INDEX IF NOT EXISTS idx_announcements_claim_order "
            "ON announcements (detail_fetched, detail_skipped_reason, publish_date DESC, first_seen_at ASC, uuid ASC) "
            "WHERE detail_fetched = 0 AND detail_skipped_reason = ''",
        ),
        (
            "idx_announcements_claim_pair",
            "CREATE INDEX IF NOT EXISTS idx_announcements_claim_pair "
            "ON announcements (category, subtype, detail_fetched, detail_skipped_reason, "
            "publish_date DESC, first_seen_at ASC, uuid ASC) "
            "WHERE detail_fetched = 0 AND detail_skipped_reason = ''",
        ),
    )

    _OBSOLETE_ANNOUNCEMENTS_INDEXES: tuple[str, ...] = (
        "idx_announcements_cat_sub",
        "idx_announcements_pending",
        "idx_announcements_pubdate",
        "idx_announcements_claim",
    )

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA busy_timeout=30000;")
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA cache_size=-32000;")
        self.conn.execute("PRAGMA temp_store=MEMORY;")
        existing_tables = {
            str(row["name"])
            for row in self.conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        if not self._CORE_TABLES <= existing_tables:
            self.conn.executescript(SCHEMA_SQL)
        self._migrate_schema()

    def _inspect_announcements_schema(
        self,
    ) -> tuple[set[str], tuple[str, ...], set[str]]:
        info = self.conn.execute("PRAGMA table_info(announcements)").fetchall()
        columns = {str(row["name"]) for row in info}
        pk_cols = tuple(
            name
            for _pk, name in sorted(
                (int(row["pk"]), str(row["name"]))
                for row in info
                if int(row["pk"] or 0) > 0
            )
        )
        indexes = {
            str(row["name"])
            for row in self.conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'announcements'"
            )
        }
        return columns, pk_cols, indexes

    def _migrate_schema(self) -> None:
        columns, pk_cols, existing_indexes = self._inspect_announcements_schema()
        required_indexes = {name for name, _ddl in self._ANNOUNCEMENTS_INDEX_DDLS}
        obsolete_present = set(self._OBSOLETE_ANNOUNCEMENTS_INDEXES) & existing_indexes
        missing_cols = [
            (name, ddl) for name, ddl in self._MIGRATION_COLUMNS if name not in columns
        ]
        needs_pk_upgrade = pk_cols != self._ANNOUNCEMENTS_PK
        needs_cov_backfill = (
            self.conn.execute("SELECT 1 FROM list_page_coverage LIMIT 1").fetchone() is None
            and self.conn.execute("SELECT 1 FROM list_pages LIMIT 1").fetchone() is not None
        )
        if (
            not missing_cols
            and not needs_pk_upgrade
            and required_indexes <= existing_indexes
            and not obsolete_present
            and not needs_cov_backfill
        ):
            return

        # 多进程同时启动时用写锁串行化 DDL，并在锁内复检，避免并发建表/改表冲突
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            columns, pk_cols, existing_indexes = self._inspect_announcements_schema()
            for name, ddl in self._MIGRATION_COLUMNS:
                if name not in columns:
                    self.conn.execute(f"ALTER TABLE announcements ADD COLUMN {name} {ddl}")
                    columns.add(name)

            # 旧版表以裸 uuid 作主键，会在 2020 年底前的 20 位数字 ID 上跨子栏目撞键；
            # 在线无损迁移为 (category, subtype, uuid) 复合主键。
            if pk_cols != self._ANNOUNCEMENTS_PK:
                cols_csv = ", ".join(self._ANNOUNCEMENTS_COLUMNS)
                self.conn.execute("DROP TABLE IF EXISTS announcements_migrated")
                self.conn.execute(
                    """
                    CREATE TABLE announcements_migrated (
                        uuid TEXT NOT NULL,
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
                        detail_claim_owner TEXT DEFAULT '',
                        detail_claim_until REAL DEFAULT 0,
                        detail_skipped_reason TEXT DEFAULT '',
                        detail_skipped_at TEXT DEFAULT '',
                        detail_fail_count INTEGER NOT NULL DEFAULT 0,
                        detail_next_retry_at REAL NOT NULL DEFAULT 0,
                        first_seen_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL,
                        raw_list_json TEXT NOT NULL,
                        PRIMARY KEY (category, subtype, uuid)
                    )
                    """
                )
                self.conn.execute(
                    f"INSERT OR IGNORE INTO announcements_migrated ({cols_csv}) "
                    f"SELECT {cols_csv} FROM announcements"
                )
                self.conn.execute("DROP TABLE announcements")
                self.conn.execute(
                    "ALTER TABLE announcements_migrated RENAME TO announcements"
                )
                existing_indexes = set()

            for old_idx in self._OBSOLETE_ANNOUNCEMENTS_INDEXES:
                if old_idx in existing_indexes:
                    self.conn.execute(f"DROP INDEX IF EXISTS {old_idx}")
            for idx_name, ddl in self._ANNOUNCEMENTS_INDEX_DDLS:
                if idx_name not in existing_indexes:
                    self.conn.execute(ddl)

            # 首次升级：把已有 list_pages 回填到按 (page_size, page_num) 分键的覆盖表，
            # 避免后续大页翻页覆盖历史小页记录导致断点回退。
            has_cov = self.conn.execute(
                "SELECT 1 FROM list_page_coverage LIMIT 1"
            ).fetchone()
            if has_cov is None:
                legacy_rows = self.conn.execute(
                    """
                    SELECT category, subtype, filter_hash, page_num, total_count,
                           total_pages, item_count, request_body, captured_at
                    FROM list_pages
                    """
                ).fetchall()
                if legacy_rows:
                    to_insert = []
                    for row in legacy_rows:
                        page = int(row["page_num"] or 0)
                        items = max(int(row["item_count"] or 0), 0)
                        size = _page_size_from_request_body(
                            str(row["request_body"] or "")
                        ) or items
                        if page > 0 and size > 0:
                            to_insert.append(
                                (
                                    row["category"],
                                    row["subtype"],
                                    row["filter_hash"],
                                    size,
                                    page,
                                    row["total_count"],
                                    row["total_pages"],
                                    items,
                                    row["captured_at"],
                                )
                            )
                    if to_insert:
                        self.conn.executemany(
                            """
                            INSERT OR IGNORE INTO list_page_coverage (
                                category, subtype, filter_hash, page_size, page_num,
                                total_count, total_pages, item_count, captured_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            to_insert,
                        )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> StateDB:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def upsert_list_items(self, items: list[RawListItem]) -> tuple[int, int]:
        """按 (category, subtype, uuid) 批量写入或更新列表项，返回 (新增条数, 更新条数)。"""
        if not items:
            return 0, 0
        now = utc_now_iso()
        cur = self.conn.cursor()

        # 按 (category, subtype) 分组批量查重，直接命中复合主键索引，且绝不跨栏目覆盖
        uuids_by_pair: dict[tuple[str, str], list[str]] = {}
        for it in items:
            if not it.uuid:
                continue
            uuids_by_pair.setdefault((it.category, it.subtype), []).append(it.uuid)

        existing_keys: set[AnnouncementKey] = set()
        for (cat, sub), raw_uuids in uuids_by_pair.items():
            unique_uuids = list(dict.fromkeys(raw_uuids))
            for start in range(0, len(unique_uuids), 500):
                chunk = unique_uuids[start : start + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = cur.execute(
                    f"SELECT uuid FROM announcements "
                    f"WHERE category = ? AND subtype = ? AND uuid IN ({placeholders})",
                    [cat, sub, *chunk],
                ).fetchall()
                existing_keys.update((cat, sub, str(r["uuid"])) for r in rows)

        # 在拿写锁前完成 JSON 序列化与参数组装，最大限度缩短 WAL 写锁持有时间，
        # 避免步骤一 1000 条大页落库时阻塞步骤二并行全文补采。
        insert_params: list[tuple[Any, ...]] = []
        update_params: list[tuple[Any, ...]] = []
        for item in items:
            if not item.uuid:
                continue
            key: AnnouncementKey = (item.category, item.subtype, item.uuid)
            if key not in existing_keys:
                raw_json_str = json.dumps(
                    item.raw_json, ensure_ascii=False, separators=(",", ":")
                )
                insert_params.append(
                    (
                        item.uuid,
                        item.category,
                        item.subtype,
                        item.title,
                        item.publish_date,
                        item.bid_id,
                        item.bid_package_id,
                        item.page_num,
                        item.source_url,
                        item.captured_at or now,
                        now,
                        raw_json_str,
                    )
                )
                existing_keys.add(key)
            else:
                update_params.append(
                    (
                        item.title,
                        item.title,
                        item.publish_date,
                        item.publish_date,
                        item.bid_id,
                        item.bid_id,
                        item.bid_package_id,
                        item.bid_package_id,
                        item.page_num,
                        item.source_url,
                        item.source_url,
                        now,
                        item.category,
                        item.subtype,
                        item.uuid,
                    )
                )

        if not insert_params and not update_params:
            return 0, 0

        self.conn.execute("BEGIN IMMEDIATE")
        try:
            if insert_params:
                cur.executemany(
                    """
                    INSERT INTO announcements (
                        uuid, category, subtype, title, publish_date,
                        bid_id, bid_package_id, list_page_num, list_source_url,
                        first_seen_at, updated_at, raw_list_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(category, subtype, uuid) DO UPDATE SET
                        title = CASE WHEN excluded.title != '' THEN excluded.title ELSE announcements.title END,
                        publish_date = CASE WHEN excluded.publish_date != '' THEN excluded.publish_date ELSE announcements.publish_date END,
                        bid_id = CASE WHEN excluded.bid_id != '' THEN excluded.bid_id ELSE announcements.bid_id END,
                        bid_package_id = CASE WHEN excluded.bid_package_id != '' THEN excluded.bid_package_id ELSE announcements.bid_package_id END,
                        list_page_num = COALESCE(excluded.list_page_num, announcements.list_page_num),
                        list_source_url = CASE WHEN excluded.list_source_url != '' THEN excluded.list_source_url ELSE announcements.list_source_url END,
                        updated_at = excluded.updated_at
                    """,
                    insert_params,
                )
            if update_params:
                cur.executemany(
                    """
                    UPDATE announcements
                    SET title = CASE WHEN ? != '' THEN ? ELSE title END,
                        publish_date = CASE WHEN ? != '' THEN ? ELSE publish_date END,
                        bid_id = CASE WHEN ? != '' THEN ? ELSE bid_id END,
                        bid_package_id = CASE WHEN ? != '' THEN ? ELSE bid_package_id END,
                        list_page_num = COALESCE(?, list_page_num),
                        list_source_url = CASE WHEN ? != '' THEN ? ELSE list_source_url END,
                        updated_at = ?
                    WHERE category = ? AND subtype = ? AND uuid = ?
                    """,
                    update_params,
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return len(insert_params), len(update_params)

    def record_list_page(
        self,
        *,
        category: str,
        subtype: str,
        page_num: int,
        total_count: int | None,
        total_pages: int | None,
        item_count: int,
        request_url: str = "",
        request_body: Any = None,
        filter_hash: str = "default",
    ) -> None:
        body_str = (
            json.dumps(request_body, ensure_ascii=False)
            if isinstance(request_body, (dict, list))
            else str(request_body or "")
        )
        now = utc_now_iso()
        self.conn.execute(
            """
            INSERT INTO list_pages (
                category, subtype, filter_hash, page_num,
                total_count, total_pages, item_count,
                request_url, request_body, captured_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(category, subtype, filter_hash, page_num) DO UPDATE SET
                total_count = excluded.total_count,
                total_pages = excluded.total_pages,
                item_count = excluded.item_count,
                request_url = excluded.request_url,
                request_body = excluded.request_body,
                captured_at = excluded.captured_at
            """,
            (
                category,
                subtype,
                filter_hash,
                page_num,
                total_count,
                total_pages,
                item_count,
                request_url,
                body_str,
                now,
            ),
        )
        size = _page_size_from_request_body(body_str) or max(int(item_count or 0), 0)
        if page_num > 0 and size > 0:
            self.conn.execute(
                """
                INSERT INTO list_page_coverage (
                    category, subtype, filter_hash, page_size, page_num,
                    total_count, total_pages, item_count, captured_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(category, subtype, filter_hash, page_size, page_num) DO UPDATE SET
                    total_count = excluded.total_count,
                    total_pages = excluded.total_pages,
                    item_count = excluded.item_count,
                    captured_at = excluded.captured_at
                """,
                (
                    category,
                    subtype,
                    filter_hash,
                    size,
                    page_num,
                    total_count,
                    total_pages,
                    max(int(item_count or 0), 0),
                    now,
                ),
            )
        self.conn.commit()

    def has_list_page_coverage(
        self,
        *,
        category: str,
        subtype: str,
        filter_hash: str,
        page_size: int,
        page_num: int,
    ) -> bool:
        """检查指定 (page_size, page_num) 是否已落库覆盖，避免超限拆页中断续采时重复请求。"""
        row = self.conn.execute(
            """
            SELECT 1 FROM list_page_coverage
            WHERE category = ? AND subtype = ? AND filter_hash = ?
              AND page_size = ? AND page_num = ?
            LIMIT 1
            """,
            (category, subtype, filter_hash, int(page_size), int(page_num)),
        ).fetchone()
        return row is not None

    def record_skipped_list_slice(
        self,
        *,
        category: str,
        subtype: str,
        filter_hash: str,
        page_size: int,
        page_num: int,
        total_count: int | None = None,
    ) -> None:
        """标记包含服务端 >5MB 超限坏记录的最小叶分片已越过，防止断点续采反复死循环撞墙。"""
        size = max(int(page_size or 0), 0)
        page = int(page_num or 0)
        if size <= 0 or page <= 0:
            return
        total_pages = (
            math.ceil(total_count / size) if (total_count and total_count > 0) else None
        )
        self.conn.execute(
            """
            INSERT INTO list_page_coverage (
                category, subtype, filter_hash, page_size, page_num,
                total_count, total_pages, item_count, captured_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(category, subtype, filter_hash, page_size, page_num) DO UPDATE SET
                total_count = COALESCE(excluded.total_count, list_page_coverage.total_count),
                total_pages = COALESCE(excluded.total_pages, list_page_coverage.total_pages),
                item_count = MAX(list_page_coverage.item_count, excluded.item_count),
                captured_at = excluded.captured_at
            """,
            (
                category,
                subtype,
                filter_hash,
                size,
                page,
                total_count,
                total_pages,
                size,
                utc_now_iso(),
            ),
        )
        self.conn.commit()

    def mark_detail_fetched(
        self,
        *,
        uuid: str,
        category: str,
        subtype: str,
        detail_file_path: str,
        title: str = "",
        publish_date: str = "",
        bid_id: str = "",
        bid_package_id: str = "",
        detail_endpoint: str = "",
    ) -> None:
        now = utc_now_iso()
        self.conn.execute(
            """
            INSERT INTO announcements (
                uuid, category, subtype, title, publish_date,
                bid_id, bid_package_id, detail_fetched, detail_fetched_at,
                detail_file_path, detail_endpoint, first_seen_at, updated_at, raw_list_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, '{}')
            ON CONFLICT(category, subtype, uuid) DO UPDATE SET
                detail_fetched = 1,
                detail_fetched_at = excluded.detail_fetched_at,
                detail_file_path = excluded.detail_file_path,
                detail_endpoint = CASE WHEN excluded.detail_endpoint != '' THEN excluded.detail_endpoint ELSE announcements.detail_endpoint END,
                title = CASE WHEN excluded.title != '' AND announcements.title = '' THEN excluded.title ELSE announcements.title END,
                publish_date = CASE WHEN excluded.publish_date != '' AND announcements.publish_date = '' THEN excluded.publish_date ELSE announcements.publish_date END,
                bid_id = CASE WHEN excluded.bid_id != '' THEN excluded.bid_id ELSE announcements.bid_id END,
                bid_package_id = CASE WHEN excluded.bid_package_id != '' THEN excluded.bid_package_id ELSE announcements.bid_package_id END,
                detail_claim_owner = '',
                detail_claim_until = 0,
                detail_skipped_reason = '',
                detail_skipped_at = '',
                detail_fail_count = 0,
                detail_next_retry_at = 0,
                updated_at = excluded.updated_at
            """,
            (
                uuid,
                category,
                subtype,
                title,
                publish_date,
                bid_id,
                bid_package_id,
                now,
                detail_file_path,
                detail_endpoint,
                now,
                now,
            ),
        )
        self.conn.commit()

    def is_detail_fetched(
        self,
        uuid: str,
        *,
        category: str | None = None,
        subtype: str | None = None,
    ) -> bool:
        if category and subtype:
            row = self.conn.execute(
                "SELECT detail_fetched FROM announcements "
                "WHERE category = ? AND subtype = ? AND uuid = ?",
                (category, subtype, uuid),
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT detail_fetched FROM announcements "
                "WHERE uuid = ? ORDER BY detail_fetched DESC LIMIT 1",
                (uuid,),
            ).fetchone()
        return bool(row and row["detail_fetched"] == 1)

    def get_announcement_meta(
        self,
        uuid: str,
        *,
        category: str | None = None,
        subtype: str | None = None,
    ) -> dict[str, Any] | None:
        if category and subtype and category != "unknown" and subtype != "unknown":
            row = self.conn.execute(
                "SELECT * FROM announcements WHERE category = ? AND subtype = ? AND uuid = ?",
                (category, subtype, uuid),
            ).fetchone()
        elif category and category != "unknown":
            row = self.conn.execute(
                "SELECT * FROM announcements WHERE category = ? AND uuid = ? LIMIT 1",
                (category, uuid),
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT * FROM announcements WHERE uuid = ? LIMIT 1",
                (uuid,),
            ).fetchone()
        return dict(row) if row else None

    def get_pending_details(
        self,
        *,
        category: str | None = None,
        subtype: str | None = None,
        limit: int | None = None,
        include_skipped: bool = False,
    ) -> list[dict[str, Any]]:
        clauses = ["detail_fetched = 0"]
        if not include_skipped:
            clauses.append("COALESCE(detail_skipped_reason, '') = ''")
        params: list[Any] = []
        if category:
            clauses.append("category = ?")
            params.append(category)
        if subtype:
            clauses.append("subtype = ?")
            params.append(subtype)
        sql = f"""
            SELECT uuid, category, subtype, title, publish_date, bid_id, bid_package_id,
                   detail_file_path
            FROM announcements
            WHERE {' AND '.join(clauses)}
            ORDER BY publish_date DESC, first_seen_at ASC
        """
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        rows = self.conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # 领取式任务队列（多进程并行补采时保证同一条公告只被一个进程下载）
    # ------------------------------------------------------------------
    # -- 工作进程心跳：区分「新版领取式进程」与「旧版单进程」 ---------------
    def register_detail_worker(self, owner: str, *, pid: int, host: str = "") -> None:
        now = utc_now_iso()
        self.conn.execute(
            """
            INSERT INTO detail_workers (owner, pid, host, started_at, heartbeat_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(owner) DO UPDATE SET
                pid = excluded.pid,
                host = excluded.host,
                heartbeat_at = excluded.heartbeat_at
            """,
            [owner, int(pid), host[:80], now, now],
        )
        self.conn.commit()

    def touch_detail_worker(self, owner: str) -> None:
        self.conn.execute(
            "UPDATE detail_workers SET heartbeat_at = ? WHERE owner = ?",
            [utc_now_iso(), owner],
        )
        self.conn.commit()

    def unregister_detail_worker(self, owner: str) -> None:
        self.conn.execute("DELETE FROM detail_workers WHERE owner = ?", [owner])
        self.conn.commit()

    def unregister_detail_worker_by_pid(self, pid: int) -> int:
        """按 PID 清理异常/卡死被强杀工作进程的心跳与残留领取，让剩余节点立刻接手。"""
        if pid <= 0:
            return 0
        rows = self.conn.execute(
            "SELECT owner FROM detail_workers WHERE pid = ?",
            [int(pid)],
        ).fetchall()
        owners = [str(r["owner"]) for r in rows if r["owner"]]
        self.conn.execute("DELETE FROM detail_workers WHERE pid = ?", [int(pid)])
        for owner in owners:
            self.conn.execute(
                """
                UPDATE announcements
                SET detail_claim_owner = '', detail_claim_until = 0
                WHERE detail_claim_owner = ? AND detail_claim_owner != ''
                """,
                [owner],
            )
        self.conn.commit()
        return len(owners)

    def count_active_detail_workers(self, ttl_seconds: float = 60.0) -> int:
        """快速统计当前心跳活跃的补采工作进程数（用于单节点/多节点模式实时切换）。"""
        cutoff = (
            datetime.now().astimezone() - timedelta(seconds=max(0.0, ttl_seconds))
        ).isoformat(timespec="seconds")
        row = self.conn.execute(
            "SELECT COUNT(*) AS cnt FROM detail_workers WHERE heartbeat_at >= ?",
            [cutoff],
        ).fetchone()
        return int(row["cnt"]) if row else 0

    def fetch_pending_details_direct(
        self,
        pairs: list[tuple[str, str]],
        *,
        limit: int,
    ) -> list[dict[str, Any]]:
        """单节点独享模式下免领取直读待采队列（纯只读索引查询，零写锁、免租约分配）。"""
        if not pairs or limit <= 0:
            return []
        now_ts = time.time()
        pair_clause = " OR ".join("(category = ? AND subtype = ?)" for _ in pairs)
        pair_params: list[Any] = []
        for category, subtype in pairs:
            pair_params.extend([category, subtype])
        rows = self.conn.execute(
            f"""
            SELECT uuid, category, subtype, title, publish_date, bid_id,
                   bid_package_id, detail_file_path, raw_list_json
            FROM announcements
            WHERE detail_fetched = 0
              AND detail_skipped_reason = ''
              AND (
                    detail_claim_owner = ''
                 OR detail_claim_until < ?
              )
              AND detail_next_retry_at <= ?
              AND ({pair_clause})
            ORDER BY publish_date DESC, first_seen_at ASC, uuid ASC
            LIMIT ?
            """,
            [now_ts, now_ts, *pair_params, limit],
        ).fetchall()
        return [dict(row) for row in rows]

    def active_detail_workers(self, ttl_seconds: float = 120.0) -> list[dict[str, Any]]:
        """返回 ``ttl_seconds`` 内仍有心跳的补采进程（按心跳时间倒序）。"""
        cutoff = (
            datetime.now().astimezone() - timedelta(seconds=max(0.0, ttl_seconds))
        ).isoformat(timespec="seconds")
        rows = self.conn.execute(
            """
            SELECT owner, pid, host, started_at, heartbeat_at
            FROM detail_workers WHERE heartbeat_at >= ?
            ORDER BY heartbeat_at DESC
            """,
            [cutoff],
        ).fetchall()
        return [dict(row) for row in rows]

    def _detail_write_signature(self) -> tuple[Any, ...]:
        """仅采样详情状态列的写签名，避免把步骤一列表写入误判为旧版 details。"""
        row = self.conn.execute(
            """
            SELECT
                COALESCE(SUM(CASE WHEN detail_fetched = 1 THEN 1 ELSE 0 END), 0),
                COALESCE(MAX(detail_fetched_at), ''),
                COALESCE(SUM(CASE WHEN COALESCE(detail_skipped_reason, '') != '' THEN 1 ELSE 0 END), 0),
                COALESCE(MAX(detail_skipped_at), ''),
                COALESCE(SUM(CASE WHEN COALESCE(detail_claim_owner, '') != '' THEN 1 ELSE 0 END), 0)
            FROM announcements
            """
        ).fetchone()
        return tuple(row) if row is not None else ()

    def detect_concurrent_writer(self, window: float = 3.0) -> bool:
        """检测是否有别的进程正在写入公告详情状态。

        只比对详情采集相关列（已采数/跳过数/领取数与时间戳），因此与步骤一
        ``assist --list-only`` 并行写列表索引时不会误报，仅拦截未登记心跳
        却在拉取全文的旧版单进程 ``details``。
        """
        try:
            before = self._detail_write_signature()
        except sqlite3.Error:
            return False
        time.sleep(max(0.5, float(window)))
        try:
            after = self._detail_write_signature()
        except sqlite3.Error:
            return False
        return before != after

    def claim_details(
        self,
        owner: str,
        pairs: list[tuple[str, str]],
        *,
        limit: int,
        lease_seconds: float = 900.0,
    ) -> list[dict[str, Any]]:
        """原子领取一批待采公告。

        - 已采（``detail_fetched=1``）与已永久跳过（有 ``detail_skipped_reason``）的不领取；
        - 任何未过期租约（含本进程自己已领取的）都不会被重复领取；
        - 租约已过期的（进程异常退出）自动回到队列。
        """
        if not pairs or limit <= 0:
            return []
        now_ts = time.time()
        deadline = now_ts + max(0.0, float(lease_seconds))
        pair_clause = " OR ".join("(category = ? AND subtype = ?)" for _ in pairs)
        pair_params: list[Any] = []
        for category, subtype in pairs:
            pair_params.extend([category, subtype])

        self.conn.execute("BEGIN IMMEDIATE")
        try:
            rows = self.conn.execute(
                f"""
                SELECT uuid, category, subtype, title, publish_date, bid_id,
                       bid_package_id, detail_file_path, raw_list_json
                FROM announcements
                WHERE detail_fetched = 0
                  AND detail_skipped_reason = ''
                  AND (
                        detail_claim_owner = ''
                     OR detail_claim_until < ?
                  )
                  AND detail_next_retry_at <= ?
                  AND ({pair_clause})
                ORDER BY publish_date DESC, first_seen_at ASC, uuid ASC
                LIMIT ?
                """,
                [now_ts, now_ts, *pair_params, limit],
            ).fetchall()
            if rows:
                self.conn.executemany(
                    """
                    UPDATE announcements
                    SET detail_claim_owner = ?, detail_claim_until = ?
                    WHERE category = ? AND subtype = ? AND uuid = ? AND detail_fetched = 0
                    """,
                    [
                        (
                            owner,
                            deadline,
                            str(row["category"]),
                            str(row["subtype"]),
                            str(row["uuid"]),
                        )
                        for row in rows
                    ],
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return [dict(row) for row in rows]

    def renew_detail_claims(
        self,
        owner: str,
        uuids: Sequence[str | AnnouncementKey],
        lease_seconds: float = 300.0,
    ) -> int:
        """续租：长耗时批次进行中防止任务被别的进程抢走。支持复合键 (category, subtype, uuid) 或裸 uuid。"""
        if not owner or not uuids:
            return 0
        deadline = time.time() + max(0.0, float(lease_seconds))
        composite: list[AnnouncementKey] = []
        bare: list[str] = []
        for item in uuids:
            if isinstance(item, tuple) and len(item) == 3:
                composite.append((str(item[0]), str(item[1]), str(item[2])))
            else:
                bare.append(str(item))
        changed = 0
        if composite:
            cur = self.conn.executemany(
                """
                UPDATE announcements SET detail_claim_until = ?
                WHERE detail_claim_owner = ? AND category = ? AND subtype = ? AND uuid = ?
                """,
                [(deadline, owner, cat, sub, uid) for cat, sub, uid in composite],
            )
            changed += cur.rowcount or 0
        for start in range(0, len(bare), 500):
            chunk = bare[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            cur = self.conn.execute(
                f"""
                UPDATE announcements SET detail_claim_until = ?
                WHERE detail_claim_owner = ? AND uuid IN ({placeholders})
                """,
                [deadline, owner, *chunk],
            )
            changed += cur.rowcount or 0
        self.conn.commit()
        return changed

    def release_detail_claims(
        self,
        owner: str,
        uuids: Sequence[str | AnnouncementKey] | None = None,
    ) -> int:
        """释放领取（正常退出、请求失败或 Ctrl+C 时调用）。支持复合键或裸 uuid。"""
        if not owner:
            return 0
        changed = 0
        if uuids:
            composite: list[AnnouncementKey] = []
            bare: list[str] = []
            for item in uuids:
                if isinstance(item, tuple) and len(item) == 3:
                    composite.append((str(item[0]), str(item[1]), str(item[2])))
                else:
                    bare.append(str(item))
            if composite:
                cur = self.conn.executemany(
                    """
                    UPDATE announcements
                    SET detail_claim_owner = '', detail_claim_until = 0
                    WHERE detail_claim_owner = ? AND category = ? AND subtype = ? AND uuid = ?
                    """,
                    [(owner, cat, sub, uid) for cat, sub, uid in composite],
                )
                changed += cur.rowcount or 0
            for start in range(0, len(bare), 500):
                chunk = bare[start : start + 500]
                placeholders = ",".join("?" for _ in chunk)
                cur = self.conn.execute(
                    f"""
                    UPDATE announcements
                    SET detail_claim_owner = '', detail_claim_until = 0
                    WHERE detail_claim_owner = ? AND uuid IN ({placeholders})
                    """,
                    [owner, *chunk],
                )
                changed += cur.rowcount or 0
        else:
            cur = self.conn.execute(
                """
                UPDATE announcements
                SET detail_claim_owner = '', detail_claim_until = 0
                WHERE detail_claim_owner = ? AND detail_claim_owner != ''
                """,
                [owner],
            )
            changed = cur.rowcount or 0
        self.conn.commit()
        return changed

    def record_detail_failure(
        self,
        owner: str,
        uuid: str,
        reason: str,
        *,
        max_failures: int = 5,
        category: str | None = None,
        subtype: str | None = None,
    ) -> tuple[int, bool]:
        """记录单条公告的服务端/内容级异常，防止“毒丸任务”在多 IP 间反复弹跳。

        - 第 1 次失败：仅计数并立即释放（不设延迟），允许其他健康 IP 立刻接手重试；
        - 第 2 次起：按指数退避延后再次领取时间（60s → 180s → 540s），移出队头；
        - 达到 ``max_failures`` 次：自动标记跳过（可用 ``--retry-skipped`` 重试）。

        返回 ``(累计失败次数, 是否已自动跳过)``。
        """
        now_ts = time.time()
        now_iso = utc_now_iso()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            if category and subtype:
                row = self.conn.execute(
                    """
                    SELECT category, subtype, detail_fail_count
                    FROM announcements
                    WHERE category = ? AND subtype = ? AND uuid = ?
                    """,
                    [category, subtype, uuid],
                ).fetchone()
            else:
                row = self.conn.execute(
                    """
                    SELECT category, subtype, detail_fail_count
                    FROM announcements
                    WHERE uuid = ?
                    ORDER BY CASE WHEN detail_claim_owner = ? THEN 0 ELSE 1 END
                    LIMIT 1
                    """,
                    [uuid, owner],
                ).fetchone()
            if row is None:
                self.conn.rollback()
                return 0, False
            target_cat = str(row["category"])
            target_sub = str(row["subtype"])
            new_count = int(row["detail_fail_count"] or 0) + 1
            if new_count >= max(2, int(max_failures)):
                skip_msg = f"连续异常自动跳过（{new_count}次：{reason[:120]}）"
                self.conn.execute(
                    """
                    UPDATE announcements
                    SET detail_fail_count = ?,
                        detail_next_retry_at = 0,
                        detail_skipped_reason = ?,
                        detail_skipped_at = ?,
                        detail_claim_owner = CASE WHEN detail_claim_owner = ? THEN '' ELSE detail_claim_owner END,
                        detail_claim_until = CASE WHEN detail_claim_owner = ? THEN 0 ELSE detail_claim_until END,
                        updated_at = ?
                    WHERE category = ? AND subtype = ? AND uuid = ?
                    """,
                    [
                        new_count,
                        skip_msg[:200],
                        now_iso,
                        owner,
                        owner,
                        now_iso,
                        target_cat,
                        target_sub,
                        uuid,
                    ],
                )
                self.conn.commit()
                return new_count, True

            retry_delay = (
                0.0
                if new_count < 2
                else float(min(1800.0, 60.0 * (3 ** (new_count - 2))))
            )
            next_retry_at = (now_ts + retry_delay) if retry_delay > 0 else 0.0
            self.conn.execute(
                """
                UPDATE announcements
                SET detail_fail_count = ?,
                    detail_next_retry_at = ?,
                    detail_claim_owner = CASE WHEN detail_claim_owner = ? THEN '' ELSE detail_claim_owner END,
                    detail_claim_until = CASE WHEN detail_claim_owner = ? THEN 0 ELSE detail_claim_until END,
                    updated_at = ?
                WHERE category = ? AND subtype = ? AND uuid = ?
                """,
                [
                    new_count,
                    next_retry_at,
                    owner,
                    owner,
                    now_iso,
                    target_cat,
                    target_sub,
                    uuid,
                ],
            )
            self.conn.commit()
            return new_count, False
        except Exception:
            self.conn.rollback()
            raise

    def mark_detail_skipped(
        self,
        uuid: str,
        reason: str,
        *,
        category: str | None = None,
        subtype: str | None = None,
    ) -> None:
        """永久跳过某条公告（如服务端 5MB 上限），避免每次运行重复下载。"""
        now_iso = utc_now_iso()
        if category and subtype:
            self.conn.execute(
                """
                UPDATE announcements
                SET detail_skipped_reason = ?, detail_skipped_at = ?,
                    detail_claim_owner = '', detail_claim_until = 0, updated_at = ?
                WHERE category = ? AND subtype = ? AND uuid = ?
                """,
                [reason[:200], now_iso, now_iso, category, subtype, uuid],
            )
        else:
            self.conn.execute(
                """
                UPDATE announcements
                SET detail_skipped_reason = ?, detail_skipped_at = ?,
                    detail_claim_owner = '', detail_claim_until = 0, updated_at = ?
                WHERE uuid = ?
                """,
                [reason[:200], now_iso, now_iso, uuid],
            )
        self.conn.commit()

    def clear_detail_skips(self, pairs: list[tuple[str, str]] | None = None) -> int:
        if not pairs:
            cur = self.conn.execute(
                """
                UPDATE announcements
                SET detail_skipped_reason = '', detail_skipped_at = '',
                    detail_fail_count = 0, detail_next_retry_at = 0
                WHERE detail_skipped_reason != ''
                   OR detail_fail_count > 0
                   OR detail_next_retry_at > 0
                """
            )
        else:
            pair_clause = " OR ".join("(category = ? AND subtype = ?)" for _ in pairs)
            params: list[Any] = []
            for category, subtype in pairs:
                params.extend([category, subtype])
            cur = self.conn.execute(
                f"""
                UPDATE announcements
                SET detail_skipped_reason = '', detail_skipped_at = '',
                    detail_fail_count = 0, detail_next_retry_at = 0
                WHERE (
                    detail_skipped_reason != ''
                    OR detail_fail_count > 0
                    OR detail_next_retry_at > 0
                ) AND ({pair_clause})
                """,
                params,
            )
        self.conn.commit()
        return cur.rowcount or 0

    def count_detail_skips(self, pairs: list[tuple[str, str]]) -> int:
        if not pairs:
            return 0
        pair_clause = " OR ".join("(category = ? AND subtype = ?)" for _ in pairs)
        params: list[Any] = []
        for category, subtype in pairs:
            params.extend([category, subtype])
        row = self.conn.execute(
            f"""
            SELECT COUNT(*) AS cnt FROM announcements
            WHERE COALESCE(detail_skipped_reason, '') != '' AND ({pair_clause})
            """,
            params,
        ).fetchone()
        return int(row["cnt"]) if row else 0

    def reconcile_detail_state(
        self,
        raw_store: Any,
        pairs: list[tuple[str, str]] | None = None,
    ) -> dict[str, int]:
        """下载前后的一次性对账，防止重复下载或漏采。

        1. 库里标记「已采」但 raw 文件不存在 → 退回待采（重新下载）；
        2. raw 文件已存在但库里仍未标记（上次保存后进程被杀） → 直接补标记，不再联网。
        """
        root = self.db_path.parents[2]
        pair_clause = ""
        pair_params: list[Any] = []
        if pairs:
            pair_clause = " AND (" + " OR ".join(
                "(category = ? AND subtype = ?)" for _ in pairs
            ) + ")"
            for category, subtype in pairs:
                pair_params.extend([category, subtype])

        now = utc_now_iso()
        reset_params: list[tuple[Any, ...]] = []
        for row in self.conn.execute(
            f"""
            SELECT category, subtype, uuid, detail_file_path FROM announcements
            WHERE detail_fetched = 1{pair_clause}
            """,
            pair_params,
        ).fetchall():
            relative = str(row["detail_file_path"] or "")
            path = Path(relative)
            if relative and not path.is_absolute():
                path = root / path
            if relative and path.exists():
                continue
            reset_params.append((now, row["category"], row["subtype"], row["uuid"]))

        absorb_params: list[tuple[Any, ...]] = []
        for row in self.conn.execute(
            f"""
            SELECT uuid, category, subtype FROM announcements
            WHERE detail_fetched = 0
              AND COALESCE(detail_skipped_reason, '') = ''
              {pair_clause}
            """,
            pair_params,
        ).fetchall():
            path = raw_store.detail_path_for(row["category"], row["subtype"], row["uuid"])
            if not path.exists():
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if str(payload.get("uuid") or "") != str(row["uuid"]):
                continue
            if payload.get("subtype") and str(payload.get("subtype")) != str(row["subtype"]):
                continue
            try:
                stored = str(path.relative_to(root))
            except ValueError:
                stored = str(path)
            absorb_params.append(
                (now, stored, now, row["category"], row["subtype"], row["uuid"])
            )

        if reset_params or absorb_params:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                if reset_params:
                    self.conn.executemany(
                        """
                        UPDATE announcements
                        SET detail_fetched = 0, detail_fetched_at = '', detail_file_path = '',
                            updated_at = ?
                        WHERE category = ? AND subtype = ? AND uuid = ?
                        """,
                        reset_params,
                    )
                if absorb_params:
                    self.conn.executemany(
                        """
                        UPDATE announcements
                        SET detail_fetched = 1, detail_fetched_at = ?, detail_file_path = ?,
                            detail_claim_owner = '', detail_claim_until = 0, updated_at = ?
                        WHERE category = ? AND subtype = ? AND uuid = ?
                        """,
                        absorb_params,
                    )
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise
        return {
            "reset_missing_file": len(reset_params),
            "absorbed_existing_file": len(absorb_params),
        }


    def upsert_related_links(
        self, source_uuid: str, related_items: list[dict[str, Any]]
    ) -> int:
        now = utc_now_iso()
        count = 0
        for idx, item in enumerate(related_items):
            rel_uuid = str(item.get("uuid") or item.get("id") or "").strip()
            rel_title = str(
                item.get("title")
                or item.get("bulletinTitle")
                or item.get("publicityTitle")
                or item.get("name")
                or ""
            ).strip()
            rel_type = str(
                item.get("type")
                or item.get("bulletinType")
                or item.get("publicityType")
                or item.get("typeName")
                or ""
            ).strip()
            rel_date = str(
                item.get("publishDate")
                or item.get("issueTime")
                or item.get("createTime")
                or ""
            ).strip()
            rel_key = rel_uuid or hashlib.md5(
                f"{rel_type}|{rel_title}|{rel_date}|{idx}".encode("utf-8")
            ).hexdigest()
            self.conn.execute(
                """
                INSERT INTO related_links (
                    source_uuid, related_key, related_uuid, related_type,
                    related_title, related_publish_date, bid_id, bid_package_id,
                    raw_json, captured_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_uuid, related_key) DO UPDATE SET
                    related_title = excluded.related_title,
                    related_publish_date = excluded.related_publish_date,
                    raw_json = excluded.raw_json,
                    captured_at = excluded.captured_at
                """,
                (
                    source_uuid,
                    rel_key,
                    rel_uuid,
                    rel_type,
                    rel_title,
                    rel_date,
                    str(item.get("bidId") or ""),
                    str(item.get("bidPackageId") or ""),
                    json.dumps(item, ensure_ascii=False),
                    now,
                ),
            )
            count += 1
        self.conn.commit()
        return count

    def record_learned_endpoint(
        self,
        *,
        subtype: str,
        list_endpoint: str | None = None,
        detail_endpoint: str | None = None,
        sample_request_json: Any = None,
    ) -> None:
        now = utc_now_iso()
        existing = self.conn.execute(
            "SELECT * FROM learned_endpoints WHERE subtype = ?", (subtype,)
        ).fetchone()
        sample_str = (
            json.dumps(sample_request_json, ensure_ascii=False)
            if sample_request_json is not None
            else (existing["sample_request_json"] if existing else "")
        )
        self.conn.execute(
            """
            INSERT INTO learned_endpoints (
                subtype, list_endpoint, detail_endpoint, sample_request_json, updated_at
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(subtype) DO UPDATE SET
                list_endpoint = CASE WHEN excluded.list_endpoint != '' THEN excluded.list_endpoint ELSE learned_endpoints.list_endpoint END,
                detail_endpoint = CASE WHEN excluded.detail_endpoint != '' THEN excluded.detail_endpoint ELSE learned_endpoints.detail_endpoint END,
                sample_request_json = CASE WHEN excluded.sample_request_json != '' THEN excluded.sample_request_json ELSE learned_endpoints.sample_request_json END,
                updated_at = excluded.updated_at
            """,
            (
                subtype,
                list_endpoint or "",
                detail_endpoint or "",
                sample_str,
                now,
            ),
        )
        self.conn.commit()

    def get_learned_detail_endpoint(self, subtype: str) -> str | None:
        row = self.conn.execute(
            "SELECT detail_endpoint FROM learned_endpoints WHERE subtype = ?", (subtype,)
        ).fetchone()
        if row and row["detail_endpoint"]:
            return str(row["detail_endpoint"])
        return None

    def get_last_captured_page(
        self, category: str, subtype: str, filter_hash: str = "default"
    ) -> int:
        row = self.conn.execute(
            """
            SELECT MAX(page_num) AS max_page
            FROM list_pages
            WHERE category = ? AND subtype = ? AND filter_hash = ?
            """,
            (category, subtype, filter_hash),
        ).fetchone()
        return int(row["max_page"]) if row and row["max_page"] is not None else 0

    def get_list_progress(
        self, category: str, subtype: str, filter_hash: str | None = "default"
    ) -> ListProgress | None:
        """按记录偏移（而非单纯页号）汇总列表断点。

        页号只有在页大小一致时才可比较；修改单页条数后，同样的页号
        指向完全不同的记录区间，因此统一换算为已覆盖记录条数。
        若历史记录从偏移 0 起连续覆盖后存在跳空孤岛，返回连续覆盖前沿
        而非最高孤岛偏移，防止续采直接跳过中间缺口。
        """
        if filter_hash is None:
            rows = self.conn.execute(
                """
                SELECT page_num, page_size, item_count, total_pages, total_count, captured_at
                FROM list_page_coverage
                WHERE category = ? AND subtype = ?
                """,
                (category, subtype),
            ).fetchall()
        else:
            rows = self.conn.execute(
                """
                SELECT page_num, page_size, item_count, total_pages, total_count, captured_at
                FROM list_page_coverage
                WHERE category = ? AND subtype = ? AND filter_hash = ?
                """,
                (category, subtype, filter_hash),
            ).fetchall()
        entries: list[tuple[int, int, str, ListProgress]] = []
        by_page: dict[int, list[tuple[int, str]]] = {}
        by_size: dict[int, list[tuple[int, str]]] = {}
        for row in rows:
            page = int(row["page_num"] or 0)
            if page <= 0:
                continue
            items = max(int(row["item_count"] or 0), 0)
            size = int(row["page_size"] or 0) or items
            if size <= 0:
                continue
            captured_at = str(row["captured_at"] or "")
            start = (page - 1) * size
            covered = start + items
            total_pages = int(row["total_pages"]) if row["total_pages"] else None
            total_count = int(row["total_count"]) if row["total_count"] else None
            if total_pages is None and total_count and size > 0:
                total_pages = math.ceil(total_count / size)
            prog = ListProgress(
                last_page=page,
                page_size=size,
                covered=covered,
                total_pages=total_pages,
                total_count=total_count,
            )
            entries.append((start, covered, captured_at, prog))
            by_page.setdefault(page, []).append((size, captured_at))
            by_size.setdefault(size, []).append((page, captured_at))
        if not entries:
            return None

        # 合并覆盖区间 [start, end)；兼容从老版 list_pages 迁移过来的历史同页号覆盖
        intervals: list[tuple[int, int]] = [(s, e) for s, e, _ts, _p in entries]
        for size, page_items in by_size.items():
            page_items.sort(key=lambda item: item[0])
            for (p_prev, ts_prev), (p_next, ts_next) in zip(page_items, page_items[1:]):
                if p_next <= p_prev + 1:
                    continue
                floor_ts = min(ts_prev, ts_next)
                if all(
                    q in by_page
                    and any(sz != size and ts >= floor_ts for sz, ts in by_page[q])
                    for q in range(p_prev + 1, p_next)
                ):
                    intervals.append((p_prev * size, (p_next - 1) * size))

        intervals.sort()
        merged: list[tuple[int, int]] = []
        for start, end in intervals:
            if not merged or start > merged[-1][1]:
                merged.append((start, end))
            else:
                merged[-1] = (merged[-1][0], max(merged[-1][1], end))

        if merged[0][0] == 0:
            frontier = merged[0][1]
            at_frontier = [prog for _s, end, _ts, prog in entries if end == frontier]
            if at_frontier:
                return max(at_frontier, key=lambda p: (p.page_size, p.last_page))

        # 仅存在高页号孤岛、第 1 页（偏移 0）尚未覆盖时，不得把孤岛页当作已完成断点，
        # 否则续采会误判整个栏目已采完并跳过前面的全部缺口。
        latest_entry = max(
            entries, key=lambda item: (item[2], item[3].page_size, item[3].last_page)
        )
        latest_prog = latest_entry[3]
        return ListProgress(
            last_page=0,
            page_size=latest_prog.page_size,
            covered=0,
            total_pages=latest_prog.total_pages,
            total_count=latest_prog.total_count,
        )

    def count_details_progress(
        self, pairs: list[tuple[str, str]]
    ) -> tuple[int, int]:
        """统计指定 (category, subtype) 集合的 (已采详情数, 待采详情数)。"""
        done, pending, _skipped = self.count_details_summary(pairs)
        return done, pending

    def count_details_summary(
        self, pairs: list[tuple[str, str]]
    ) -> tuple[int, int, int]:
        """单次聚合统计指定 (category, subtype) 集合的 (已采详情数, 待采详情数, 跳过数)。"""
        if not pairs:
            return 0, 0, 0
        clauses = " OR ".join("(category = ? AND subtype = ?)" for _ in pairs)
        params: list[Any] = []
        for cat, sub in pairs:
            params.extend([cat, sub])
        row = self.conn.execute(
            f"""
            SELECT
                COALESCE(SUM(CASE WHEN detail_fetched = 1 THEN 1 ELSE 0 END), 0) AS done_cnt,
                COALESCE(SUM(CASE WHEN detail_fetched = 0 THEN 1 ELSE 0 END), 0) AS pending_cnt,
                COALESCE(SUM(CASE WHEN detail_skipped_reason != '' THEN 1 ELSE 0 END), 0) AS skip_cnt
            FROM announcements
            WHERE {clauses}
            """,
            params,
        ).fetchone()
        return int(row["done_cnt"]), int(row["pending_cnt"]), int(row["skip_cnt"])

    def repair_misrouted_list_pages(self) -> dict[str, int]:
        """按 request_url / request_body 中的明确接口类型码修正历史串栏与非公告 list_pages / list_page_coverage 记录。

        - ``publicityType='11'`` 归属 ``award/candidate_publicity``
        - ``publicityType='12'`` 归属 ``award/result_publicity``
        - ``getBidInformationList`` 归属 ``award/performance_publicity``
        - ``bulletinType='21'`` 归属 ``bid/prequalification``
        - ``bulletinType='22'`` 归属 ``bid/bid_bulletin``
        - ``bulletinType='23'`` 归属 ``bid/termination``
        - 忽略接口（``getExpertWarehousingList`` / ``publicityList`` / ``*ListDoor``）直接清理
        """
        rows = self.conn.execute(
            """
            SELECT category, subtype, filter_hash, page_num, total_count,
                   total_pages, item_count, request_url, request_body, captured_at
            FROM list_pages
            """
        ).fetchall()
        type_targets = {
            ("publicityType", "11"): ("award", "candidate_publicity"),
            ("publicityType", "12"): ("award", "result_publicity"),
            ("bulletinType", "21"): ("bid", "prequalification"),
            ("bulletinType", "22"): ("bid", "bid_bulletin"),
            ("bulletinType", "23"): ("bid", "termination"),
        }
        rehomed = 0
        removed = 0
        ignored_removed = 0
        for row in rows:
            req_url = str(row["request_url"] or "")
            url_low = req_url.lower()
            body_str = str(row["request_body"] or "")
            cur_pair = (str(row["category"]), str(row["subtype"]))
            page_num = int(row["page_num"] or 0)
            items = max(int(row["item_count"] or 0), 0)
            size = _page_size_from_request_body(body_str) or items

            is_ignored = (
                "listdoor" in url_low
                or "getexpertwarehousinglist" in url_low
                or (
                    "/gatewaypublicity/publicitylist" in url_low
                    and "bidpublicitylist" not in url_low
                )
            )
            if is_ignored:
                if page_num > 0 and size > 0:
                    self.conn.execute(
                        """
                        DELETE FROM list_page_coverage
                        WHERE category = ? AND subtype = ? AND filter_hash = ?
                          AND page_size = ? AND page_num = ?
                        """,
                        (cur_pair[0], cur_pair[1], row["filter_hash"], size, page_num),
                    )
                self.conn.execute(
                    """
                    DELETE FROM list_pages
                    WHERE category = ? AND subtype = ? AND filter_hash = ? AND page_num = ?
                    """,
                    (cur_pair[0], cur_pair[1], row["filter_hash"], page_num),
                )
                removed += 1
                ignored_removed += 1
                continue

            try:
                body = json.loads(body_str) if body_str else {}
            except ValueError:
                body = {}
            target: tuple[str, str] | None = None
            if "getbidinformationlist" in url_low:
                target = ("award", "performance_publicity")
            elif isinstance(body, dict):
                for key in ("publicityType", "bulletinType"):
                    val = str(body.get(key) or "").strip()
                    if (key, val) in type_targets:
                        target = type_targets[(key, val)]
                        break
            if target is None or cur_pair == target:
                continue

            true_cat, true_sub = target

            self.conn.execute(
                """
                INSERT INTO list_pages (
                    category, subtype, filter_hash, page_num,
                    total_count, total_pages, item_count,
                    request_url, request_body, captured_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(category, subtype, filter_hash, page_num) DO UPDATE SET
                    total_count = excluded.total_count,
                    total_pages = excluded.total_pages,
                    item_count = excluded.item_count,
                    request_url = excluded.request_url,
                    request_body = excluded.request_body,
                    captured_at = excluded.captured_at
                WHERE excluded.captured_at > list_pages.captured_at
                """,
                (
                    true_cat,
                    true_sub,
                    row["filter_hash"],
                    page_num,
                    row["total_count"],
                    row["total_pages"],
                    items,
                    req_url,
                    body_str,
                    row["captured_at"],
                ),
            )
            if page_num > 0 and size > 0:
                self.conn.execute(
                    """
                    INSERT INTO list_page_coverage (
                        category, subtype, filter_hash, page_size, page_num,
                        total_count, total_pages, item_count, captured_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(category, subtype, filter_hash, page_size, page_num) DO UPDATE SET
                        total_count = excluded.total_count,
                        total_pages = excluded.total_pages,
                        item_count = excluded.item_count,
                        captured_at = excluded.captured_at
                    WHERE excluded.captured_at > list_page_coverage.captured_at
                    """,
                    (
                        true_cat,
                        true_sub,
                        row["filter_hash"],
                        size,
                        page_num,
                        row["total_count"],
                        row["total_pages"],
                        items,
                        row["captured_at"],
                    ),
                )
                self.conn.execute(
                    """
                    DELETE FROM list_page_coverage
                    WHERE category = ? AND subtype = ? AND filter_hash = ?
                      AND page_size = ? AND page_num = ?
                    """,
                    (cur_pair[0], cur_pair[1], row["filter_hash"], size, page_num),
                )

            self.conn.execute(
                """
                DELETE FROM list_pages
                WHERE category = ? AND subtype = ? AND filter_hash = ? AND page_num = ?
                """,
                (cur_pair[0], cur_pair[1], row["filter_hash"], page_num),
            )
            rehomed += 1
            removed += 1

        if removed:
            self.conn.commit()
        return {"rehomed": rehomed, "removed": removed}

    def repair_step1_data(
        self,
        *,
        lists_dir: Path | None = None,
        raw_store: Any | None = None,
        batch_size: int = 300,
    ) -> dict[str, int]:
        """无损修复第一步骤采集遗留的串栏记录、非公告脏数据、占位日期与错位详情文件。

        设计原则：
        - 零文件删除：错位详情文件按真实 (category, subtype) 原子写入标准目标路径，
          并在原错位文件内修正顶层 category/subtype 元数据，防止重复对账或误清洗；
        - 分批短事务写入 SQLite WAL，支持在步骤二 details --follow 运行期间安全在线执行；
        - 完全幂等，可重复执行。
        """
        from miit_tenders.collector.response_router import (
            DATE_KEYS,
            TITLE_KEYS,
            UUID_KEYS,
            _first_str,
            _first_valid_date,
            _normalize_short_date,
        )

        def _is_ignored_url(url: str) -> bool:
            low = (url or "").lower()
            return (
                "listdoor" in low
                or "getexpertwarehousinglist" in low
                or (
                    "/gatewaypublicity/publicitylist" in low
                    and "bidpublicitylist" not in low
                )
            )

        def _pair_from_codes(
            url: str, ptype: str, btype: str, *, is_achieve: bool = False
        ) -> tuple[str, str] | None:
            low = (url or "").lower()
            if is_achieve or "getbidinformationlist" in low or "getachievedetail" in low:
                return ("award", "performance_publicity")
            pt = str(ptype or "").strip()
            bt = str(btype or "").strip()
            if pt == "11":
                return ("award", "candidate_publicity")
            if pt == "12":
                return ("award", "result_publicity")
            if bt == "21":
                return ("bid", "prequalification")
            if bt == "22":
                return ("bid", "bid_bulletin")
            if bt == "23":
                return ("bid", "termination")
            return None

        def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
            tmp.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            os.replace(tmp, path)

        lp_stats = self.repair_misrouted_list_pages()

        # 1) 从 pages.jsonl 还原各子栏目的真实 UUID 清单与原始列表条目
        true_map: dict[tuple[str, str], dict[str, tuple[dict[str, Any], str, int | None]]] = {}
        uuid_to_true_pairs: dict[str, set[tuple[str, str]]] = {}
        if lists_dir is not None and lists_dir.exists():
            for jsonl_path in sorted(lists_dir.rglob("pages.jsonl")):
                with jsonl_path.open("r", encoding="utf-8") as fh:
                    for raw_line in fh:
                        line = raw_line.strip()
                        if not line:
                            continue
                        try:
                            env = json.loads(line)
                        except ValueError:
                            continue
                        url = str(env.get("request_url") or "")
                        if _is_ignored_url(url):
                            continue
                        rb = env.get("request_body")
                        body_dict: dict[str, Any] = {}
                        if isinstance(rb, dict):
                            body_dict = rb
                        elif isinstance(rb, str) and rb.strip().startswith("{"):
                            try:
                                parsed_rb = json.loads(rb)
                                if isinstance(parsed_rb, dict):
                                    body_dict = parsed_rb
                            except ValueError:
                                body_dict = {}
                        tpair = _pair_from_codes(
                            url,
                            str(body_dict.get("publicityType") or ""),
                            str(body_dict.get("bulletinType") or ""),
                        )
                        if tpair is None:
                            continue
                        resp = env.get("response_json") or {}
                        if not isinstance(resp, dict):
                            continue
                        page_obj = resp.get("page") or resp.get("data") or {}
                        if not isinstance(page_obj, dict):
                            continue
                        raw_list = (
                            page_obj.get("list")
                            or page_obj.get("records")
                            or page_obj.get("rows")
                            or []
                        )
                        if not isinstance(raw_list, list):
                            continue
                        pnum_raw = (
                            page_obj.get("currPage")
                            or page_obj.get("pageNum")
                            or page_obj.get("current")
                            or env.get("page_num")
                        )
                        try:
                            pnum = int(pnum_raw) if pnum_raw is not None else None
                        except (TypeError, ValueError):
                            pnum = None
                        bucket = true_map.setdefault(tpair, {})
                        for entry in raw_list:
                            if not isinstance(entry, dict):
                                continue
                            uid = _first_str(entry, UUID_KEYS)
                            if not uid:
                                continue
                            bucket[uid] = (entry, url, pnum)
                            uuid_to_true_pairs.setdefault(uid, set()).add(tpair)

        # 2) 扫描并无损修正错位或占位日期的详情 JSON 文件（零文件删除）
        detail_files_copied = 0
        detail_files_retagged = 0
        detail_files_date_fixed = 0
        disk_canonical: set[tuple[str, str, str]] = set()
        placeholder_date_uuids = {
            (str(r["category"]), str(r["subtype"]), str(r["uuid"]))
            for r in self.conn.execute(
                """
                SELECT category, subtype, uuid FROM announcements
                WHERE publish_date = '1970-01-01'
                   OR (publish_date != '' AND publish_date < '1990-01-01')
                   OR publish_date GLOB '[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]*'
                """
            ).fetchall()
        }

        if raw_store is not None and raw_store.details_dir.exists():
            for path in raw_store.details_dir.rglob("*.json"):
                if path.name.endswith(".tmp"):
                    continue
                try:
                    rel = path.relative_to(raw_store.details_dir)
                except ValueError:
                    continue
                if len(rel.parts) != 4:
                    continue
                dcat, dsub, _shard, fname = rel.parts
                uid = fname[:-5]
                dpair = (dcat, dsub)
                known_bucket = true_map.get(dpair)
                # 已有权威 pages.jsonl 清单且位于正确目录的非异常日期文件直接快过
                if (
                    known_bucket
                    and uid in known_bucket
                    and (dcat, dsub, uid) not in placeholder_date_uuids
                ):
                    disk_canonical.add((dcat, dsub, uid))
                    continue
                try:
                    payload = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if not isinstance(payload, dict):
                    continue
                rj = payload.get("raw_json") or {}
                data = (
                    rj.get("data")
                    if isinstance(rj, dict) and isinstance(rj.get("data"), dict)
                    else (
                        rj.get("bidRecordTEntity")
                        if isinstance(rj, dict)
                        and isinstance(rj.get("bidRecordTEntity"), dict)
                        else {}
                    )
                )
                is_achieve = isinstance(rj, dict) and isinstance(
                    rj.get("bidRecordTEntity"), dict
                )
                body_pair = _pair_from_codes(
                    str(payload.get("source_url") or ""),
                    str(data.get("publicityType") or "") if isinstance(data, dict) else "",
                    str(data.get("bulletinType") or "") if isinstance(data, dict) else "",
                    is_achieve=is_achieve,
                )
                cur_pub = str(payload.get("publish_date") or "").strip()
                fixed_pub = cur_pub
                if cur_pub and (
                    cur_pub < "1990-01-01" or cur_pub.isdigit()
                ):
                    fixed_pub = (
                        _first_valid_date(data, DATE_KEYS)
                        if isinstance(data, dict)
                        else ""
                    ) or _normalize_short_date(cur_pub)
                    if not fixed_pub and known_bucket and uid in known_bucket:
                        fixed_pub = _first_valid_date(known_bucket[uid][0], DATE_KEYS)

                target_pair = body_pair or dpair
                tcat, tsub = target_pair
                if target_pair != dpair:
                    dest = raw_store.detail_path_for(tcat, tsub, uid)
                    new_payload = dict(payload)
                    new_payload["category"] = tcat
                    new_payload["subtype"] = tsub
                    if fixed_pub and fixed_pub != cur_pub:
                        new_payload["publish_date"] = fixed_pub
                    if not dest.exists():
                        _atomic_write_json(dest, new_payload)
                        detail_files_copied += 1
                    disk_canonical.add((tcat, tsub, uid))
                    if (
                        payload.get("category") != tcat
                        or payload.get("subtype") != tsub
                        or (fixed_pub and fixed_pub != cur_pub)
                    ):
                        _atomic_write_json(path, new_payload)
                        detail_files_retagged += 1
                else:
                    disk_canonical.add((dcat, dsub, uid))
                    changed = False
                    if payload.get("category") != dcat or payload.get("subtype") != dsub:
                        payload["category"] = dcat
                        payload["subtype"] = dsub
                        changed = True
                    if fixed_pub and fixed_pub != cur_pub:
                        payload["publish_date"] = fixed_pub
                        detail_files_date_fixed += 1
                        changed = True
                    if changed:
                        _atomic_write_json(path, payload)

        # 3) 核验并分批修复 SQLite announcements 表
        root = self.db_path.parents[2] if len(self.db_path.parents) >= 3 else self.db_path.parent
        now = utc_now_iso()

        def _rel_path(p: Path) -> str:
            try:
                return str(p.relative_to(root))
            except ValueError:
                return str(p)

        all_rows = self.conn.execute(
            """
            SELECT uuid, category, subtype, title, publish_date,
                   bid_id, bid_package_id, list_page_num, list_source_url,
                   detail_fetched, detail_fetched_at, detail_file_path, detail_endpoint,
                   first_seen_at, raw_list_json
            FROM announcements
            """
        ).fetchall()
        existing_keys: set[AnnouncementKey] = {
            (str(r["category"]), str(r["subtype"]), str(r["uuid"])) for r in all_rows
        }

        insert_rehomed: list[tuple[Any, ...]] = []
        delete_dirty: list[AnnouncementKey] = []
        delete_misrouted: list[AnnouncementKey] = []
        update_dates: list[tuple[str, str, str, str, str]] = []
        update_raw_json: list[tuple[str, str, str, str, str, str, str, str]] = []
        update_details: list[tuple[str, str, str, str, str, str]] = []

        for r in all_rows:
            cat = str(r["category"])
            sub = str(r["subtype"])
            uid = str(r["uuid"])
            surl = str(r["list_source_url"] or "")
            raw_json_str = str(r["raw_list_json"] or "")
            pair = (cat, sub)
            known_bucket = true_map.get(pair)
            in_known_bucket = bool(known_bucket and uid in known_bucket)

            # 3a) 非公告忽略接口脏记录（专家库 / 平台通知法规 / 首页预览）
            # 注意：若该 UUID 确属本子栏目真实公告（仅早期单列主键撞号残留了 contentClob），
            # 则不得删除，改为用 pages.jsonl 权威条目修复其 raw_list_json。
            has_dirty_marker = (
                _is_ignored_url(surl)
                or '"expertSetCode"' in raw_json_str
                or '"contentClob"' in raw_json_str
            )
            if has_dirty_marker and not in_known_bucket:
                delete_dirty.append((cat, sub, uid))
                continue
            if has_dirty_marker and in_known_bucket and known_bucket is not None:
                tentry, turl, _tpnum = known_bucket[uid]
                t_raw_str = json.dumps(
                    tentry, ensure_ascii=False, separators=(",", ":")
                )
                t_title = _first_str(tentry, TITLE_KEYS) or str(r["title"] or "")
                t_pub = _first_valid_date(tentry, DATE_KEYS) or _normalize_short_date(
                    str(r["publish_date"] or "")
                )
                update_raw_json.append(
                    (t_title, t_pub, turl, t_raw_str, now, cat, sub, uid)
                )
                raw_json_str = t_raw_str
                surl = turl

            # 3b) 串栏记录判定：先查记录自带类型码，再查权威 pages.jsonl 清单
            parsed_raw: dict[str, Any] | None = None
            inferred: tuple[str, str] | None = None
            if (
                '"publicityType"' in raw_json_str
                or '"bulletinType"' in raw_json_str
                or "bidbulletinlist" in surl.lower()
                or "getbidinformationlist" in surl.lower()
            ):
                try:
                    loaded = json.loads(raw_json_str) if raw_json_str else {}
                    if isinstance(loaded, dict):
                        parsed_raw = loaded
                except ValueError:
                    parsed_raw = {}
                inferred = _pair_from_codes(
                    surl,
                    str(parsed_raw.get("publicityType") or ""),
                    str(parsed_raw.get("bulletinType") or ""),
                )

            is_misrouted = (inferred is not None and inferred != pair) or (
                bool(known_bucket) and not in_known_bucket
            )
            if is_misrouted:
                targets: list[tuple[str, str]] = []
                if inferred is not None and inferred != pair:
                    targets = [inferred]
                else:
                    cand_pairs = sorted(uuid_to_true_pairs.get(uid, set()))
                    if pair == ("award", "result_publicity") and (
                        "award",
                        "candidate_publicity",
                    ) in cand_pairs:
                        targets = [("award", "candidate_publicity")]
                    elif pair == ("award", "candidate_publicity") and (
                        "award",
                        "result_publicity",
                    ) in cand_pairs:
                        targets = [("award", "result_publicity")]
                    else:
                        same_cat = [tp for tp in cand_pairs if tp[0] == cat and tp != pair]
                        targets = same_cat or [tp for tp in cand_pairs if tp != pair]

                for tcat, tsub in targets:
                    tkey: AnnouncementKey = (tcat, tsub, uid)
                    if tkey in existing_keys:
                        continue
                    tentry_pack = true_map.get((tcat, tsub), {}).get(uid)
                    if tentry_pack is not None:
                        tentry, turl, tpnum = tentry_pack
                        t_title = _first_str(tentry, TITLE_KEYS) or str(r["title"] or "")
                        t_pub = _first_valid_date(tentry, DATE_KEYS) or _normalize_short_date(
                            str(r["publish_date"] or "")
                        )
                        t_bid_id = str(tentry.get("bidId") or r["bid_id"] or "").strip()
                        t_pkg_id = str(
                            tentry.get("bidPackageId") or r["bid_package_id"] or ""
                        ).strip()
                        t_raw_str = json.dumps(
                            tentry, ensure_ascii=False, separators=(",", ":")
                        )
                    else:
                        turl = surl
                        tpnum = r["list_page_num"]
                        t_title = str(r["title"] or "")
                        t_pub = _normalize_short_date(str(r["publish_date"] or ""))
                        t_bid_id = str(r["bid_id"] or "")
                        t_pkg_id = str(r["bid_package_id"] or "")
                        t_raw_str = raw_json_str

                    df_flag = 0
                    df_at = ""
                    df_path = ""
                    df_ep = str(r["detail_endpoint"] or "")
                    if raw_store is not None and (tcat, tsub, uid) in disk_canonical:
                        cpath = raw_store.detail_path_for(tcat, tsub, uid)
                        if cpath.exists():
                            df_flag = 1
                            df_at = str(r["detail_fetched_at"] or now)
                            df_path = _rel_path(cpath)
                    insert_rehomed.append(
                        (
                            uid,
                            tcat,
                            tsub,
                            t_title,
                            t_pub,
                            t_bid_id,
                            t_pkg_id,
                            tpnum,
                            turl,
                            df_flag,
                            df_at,
                            df_path,
                            df_ep,
                            str(r["first_seen_at"] or now),
                            now,
                            t_raw_str,
                        )
                    )
                    existing_keys.add(tkey)

                delete_misrouted.append((cat, sub, uid))
                continue

            # 3c) 占位/未标准化发布日期修复
            cur_pub = str(r["publish_date"] or "").strip()
            if cur_pub and (cur_pub < "1990-01-01" or cur_pub.isdigit()):
                if parsed_raw is None:
                    try:
                        loaded = json.loads(raw_json_str) if raw_json_str else {}
                        parsed_raw = loaded if isinstance(loaded, dict) else {}
                    except ValueError:
                        parsed_raw = {}
                new_pub = _first_valid_date(parsed_raw, DATE_KEYS) or _normalize_short_date(
                    cur_pub
                )
                if new_pub and new_pub != cur_pub:
                    update_dates.append((new_pub, now, cat, sub, uid))

            # 3d) 详情路径归位与已落地标准详情文件吸收
            if raw_store is not None and (cat, sub, uid) in disk_canonical:
                cpath = raw_store.detail_path_for(cat, sub, uid)
                expected_rel = _rel_path(cpath)
                cur_df = int(r["detail_fetched"] or 0)
                cur_path = str(r["detail_file_path"] or "")
                if (cur_df == 0 or cur_path != expected_rel) and cpath.exists():
                    try:
                        payload = json.loads(cpath.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        payload = None
                    if (
                        isinstance(payload, dict)
                        and str(payload.get("uuid") or "") == uid
                        and str(payload.get("subtype") or sub) == sub
                    ):
                        df_at = str(r["detail_fetched_at"] or now)
                        update_details.append((df_at, expected_rel, now, cat, sub, uid))

        # 3e) 补回存在于 pages.jsonl 权威清单但当前状态库缺失的记录（幂等兜底）
        for (tcat, tsub), bucket in true_map.items():
            for uid, (tentry, turl, tpnum) in bucket.items():
                tkey = (tcat, tsub, uid)
                if tkey in existing_keys:
                    continue
                t_title = _first_str(tentry, TITLE_KEYS)
                t_pub = _first_valid_date(tentry, DATE_KEYS)
                t_bid_id = str(tentry.get("bidId") or "").strip()
                t_pkg_id = str(tentry.get("bidPackageId") or "").strip()
                t_raw_str = json.dumps(
                    tentry, ensure_ascii=False, separators=(",", ":")
                )
                df_flag = 0
                df_at = ""
                df_path = ""
                df_ep = ""
                if raw_store is not None and (tcat, tsub, uid) in disk_canonical:
                    cpath = raw_store.detail_path_for(tcat, tsub, uid)
                    if cpath.exists():
                        try:
                            payload = json.loads(cpath.read_text(encoding="utf-8"))
                        except (OSError, ValueError):
                            payload = None
                        if (
                            isinstance(payload, dict)
                            and str(payload.get("uuid") or "") == uid
                            and str(payload.get("subtype") or tsub) == tsub
                        ):
                            df_flag = 1
                            df_at = str(payload.get("captured_at") or now)
                            df_path = _rel_path(cpath)
                            df_ep = str(payload.get("source_url") or "").split("?", 1)[0]
                insert_rehomed.append(
                    (
                        uid,
                        tcat,
                        tsub,
                        t_title,
                        t_pub,
                        t_bid_id,
                        t_pkg_id,
                        tpnum,
                        turl,
                        df_flag,
                        df_at,
                        df_path,
                        df_ep,
                        now,
                        now,
                        t_raw_str,
                    )
                )
                existing_keys.add(tkey)

        # 4) 分批短事务落库（每批 <= batch_size，避免长时间占用 WAL 写锁）
        step = max(int(batch_size or 300), 50)

        for i in range(0, len(insert_rehomed), step):
            chunk = insert_rehomed[i : i + step]
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self.conn.executemany(
                    """
                    INSERT INTO announcements (
                        uuid, category, subtype, title, publish_date,
                        bid_id, bid_package_id, list_page_num, list_source_url,
                        detail_fetched, detail_fetched_at, detail_file_path, detail_endpoint,
                        first_seen_at, updated_at, raw_list_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(category, subtype, uuid) DO UPDATE SET
                        detail_fetched = CASE WHEN excluded.detail_fetched = 1 THEN 1 ELSE announcements.detail_fetched END,
                        detail_fetched_at = CASE WHEN excluded.detail_fetched = 1 AND announcements.detail_fetched = 0 THEN excluded.detail_fetched_at ELSE announcements.detail_fetched_at END,
                        detail_file_path = CASE WHEN excluded.detail_file_path != '' THEN excluded.detail_file_path ELSE announcements.detail_file_path END,
                        updated_at = excluded.updated_at
                    """,
                    chunk,
                )
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

        for i in range(0, len(update_raw_json), step):
            chunk = update_raw_json[i : i + step]
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self.conn.executemany(
                    """
                    UPDATE announcements
                    SET title = CASE WHEN ? != '' THEN ? ELSE title END,
                        publish_date = CASE WHEN ? != '' THEN ? ELSE publish_date END,
                        list_source_url = CASE WHEN ? != '' THEN ? ELSE list_source_url END,
                        raw_list_json = ?,
                        updated_at = ?
                    WHERE category = ? AND subtype = ? AND uuid = ?
                    """,
                    [
                        (t, t, p, p, u, u, rj, ts, c, s, uid)
                        for (t, p, u, rj, ts, c, s, uid) in chunk
                    ],
                )
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

        for i in range(0, len(update_dates), step):
            chunk = update_dates[i : i + step]
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self.conn.executemany(
                    """
                    UPDATE announcements
                    SET publish_date = ?, updated_at = ?
                    WHERE category = ? AND subtype = ? AND uuid = ?
                    """,
                    chunk,
                )
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

        for i in range(0, len(update_details), step):
            chunk = update_details[i : i + step]
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self.conn.executemany(
                    """
                    UPDATE announcements
                    SET detail_fetched = 1,
                        detail_fetched_at = ?,
                        detail_file_path = ?,
                        detail_claim_owner = '',
                        detail_claim_until = 0,
                        detail_skipped_reason = '',
                        detail_skipped_at = '',
                        updated_at = ?
                    WHERE category = ? AND subtype = ? AND uuid = ?
                    """,
                    chunk,
                )
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

        all_deletes = delete_dirty + delete_misrouted
        for i in range(0, len(all_deletes), step):
            chunk = all_deletes[i : i + step]
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                self.conn.executemany(
                    """
                    DELETE FROM announcements
                    WHERE category = ? AND subtype = ? AND uuid = ?
                    """,
                    chunk,
                )
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

        return {
            "list_pages_rehomed": lp_stats["rehomed"],
            "list_pages_ignored_removed": lp_stats["removed"] - lp_stats["rehomed"],
            "detail_files_copied": detail_files_copied,
            "detail_files_retagged": detail_files_retagged,
            "detail_files_date_fixed": detail_files_date_fixed,
            "announcements_rehomed": len(insert_rehomed),
            "dirty_deleted": len(delete_dirty),
            "misrouted_deleted": len(delete_misrouted),
            "raw_json_repaired": len(update_raw_json),
            "dates_fixed": len(update_dates),
            "details_relinked": len(update_details),
        }

    def get_latest_list_progress(
        self, category: str, subtype: str
    ) -> ListProgress | None:
        """按最近一次采集使用的页大小汇总当前栏目进度（用于状态看板展示）。"""
        rows = self.conn.execute(
            """
            SELECT page_num, page_size, item_count, total_pages, total_count
            FROM list_page_coverage
            WHERE category = ? AND subtype = ?
            ORDER BY captured_at DESC, rowid DESC
            """,
            (category, subtype),
        ).fetchall()
        active_size = 0
        latest_total_pages: int | None = None
        latest_total_count: int | None = None
        valid_pages: list[ListProgress] = []
        for row in rows:
            page = int(row["page_num"] or 0)
            if page <= 0:
                continue
            items = max(int(row["item_count"] or 0), 0)
            size = int(row["page_size"] or 0) or items
            if size <= 0:
                continue
            total_pages = int(row["total_pages"]) if row["total_pages"] else None
            total_count = int(row["total_count"]) if row["total_count"] else None
            if total_pages is None and total_count and size > 0:
                total_pages = math.ceil(total_count / size)
            if active_size == 0:
                active_size = size
                latest_total_pages = total_pages
                latest_total_count = total_count
            if size != active_size:
                continue
            # 过滤历史上因串栏落入的越界孤岛页（页号超过最新真实总页数）
            if latest_total_pages and page > latest_total_pages:
                continue
            covered = (page - 1) * size + items
            valid_pages.append(
                ListProgress(
                    last_page=page,
                    page_size=size,
                    covered=covered,
                    total_pages=latest_total_pages or total_pages,
                    total_count=latest_total_count or total_count,
                )
            )
        if not valid_pages:
            return None

        # 结合跨页大小的真实连续覆盖前沿展示当前页进度，防止孤岛高页误导看板
        cont = self.get_list_progress(category, subtype, filter_hash=None)
        if cont is not None and cont.covered > 0:
            cont_page = math.ceil(cont.covered / active_size)
            if latest_total_pages:
                cont_page = min(cont_page, latest_total_pages)
            return ListProgress(
                last_page=max(cont_page, 1),
                page_size=active_size,
                covered=cont.covered,
                total_pages=latest_total_pages or cont.total_pages,
                total_count=latest_total_count or cont.total_count,
            )
        return max(valid_pages, key=lambda p: p.last_page)

    def get_summary_stats(self) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT
                a.category,
                a.subtype,
                COUNT(*) AS total_indexed,
                SUM(CASE WHEN a.detail_fetched = 1 THEN 1 ELSE 0 END) AS detail_fetched,
                SUM(CASE WHEN a.detail_fetched = 0 THEN 1 ELSE 0 END) AS detail_pending,
                MIN(CASE WHEN a.publish_date LIKE '____-__-__' THEN a.publish_date END) AS min_publish_date,
                MAX(CASE WHEN a.publish_date LIKE '____-__-__' THEN a.publish_date END) AS max_publish_date,
                (
                    SELECT MAX(lp.page_num)
                    FROM list_pages lp
                    WHERE lp.category = a.category AND lp.subtype = a.subtype
                ) AS max_page_captured,
                (
                    SELECT lp.total_count
                    FROM list_pages lp
                    WHERE lp.category = a.category
                      AND lp.subtype = a.subtype
                      AND lp.total_count IS NOT NULL
                    ORDER BY lp.captured_at DESC, lp.rowid DESC
                    LIMIT 1
                ) AS remote_total_count
            FROM announcements a
            GROUP BY a.category, a.subtype
            ORDER BY CASE a.category WHEN 'award' THEN 1 WHEN 'bid' THEN 2 ELSE 9 END, a.subtype
            """
        ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            prog = self.get_latest_list_progress(
                str(item["category"]), str(item["subtype"])
            )
            item["current_page"] = prog.last_page if prog else None
            item["current_page_size"] = prog.page_size if prog else None
            item["current_total_pages"] = prog.total_pages if prog else None
            item["covered_items"] = prog.covered if prog else 0
            if prog and prog.total_count:
                item["remote_total_count"] = prog.total_count
            result.append(item)
        return result
