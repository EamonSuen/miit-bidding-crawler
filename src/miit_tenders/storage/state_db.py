"""SQLite 采集状态库：UUID 去重、分页进度记录与断点续传。"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from miit_tenders.models import RawListItem, utc_now_iso

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS announcements (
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

CREATE INDEX IF NOT EXISTS idx_announcements_cat_sub
    ON announcements (category, subtype);
CREATE INDEX IF NOT EXISTS idx_announcements_pending
    ON announcements (category, subtype, detail_fetched);
CREATE INDEX IF NOT EXISTS idx_announcements_pubdate
    ON announcements (publish_date);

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

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=30000;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.executescript(SCHEMA_SQL)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> StateDB:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def upsert_list_items(self, items: list[RawListItem]) -> tuple[int, int]:
        """写入或更新列表项，返回 (新增条数, 更新条数)。"""
        if not items:
            return 0, 0
        now = utc_now_iso()
        inserted = 0
        updated = 0
        cur = self.conn.cursor()

        # 批量查询已存在 UUID，减少大页（如 1000 条/页）写入时的 SQL 往返与锁占用时间
        existing_uuids: set[str] = set()
        unique_uuids = list(dict.fromkeys(it.uuid for it in items if it.uuid))
        for start in range(0, len(unique_uuids), 500):
            chunk = unique_uuids[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            rows = cur.execute(
                f"SELECT uuid FROM announcements WHERE uuid IN ({placeholders})",
                chunk,
            ).fetchall()
            existing_uuids.update(str(r["uuid"]) for r in rows)

        for item in items:
            raw_json_str = json.dumps(item.raw_json, ensure_ascii=False)
            if item.uuid not in existing_uuids:
                cur.execute(
                    """
                    INSERT INTO announcements (
                        uuid, category, subtype, title, publish_date,
                        bid_id, bid_package_id, list_page_num, list_source_url,
                        first_seen_at, updated_at, raw_list_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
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
                    ),
                )
                existing_uuids.add(item.uuid)
                inserted += 1
            else:
                cur.execute(
                    """
                    UPDATE announcements
                    SET title = CASE WHEN ? != '' THEN ? ELSE title END,
                        publish_date = CASE WHEN ? != '' THEN ? ELSE publish_date END,
                        bid_id = CASE WHEN ? != '' THEN ? ELSE bid_id END,
                        bid_package_id = CASE WHEN ? != '' THEN ? ELSE bid_package_id END,
                        list_page_num = COALESCE(?, list_page_num),
                        list_source_url = CASE WHEN ? != '' THEN ? ELSE list_source_url END,
                        updated_at = ?
                    WHERE uuid = ?
                    """,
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
                        item.uuid,
                    ),
                )
                updated += 1
        self.conn.commit()
        return inserted, updated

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
        existing = self.conn.execute(
            "SELECT uuid FROM announcements WHERE uuid = ?", (uuid,)
        ).fetchone()
        if existing is None:
            self.conn.execute(
                """
                INSERT INTO announcements (
                    uuid, category, subtype, title, publish_date,
                    bid_id, bid_package_id, detail_fetched, detail_fetched_at,
                    detail_file_path, detail_endpoint, first_seen_at, updated_at, raw_list_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, '{}')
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
        else:
            self.conn.execute(
                """
                UPDATE announcements
                SET detail_fetched = 1,
                    detail_fetched_at = ?,
                    detail_file_path = ?,
                    detail_endpoint = CASE WHEN ? != '' THEN ? ELSE detail_endpoint END,
                    title = CASE WHEN ? != '' AND title = '' THEN ? ELSE title END,
                    publish_date = CASE WHEN ? != '' AND publish_date = '' THEN ? ELSE publish_date END,
                    bid_id = CASE WHEN ? != '' THEN ? ELSE bid_id END,
                    bid_package_id = CASE WHEN ? != '' THEN ? ELSE bid_package_id END,
                    updated_at = ?
                WHERE uuid = ?
                """,
                (
                    now,
                    detail_file_path,
                    detail_endpoint,
                    detail_endpoint,
                    title,
                    title,
                    publish_date,
                    publish_date,
                    bid_id,
                    bid_id,
                    bid_package_id,
                    bid_package_id,
                    now,
                    uuid,
                ),
            )
        self.conn.commit()

    def is_detail_fetched(self, uuid: str) -> bool:
        row = self.conn.execute(
            "SELECT detail_fetched FROM announcements WHERE uuid = ?", (uuid,)
        ).fetchone()
        return bool(row and row["detail_fetched"] == 1)

    def get_announcement_meta(self, uuid: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM announcements WHERE uuid = ?", (uuid,)
        ).fetchone()
        return dict(row) if row else None

    def get_pending_details(
        self,
        *,
        category: str | None = None,
        subtype: str | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        clauses = ["detail_fetched = 0"]
        params: list[Any] = []
        if category:
            clauses.append("category = ?")
            params.append(category)
        if subtype:
            clauses.append("subtype = ?")
            params.append(subtype)
        sql = f"""
            SELECT uuid, category, subtype, title, publish_date, bid_id, bid_package_id
            FROM announcements
            WHERE {' AND '.join(clauses)}
            ORDER BY publish_date DESC, first_seen_at ASC
        """
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        rows = self.conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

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
        """
        if filter_hash is None:
            rows = self.conn.execute(
                """
                SELECT page_num, item_count, total_pages, total_count, request_body
                FROM list_pages
                WHERE category = ? AND subtype = ?
                """,
                (category, subtype),
            ).fetchall()
        else:
            rows = self.conn.execute(
                """
                SELECT page_num, item_count, total_pages, total_count, request_body
                FROM list_pages
                WHERE category = ? AND subtype = ? AND filter_hash = ?
                """,
                (category, subtype, filter_hash),
            ).fetchall()
        best: ListProgress | None = None
        for row in rows:
            page = int(row["page_num"] or 0)
            if page <= 0:
                continue
            items = max(int(row["item_count"] or 0), 0)
            size = _page_size_from_request_body(str(row["request_body"] or ""))
            if size <= 0:
                # 老记录没有请求体时，整页的 item_count 等同于页大小
                size = items
            if size <= 0:
                continue
            covered = (page - 1) * size + items
            total_pages = int(row["total_pages"]) if row["total_pages"] else None
            total_count = int(row["total_count"]) if row["total_count"] else None
            if total_pages is None and total_count and size > 0:
                total_pages = math.ceil(total_count / size)
            if best is None or covered > best.covered:
                best = ListProgress(
                    last_page=page,
                    page_size=size,
                    covered=covered,
                    total_pages=total_pages,
                    total_count=total_count,
                )
        return best

    def count_details_progress(
        self, pairs: list[tuple[str, str]]
    ) -> tuple[int, int]:
        """统计指定 (category, subtype) 集合的 (已采详情数, 待采详情数)。"""
        if not pairs:
            return 0, 0
        clauses = " OR ".join("(category = ? AND subtype = ?)" for _ in pairs)
        params: list[Any] = []
        for cat, sub in pairs:
            params.extend([cat, sub])
        row = self.conn.execute(
            f"""
            SELECT
                COALESCE(SUM(CASE WHEN detail_fetched = 1 THEN 1 ELSE 0 END), 0) AS done_cnt,
                COALESCE(SUM(CASE WHEN detail_fetched = 0 THEN 1 ELSE 0 END), 0) AS pending_cnt
            FROM announcements
            WHERE {clauses}
            """,
            params,
        ).fetchone()
        return int(row["done_cnt"]), int(row["pending_cnt"])

    def get_latest_list_progress(
        self, category: str, subtype: str
    ) -> ListProgress | None:
        """按最近一次采集使用的页大小汇总当前栏目最大页进度（用于状态看板展示）。"""
        rows = self.conn.execute(
            """
            SELECT page_num, item_count, total_pages, total_count, request_body
            FROM list_pages
            WHERE category = ? AND subtype = ?
            ORDER BY captured_at DESC, rowid DESC
            """,
            (category, subtype),
        ).fetchall()
        active_size = 0
        best: ListProgress | None = None
        for row in rows:
            page = int(row["page_num"] or 0)
            if page <= 0:
                continue
            items = max(int(row["item_count"] or 0), 0)
            size = _page_size_from_request_body(str(row["request_body"] or "")) or items
            if size <= 0:
                continue
            if active_size == 0:
                active_size = size
            if size != active_size:
                continue
            covered = (page - 1) * size + items
            total_pages = int(row["total_pages"]) if row["total_pages"] else None
            total_count = int(row["total_count"]) if row["total_count"] else None
            if total_pages is None and total_count and size > 0:
                total_pages = math.ceil(total_count / size)
            if best is None or page > best.last_page:
                best = ListProgress(
                    last_page=page,
                    page_size=size,
                    covered=covered,
                    total_pages=total_pages,
                    total_count=total_count,
                )
        return best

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
                    SELECT MAX(lp.total_count)
                    FROM list_pages lp
                    WHERE lp.category = a.category AND lp.subtype = a.subtype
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
            result.append(item)
        return result
