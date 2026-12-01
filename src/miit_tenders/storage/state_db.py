"""SQLite 采集状态库：UUID 去重、分页进度记录与断点续传。"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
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
    detail_claim_owner TEXT DEFAULT '',
    detail_claim_until REAL DEFAULT 0,
    detail_skipped_reason TEXT DEFAULT '',
    detail_skipped_at TEXT DEFAULT '',
    detail_fail_count INTEGER NOT NULL DEFAULT 0,
    detail_next_retry_at REAL NOT NULL DEFAULT 0,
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

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA busy_timeout=30000;")
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.executescript(SCHEMA_SQL)
        self._migrate_schema()
        self.conn.commit()

    def _migrate_schema(self) -> None:
        columns = {
            str(row["name"]) for row in self.conn.execute("PRAGMA table_info(announcements)")
        }
        for name, ddl in self._MIGRATION_COLUMNS:
            if name not in columns:
                self.conn.execute(f"ALTER TABLE announcements ADD COLUMN {name} {ddl}")
        # 索引必须在补列之后建，否则老库会因为没有该列而失败
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_announcements_claim "
            "ON announcements (detail_fetched, detail_claim_until)"
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_announcements_claim_order "
            "ON announcements (detail_fetched, detail_skipped_reason, publish_date DESC, first_seen_at ASC, uuid ASC) "
            "WHERE detail_fetched = 0 AND detail_skipped_reason = ''"
        )
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_announcements_claim_pair "
            "ON announcements (category, subtype, detail_fetched, detail_skipped_reason, "
            "publish_date DESC, first_seen_at ASC, uuid ASC) "
            "WHERE detail_fetched = 0 AND detail_skipped_reason = ''"
        )
        # 首次升级：把已有 list_pages 回填到按 (page_size, page_num) 分键的覆盖表，
        # 避免后续大页翻页覆盖历史小页记录导致断点回退。
        has_cov = self.conn.execute("SELECT 1 FROM list_page_coverage LIMIT 1").fetchone()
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
                    size = _page_size_from_request_body(str(row["request_body"] or "")) or items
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
                    detail_claim_owner = '',
                    detail_claim_until = 0,
                    detail_skipped_reason = '',
                    detail_skipped_at = '',
                    detail_fail_count = 0,
                    detail_next_retry_at = 0,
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
                       bid_package_id, detail_file_path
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
                uuids = [str(row["uuid"]) for row in rows]
                placeholders = ",".join("?" for _ in uuids)
                self.conn.execute(
                    f"""
                    UPDATE announcements
                    SET detail_claim_owner = ?, detail_claim_until = ?
                    WHERE uuid IN ({placeholders}) AND detail_fetched = 0
                    """,
                    [owner, deadline, *uuids],
                )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return [dict(row) for row in rows]

    def renew_detail_claims(
        self, owner: str, uuids: list[str], lease_seconds: float = 300.0
    ) -> int:
        """续租：长耗时批次进行中防止任务被别的进程抢走。"""
        if not owner or not uuids:
            return 0
        placeholders = ",".join("?" for _ in uuids)
        cur = self.conn.execute(
            f"""
            UPDATE announcements SET detail_claim_until = ?
            WHERE detail_claim_owner = ? AND uuid IN ({placeholders})
            """,
            [time.time() + max(0.0, float(lease_seconds)), owner, *uuids],
        )
        self.conn.commit()
        return cur.rowcount or 0

    def release_detail_claims(self, owner: str, uuids: list[str] | None = None) -> int:
        """释放领取（正常退出、请求失败或 Ctrl+C 时调用）。"""
        if not owner:
            return 0
        if uuids:
            placeholders = ",".join("?" for _ in uuids)
            cur = self.conn.execute(
                f"""
                UPDATE announcements
                SET detail_claim_owner = '', detail_claim_until = 0
                WHERE detail_claim_owner = ? AND uuid IN ({placeholders})
                """,
                [owner, *uuids],
            )
        else:
            cur = self.conn.execute(
                """
                UPDATE announcements
                SET detail_claim_owner = '', detail_claim_until = 0
                WHERE detail_claim_owner = ?
                """,
                [owner],
            )
        self.conn.commit()
        return cur.rowcount or 0

    def record_detail_failure(
        self,
        owner: str,
        uuid: str,
        reason: str,
        *,
        max_failures: int = 5,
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
            row = self.conn.execute(
                "SELECT detail_fail_count FROM announcements WHERE uuid = ?",
                [uuid],
            ).fetchone()
            if row is None:
                self.conn.rollback()
                return 0, False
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
                    WHERE uuid = ?
                    """,
                    [new_count, skip_msg[:200], now_iso, owner, owner, now_iso, uuid],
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
                WHERE uuid = ?
                """,
                [new_count, next_retry_at, owner, owner, now_iso, uuid],
            )
            self.conn.commit()
            return new_count, False
        except Exception:
            self.conn.rollback()
            raise

    def mark_detail_skipped(self, uuid: str, reason: str) -> None:
        """永久跳过某条公告（如服务端 5MB 上限），避免每次运行重复下载。"""
        self.conn.execute(
            """
            UPDATE announcements
            SET detail_skipped_reason = ?, detail_skipped_at = ?,
                detail_claim_owner = '', detail_claim_until = 0, updated_at = ?
            WHERE uuid = ?
            """,
            [reason[:200], utc_now_iso(), utc_now_iso(), uuid],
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
        reset = 0
        for row in self.conn.execute(
            f"""
            SELECT uuid, detail_file_path FROM announcements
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
            self.conn.execute(
                """
                UPDATE announcements
                SET detail_fetched = 0, detail_fetched_at = '', detail_file_path = '',
                    updated_at = ?
                WHERE uuid = ?
                """,
                [now, row["uuid"]],
            )
            reset += 1

        absorbed = 0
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
            try:
                stored = str(path.relative_to(root))
            except ValueError:
                stored = str(path)
            self.conn.execute(
                """
                UPDATE announcements
                SET detail_fetched = 1, detail_fetched_at = ?, detail_file_path = ?,
                    detail_claim_owner = '', detail_claim_until = 0, updated_at = ?
                WHERE uuid = ?
                """,
                [now, stored, now, row["uuid"]],
            )
            absorbed += 1

        self.conn.commit()
        return {"reset_missing_file": reset, "absorbed_existing_file": absorbed}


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

        return max((prog for _s, _e, _ts, prog in entries), key=lambda p: (p.covered, p.page_size))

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

    def get_latest_list_progress(
        self, category: str, subtype: str
    ) -> ListProgress | None:
        """按最近一次采集使用的页大小汇总当前栏目最大页进度（用于状态看板展示）。"""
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
        best: ListProgress | None = None
        for row in rows:
            page = int(row["page_num"] or 0)
            if page <= 0:
                continue
            items = max(int(row["item_count"] or 0), 0)
            size = int(row["page_size"] or 0) or items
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
