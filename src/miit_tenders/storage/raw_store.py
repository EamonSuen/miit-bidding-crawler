"""原始数据只增不改落盘层（列表 JSONL + 详情分片 JSON + 字典快照）。"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any, Iterator

from miit_tenders.models import RawDetailRecord, utc_now_iso


def _safe_filename(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name.strip())
    return cleaned or "unknown"


class RawStore:
    """负责把接口原始响应原样落盘，供后续多次清洗迭代而不必重复采集。"""

    def __init__(self, raw_dir: Path) -> None:
        self.raw_dir = raw_dir
        self.lists_dir = raw_dir / "lists"
        self.details_dir = raw_dir / "details"
        self.dicts_dir = raw_dir / "dictionaries"
        for directory in (self.lists_dir, self.details_dir, self.dicts_dir):
            directory.mkdir(parents=True, exist_ok=True)

    def append_list_page(
        self,
        *,
        category: str,
        subtype: str,
        request_url: str,
        request_body: Any,
        page_num: int | None,
        total_count: int | None,
        total_pages: int | None,
        response_json: dict[str, Any],
    ) -> Path:
        target_dir = self.lists_dir / _safe_filename(category) / _safe_filename(subtype)
        target_dir.mkdir(parents=True, exist_ok=True)
        out_path = target_dir / "pages.jsonl"
        envelope = {
            "captured_at": utc_now_iso(),
            "category": category,
            "subtype": subtype,
            "page_num": page_num,
            "total_count": total_count,
            "total_pages": total_pages,
            "request_url": request_url,
            "request_body": request_body,
            "response_json": response_json,
        }
        line = json.dumps(envelope, ensure_ascii=False)
        with out_path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        return out_path

    def detail_path_for(self, category: str, subtype: str, uuid: str) -> Path:
        safe_uuid = _safe_filename(uuid)
        shard = safe_uuid[:2] if len(safe_uuid) >= 2 else "00"
        return (
            self.details_dir
            / _safe_filename(category)
            / _safe_filename(subtype)
            / shard
            / f"{safe_uuid}.json"
        )

    def save_detail(self, record: RawDetailRecord) -> Path:
        out_path = self.detail_path_for(record.category, record.subtype, record.uuid)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = out_path.with_name(f"{out_path.name}.{os.getpid()}.tmp")
        payload = json.dumps(record.to_dict(), ensure_ascii=False, indent=2)
        tmp_path.write_text(payload, encoding="utf-8")
        os.replace(tmp_path, out_path)
        return out_path

    def save_dictionary(self, name: str, source_url: str, payload: Any) -> Path:
        out_path = self.dicts_dir / f"{_safe_filename(name)}.json"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = out_path.with_name(f"{out_path.name}.{os.getpid()}.tmp")
        envelope = {
            "captured_at": utc_now_iso(),
            "source_url": source_url,
            "payload": payload,
        }
        tmp_path.write_text(json.dumps(envelope, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp_path, out_path)
        return out_path

    def iter_detail_files(
        self,
        category: str | None = None,
        subtype: str | None = None,
    ) -> Iterator[Path]:
        if category and subtype:
            base = self.details_dir / _safe_filename(category) / _safe_filename(subtype)
        elif category:
            base = self.details_dir / _safe_filename(category)
        else:
            base = self.details_dir
        if not base.exists():
            return
        for path in sorted(base.rglob("*.json")):
            if path.name.endswith(".tmp"):
                continue
            yield path

    def load_detail(self, path: Path) -> RawDetailRecord:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return RawDetailRecord(
            uuid=str(raw.get("uuid", "")),
            category=str(raw.get("category", "")),
            subtype=str(raw.get("subtype", "")),
            title=str(raw.get("title", "")),
            publish_date=str(raw.get("publish_date", "")),
            bid_id=str(raw.get("bid_id", "")),
            bid_package_id=str(raw.get("bid_package_id", "")),
            source_url=str(raw.get("source_url", "")),
            page_url=str(raw.get("page_url", "")),
            publicity_desc=str(raw.get("publicity_desc", "")),
            html_content=str(raw.get("html_content", "")),
            dom_fallback_html=str(raw.get("dom_fallback_html", "")),
            related_announcements=list(raw.get("related_announcements", []) or []),
            attachments=list(raw.get("attachments", []) or []),
            captured_at=str(raw.get("captured_at", "")),
            raw_json=dict(raw.get("raw_json", {}) or {}),
        )
