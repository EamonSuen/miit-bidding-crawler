"""采集原始数据与清洗后结构化数据模型定义。"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


@dataclass
class RawListItem:
    uuid: str
    category: str
    subtype: str
    title: str
    publish_date: str = ""
    bid_id: str = ""
    bid_package_id: str = ""
    source_url: str = ""
    page_num: int | None = None
    captured_at: str = field(default_factory=utc_now_iso)
    raw_json: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RawDetailRecord:
    uuid: str
    category: str
    subtype: str
    title: str = ""
    publish_date: str = ""
    bid_id: str = ""
    bid_package_id: str = ""
    source_url: str = ""
    page_url: str = ""
    publicity_desc: str = ""
    html_content: str = ""
    dom_fallback_html: str = ""
    related_announcements: list[dict[str, Any]] = field(default_factory=list)
    attachments: list[dict[str, Any]] = field(default_factory=list)
    captured_at: str = field(default_factory=utc_now_iso)
    raw_json: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class StructuredAnnouncement:
    uuid: str
    category: str
    subtype: str
    subtype_label: str = ""
    bid_id: str = ""
    bid_package_id: str = ""
    title: str = ""
    publish_date: str = ""
    sign_date: str = ""
    project_name: str = ""
    project_code: str = ""
    operator_group: str = ""
    province: str = ""
    province_code: str = ""
    city: str = ""
    city_code: str = ""
    county: str = ""
    county_code: str = ""
    adcode: str = ""
    region_level: str = ""
    region_match_source: str = ""
    tenderee: str = ""
    agency: str = ""
    supervisor: str = ""
    # 中标类汇总字段
    publicity_start_date: str = ""
    publicity_end_date: str = ""
    candidate_count: int = 0
    first_candidate_name: str = ""
    first_candidate_amount_excl_tax_yuan: float | None = None
    first_candidate_amount_incl_tax_yuan: float | None = None
    objection_contact: str = ""
    objection_phone: str = ""
    objection_email: str = ""
    # 招标类汇总字段
    bid_method: str = ""
    budget_amount_yuan: float | None = None
    budget_raw: str = ""
    doc_acquire_start: str = ""
    doc_acquire_end: str = ""
    bid_deadline: str = ""
    bid_opening_time: str = ""
    # 溯源与全文质量字段
    detail_url: str = ""
    raw_detail_path: str = ""
    plain_text_length: int = 0
    full_text: str = ""
    plain_text_preview: str = ""
    parse_warnings: str = "[]"
    cleaned_at: str = field(default_factory=utc_now_iso)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class AwardCandidateRecord:
    announcement_uuid: str
    subtype: str
    lot_name: str = ""
    rank: int | None = None
    candidate_name: str = ""
    bid_amount_excl_tax_yuan: float | None = None
    bid_amount_excl_tax_raw: str = ""
    tax_rate: str = ""
    tax_amount_yuan: float | None = None
    bid_amount_incl_tax_yuan: float | None = None
    bid_amount_incl_tax_raw: str = ""
    discount_rate: str = ""
    share_ratio: str = ""
    contract_amount_yuan: float | None = None
    contract_amount_raw: str = ""
    quality: str = ""
    delivery_period: str = ""
    evaluation_status: str = ""
    project_manager: str = ""
    qualification: str = ""
    raw_block: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RelatedAnnouncementRecord:
    source_uuid: str
    related_uuid: str = ""
    related_type: str = ""
    related_title: str = ""
    related_publish_date: str = ""
    bid_id: str = ""
    bid_package_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class AttachmentRecord:
    announcement_uuid: str
    file_name: str = ""
    file_url: str = ""
    file_size: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
