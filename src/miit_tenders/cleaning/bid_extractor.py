"""招标信息结构化提取器（支持招标公告 / 资格预审公告 / 招标终止公告）。"""

from __future__ import annotations

import json
import re

from miit_tenders.models import (
    AttachmentRecord,
    RawDetailRecord,
    RelatedAnnouncementRecord,
    StructuredAnnouncement,
)

from .award_extractor import _extract_related_and_attachments, _match_field
from .html_parser import parse_announcement_html
from .normalizers import (
    clean_text,
    detect_operator_group,
    normalize_date,
    normalize_datetime,
    parse_date_range,
    parse_money_to_yuan,
)
from .region_resolver import get_default_region_resolver

BID_SUBTYPE_LABELS = {
    "bid_bulletin": "招标公告",
    "prequalification": "资格预审公告",
    "termination": "招标终止公告",
}

PROJECT_CODE_RE = re.compile(
    r"(?:项目编号|招标编号|采购编号|项目代码)\s*[：:]\s*([A-Za-z0-9\-_/]+)"
)


def extract_bid_announcement(
    record: RawDetailRecord, *, raw_detail_path: str = ""
) -> tuple[
    StructuredAnnouncement,
    list[RelatedAnnouncementRecord],
    list[AttachmentRecord],
]:
    """将一条原始招标类公告清洗为结构化主表 + 关联与附件记录。"""
    html = record.html_content or record.dom_fallback_html
    doc = parse_announcement_html(html)
    text = doc.plain_text
    warnings: list[str] = []

    if not text:
        warnings.append("empty_html_body")

    title = clean_text(record.title)
    if not title and doc.lines:
        title = doc.lines[0][:120]

    project_name = _match_field(text, [r"(?:项目名称|工程名称)[：:]\s*([^\n]+)"])
    if not project_name and title:
        project_name = re.sub(
            r"(?:招标公告|资格预审公告|招标终止公告|终止公告)$", "", title
        ).strip(" _-—")

    code_m = PROJECT_CODE_RE.search(text)
    project_code = clean_text(code_m.group(1)) if code_m else ""

    tenderee = _match_field(
        text,
        [
            r"(?:^|\n)\s*招\s*标\s*人[：:]\s*([^\n]+)",
            r"采\s*购\s*人[：:]\s*([^\n]+)",
        ],
    )
    agency = _match_field(
        text,
        [
            r"(?:^|\n)\s*招标代理机构[：:]\s*([^\n]+)",
            r"采购代理机构[：:]\s*([^\n]+)",
        ],
    )
    supervisor = _match_field(
        text,
        [
            r"行政监督部门(?:及联系方式)?[：:]\s*([^\n]+)",
            r"监督部门[：:]\s*([^\n]+)",
        ],
    )

    # 招标方式
    probe = f"{title} {text[:600]}"
    if "邀请招标" in probe:
        bid_method = "邀请招标"
    elif "资格预审" in probe:
        bid_method = "资格预审"
    elif "公开招标" in probe:
        bid_method = "公开招标"
    else:
        bid_method = "其他"

    # 预算 / 估算规模 / 最高投标限价
    budget_line = _match_field(
        text,
        [
            r"((?:项目预算|预算金额|估算金额|采购规模|投资估算|最高投标限价|最高限价)[^。\n]{0,80})"
        ],
    )
    budget_yuan, budget_raw = parse_money_to_yuan(budget_line)
    if budget_yuan is None:
        m = re.search(
            r"(?:预算|估算|最高(?:投标)?限价|采购规模)[^\n。]{0,40}?([0-9,，.]+(?:\s*(?:亿元|亿|万元|万|元)))",
            text,
        )
        if m:
            budget_yuan, budget_raw = parse_money_to_yuan(m.group(1))

    # 招标文件获取时间
    doc_line = _match_field(
        text,
        [
            r"(?:招标文件|资格预审文件)?获取时间[：:]?\s*([^\n。]+)",
            r"发售时间[：:]?\s*([^\n。]+)",
        ],
    )
    doc_start, doc_end = parse_date_range(doc_line)

    # 投标截止时间与开标时间
    deadline_line = _match_field(
        text,
        [
            r"(?:投标文件递交|递交投标文件|投标)截止时间[：:为\s]*([^\n。]+)",
            r"申请文件递交截止时间[：:为\s]*([^\n。]+)",
        ],
    )
    bid_deadline = normalize_datetime(deadline_line)

    opening_line = _match_field(
        text,
        [r"开标时间[：:为\s]*([^\n。]+)"],
    )
    bid_opening_time = normalize_datetime(opening_line) or (
        bid_deadline if "开标时间同投标截止时间" in text or "同一时间" in opening_line else ""
    )

    sign_date = ""
    for tail_line in reversed(doc.lines[-6:]):
        dt = normalize_date(tail_line)
        if dt:
            sign_date = dt
            break

    publish_date = normalize_date(record.publish_date) or sign_date

    if not tenderee and text:
        warnings.append("missing_tenderee")

    operator_group = detect_operator_group(tenderee, title, project_name, text[:300])
    region = get_default_region_resolver().resolve(
        title=title,
        project_name=project_name,
        tenderee=tenderee,
        supervisor=supervisor,
        plain_text=text,
    )

    main_rec = StructuredAnnouncement(
        uuid=record.uuid,
        category="bid",
        subtype=record.subtype,
        subtype_label=BID_SUBTYPE_LABELS.get(record.subtype, record.subtype),
        bid_id=record.bid_id,
        bid_package_id=record.bid_package_id,
        title=title,
        publish_date=publish_date,
        sign_date=sign_date,
        project_name=project_name,
        project_code=project_code,
        operator_group=operator_group,
        province=region.province,
        province_code=region.province_code,
        city=region.city,
        city_code=region.city_code,
        county=region.county,
        county_code=region.county_code,
        adcode=region.adcode,
        region_level=region.region_level,
        region_match_source=region.match_source,
        tenderee=tenderee,
        agency=agency,
        supervisor=supervisor,
        bid_method=bid_method,
        budget_amount_yuan=budget_yuan,
        budget_raw=budget_raw,
        doc_acquire_start=doc_start,
        doc_acquire_end=doc_end,
        bid_deadline=bid_deadline,
        bid_opening_time=bid_opening_time,
        detail_url=record.source_url,
        raw_detail_path=raw_detail_path,
        plain_text_length=len(text),
        full_text=text,
        plain_text_preview=text[:400],
        parse_warnings=json.dumps(warnings, ensure_ascii=False),
    )

    related, attachments = _extract_related_and_attachments(record, doc)
    return main_rec, related, attachments
