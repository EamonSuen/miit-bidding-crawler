"""中标信息结构化提取器（支持中标候选人公示 / 中标结果公示 / 中标业绩公示）。"""

from __future__ import annotations

import json
import re
from typing import Any

from miit_tenders.models import (
    AttachmentRecord,
    AwardCandidateRecord,
    RawDetailRecord,
    RelatedAnnouncementRecord,
    StructuredAnnouncement,
)

from .html_parser import ParsedHtmlDocument, parse_announcement_html
from .normalizers import (
    clean_text,
    detect_operator_group,
    normalize_date,
    parse_chinese_rank,
    parse_date_range,
    parse_money_to_yuan,
    parse_percentage,
)
from .region_resolver import get_default_region_resolver

SUBTYPE_LABELS = {
    "candidate_publicity": "中标候选人公示",
    "result_publicity": "中标结果公示",
    "performance_publicity": "中标业绩公示",
}

PROJECT_CODE_RE = re.compile(
    r"(?:项目编号|招标编号|采购编号|项目代码|标段编号)\s*[：:]\s*([A-Za-z0-9\-_/]+)"
)
LOT_HEADER_RE = re.compile(
    r"(?:^|\n)\s*(?:[（(]?[一二三四五六七八九十0-9]+[）)、.]\s*)?"
    r"((?:标段|标包|包件|分包)\s*[0-9一二三四五六七八九十A-Za-z]+[^\n]{0,60})"
)

CANDIDATE_HEADER_RE = re.compile(
    r"(?:^|\n)\s*(?:[0-9]+[、.．]\s*|[（(][0-9一二三四五六七八九十]+[）)]\s*)?"
    r"(?:第\s*([一二三四五六七八九十0-9]+)\s*(?:名\s*)?(?:中标候选人|中标人)"
    r"|中标候选人(?:排序)?第\s*([一二三四五六七八九十0-9]+)\s*名?"
    r"|中标人\s*([0-9一二三四五六七八九十]+)"
    r"|第\s*([一二三四五六七八九十0-9]+)\s*名(?=\s*[：:]|\s+))"
    r"[：:：\s]*([^\n]*)"
)

SHARE_ALLOC_RE = re.compile(
    r"第\s*([一二三四五六七八九十0-9]+)\s*(?:名)?(?:中标候选人|中标人)[^。\n；;]*?"
    r"(?:份额|中标比例|中标份额)\s*(?:为|：|:)?\s*([0-9]+(?:\.[0-9]+)?\s*[%％])"
    r"(?:[^。\n；;]*?(?:拟签订合同金额|合同金额|中标金额|含税金额)[^0-9￥¥]*([0-9,，.]+(?:\s*(?:亿元|亿|万元|万|元))))?"
)


def _match_field(text: str, patterns: list[str]) -> str:
    for pat in patterns:
        m = re.search(pat, text, re.MULTILINE)
        if m:
            raw_val = m.group(1) if m.lastindex else m.group(0)
            val = clean_text(raw_val)
            val = re.sub(r"[。；;，,]+$", "", val).strip()
            if val:
                return val
    return ""


_AMOUNT_PATTERN = (
    r"(?:人民币|RMB|￥|¥)?\s*"
    r"(?:[0-9]{1,3}(?:[,，][0-9]{3})+|[0-9]+)(?:\.[0-9]+)?\s*"
    r"(?:亿元|亿|万元|万|千元|元)"
)


def _extract_quote_details(block: str) -> dict[str, Any]:
    """从单个候选人段落中拆分不含税报价、税率、税额、含税报价和折扣。"""
    result: dict[str, Any] = {
        "excl_yuan": None,
        "excl_raw": "",
        "tax_rate": "",
        "tax_yuan": None,
        "incl_yuan": None,
        "incl_raw": "",
        "discount": "",
    }

    # 不含增值税报价（兼容“不含税”“不含增值税”“未含税”）
    excl_m = re.search(
        rf"(?:不含(?:增值)?税|未含税)(?:总)?(?:投标)?(?:报价|金额|总价|价)[：:为\s]*({_AMOUNT_PATTERN})",
        block,
    )
    if excl_m:
        amt, raw = parse_money_to_yuan(excl_m.group(1))
        result["excl_yuan"], result["excl_raw"] = amt, raw or clean_text(excl_m.group(1))

    # 含增值税报价
    incl_m = re.search(
        rf"(?<![不未])含(?:增值)?税(?:总)?(?:投标)?(?:报价|金额|总价|价)[：:为\s]*({_AMOUNT_PATTERN})",
        block,
    )
    if incl_m:
        amt, raw = parse_money_to_yuan(incl_m.group(1))
        result["incl_yuan"], result["incl_raw"] = amt, raw or clean_text(incl_m.group(1))

    # 若金额后附带“（不含税）/（含税）”或仅写通用“投标报价/投标总价/中标金额”
    if result["incl_yuan"] is None and result["excl_yuan"] is None:
        gen_m = re.search(
            r"(?:投标报价|投标总价|中标金额|中标价|报价|总价)[：:为\s]*([^\n；;]+)", block
        )
        if gen_m:
            seg = gen_m.group(1)
            amt, raw = parse_money_to_yuan(seg)
            if amt is not None:
                if any(k in seg for k in ("不含税", "不含增值税", "未含税")):
                    result["excl_yuan"], result["excl_raw"] = amt, raw
                else:
                    result["incl_yuan"], result["incl_raw"] = amt, raw

    # 税率与税额
    tax_rate_m = re.search(r"税率[：:为\s]*([0-9]+(?:\.[0-9]+)?\s*[%％])", block)
    if tax_rate_m:
        result["tax_rate"] = parse_percentage(tax_rate_m.group(1))

    tax_amt_m = re.search(rf"(?:增值)?税额[：:为\s]*({_AMOUNT_PATTERN})", block)
    if tax_amt_m:
        tax_yuan, _ = parse_money_to_yuan(tax_amt_m.group(1))
        result["tax_yuan"] = tax_yuan

    # 折扣/下浮率（兼容“投标报价（折扣系数）：84%”“折扣（非OFF）：98.00%”“投标折扣：93%”）
    disc_m = re.search(
        r"(?:投标折扣|报价折扣|折扣系数|整体综合折扣|下浮率|优惠率|折扣)(?:[（(][^）)\n]{1,12}[）)])?[：:为\s]*([0-9]+(?:\.[0-9]+)?\s*(?:[%％]|折))",
        block,
    )
    if disc_m:
        result["discount"] = clean_text(disc_m.group(1))

    return result


def _extract_candidates_from_paragraphs(
    record: RawDetailRecord, plain_text: str
) -> list[AwardCandidateRecord]:
    matches = list(CANDIDATE_HEADER_RE.finditer(plain_text))
    if not matches:
        return []

    candidates: list[AwardCandidateRecord] = []
    for idx, match in enumerate(matches):
        rank_token = (
            match.group(1) or match.group(2) or match.group(3) or match.group(4) or ""
        )
        rank = parse_chinese_rank(rank_token)
        inline_rest = clean_text(match.group(5))

        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(plain_text)
        # 在遇到“公示期/异议/提出异议/联系方式/招标人”等公共尾部段落前截断
        tail_cut = re.search(
            r"\n\s*(?:[0-9]+[、.．]\s*)?(?:公示期|提出异议|异议|联系方式|行政监督|招标人[：:]|发布媒介)",
            plain_text[start:end],
        )
        if tail_cut:
            end = start + tail_cut.start()

        block = clean_text(inline_rest + "\n" + plain_text[start:end])

        # 单位名称
        name = _match_field(
            block,
            [
                r"(?:[（(][0-9]+[）)]\s*)?(?:单位名称|中标候选人名称|中标人名称|供应商名称|候选人名称)[：:]\s*([^\n；;]+)",
            ],
        )
        if not name and inline_rest and not re.match(r"^[（(]?[0-9]+[）)]", inline_rest):
            name = re.sub(r"[；;。，,].*$", "", inline_rest).strip()

        quote = _extract_quote_details(block)
        quality = _match_field(block, [r"(?:[（(][0-9]+[）)]\s*)?质量(?:标准|要求)?[：:]\s*([^\n]+)"])
        delivery = _match_field(
            block,
            [r"(?:[（(][0-9]+[）)]\s*)?(?:交货[（(]?工期[）)]?期限|工期|交货期|服务期)[：:]\s*([^\n]+)"],
        )
        evaluation = _match_field(
            block, [r"(?:[（(][0-9]+[）)]\s*)?评标情况[：:]\s*([^\n]+)"]
        )
        pm = _match_field(
            block,
            [
                r"(?:[（(][0-9]+[）)]\s*)?项目经理(?:姓名及其相关证书名称和编号|姓名及证书|姓名)?[：:]\s*([^\n]+)"
            ],
        )
        qual = _match_field(
            block,
            [r"(?:[（(][0-9]+[）)]\s*)?(?:响应招标文件要求的资格能力条件|资格能力条件)[：:]\s*([^\n]+)"],
        )

        # 查找前方最近的标段标题
        lot_name = ""
        prefix_slice = plain_text[max(0, match.start() - 300) : match.start()]
        lot_matches = list(LOT_HEADER_RE.finditer(prefix_slice))
        if lot_matches:
            lot_name = clean_text(lot_matches[-1].group(1))

        if name or quote["incl_yuan"] is not None or quote["excl_yuan"] is not None:
            candidates.append(
                AwardCandidateRecord(
                    announcement_uuid=record.uuid,
                    subtype=record.subtype,
                    lot_name=lot_name,
                    rank=rank,
                    candidate_name=name,
                    bid_amount_excl_tax_yuan=quote["excl_yuan"],
                    bid_amount_excl_tax_raw=quote["excl_raw"],
                    tax_rate=quote["tax_rate"],
                    tax_amount_yuan=quote["tax_yuan"],
                    bid_amount_incl_tax_yuan=quote["incl_yuan"],
                    bid_amount_incl_tax_raw=quote["incl_raw"],
                    discount_rate=quote["discount"],
                    quality=quality,
                    delivery_period=delivery,
                    evaluation_status=evaluation,
                    project_manager=pm,
                    qualification=qual,
                    raw_block=block[:1500],
                )
            )

    # 补充解析正文中的中标份额分配段落（例如：第一中标人份额 60%，拟签订合同金额...）
    for m in SHARE_ALLOC_RE.finditer(plain_text):
        rank_num = parse_chinese_rank(m.group(1))
        share = parse_percentage(m.group(2))
        contract_yuan, contract_raw = parse_money_to_yuan(m.group(3) or "")
        for cand in candidates:
            if cand.rank == rank_num:
                if share and not cand.share_ratio:
                    cand.share_ratio = share
                if contract_yuan is not None and cand.contract_amount_yuan is None:
                    cand.contract_amount_yuan = contract_yuan
                    cand.contract_amount_raw = contract_raw

    return candidates


def _fuse_with_official_other_infos(
    record: RawDetailRecord,
    candidates: list[AwardCandidateRecord],
    plain_text: str,
) -> list[AwardCandidateRecord]:
    """融合工信部接口原生结构化数组 raw_json.data.otherInfos（含官方标包号、名次与候选人名称）。"""
    data = (record.raw_json or {}).get("data")
    if not isinstance(data, dict):
        return candidates
    other_infos = data.get("otherInfos")
    if not isinstance(other_infos, list) or not other_infos:
        return candidates

    official_rows: list[dict[str, Any]] = [
        x for x in other_infos if isinstance(x, dict) and str(x.get("bidderName") or "").strip()
    ]
    if not official_rows:
        return candidates

    # 若正文已提取出候选人，则补齐标包编号 packageNum 等元信息
    if candidates:
        for oi in official_rows:
            bname = clean_text(str(oi.get("bidderName") or ""))
            pkg = clean_text(str(oi.get("packageNum") or ""))
            note_rank = parse_chinese_rank(str(oi.get("note") or ""))
            for cand in candidates:
                same_name = bname and (bname in cand.candidate_name or cand.candidate_name in bname)
                same_rank = note_rank is not None and cand.rank == note_rank
                if same_name or (len(official_rows) == len(candidates) and same_rank):
                    if pkg and not cand.lot_name:
                        cand.lot_name = pkg
                    if not cand.candidate_name and bname:
                        cand.candidate_name = bname
        return candidates

    # 若正文排版特殊未提取出候选人，直接以官方 otherInfos 为主干，并在正文中就近提取报价/折扣/质量
    fused: list[AwardCandidateRecord] = []
    for idx, oi in enumerate(official_rows, start=1):
        bname = clean_text(str(oi.get("bidderName") or ""))
        pkg = clean_text(str(oi.get("packageNum") or ""))
        rank = parse_chinese_rank(str(oi.get("note") or "")) or idx

        # 在正文定位该公司名称附近的片段来提取报价和工期
        pos = plain_text.find(bname)
        snippet = plain_text[pos : pos + 500] if pos >= 0 else plain_text[:600]
        quote = _extract_quote_details(snippet)
        quality = _match_field(snippet, [r"质量(?:标准|要求)?[：:]\s*([^\n；;]+)"])
        delivery = _match_field(
            snippet,
            [r"(?:计划工期|交货[（(]?工期[）)]?期限|工期|交货期|服务期|建设周期)[：:]\s*([^\n；;]+)"],
        )
        fused.append(
            AwardCandidateRecord(
                announcement_uuid=record.uuid,
                subtype=record.subtype,
                lot_name=pkg,
                rank=rank,
                candidate_name=bname,
                bid_amount_excl_tax_yuan=quote["excl_yuan"],
                bid_amount_excl_tax_raw=quote["excl_raw"],
                tax_rate=quote["tax_rate"],
                tax_amount_yuan=quote["tax_yuan"],
                bid_amount_incl_tax_yuan=quote["incl_yuan"],
                bid_amount_incl_tax_raw=quote["incl_raw"],
                discount_rate=quote["discount"],
                quality=quality,
                delivery_period=delivery,
                raw_block=snippet[:1200],
            )
        )
    return fused


def _extract_candidates_from_tables(
    record: RawDetailRecord, tables: list[list[list[str]]]
) -> list[AwardCandidateRecord]:
    """从 HTML 表格中提取中标候选人/中标人明细。"""
    results: list[AwardCandidateRecord] = []
    for grid in tables:
        if len(grid) < 2:
            continue
        header = [clean_text(c) for c in grid[0]]
        header_joined = " ".join(header)
        if not any(
            kw in header_joined
            for kw in ("候选人", "中标人", "中标单位", "投标人", "报价", "中标金额")
        ):
            continue

        col_map: dict[str, int] = {}
        for idx, col_name in enumerate(header):
            if "标段" in col_name or "标包" in col_name or "包件" in col_name:
                col_map.setdefault("lot", idx)
            elif any(k in col_name for k in ("名次", "排序", "排名", "序号")):
                col_map.setdefault("rank", idx)
            elif any(k in col_name for k in ("候选人", "中标人", "中标单位", "单位名称", "投标人")):
                col_map.setdefault("name", idx)
            elif "不含" in col_name and any(k in col_name for k in ("价", "金额")):
                col_map.setdefault("excl", idx)
            elif "含" in col_name and "不含" not in col_name and any(k in col_name for k in ("价", "金额")):
                col_map.setdefault("incl", idx)
            elif any(k in col_name for k in ("报价", "中标金额", "中标价", "合同金额")):
                col_map.setdefault("amount", idx)
            elif "税率" in col_name:
                col_map.setdefault("tax_rate", idx)
            elif "折扣" in col_name or "下浮" in col_name:
                col_map.setdefault("discount", idx)
            elif "份额" in col_name or "比例" in col_name:
                col_map.setdefault("share", idx)
            elif "质量" in col_name:
                col_map.setdefault("quality", idx)
            elif "工期" in col_name or "交货" in col_name:
                col_map.setdefault("delivery", idx)

        if "name" not in col_map:
            continue

        for row_idx, row in enumerate(grid[1:], start=1):
            def cell(key: str) -> str:
                pos = col_map.get(key)
                return clean_text(row[pos]) if pos is not None and pos < len(row) else ""

            name = cell("name")
            if not name or name in ("/", "-", "无", "空"):
                continue

            rank_raw = cell("rank")
            rank_m = re.search(r"([一二三四五六七八九十0-9]+)", rank_raw)
            rank = parse_chinese_rank(rank_m.group(1)) if rank_m else row_idx

            excl_yuan, excl_raw = parse_money_to_yuan(cell("excl"))
            incl_yuan, incl_raw = parse_money_to_yuan(cell("incl"))
            if excl_yuan is None and incl_yuan is None and cell("amount"):
                amt_header = header[col_map["amount"]]
                amt_val, amt_raw = parse_money_to_yuan(
                    cell("amount") if re.search(r"[万元亿]", cell("amount")) else f"{cell('amount')}{'万元' if '万' in amt_header else '元'}"
                )
                if "不含" in amt_header:
                    excl_yuan, excl_raw = amt_val, amt_raw
                else:
                    incl_yuan, incl_raw = amt_val, amt_raw

            results.append(
                AwardCandidateRecord(
                    announcement_uuid=record.uuid,
                    subtype=record.subtype,
                    lot_name=cell("lot"),
                    rank=rank,
                    candidate_name=name,
                    bid_amount_excl_tax_yuan=excl_yuan,
                    bid_amount_excl_tax_raw=excl_raw,
                    tax_rate=parse_percentage(cell("tax_rate")),
                    bid_amount_incl_tax_yuan=incl_yuan,
                    bid_amount_incl_tax_raw=incl_raw,
                    discount_rate=cell("discount"),
                    share_ratio=parse_percentage(cell("share")) or cell("share"),
                    quality=cell("quality"),
                    delivery_period=cell("delivery"),
                    raw_block=" | ".join(row),
                )
            )
    return results


def _extract_single_winner_fallback(
    record: RawDetailRecord, plain_text: str
) -> list[AwardCandidateRecord]:
    """针对简短的《中标结果公示》（仅列单个中标人）做兜底提取。"""
    winner = _match_field(
        plain_text,
        [
            r"(?:中标人|中标单位|中标供应商)(?:名称)?[：:]\s*([^\n；;。]+)",
        ],
    )
    if not winner:
        return []
    quote = _extract_quote_details(plain_text)
    return [
        AwardCandidateRecord(
            announcement_uuid=record.uuid,
            subtype=record.subtype,
            rank=1,
            candidate_name=winner,
            bid_amount_excl_tax_yuan=quote["excl_yuan"],
            bid_amount_excl_tax_raw=quote["excl_raw"],
            tax_rate=quote["tax_rate"],
            tax_amount_yuan=quote["tax_yuan"],
            bid_amount_incl_tax_yuan=quote["incl_yuan"],
            bid_amount_incl_tax_raw=quote["incl_raw"],
            discount_rate=quote["discount"],
            raw_block=plain_text[:800],
        )
    ]


def _extract_related_and_attachments(
    record: RawDetailRecord, doc: ParsedHtmlDocument
) -> tuple[list[RelatedAnnouncementRecord], list[AttachmentRecord]]:
    related: list[RelatedAnnouncementRecord] = []
    for item in record.related_announcements:
        if not isinstance(item, dict):
            continue
        related.append(
            RelatedAnnouncementRecord(
                source_uuid=record.uuid,
                related_uuid=str(item.get("uuid") or item.get("id") or "").strip(),
                related_type=str(
                    item.get("type")
                    or item.get("bulletinType")
                    or item.get("publicityType")
                    or item.get("typeName")
                    or ""
                ).strip(),
                related_title=str(
                    item.get("title")
                    or item.get("bulletinTitle")
                    or item.get("publicityTitle")
                    or item.get("name")
                    or ""
                ).strip(),
                related_publish_date=normalize_date(
                    str(
                        item.get("publishDate")
                        or item.get("issueTime")
                        or item.get("createTime")
                        or ""
                    )
                ),
                bid_id=str(item.get("bidId") or record.bid_id or "").strip(),
                bid_package_id=str(
                    item.get("bidPackageId") or record.bid_package_id or ""
                ).strip(),
            )
        )

    attachments: list[AttachmentRecord] = []
    seen_urls: set[str] = set()
    for att in record.attachments:
        if not isinstance(att, dict):
            continue
        url = str(att.get("fileUrl") or att.get("url") or att.get("path") or "").strip()
        name = str(att.get("fileName") or att.get("name") or "").strip()
        size = str(att.get("fileSize") or att.get("size") or "").strip()
        if url or name:
            seen_urls.add(url)
            attachments.append(
                AttachmentRecord(
                    announcement_uuid=record.uuid,
                    file_name=name,
                    file_url=url,
                    file_size=size,
                )
            )
    for link in doc.links:
        href = link["href"]
        if href not in seen_urls and any(
            ext in href.lower() for ext in (".pdf", ".doc", ".docx", ".xls", ".xlsx", ".zip", ".rar", "download")
        ):
            seen_urls.add(href)
            attachments.append(
                AttachmentRecord(
                    announcement_uuid=record.uuid,
                    file_name=link["label"],
                    file_url=href,
                )
            )
    return related, attachments


def extract_award_announcement(
    record: RawDetailRecord, *, raw_detail_path: str = ""
) -> tuple[
    StructuredAnnouncement,
    list[AwardCandidateRecord],
    list[RelatedAnnouncementRecord],
    list[AttachmentRecord],
]:
    """将一条原始中标类公告（JSON + HTML）清洗为主表 + 候选人明细表 + 关联与附件。"""
    html = record.html_content or record.dom_fallback_html
    doc = parse_announcement_html(html)
    text = doc.plain_text
    warnings: list[str] = []

    if not text:
        warnings.append("empty_html_body")

    title = clean_text(record.title)
    if not title and doc.lines:
        title = doc.lines[0][:120]

    # 项目名称与项目编号
    project_name = _match_field(
        text,
        [r"(?:项目名称|工程名称)[：:]\s*([^\n]+)"],
    )
    if not project_name and title:
        project_name = re.sub(
            r"(?:中标候选人公示|中标结果公示|中标业绩公示|中标公示)$", "", title
        ).strip(" _-—")

    code_m = PROJECT_CODE_RE.search(text)
    project_code = clean_text(code_m.group(1)) if code_m else ""

    # 招标人、招标代理机构、行政监督部门（兼容“招标人/招标代理机构：A/B”与“受XXX委托”）
    tenderee = ""
    agency = ""
    combined_ta = re.search(
        r"(?:^|\n)\s*招\s*标\s*人\s*[/／]\s*招标代理机构[：:]\s*([^\n/／]+)\s*[/／]\s*([^\n]+)",
        text,
        re.MULTILINE,
    )
    if combined_ta:
        tenderee = clean_text(combined_ta.group(1))
        agency = clean_text(combined_ta.group(2))

    if not tenderee:
        tenderee = _match_field(
            text,
            [
                r"(?:^|\n)\s*招\s*标\s*人(?:名称)?[：:]\s*([^\n]+)",
                r"(?:^|\n)\s*采\s*购\s*人(?:名称)?[：:]\s*([^\n]+)",
                r"受([^\n，,。；;“\"（(]{3,45}?)(?:的)?委托",
            ],
        )
    if not tenderee and title:
        title_t = re.match(
            r"^(?:20[0-3][0-9](?:[-—至]20[0-3][0-9])?年?)?"
            r"([^\s_—-]{3,35}?(?:分公司|有限公司|股份有限公司|公司|事业部|事业群|研究院))",
            title,
        )
        if title_t:
            tenderee = clean_text(title_t.group(1))

    if not agency:
        agency = _match_field(
            text,
            [
                r"(?:^|\n)\s*招标代理机构[：:]\s*([^\n]+)",
                r"(?:^|\n)\s*采购代理机构[：:]\s*([^\n]+)",
            ],
        )
    supervisor = _match_field(
        text,
        [
            r"行政监督部门(?:及联系方式)?[：:]\s*([^\n]+)",
            r"监督部门[：:]\s*([^\n]+)",
        ],
    )

    # 公示期（正文优先，接口 delDate / extend2 兜底）
    pub_period_line = _match_field(
        text,
        [
            r"公示期(?:为|限)?[：:]?\s*([^\n。]+)",
            r"公示时间[：:]?\s*([^\n。]+)",
        ],
    )
    pub_start, pub_end = parse_date_range(pub_period_line)
    api_data = (record.raw_json or {}).get("data")
    if not isinstance(api_data, dict):
        alt_entity = (record.raw_json or {}).get("bidRecordTEntity")
        if isinstance(alt_entity, dict):
            api_data = alt_entity
    if isinstance(api_data, dict):
        if not pub_start:
            pub_start = normalize_date(str(api_data.get("delDate") or ""))
        if not pub_end:
            pub_end = normalize_date(str(api_data.get("extend2") or ""))

    # 异议联系信息
    obj_contact = _match_field(
        text,
        [
            r"异议联系人(?:和联系方式|及联系方式)?[：:]\s*([^\n，,；;]+)",
            r"(?:^|\n)\s*联\s*系\s*人[：:]\s*([^\n，,；;]+)",
        ],
    )
    obj_phone = _match_field(
        text,
        [
            r"异议(?:联系)?电话[：:]\s*([0-9\-－—/、\s]{7,30})",
            r"(?:^|\n)\s*(?:联系电话|联系方式)[：:]\s*([0-9\-－—/、\s]{7,30})",
        ],
    )
    obj_email = doc.emails[0] if doc.emails else ""

    # 落款日期（通常位于正文最后几行）
    sign_date = ""
    for tail_line in reversed(doc.lines[-6:]):
        dt = normalize_date(tail_line)
        if dt:
            sign_date = dt
            break

    api_pub_date = ""
    if isinstance(api_data, dict):
        for dkey in (
            "publishTime",
            "extend3",
            "bidAcceptanceNotificaiton",
            "bidPublishDate",
        ):
            api_pub_date = normalize_date(str(api_data.get(dkey) or ""))
            if api_pub_date:
                break
    publish_date = normalize_date(record.publish_date) or api_pub_date or sign_date

    # 候选人 / 中标人提取（段落优先 + 表格补充 + 单中标人兜底 + 官方 otherInfos 融合）
    candidates = _extract_candidates_from_paragraphs(record, text)
    if not candidates:
        candidates = _extract_candidates_from_tables(record, doc.tables)
    if not candidates:
        candidates = _extract_single_winner_fallback(record, text)
    candidates = _fuse_with_official_other_infos(record, candidates, text)

    if not candidates and text:
        warnings.append("no_candidates_extracted")
    if not tenderee and text:
        warnings.append("missing_tenderee")

    first_cand = sorted(
        candidates, key=lambda c: (c.rank if c.rank is not None else 999)
    )[0] if candidates else None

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
        category="award",
        subtype=record.subtype,
        subtype_label=SUBTYPE_LABELS.get(record.subtype, record.subtype),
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
        publicity_start_date=pub_start,
        publicity_end_date=pub_end,
        candidate_count=len(candidates),
        first_candidate_name=first_cand.candidate_name if first_cand else "",
        first_candidate_amount_excl_tax_yuan=(
            first_cand.bid_amount_excl_tax_yuan if first_cand else None
        ),
        first_candidate_amount_incl_tax_yuan=(
            first_cand.bid_amount_incl_tax_yuan if first_cand else None
        ),
        objection_contact=obj_contact,
        objection_phone=obj_phone,
        objection_email=obj_email,
        detail_url=record.source_url,
        raw_detail_path=raw_detail_path,
        plain_text_length=len(text),
        full_text=text,
        plain_text_preview=text[:400],
        parse_warnings=json.dumps(warnings, ensure_ascii=False),
    )

    related, attachments = _extract_related_and_attachments(record, doc)
    return main_rec, candidates, related, attachments
