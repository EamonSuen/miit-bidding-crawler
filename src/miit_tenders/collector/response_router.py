"""被动网络响应分类与解析器：无损识别列表、详情、关联公告与字典接口。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import html
from typing import Any
from urllib.parse import parse_qs, urlparse

from miit_tenders.config import AppConfig
from miit_tenders.models import RawDetailRecord, RawListItem, utc_now_iso

UUID_KEYS = ("uuid", "id", "publicityId", "bulletinId", "noticeId", "infoId")
TITLE_KEYS = (
    "title",
    "bulletinTitle",
    "publicityTitle",
    "bidProjectName",
    "noticeTitle",
    "bidName",
    "projectName",
    "name",
)
DATE_KEYS = (
    "publishDate",
    "publishTime",
    "issueDate",
    "issueTime",
    "publicityDate",
    "publicityStartTime",
    "extend3",
    "bidAcceptanceNotificaiton",
    "bidPublishDate",
    "releaseTime",
    "createTime",
    "updateTime",
)
HTML_KEYS = (
    "publicityComment",
    "bulletinComment",
    "noticeContent",
    "bulletinContent",
    "publicityContent",
    "bulletinDesc",
    "noticeDesc",
    "htmlContent",
    "content",
    "detailContent",
    "text",
)
ATTACH_KEYS = ("fileList", "attachments", "attachList", "files", "enclosureList")

# 工信部平台接口已验证的子栏目编码（优先于公告标题关键词与切栏瞬间的 UI 激活态）
PUBLICITY_TYPE_TO_SUBTYPE: dict[str, str] = {
    "11": "candidate_publicity",  # 中标候选人公示
    "12": "result_publicity",     # 中标结果公示
}
BULLETIN_TYPE_TO_SUBTYPE: dict[str, str] = {
    "21": "prequalification",     # 资格预审公告
    "22": "bid_bulletin",         # 招标公告
    "23": "termination",          # 招标终止公告
}


def _render_achieve_html(data: dict[str, Any]) -> str:
    """将中标业绩详情（bidRecordTEntity）渲染为结构化 HTML，供正文清洗与全文检索。"""
    parts: list[str] = []
    project_name = str(data.get("bidProjectName") or "").strip()
    if project_name:
        parts.append(f"<h2>{html.escape(project_name)}中标信息</h2>")
    proj_type = " - ".join(
        str(data.get(k)).strip()
        for k in ("nationFlag", "bidType", "bidSubtype")
        if data.get(k) is not None and str(data.get(k)).strip()
    )
    for label, val in (
        ("招标人", data.get("bidUser")),
        ("项目编号", data.get("bidProjectCode")),
        ("项目类型", proj_type),
    ):
        text = str(val or "").strip()
        if text:
            parts.append(f"<p>{label}：{html.escape(text)}</p>")
    zb_list = data.get("zbData")
    if isinstance(zb_list, list):
        for item in zb_list:
            if not isinstance(item, dict):
                continue
            seg = "；".join(
                f"{k}：{html.escape(str(v).strip())}"
                for k, v in (
                    ("标段名称", item.get("bidPackageName")),
                    ("标段编号", item.get("bidPackageCode")),
                    ("中标人", item.get("acceptanceBidder")),
                    ("中标价格", item.get("winningPrice")),
                    ("中标份额", item.get("bidShare")),
                    ("中标日期", item.get("bidAcceptanceNotificaiton")),
                )
                if v is not None and str(v).strip()
            )
            if seg:
                parts.append(f"<p>{seg}</p>")
    return "\n".join(parts)


def _first_str(data: dict[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        val = data.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""


def _normalize_short_date(value: str) -> str:
    text = value.strip()
    if not text:
        return ""
    if text.isdigit() and len(text) in (10, 13):
        ts = int(text) / (1000.0 if len(text) == 13 else 1.0)
        try:
            dt = datetime.fromtimestamp(ts, tz=timezone(timedelta(hours=8)))
            if dt.year < 1990:
                return ""
            return dt.strftime("%Y-%m-%d")
        except (OverflowError, OSError, ValueError):
            return ""
    if len(text) >= 10 and text[4:5] in ("-", "/", "."):
        norm = text[:10].replace("/", "-").replace(".", "-")
        if norm[:4].isdigit() and int(norm[:4]) < 1990:
            return ""
        return norm
    return text


def _first_valid_date(data: dict[str, Any], keys: tuple[str, ...] = DATE_KEYS) -> str:
    for key in keys:
        val = data.get(key)
        if val is None or not str(val).strip():
            continue
        norm = _normalize_short_date(str(val))
        if norm:
            return norm
    return ""


def infer_category_subtype(
    *,
    active_category: str = "",
    active_subtype: str = "",
    url: str = "",
    title: str = "",
    publicity_type: str = "",
    bulletin_type: str = "",
) -> tuple[str, str]:
    """根据接口路径、请求/响应类型码、激活 UI 标签与标题推断 (category, subtype)。

    优先级：
    1. 已验证的接口类型码（``publicityType`` / ``bulletinType``），杜绝切栏瞬间默认请求串栏，
       以及单条公告标题里含「中标结果」等字样时把整页错划给别的子栏目；
    2. 与接口大类一致的 ``active_subtype``；
    3. 无明确上下文时再按标题与 URL 关键词兜底。
    """
    url_low = url.lower()
    ptype = str(publicity_type or "").strip()
    btype = str(bulletin_type or "").strip()

    # 中标业绩公示使用专属接口（位于 gatewayExpert 路径下）
    if "getbidinformationlist" in url_low or "getachievedetail" in url_low:
        return "award", "performance_publicity"

    # 先依据已验证的明确接口路径限定大类，防止切换瞬间串类
    if "bidbulletinlist" in url_low or "bidbulletininfo" in url_low:
        if btype in BULLETIN_TYPE_TO_SUBTYPE:
            return "bid", BULLETIN_TYPE_TO_SUBTYPE[btype]
        if active_category == "bid" and active_subtype:
            return "bid", active_subtype
        if "资格预审" in title:
            return "bid", "prequalification"
        if "终止" in title:
            return "bid", "termination"
        return "bid", "bid_bulletin"

    if "bidpublicitylist" in url_low or "bidpublicityinfo" in url_low:
        if ptype in PUBLICITY_TYPE_TO_SUBTYPE:
            return "award", PUBLICITY_TYPE_TO_SUBTYPE[ptype]
        if active_category == "award" and active_subtype:
            return "award", active_subtype
        if "中标结果" in title:
            return "award", "result_publicity"
        if "中标业绩" in title:
            return "award", "performance_publicity"
        return "award", "candidate_publicity"

    if active_category and active_subtype:
        return active_category, active_subtype

    probe = f"{url} {title}"
    if "中标候选人" in probe or "candidate" in probe.lower():
        return "award", "candidate_publicity"
    if "中标结果" in probe or "resultpublicity" in probe.lower():
        return "award", "result_publicity"
    if "中标业绩" in probe or "performance" in probe.lower():
        return "award", "performance_publicity"
    if "资格预审" in probe or "prequalification" in probe.lower():
        return "bid", "prequalification"
    if "终止" in probe or "termination" in probe.lower():
        return "bid", "termination"
    if "招标公告" in probe or "bidbulletin" in probe.lower():
        return "bid", "bid_bulletin"
    if "publicity" in probe.lower():
        return "award", "candidate_publicity"
    return active_category or "unknown", active_subtype or "unknown"


@dataclass
class ParsedResponse:
    kind: str  # captcha | dictionary | related | detail | list | ignored
    url: str
    category: str = ""
    subtype: str = ""
    page_num: int | None = None
    page_size: int | None = None
    total_count: int | None = None
    total_pages: int | None = None
    list_items: list[RawListItem] = field(default_factory=list)
    detail_record: RawDetailRecord | None = None
    related_items: list[dict[str, Any]] = field(default_factory=list)
    dictionary_name: str = ""
    raw_payload: Any = None


class ResponseRouter:
    """将浏览器监听到的同源 JSON 响应安全路由到对应数据模型。"""

    def __init__(self, config: AppConfig) -> None:
        self.config = config

    def classify_and_parse(
        self,
        *,
        url: str,
        payload: Any,
        request_body: Any = None,
        active_category: str = "",
        active_subtype: str = "",
        active_page_url: str = "",
        fallback_title: str = "",
        fallback_publish_date: str = "",
    ) -> ParsedResponse:
        parsed_url = urlparse(url)
        path = parsed_url.path

        if any(ep in path for ep in self.config.captcha_endpoints):
            return ParsedResponse(kind="captcha", url=url, raw_payload=payload)

        if any(ep in path for ep in self.config.ignore_endpoints):
            return ParsedResponse(kind="ignored", url=url)

        if any(ep in path for ep in self.config.dictionary_endpoints):
            dict_name = path.rstrip("/").split("/")[-1] or "dictionary"
            return ParsedResponse(
                kind="dictionary",
                url=url,
                dictionary_name=dict_name,
                raw_payload=payload,
            )

        if not isinstance(payload, dict):
            return ParsedResponse(kind="ignored", url=url)

        code = payload.get("code")
        if code is not None and code != 0:
            return ParsedResponse(kind="ignored", url=url, raw_payload=payload)

        if any(ep in path for ep in self.config.related_endpoints):
            items = self._extract_item_list(payload)
            return ParsedResponse(
                kind="related",
                url=url,
                related_items=items,
                raw_payload=payload,
            )

        # 仅处理门户公告相关业务路径
        if "/zbtb/gateway/" not in path:
            return ParsedResponse(kind="ignored", url=url)

        # 1) 检查是否为公告详情响应
        detail = self._try_parse_detail(
            url=url,
            path=path,
            query=parsed_url.query,
            payload=payload,
            request_body=request_body,
            active_category=active_category,
            active_subtype=active_subtype,
            active_page_url=active_page_url,
            fallback_title=fallback_title,
            fallback_publish_date=fallback_publish_date,
        )
        if detail is not None:
            return detail

        # 2) 检查是否为分页列表响应
        listed = self._try_parse_list(
            url=url,
            payload=payload,
            request_body=request_body,
            active_category=active_category,
            active_subtype=active_subtype,
        )
        if listed is not None:
            return listed

        return ParsedResponse(kind="ignored", url=url)

    def _extract_item_list(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        for container_key in ("page", "data", "result"):
            container = payload.get(container_key)
            if isinstance(container, dict):
                for list_key in ("list", "records", "rows", "items"):
                    arr = container.get(list_key)
                    if isinstance(arr, list):
                        return [x for x in arr if isinstance(x, dict)]
            elif isinstance(container, list):
                return [x for x in container if isinstance(x, dict)]
        for list_key in ("list", "rows", "records"):
            arr = payload.get(list_key)
            if isinstance(arr, list):
                return [x for x in arr if isinstance(x, dict)]
        return []

    def _try_parse_detail(
        self,
        *,
        url: str,
        path: str,
        query: str,
        payload: dict[str, Any],
        request_body: Any = None,
        active_category: str,
        active_subtype: str,
        active_page_url: str,
        fallback_title: str,
        fallback_publish_date: str,
    ) -> ParsedResponse | None:
        is_achieve_detail = "getachievedetail" in path.lower()
        data = payload.get("data")
        if not isinstance(data, dict):
            alt = payload.get("bidRecordTEntity")
            if isinstance(alt, dict):
                data = alt
                is_achieve_detail = True
            else:
                return None

        # 排除嵌套分页结构
        if any(k in data for k in ("list", "records", "rows")) and "uuid" not in data:
            return None

        qs = parse_qs(query)
        query_uuid = (qs.get("uuid") or qs.get("id") or [""])[0].strip()
        req_uuid = (
            _first_str(request_body, UUID_KEYS)
            if isinstance(request_body, dict)
            else ""
        )
        uuid = _first_str(data, UUID_KEYS) or query_uuid or req_uuid
        html_content = _first_str(data, HTML_KEYS)
        if not html_content and is_achieve_detail:
            html_content = _render_achieve_html(data)

        is_known_detail = any(
            ep in path
            for spec in self.config.subtypes.values()
            for ep in spec.known_detail_endpoints
        ) or path.lower().endswith("info") or "detail" in path.lower()

        if not uuid:
            return None
        if not is_known_detail and not html_content:
            return None

        title = _first_str(data, TITLE_KEYS) or fallback_title
        publish_date = _first_valid_date(data, DATE_KEYS) or _normalize_short_date(
            fallback_publish_date
        )
        cat, sub = infer_category_subtype(
            active_category=active_category,
            active_subtype=active_subtype,
            url=f"{url} {active_page_url}",
            title=title,
            publicity_type=str(data.get("publicityType") or ""),
            bulletin_type=str(data.get("bulletinType") or ""),
        )

        attachments: list[dict[str, Any]] = []
        for akey in ATTACH_KEYS:
            val = data.get(akey)
            if isinstance(val, list):
                attachments.extend(x for x in val if isinstance(x, dict))

        record = RawDetailRecord(
            uuid=uuid,
            category=cat,
            subtype=sub,
            title=title,
            publish_date=publish_date,
            bid_id=str(data.get("bidId") or "").strip(),
            bid_package_id=str(data.get("bidPackageId") or "").strip(),
            source_url=url,
            page_url=active_page_url,
            publicity_desc=str(data.get("publicityDesc") or "").strip(),
            html_content=html_content,
            attachments=attachments,
            captured_at=utc_now_iso(),
            raw_json=payload,
        )
        return ParsedResponse(
            kind="detail",
            url=url,
            category=cat,
            subtype=sub,
            detail_record=record,
            raw_payload=payload,
        )

    def _try_parse_list(
        self,
        *,
        url: str,
        payload: dict[str, Any],
        request_body: Any,
        active_category: str,
        active_subtype: str,
    ) -> ParsedResponse | None:
        page_obj = payload.get("page")
        if not isinstance(page_obj, dict):
            data_obj = payload.get("data")
            if isinstance(data_obj, dict) and any(
                k in data_obj for k in ("list", "records", "rows")
            ):
                page_obj = data_obj
            else:
                return None

        raw_list = (
            page_obj.get("list")
            or page_obj.get("records")
            or page_obj.get("rows")
            or []
        )
        if not isinstance(raw_list, list):
            return None

        # 排除门户首页预览接口（*ListDoor 固定 10 条）及专家库非招中标接口；
        # 放行中标业绩公示专属列表接口 gatewayExpert/getBidInformationList。
        url_low = url.lower()
        if "listdoor" in url_low:
            return None
        if "gatewayexpert" in url_low and "getbidinformationlist" not in url_low:
            return None

        page_num = self._safe_int(
            page_obj.get("currPage")
            or page_obj.get("pageNum")
            or page_obj.get("current")
            or (request_body.get("page") if isinstance(request_body, dict) else None)
            or (request_body.get("pageNum") if isinstance(request_body, dict) else None)
        )
        page_size = self._safe_int(
            page_obj.get("pageSize") or page_obj.get("size")
        )
        total_count = self._safe_int(
            page_obj.get("totalCount") or page_obj.get("total")
        )
        total_pages = self._safe_int(
            page_obj.get("totalPage") or page_obj.get("pages")
        )

        sample_title = ""
        for entry in raw_list:
            if isinstance(entry, dict):
                sample_title = _first_str(entry, TITLE_KEYS)
                if sample_title:
                    break

        req_publicity_type = (
            str(request_body.get("publicityType") or "").strip()
            if isinstance(request_body, dict)
            else ""
        )
        req_bulletin_type = (
            str(request_body.get("bulletinType") or "").strip()
            if isinstance(request_body, dict)
            else ""
        )

        cat, sub = infer_category_subtype(
            active_category=active_category,
            active_subtype=active_subtype,
            url=url,
            title=sample_title,
            publicity_type=req_publicity_type,
            bulletin_type=req_bulletin_type,
        )

        items: list[RawListItem] = []
        now = utc_now_iso()
        for entry in raw_list:
            if not isinstance(entry, dict):
                continue
            uuid = _first_str(entry, UUID_KEYS)
            title = _first_str(entry, TITLE_KEYS)
            if not uuid:
                continue
            item_cat, item_sub = infer_category_subtype(
                active_category=cat if cat != "unknown" else "",
                active_subtype=sub if sub != "unknown" else "",
                url=url,
                title=title,
                publicity_type=str(entry.get("publicityType") or req_publicity_type),
                bulletin_type=str(entry.get("bulletinType") or req_bulletin_type),
            )
            items.append(
                RawListItem(
                    uuid=uuid,
                    category=item_cat,
                    subtype=item_sub,
                    title=title,
                    publish_date=_first_valid_date(entry, DATE_KEYS),
                    bid_id=str(entry.get("bidId") or "").strip(),
                    bid_package_id=str(entry.get("bidPackageId") or "").strip(),
                    source_url=url,
                    page_num=page_num,
                    captured_at=now,
                    raw_json=entry,
                )
            )

        return ParsedResponse(
            kind="list",
            url=url,
            category=cat,
            subtype=sub,
            page_num=page_num,
            page_size=page_size,
            total_count=total_count,
            total_pages=total_pages,
            list_items=items,
            raw_payload=payload,
        )

    @staticmethod
    def _safe_int(value: Any) -> int | None:
        if value is None or value == "":
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None
