"""结构化清洗管道：读取原始详情与状态索引 -> 清洗标准化 -> 导出 SQLite/CSV/Parquet/XLSX。"""

from __future__ import annotations

import sqlite3
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable
from xml.etree import ElementTree as ET

import openpyxl
import pandas as pd

from miit_tenders.config import AppConfig
from miit_tenders.models import (
    AttachmentRecord,
    AwardCandidateRecord,
    RawDetailRecord,
    RelatedAnnouncementRecord,
    StructuredAnnouncement,
)
from miit_tenders.storage import RawStore, StateDB

from .award_extractor import extract_award_announcement
from .bid_extractor import extract_bid_announcement
from .normalizers import detect_operator_group, normalize_date
from .region_resolver import get_default_region_resolver

AWARD_SUBTYPES = {"candidate_publicity", "result_publicity", "performance_publicity"}

_PUBLICITY_TYPE_MAP = {
    "11": ("award", "candidate_publicity"),
    "12": ("award", "result_publicity"),
}
_BULLETIN_TYPE_MAP = {
    "21": ("bid", "prequalification"),
    "22": ("bid", "bid_bulletin"),
    "23": ("bid", "termination"),
}


def _canonical_pair_for_detail(record: RawDetailRecord) -> tuple[str, str]:
    """依据原始响应体内的明确接口类型码校准 (category, subtype)，防止历史串栏文件混入错误子表。"""
    raw = record.raw_json or {}
    if isinstance(raw, dict):
        if isinstance(raw.get("bidRecordTEntity"), dict):
            return "award", "performance_publicity"
        data = raw.get("data")
        if isinstance(data, dict):
            ptype = str(data.get("publicityType") or "").strip()
            if ptype in _PUBLICITY_TYPE_MAP:
                return _PUBLICITY_TYPE_MAP[ptype]
            btype = str(data.get("bulletinType") or "").strip()
            if btype in _BULLETIN_TYPE_MAP:
                return _BULLETIN_TYPE_MAP[btype]
    if "getachievedetail" in (record.source_url or "").lower():
        return "award", "performance_publicity"
    return record.category, record.subtype


@dataclass
class CleaningReport:
    total_announcements: int = 0
    award_announcements: int = 0
    bid_announcements: int = 0
    candidate_rows: int = 0
    related_rows: int = 0
    attachment_rows: int = 0
    warnings_count: int = 0
    output_files: list[Path] = field(default_factory=list)


def _patch_xlsx_metadata(xlsx_path: Path, author: str, company: str) -> None:
    """确保导出的 .xlsx 元数据（core.xml 与 app.xml）严格归属指定作者且无第三方残留。"""
    tmp_path = xlsx_path.with_suffix(".xlsx.meta.tmp")
    with zipfile.ZipFile(xlsx_path, "r") as zin, zipfile.ZipFile(
        tmp_path, "w", compression=zipfile.ZIP_DEFLATED
    ) as zout:
        for item in zin.infolist():
            data = zin.read(item.filename)
            if item.filename == "docProps/app.xml":
                ET.register_namespace(
                    "",
                    "http://schemas.openxmlformats.org/officeDocument/2006/extended-properties",
                )
                ET.register_namespace(
                    "vt",
                    "http://schemas.openxmlformats.org/officeDocument/2006/docPropsVTypes",
                )
                root = ET.fromstring(data)
                ns = "{http://schemas.openxmlformats.org/officeDocument/2006/extended-properties}"
                for tag_name, val in (("Application", author), ("Company", company)):
                    el = root.find(f"{ns}{tag_name}")
                    if el is None:
                        el = ET.SubElement(root, f"{ns}{tag_name}")
                    el.text = val
                data = ET.tostring(root, encoding="utf-8", xml_declaration=True)
            zout.writestr(item, data)
    tmp_path.replace(xlsx_path)


class CleaningPipeline:
    """将 data/raw/ 下的原始 JSON/HTML 无损清洗为分析可用的多格式结构化数据集。"""

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.config.ensure_dirs()
        self.raw_store = RawStore(config.raw_dir)

    def run(
        self,
        *,
        category: str | None = None,
        subtype: str | None = None,
        include_list_only: bool = False,
        export_xlsx: bool = True,
        export_parquet: bool = True,
        max_xlsx_rows: int = 100_000,
        progress_callback: Callable[[int, int, str], None] | None = None,
    ) -> CleaningReport:
        announcements: list[StructuredAnnouncement] = []
        candidates: list[AwardCandidateRecord] = []
        related_rows: list[RelatedAnnouncementRecord] = []
        attachments: list[AttachmentRecord] = []
        seen_keys: set[tuple[str, str, str]] = set()

        # 1. 遍历所有已落盘的详情 JSON
        detail_files = list(self.raw_store.iter_detail_files(category=category, subtype=subtype))
        total_files = len(detail_files)
        if progress_callback:
            progress_callback(0, total_files, "解析公告")

        for idx, detail_path in enumerate(detail_files, start=1):
            record = self.raw_store.load_detail(detail_path)
            true_cat, true_sub = _canonical_pair_for_detail(record)
            record.category, record.subtype = true_cat, true_sub
            if (category and record.category != category) or (
                subtype and record.subtype != subtype
            ):
                if progress_callback and (idx % 20 == 0 or idx == total_files):
                    progress_callback(idx, total_files, "解析公告")
                continue
            if record.category and record.subtype and record.uuid:
                canonical_path = self.raw_store.detail_path_for(
                    record.category, record.subtype, record.uuid
                )
                if detail_path != canonical_path and canonical_path.exists():
                    if progress_callback and (idx % 20 == 0 or idx == total_files):
                        progress_callback(idx, total_files, "解析公告")
                    continue
            key = (record.category, record.subtype, record.uuid)
            if not record.uuid or key in seen_keys:
                if progress_callback and (idx % 20 == 0 or idx == total_files):
                    progress_callback(idx, total_files, "解析公告")
                continue
            seen_keys.add(key)

            rel_path = self._rel_path(detail_path)
            is_award = record.category == "award" or record.subtype in AWARD_SUBTYPES
            if is_award:
                main_rec, cands, rels, atts = extract_award_announcement(
                    record, raw_detail_path=rel_path
                )
                announcements.append(main_rec)
                candidates.extend(cands)
                related_rows.extend(rels)
                attachments.extend(atts)
            else:
                main_rec, rels, atts = extract_bid_announcement(
                    record, raw_detail_path=rel_path
                )
                announcements.append(main_rec)
                related_rows.extend(rels)
                attachments.extend(atts)

            if progress_callback and (idx % 20 == 0 or idx == total_files):
                progress_callback(idx, total_files, "解析公告")

        # 2. 可选：将仅完成列表采集、尚未拉取详情的记录也纳入主表
        if include_list_only and self.config.state_db_path.exists():
            with StateDB(self.config.state_db_path) as db:
                pending = db.get_pending_details(category=category, subtype=subtype)
                for row in pending:
                    uid = str(row["uuid"])
                    row_cat = str(row.get("category") or "")
                    row_sub = str(row.get("subtype") or "")
                    key = (row_cat, row_sub, uid)
                    if not uid or key in seen_keys:
                        continue
                    seen_keys.add(key)
                    title = str(row.get("title") or "")
                    reg = get_default_region_resolver().resolve(title=title)
                    announcements.append(
                        StructuredAnnouncement(
                            uuid=uid,
                            category=str(row.get("category") or ""),
                            subtype=str(row.get("subtype") or ""),
                            title=title,
                            publish_date=normalize_date(str(row.get("publish_date") or "")),
                            bid_id=str(row.get("bid_id") or ""),
                            bid_package_id=str(row.get("bid_package_id") or ""),
                            operator_group=detect_operator_group(title),
                            province=reg.province,
                            province_code=reg.province_code,
                            city=reg.city,
                            city_code=reg.city_code,
                            county=reg.county,
                            county_code=reg.county_code,
                            adcode=reg.adcode,
                            region_level=reg.region_level,
                            region_match_source=reg.match_source,
                            parse_warnings='["list_only_no_detail"]',
                        )
                    )

        # 按发布日期倒序排列，便于直接查阅
        announcements.sort(key=lambda r: (r.publish_date or "", r.uuid), reverse=True)

        df_all = pd.DataFrame([r.to_dict() for r in announcements])
        df_cand = pd.DataFrame([c.to_dict() for c in candidates])
        df_rel = pd.DataFrame([r.to_dict() for r in related_rows])
        df_att = pd.DataFrame([a.to_dict() for a in attachments])

        df_award = (
            df_all[df_all["category"] == "award"].copy()
            if not df_all.empty
            else pd.DataFrame()
        )
        df_bid = (
            df_all[df_all["category"] == "bid"].copy()
            if not df_all.empty
            else pd.DataFrame()
        )

        output_files: list[Path] = []
        out_dir = self.config.processed_dir
        out_dir.mkdir(parents=True, exist_ok=True)

        # 3. 导出结构化 SQLite
        db_path = self.config.structured_db_path
        self._write_sqlite(db_path, df_all, df_cand, df_rel, df_att)
        output_files.append(db_path)

        # 4. 导出 UTF-8-SIG CSV（Excel 直接双击打开无乱码）
        csv_targets = [
            ("announcements_all.csv", df_all),
            ("announcements_award.csv", df_award),
            ("announcements_bid.csv", df_bid),
            ("award_candidates.csv", df_cand),
            ("related_announcements.csv", df_rel),
            ("attachments.csv", df_att),
        ]
        for fname, df in csv_targets:
            p = out_dir / fname
            df.to_csv(p, index=False, encoding="utf-8-sig")
            output_files.append(p)

        # 5. 导出 Parquet（适合大规模 pandas / DuckDB / R / Stata 实证分析）
        if export_parquet:
            for fname, df in (
                ("announcements_all.parquet", df_all),
                ("award_candidates.parquet", df_cand),
            ):
                if not df.empty:
                    p = out_dir / fname
                    df.to_parquet(p, index=False)
                    output_files.append(p)

        # 6. 导出多工作表 Excel 汇总簿（数据量在阈值内时生成）
        if export_xlsx and len(df_all) <= max_xlsx_rows:
            xlsx_path = out_dir / "structured_announcements.xlsx"
            self._write_excel(xlsx_path, df_all, df_award, df_cand, df_bid, df_rel)
            output_files.append(xlsx_path)

        warnings_cnt = sum(1 for r in announcements if r.parse_warnings not in ("", "[]"))
        return CleaningReport(
            total_announcements=len(announcements),
            award_announcements=len(df_award),
            bid_announcements=len(df_bid),
            candidate_rows=len(candidates),
            related_rows=len(related_rows),
            attachment_rows=len(attachments),
            warnings_count=warnings_cnt,
            output_files=output_files,
        )

    def _rel_path(self, path: Path) -> str:
        try:
            return str(path.relative_to(self.config.root_dir))
        except ValueError:
            return str(path)

    @staticmethod
    def _write_sqlite(
        db_path: Path,
        df_all: pd.DataFrame,
        df_cand: pd.DataFrame,
        df_rel: pd.DataFrame,
        df_att: pd.DataFrame,
    ) -> None:
        conn = sqlite3.connect(str(db_path))
        try:
            for name, df in (
                ("announcements", df_all),
                ("award_candidates", df_cand),
                ("related_announcements", df_rel),
                ("attachments", df_att),
            ):
                if not df.empty:
                    df.to_sql(name, conn, if_exists="replace", index=False)
                else:
                    conn.execute(f"DROP TABLE IF EXISTS {name}")
            if not df_all.empty:
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_clean_ann_key "
                    "ON announcements (category, subtype, uuid)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_clean_ann_cat_date "
                    "ON announcements (category, subtype, publish_date)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_clean_ann_op_prov "
                    "ON announcements (operator_group, province_code, city_code, adcode)"
                )
            if not df_cand.empty:
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_clean_cand_uuid "
                    "ON award_candidates (subtype, announcement_uuid, rank)"
                )
            conn.commit()
        finally:
            conn.close()

    def _write_excel(
        self,
        xlsx_path: Path,
        df_all: pd.DataFrame,
        df_award: pd.DataFrame,
        df_cand: pd.DataFrame,
        df_bid: pd.DataFrame,
        df_rel: pd.DataFrame,
    ) -> None:
        summary_rows: list[dict[str, Any]] = [
            {"指标": "清洗公告总数", "数值": len(df_all)},
            {"指标": "中标信息公告数", "数值": len(df_award)},
            {"指标": "中标候选人/中标人明细行数", "数值": len(df_cand)},
            {"指标": "招标信息公告数", "数值": len(df_bid)},
            {"指标": "关联公告记录数", "数值": len(df_rel)},
        ]
        df_summary = pd.DataFrame(summary_rows)

        def _clip_for_excel(df: pd.DataFrame) -> pd.DataFrame:
            if df.empty or "full_text" not in df.columns:
                return df
            clipped = df.copy()
            clipped["full_text"] = clipped["full_text"].astype(str).str.slice(0, 32000)
            return clipped

        with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
            wb: openpyxl.Workbook = writer.book
            wb.properties.creator = self.config.export_author
            wb.properties.lastModifiedBy = self.config.export_author
            wb.properties.title = "工信部通信工程招投标结构化数据汇总"

            df_summary.to_excel(writer, sheet_name="汇总统计", index=False)
            if not df_award.empty:
                _clip_for_excel(df_award).to_excel(writer, sheet_name="中标公告主表", index=False)
            if not df_cand.empty:
                df_cand.to_excel(writer, sheet_name="中标候选人明细", index=False)
            if not df_bid.empty:
                _clip_for_excel(df_bid).to_excel(writer, sheet_name="招标公告主表", index=False)
            if not df_rel.empty:
                df_rel.to_excel(writer, sheet_name="关联公告", index=False)

        _patch_xlsx_metadata(
            xlsx_path,
            author=self.config.export_author,
            company=self.config.export_company,
        )
