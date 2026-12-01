"""公告详情 HTML 解析器：保留段落换行、提取二维表格、邮箱与附件链接。"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from bs4 import BeautifulSoup, Tag

from .normalizers import clean_text

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")


@dataclass
class ParsedHtmlDocument:
    lines: list[str] = field(default_factory=list)
    plain_text: str = ""
    tables: list[list[list[str]]] = field(default_factory=list)
    emails: list[str] = field(default_factory=list)
    links: list[dict[str, str]] = field(default_factory=list)


def _extract_table_grid(table_tag: Tag) -> list[list[str]]:
    """提取 HTML 表格为规整二维字符串矩阵，正确展开 colspan 与 rowspan。"""
    rows = table_tag.find_all("tr")
    grid: list[list[str]] = []
    spans: dict[tuple[int, int], str] = {}

    for r_idx, tr in enumerate(rows):
        cells = tr.find_all(["th", "td"], recursive=False)
        if not cells:
            cells = tr.find_all(["th", "td"])
        row_values: list[str] = []
        c_idx = 0

        def flush_spans() -> None:
            nonlocal c_idx
            while (r_idx, c_idx) in spans:
                row_values.append(spans.pop((r_idx, c_idx)))
                c_idx += 1

        flush_spans()
        for cell in cells:
            flush_spans()
            text = clean_text(cell.get_text(" ", strip=True))
            try:
                colspan = max(1, int(cell.get("colspan", 1)))
            except (TypeError, ValueError):
                colspan = 1
            try:
                rowspan = max(1, int(cell.get("rowspan", 1)))
            except (TypeError, ValueError):
                rowspan = 1

            for dc in range(colspan):
                row_values.append(text)
                for dr in range(1, rowspan):
                    spans[(r_idx + dr, c_idx + dc)] = text
            c_idx += colspan
        flush_spans()
        if any(v for v in row_values):
            grid.append(row_values)

    return grid


def parse_announcement_html(html: str | None) -> ParsedHtmlDocument:
    """解析公告 HTML 富文本，输出按行文本、结构化表格、邮箱和链接列表。"""
    if not html or not html.strip():
        return ParsedHtmlDocument()

    soup = BeautifulSoup(html, "lxml")

    for noise in soup(["script", "style"]):
        noise.decompose()

    # 提取邮箱与超链接
    emails: list[str] = []
    links: list[dict[str, str]] = []
    for a in soup.find_all("a"):
        href = (a.get("href") or "").strip()
        label = clean_text(a.get_text(" ", strip=True))
        if href.lower().startswith("mailto:"):
            addr = href[7:].split("?", 1)[0].strip()
            if addr and addr not in emails:
                emails.append(addr)
        elif href and not href.lower().startswith("javascript:"):
            links.append({"label": label, "href": href})

    # 提取所有表格
    tables: list[list[list[str]]] = []
    for tbl in soup.find_all("table"):
        grid = _extract_table_grid(tbl)
        if grid:
            tables.append(grid)

    # 在块级标签边界插入换行符，生成清晰的逐行正文
    for br in soup.find_all("br"):
        br.replace_with("\n")

    block_tags = ("p", "div", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "section")
    for tag in soup.find_all(block_tags):
        tag.append("\n")

    raw_text = soup.get_text("", strip=False)
    lines: list[str] = []
    for raw_line in raw_text.splitlines():
        line = clean_text(raw_line)
        if line:
            lines.append(line)

    plain_text = "\n".join(lines)
    for m in EMAIL_RE.findall(plain_text):
        if m not in emails:
            emails.append(m)

    return ParsedHtmlDocument(
        lines=lines,
        plain_text=plain_text,
        tables=tables,
        emails=emails,
        links=links,
    )
