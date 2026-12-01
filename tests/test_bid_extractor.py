"""招标公告结构化提取单元测试。"""

from miit_crawler.cleaning.bid_extractor import extract_bid_announcement
from miit_crawler.models import RawDetailRecord

SAMPLE_BID_HTML = """
<p>2026年中国电信江苏省分公司光缆线路施工公开招标公告</p>
<p>项目编号：JSCT-2026-888</p>
<p>本项目预算金额为人民币 1,850.00 万元（不含税）。</p>
<p>招标文件获取时间：2026年11月10日至2026年11月17日</p>
<p>投标文件递交截止时间：2026年12月2日 09:30</p>
<p>开标时间：2026年12月2日 09:30</p>
<p>招标人：中国电信股份有限公司江苏分公司</p>
<p>招标代理机构：江苏中博通信有限公司</p>
<p>行政监督部门：江苏省通信管理局</p>
<p>2026年11月10日</p>
"""


def test_extract_bid_bulletin() -> None:
    raw = RawDetailRecord(
        uuid="bid-001",
        category="bid",
        subtype="bid_bulletin",
        title="2026年中国电信江苏省分公司光缆线路施工公开招标公告",
        publish_date="2026-11-10",
        html_content=SAMPLE_BID_HTML,
    )
    main, _, _ = extract_bid_announcement(raw)
    assert main.category == "bid"
    assert main.subtype_label == "招标公告"
    assert main.operator_group == "中国电信"
    assert main.province == "江苏省"
    assert main.province_code == "320000"
    assert main.adcode == "320000"
    assert main.project_code == "JSCT-2026-888"
    assert main.bid_method == "公开招标"
    assert main.budget_amount_yuan == 18500000.0
    assert main.doc_acquire_start == "2026-11-10"
    assert main.doc_acquire_end == "2026-11-17"
    assert main.bid_deadline == "2026-12-02 09:30"
    assert main.bid_opening_time == "2026-12-02 09:30"
    assert main.tenderee == "中国电信股份有限公司江苏分公司"
    assert main.agency == "江苏中博通信有限公司"
