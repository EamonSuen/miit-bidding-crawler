"""中标信息（段落式、表格式、单中标人结果）提取单元测试。"""

from miit_tenders.cleaning.award_extractor import extract_award_announcement
from miit_tenders.models import RawDetailRecord


SAMPLE_PARAGRAPH_HTML = """
<p>2026年中国联通福建省分公司WLAN设备公开招标集中采购（项目编号：FJLT-2026-001）评标委员会按照招标文件载明的评标方法和标准已完成对各投标人递交的投标文件的评审，评审结果如下：</p>
<p>1、第一中标候选人</p>
<p>(1) 单位名称：华为技术有限公司</p>
<p>(2) 投标报价：不含增值税总报价 3,500,000.00元，税率 13%，增值税额 455,000.00元，含增值税总报价 3,955,000.00元，折扣 85%</p>
<p>(3) 质量：合格，满足招标文件要求</p>
<p>(4) 交货（工期）期限：自订单下发之日起30日内</p>
<p>(5) 评标情况：综合得分第一</p>
<p>(6) 项目经理姓名及其相关证书名称和编号：张三（一级建造师-001）</p>
<p>(7) 响应招标文件要求的资格能力条件：完全响应</p>
<p>2、第二中标候选人</p>
<p>(1) 单位名称：新华三技术有限公司</p>
<p>(2) 投标报价：不含增值税总报价 360.00万元，税率 13%，含增值税总报价 406.80万元</p>
<p>(3) 质量：合格</p>
<p>(4) 交货（工期）期限：30日内</p>
<p>3、份额分配：第一中标人份额 60%，拟签订合同金额 237.30万元；第二中标人份额 40%，拟签订合同金额 162.72万元。</p>
<p>公示期：2026年12月1日至2026年12月4日</p>
<p>异议联系人：李经理</p>
<p>异议电话：0591-88886666</p>
<p>异议电子邮箱：<a href="mailto:yiyi@chinaunicom.cn">yiyi@chinaunicom.cn</a></p>
<p>行政监督部门及联系方式：福建省通信管理局 0591-83175000</p>
<p>招标人：中国联合网络通信有限公司福建省分公司</p>
<p>招标代理机构：福建省邮电规划设计院有限公司</p>
<p>2026年12月1日</p>
"""


SAMPLE_TABLE_HTML = """
<p>中国移动通信集团广东有限公司2026年数据中心母线槽采购项目中标候选人公示</p>
<table>
  <tr>
    <th>标段名称</th><th>排序</th><th>中标候选人名称</th>
    <th>不含税报价（万元）</th><th>含税报价（万元）</th><th>中标份额</th>
  </tr>
  <tr>
    <td rowspan="2">标包1：广州机房</td><td>1</td><td>广州母线科技有限公司</td>
    <td>120.50万元</td><td>136.165万元</td><td>70%</td>
  </tr>
  <tr>
    <td>2</td><td>深圳电气设备有限公司</td>
    <td>125.00万元</td><td>141.25万元</td><td>30%</td>
  </tr>
</table>
<p>公示期：2026年11月28日至2026年12月1日</p>
<p>招标人：中国移动通信集团广东有限公司</p>
<p>2026年11月28日</p>
"""


SAMPLE_RESULT_HTML = """
<p>2026年中国铁塔甘肃省分公司平庆铁路公网覆盖监理项目中标结果公示</p>
<p>中标人：甘肃通信工程监理有限公司</p>
<p>中标金额：含增值税总报价 88.50万元，不含增值税总报价 83.49万元，税率 6%</p>
<p>招标人：中国铁塔股份有限公司甘肃省分公司</p>
<p>2026年11月30日</p>
"""


def test_extract_paragraph_award() -> None:
    raw = RawDetailRecord(
        uuid="4ae9f59eb119462998e4f165748df6de",
        category="award",
        subtype="candidate_publicity",
        bid_id="9258b750566f45bca0dc57a209448cbc",
        bid_package_id="5177817a8ea048ae891a614f7ee9c295",
        title="2026年中国联通福建省分公司WLAN设备公开招标集中采购中标候选人公示",
        publish_date="2026-12-01",
        html_content=SAMPLE_PARAGRAPH_HTML,
        related_announcements=[
            {
                "uuid": "rel-001",
                "type": "招标公告",
                "title": "2026年中国联通福建省分公司WLAN设备公开招标集中采购招标公告",
                "publishDate": "2026-11-01",
            }
        ],
    )
    main, cands, rels, _ = extract_award_announcement(raw, raw_detail_path="raw/a.json")

    assert main.operator_group == "中国联通"
    assert main.province == "福建省"
    assert main.province_code == "350000"
    assert main.adcode == "350000"
    assert main.project_code == "FJLT-2026-001"
    assert main.tenderee == "中国联合网络通信有限公司福建省分公司"
    assert main.agency == "福建省邮电规划设计院有限公司"
    assert main.publicity_start_date == "2026-12-01"
    assert main.publicity_end_date == "2026-12-04"
    assert main.objection_contact == "李经理"
    assert main.objection_email == "yiyi@chinaunicom.cn"
    assert main.candidate_count == 2
    assert main.first_candidate_name == "华为技术有限公司"
    assert main.first_candidate_amount_excl_tax_yuan == 3500000.0
    assert main.first_candidate_amount_incl_tax_yuan == 3955000.0

    assert len(cands) == 2
    assert cands[0].rank == 1
    assert cands[0].tax_rate == "13%"
    assert cands[0].tax_amount_yuan == 455000.0
    assert cands[0].discount_rate == "85%"
    assert cands[0].share_ratio == "60%"
    assert cands[0].contract_amount_yuan == 2373000.0
    assert cands[1].rank == 2
    assert cands[1].candidate_name == "新华三技术有限公司"
    assert cands[1].bid_amount_excl_tax_yuan == 3600000.0
    assert cands[1].share_ratio == "40%"

    assert len(rels) == 1
    assert rels[0].related_type == "招标公告"


def test_extract_table_award() -> None:
    raw = RawDetailRecord(
        uuid="tbl-award-001",
        category="award",
        subtype="candidate_publicity",
        title="中国移动通信集团广东有限公司2026年数据中心母线槽采购项目中标候选人公示",
        publish_date="2026-11-28",
        html_content=SAMPLE_TABLE_HTML,
    )
    main, cands, _, _ = extract_award_announcement(raw)
    assert main.operator_group == "中国移动"
    assert main.province == "广东省"
    assert main.adcode == "440000"
    assert len(cands) == 2
    assert cands[0].lot_name == "标包1：广州机房"
    assert cands[1].lot_name == "标包1：广州机房"
    assert cands[0].candidate_name == "广州母线科技有限公司"
    assert cands[0].bid_amount_excl_tax_yuan == 1205000.0
    assert cands[0].share_ratio == "70%"


def test_extract_single_winner_result() -> None:
    raw = RawDetailRecord(
        uuid="res-award-001",
        category="award",
        subtype="result_publicity",
        title="2026年中国铁塔甘肃省分公司平庆铁路公网覆盖监理项目中标结果公示",
        publish_date="2026-11-30",
        html_content=SAMPLE_RESULT_HTML,
    )
    main, cands, _, _ = extract_award_announcement(raw)
    assert main.operator_group == "中国铁塔"
    assert main.province == "甘肃省"
    assert main.adcode == "620000"
    assert main.candidate_count == 1
    assert cands[0].candidate_name == "甘肃通信工程监理有限公司"
    assert cands[0].bid_amount_incl_tax_yuan == 885000.0
    assert cands[0].bid_amount_excl_tax_yuan == 834900.0
