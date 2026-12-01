"""字段标准化（金额/日期/运营商/省份）单元测试。"""

from miit_crawler.cleaning.normalizers import (
    detect_operator_group,
    detect_province,
    normalize_date,
    normalize_datetime,
    parse_chinese_rank,
    parse_date_range,
    parse_money_to_yuan,
    parse_percentage,
)


def test_parse_money_to_yuan() -> None:
    assert parse_money_to_yuan("不含增值税总报价：1,234,567.89元")[0] == 1234567.89
    assert parse_money_to_yuan("采购预算人民币 56.80 万元")[0] == 568000.0
    assert parse_money_to_yuan("项目总投资 1.25 亿元")[0] == 125000000.0
    assert parse_money_to_yuan("无金额文本") == (None, "")


def test_date_and_range_normalization() -> None:
    assert normalize_date("2026年12月1日") == "2026-12-01"
    assert normalize_date("2026/3/9") == "2026-03-09"
    assert normalize_datetime("2026年12月15日 09:30") == "2026-12-15 09:30"
    assert parse_date_range("公示期：2026年12月1日至2026年12月4日") == (
        "2026-12-01",
        "2026-12-04",
    )


def test_rank_percent_operator_and_province() -> None:
    assert parse_chinese_rank("一") == 1
    assert parse_chinese_rank("3") == 3
    assert parse_percentage("税率 13%") == "13%"
    assert detect_operator_group("2026年中国联通福建省分公司WLAN设备采购") == "中国联通"
    assert detect_operator_group("中国移动通信集团广东有限公司数据中心母线槽") == "中国移动"
    assert detect_operator_group("中国铁塔甘肃省分公司平庆铁路公网覆盖") == "中国铁塔"
    assert detect_province("2026年中国联通福建省分公司WLAN设备采购") == "福建"
    assert detect_province("数据中心（广州、惠州）母线槽采购项目") == "广东"
