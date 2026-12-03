"""列表分页参数与随页大小自适应缩放的单元测试。"""

import json

from miit_tenders.cli import build_parser
from miit_tenders.collector.pagination import (
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    apply_list_override,
    apply_page_size,
    dom_ready_timeout_ms,
    is_list_endpoint_url,
    is_stream_constraints_error,
    list_load_timeout,
    list_only_page_delay,
    next_split_page_size,
    sub_pages_for_range,
    transition_wait_timeout,
)


def test_apply_page_size_updates_limit_and_keeps_other_fields() -> None:
    body = json.dumps(
        {
            "issueStatus": "1",
            "issueDate": "",
            "name": "",
            "contentClob": "",
            "limit": 15,
            "page": 3,
            "informationStorageType": "1",
        }
    )
    updated = apply_page_size(body, 50)
    assert updated is not None
    payload = json.loads(updated)
    assert payload["limit"] == 50
    # 其余字段必须原样保留，避免影响筛选条件
    assert payload["page"] == 3
    assert payload["issueStatus"] == "1"
    assert payload["informationStorageType"] == "1"


def test_apply_page_size_is_noop_when_not_needed() -> None:
    assert apply_page_size(None, 50) is None
    assert apply_page_size("", 50) is None
    assert apply_page_size("not-a-json-body", 50) is None
    assert apply_page_size('["limit", 15]', 50) is None
    assert apply_page_size('{"page": 1}', 50) is None
    assert apply_page_size('{"limit": 50}', 50) is None
    # page_size 为 0 或负数表示保持默认
    assert apply_page_size('{"limit": 15}', 0) is None
    assert apply_page_size('{"limit": 15}', -1) is None


def test_apply_page_size_handles_string_limit() -> None:
    updated = apply_page_size('{"limit": "15", "page": 1}', 50)
    assert updated is not None
    assert json.loads(updated)["limit"] == 50


def test_max_page_size_ceiling() -> None:
    assert DEFAULT_PAGE_SIZE == 15
    assert MAX_PAGE_SIZE == 1000


def test_timeouts_and_delays_scale_with_page_size() -> None:
    assert list_load_timeout(15) == 8.0
    assert list_load_timeout(100) > list_load_timeout(15)
    assert list_load_timeout(1000) > list_load_timeout(500)
    assert list_load_timeout(1000) <= 45.0

    assert dom_ready_timeout_ms(15) == 3_000
    assert dom_ready_timeout_ms(1000) > dom_ready_timeout_ms(300)
    assert dom_ready_timeout_ms(1000) <= 10_000

    assert transition_wait_timeout(15) == 2.5
    assert transition_wait_timeout(1000) > transition_wait_timeout(100)

    low_small, high_small = list_only_page_delay(15, 0.25, 0.45)
    low_big, high_big = list_only_page_delay(1000, 0.25, 0.45)
    assert (low_small, high_small) == (0.25, 0.45)
    assert low_big > low_small and high_big > high_small


def test_cli_defaults_and_page_size_alias() -> None:
    parser = build_parser()
    args_details = parser.parse_args(["details"])
    assert args_details.delay_min == 0.8
    assert args_details.delay_max == 1.2

    args_new = parser.parse_args(["assist", "--page-size", "200"])
    args_legacy = parser.parse_args(["assist", "--list-limit", "200"])
    assert args_new.page_size == 200
    assert args_legacy.page_size == 200


def test_stream_constraints_and_split_helpers() -> None:
    err = (
        "Could not read JSON: String length (5046272) exceeds the maximum length (5000000); "
        "nested exception is com.fasterxml.jackson.core.exc.StreamConstraintsException: "
        "String length (5046272) exceeds the maximum length (5000000)"
    )
    assert is_stream_constraints_error(err) is True
    assert is_stream_constraints_error("String length (5046272) exceeds the maximum length (5000000)") is True
    assert is_stream_constraints_error("normal error") is False

    assert is_list_endpoint_url("https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList") is True
    assert is_list_endpoint_url("https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getBidInformationList?x=1") is True
    assert is_list_endpoint_url("https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinListDoor") is False

    # 1000 沿最大真因数链拆分，保证每个子页严格对齐原偏移
    chain = []
    cur: int | None = 1000
    while cur is not None:
        chain.append(cur)
        cur = next_split_page_size(cur)
    assert chain == [1000, 500, 250, 125, 25, 5, 1]
    assert next_split_page_size(15) == 5

    # 第 35 页 [34000, 35000) 拆成 500 条/页应对应第 69、70 页
    assert sub_pages_for_range(34_000, 35_000, 500) == [69, 70]
    assert sub_pages_for_range(34_500, 35_000, 250) == [139, 140]

    # apply_list_override 同时改写 page 与 limit，保留 code/token
    raw = json.dumps({"page": 1, "limit": 15, "code": "abc==", "token": "xyz", "bulletinType": "22"})
    out = apply_list_override(raw, 500, page_num=69)
    assert out is not None
    parsed = json.loads(out)
    assert parsed["page"] == 69
    assert parsed["limit"] == 500
    assert parsed["code"] == "abc==" and parsed["token"] == "xyz"
