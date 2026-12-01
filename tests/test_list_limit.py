"""列表单页条数改写单元测试（只验证分页参数，不涉及任何验证码逻辑）。"""

import json

from miit_crawler.collector.list_limit import (
    MAX_LIST_LIMIT,
    rewrite_limit_body,
)


def test_rewrite_changes_limit_and_keeps_other_fields() -> None:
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
    rewritten = rewrite_limit_body(body, 50)
    assert rewritten is not None
    payload = json.loads(rewritten)
    assert payload["limit"] == 50
    # 其余字段必须原样保留，避免影响筛选条件
    assert payload["page"] == 3
    assert payload["issueStatus"] == "1"
    assert payload["informationStorageType"] == "1"


def test_rewrite_is_noop_when_not_needed() -> None:
    assert rewrite_limit_body(None, 50) is None
    assert rewrite_limit_body("", 50) is None
    assert rewrite_limit_body("not-a-json-body", 50) is None
    assert rewrite_limit_body('["limit", 15]', 50) is None
    assert rewrite_limit_body('{"page": 1}', 50) is None
    assert rewrite_limit_body('{"limit": 50}', 50) is None
    # limit 为 0 或负数表示不启用改写
    assert rewrite_limit_body('{"limit": 15}', 0) is None
    assert rewrite_limit_body('{"limit": 15}', -1) is None


def test_rewrite_handles_string_limit() -> None:
    rewritten = rewrite_limit_body('{"limit": "15", "page": 1}', 50)
    assert rewritten is not None
    assert json.loads(rewritten)["limit"] == 50


def test_max_limit_constant_is_conservative() -> None:
    assert 15 < MAX_LIST_LIMIT <= 100
