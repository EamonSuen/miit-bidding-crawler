"""网络响应路由器单元测试。"""

from pathlib import Path

from miit_tenders.collector.response_router import ResponseRouter
from miit_tenders.config import load_config


def _router() -> ResponseRouter:
    cfg = load_config(Path(__file__).resolve().parents[1])
    return ResponseRouter(cfg)


def test_route_captcha_and_dictionary() -> None:
    r = _router()
    res_cap = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/captcha/slideCaptcha",
        payload={"code": 0, "msg": "success", "data": {"nonceStr": "abc"}},
    )
    assert res_cap.kind == "captcha"

    res_dict = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getUnitRestricts",
        payload={"code": 0, "data": [{"label": "移动", "value": "11"}]},
    )
    assert res_dict.kind == "dictionary"
    assert res_dict.dictionary_name == "getUnitRestricts"


def test_route_detail_and_related_and_list() -> None:
    r = _router()
    res_detail = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityInfo?uuid=u123",
        payload={
            "code": 0,
            "msg": "success",
            "data": {
                "uuid": "u123",
                "bidId": "b1",
                "bidPackageId": "p1",
                "publicityComment": "<p>测试正文</p>",
            },
        },
        active_category="award",
        active_subtype="candidate_publicity",
        fallback_title="测试中标候选人公示",
        fallback_publish_date="2026-12-01",
    )
    assert res_detail.kind == "detail"
    assert res_detail.detail_record is not None
    assert res_detail.detail_record.uuid == "u123"
    assert res_detail.detail_record.bid_id == "b1"
    assert res_detail.detail_record.html_content == "<p>测试正文</p>"

    res_rel = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/getOtherBulletinInfo",
        payload={
            "code": 0,
            "page": {
                "totalCount": 1,
                "list": [{"uuid": "b-rel-1", "title": "关联招标公告", "type": "招标公告"}],
            },
        },
    )
    assert res_rel.kind == "related"
    assert len(res_rel.related_items) == 1

    res_list = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
        payload={
            "code": 0,
            "page": {
                "totalCount": 119910,
                "pageSize": 15,
                "totalPage": 7994,
                "currPage": 1,
                "list": [
                    {
                        "uuid": "item-1",
                        "title": "2026年中国联通福建省分公司WLAN设备中标候选人公示",
                        "publishDate": "2026-12-01 09:00:00",
                    }
                ],
            },
        },
        active_category="award",
        active_subtype="candidate_publicity",
    )
    assert res_list.kind == "list"
    assert res_list.total_count == 119910
    assert res_list.page_num == 1
    assert res_list.page_size == 15
    assert len(res_list.list_items) == 1
    assert res_list.list_items[0].uuid == "item-1"
    assert res_list.list_items[0].publish_date == "2026-12-01"


def test_bid_bulletin_parses_issue_date_and_ignores_expert_list() -> None:
    r = _router()
    res_bid = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
        payload={
            "code": 0,
            "page": {
                "totalCount": 100,
                "pageSize": 15,
                "totalPage": 7,
                "currPage": 1,
                "list": [
                    {
                        "uuid": "bid-1",
                        "title": "某省通信管道工程招标公告",
                        "issueDate": 1796046788208,
                    }
                ],
            },
        },
        active_category="bid",
        active_subtype="bid_bulletin",
    )
    assert res_bid.kind == "list"
    assert len(res_bid.list_items) == 1
    assert res_bid.list_items[0].publish_date == "2026-11-30"

    res_expert = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getExpertWarehousingList",
        payload={"code": 0, "page": {"currPage": 1, "list": [{"uuid": "exp-1"}]}},
        active_category="award",
        active_subtype="candidate_publicity",
    )
    assert res_expert.kind == "ignored"
