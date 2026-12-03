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

    # 门户首页预览接口 *ListDoor 固定返回 10 条，必须忽略以免触发页大小降级或污染第 1 页覆盖
    res_door = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityListDoor",
        request_body={"publicityType": "11", "limit": 1000, "page": 1, "gatewaySize": 10},
        payload={"code": 0, "page": {"currPage": 1, "pageSize": 10, "totalCount": 10, "totalPage": 1, "list": []}},
        active_category="award",
        active_subtype="candidate_publicity",
    )
    assert res_door.kind == "ignored"


def test_request_type_code_prevents_cross_subtype_contamination() -> None:
    """request_body 中的 publicityType/bulletinType 必须优先于标题关键词与切换瞬间的 UI 态。"""
    r = _router()

    # 1) publicityType=11 的第 112 页首条标题含“中标结果”，仍必须整页归为 candidate_publicity
    res_p112 = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
        request_body={"page": 112, "limit": 1000, "publicityType": "11"},
        payload={
            "code": 0,
            "page": {
                "totalCount": 119920,
                "pageSize": 1000,
                "totalPage": 120,
                "currPage": 112,
                "list": [
                    {"uuid": "c1", "publicityTitle": "2015年某项目中标结果公告", "publishTime": "2015-05-01"},
                    {"uuid": "c2", "publicityTitle": "2015年某项目中标候选人公示", "publishTime": "2015-05-01"},
                ],
            },
        },
        active_category="award",
        active_subtype="candidate_publicity",
    )
    assert res_p112.kind == "list"
    assert (res_p112.category, res_p112.subtype) == ("award", "candidate_publicity")
    assert all(it.subtype == "candidate_publicity" for it in res_p112.list_items)

    # 2) 切换到 performance_publicity 瞬间发出的默认 publicityType=11 请求，绝不能污染 performance_publicity
    res_stray_award = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
        request_body={"page": 1, "limit": 1000, "publicityType": "11"},
        payload={
            "code": 0,
            "page": {"totalCount": 119920, "pageSize": 1000, "totalPage": 120, "currPage": 1, "list": []},
        },
        active_category="award",
        active_subtype="performance_publicity",
    )
    assert (res_stray_award.category, res_stray_award.subtype) == ("award", "candidate_publicity")

    # 3) publicityType=12 即使单条标题含“招标失败”，也必须归为 result_publicity
    res_p12 = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidPublicityList",
        request_body={"page": 1, "limit": 1000, "publicityType": "12"},
        payload={
            "code": 0,
            "page": {
                "totalCount": 24918,
                "pageSize": 1000,
                "totalPage": 25,
                "currPage": 1,
                "list": [{"uuid": "r1", "publicityTitle": "某项目招标失败公告", "publishTime": "2026-12-01"}],
            },
        },
        active_category="award",
        active_subtype="result_publicity",
    )
    assert (res_p12.category, res_p12.subtype) == ("award", "result_publicity")
    assert res_p12.list_items[0].subtype == "result_publicity"

    # 4) 切换到 termination 瞬间发出的默认 bulletinType=22 请求，必须归回 bid_bulletin
    res_stray_bid = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
        request_body={"page": 1, "limit": 15, "bulletinType": "22"},
        payload={
            "code": 0,
            "page": {"totalCount": 126936, "pageSize": 15, "totalPage": 8463, "currPage": 1, "list": []},
        },
        active_category="bid",
        active_subtype="termination",
    )
    assert (res_stray_bid.category, res_stray_bid.subtype) == ("bid", "bid_bulletin")

    # 5) bulletinType=21 / 23 精确归入 prequalification / termination
    res_pre = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
        request_body={"page": 1, "limit": 1000, "bulletinType": "21"},
        payload={"code": 0, "page": {"totalCount": 50, "pageSize": 1000, "totalPage": 1, "currPage": 1, "list": []}},
        active_category="bid",
        active_subtype="bid_bulletin",
    )
    assert (res_pre.category, res_pre.subtype) == ("bid", "prequalification")

    res_term = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
        request_body={"page": 1, "limit": 1000, "bulletinType": "23"},
        payload={"code": 0, "page": {"totalCount": 50, "pageSize": 1000, "totalPage": 1, "currPage": 1, "list": []}},
        active_category="bid",
        active_subtype="bid_bulletin",
    )
    assert (res_term.category, res_term.subtype) == ("bid", "termination")


def test_performance_publicity_list_and_achieve_detail_parsing() -> None:
    """中标业绩公示使用 gatewayExpert/getBidInformationList 与 POST getAchieveDetail。"""
    r = _router()

    res_list = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getBidInformationList",
        request_body={"page": 1, "limit": 1000, "flag": 2, "isPublic": "0"},
        payload={
            "code": 0,
            "page": {
                "totalCount": 12345,
                "pageSize": 1000,
                "totalPage": 13,
                "currPage": 1,
                "list": [
                    {
                        "uuid": "ach-001",
                        "bidProjectName": "2026年某省5G基站配套工程",
                        "extend3": "2026-11-28 10:20:00",
                    }
                ],
            },
        },
        active_category="award",
        active_subtype="performance_publicity",
    )
    assert res_list.kind == "list"
    assert (res_list.category, res_list.subtype) == ("award", "performance_publicity")
    assert res_list.total_count == 12345 and res_list.total_pages == 13
    assert len(res_list.list_items) == 1
    assert res_list.list_items[0].title == "2026年某省5G基站配套工程"
    assert res_list.list_items[0].publish_date == "2026-11-28"

    res_detail = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getAchieveDetail",
        request_body={"uuid": "ach-001", "bidProjectName": "2026年某省5G基站配套工程"},
        payload={
            "code": 0,
            "bidRecordTEntity": {
                "bidProjectName": "2026年某省5G基站配套工程",
                "bidUser": "中国电信某省分公司",
                "bidProjectCode": "DX-2026-001",
                "nationFlag": "工程",
                "bidType": "施工",
                "zbData": [
                    {
                        "uuid": "pkg-1",
                        "bidPackageName": "标段一",
                        "bidPackageCode": "B01",
                        "acceptanceBidder": "中通服建设有限公司",
                        "winningPrice": "1234.56万元",
                        "bidShare": "100%",
                        "bidAcceptanceNotificaiton": "2026-11-28",
                    }
                ],
            },
        },
        active_category="award",
        active_subtype="performance_publicity",
    )
    assert res_detail.kind == "detail"
    assert res_detail.detail_record is not None
    assert res_detail.detail_record.uuid == "ach-001"
    assert res_detail.detail_record.subtype == "performance_publicity"
    assert "中通服建设有限公司" in res_detail.detail_record.html_content
    assert "1234.56万元" in res_detail.detail_record.html_content


def test_placeholder_1970_date_falls_back_to_bid_publish_date() -> None:
    """中标业绩公示 extend3 为 1970-01-01 占位值时，必须跳过并回退取 bidPublishDate。"""
    r = _router()
    res_list = r.classify_and_parse(
        url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayExpert/getBidInformationList",
        request_body={"page": 1, "limit": 15, "flag": 2, "isPublic": "0"},
        payload={
            "code": 0,
            "page": {
                "totalCount": 1,
                "pageSize": 15,
                "totalPage": 1,
                "currPage": 1,
                "list": [
                    {
                        "uuid": "ach-1970",
                        "bidProjectName": "2016年某基站外市电引入工程",
                        "extend3": "1970-01-01 00:00:00",
                        "bidPublishDate": "2016-07-04 00:00:00",
                    }
                ],
            },
        },
        active_category="award",
        active_subtype="performance_publicity",
    )
    assert res_list.kind == "list"
    assert len(res_list.list_items) == 1
    assert res_list.list_items[0].publish_date == "2016-07-04"
