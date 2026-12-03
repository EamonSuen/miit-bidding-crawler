"""服务端页大小同步与大页末页判定单元测试。"""

from rich.console import Console

from miit_tenders.collector.browser_collector import BrowserCollector
from miit_tenders.collector.response_router import ParsedResponse


def _collector(page_size: int) -> BrowserCollector:
    collector = object.__new__(BrowserCollector)
    collector.page_size = page_size
    collector._page_size_synced = False
    collector.session_stats = {"effective_page_size": 0}
    collector.console = Console(record=True)
    return collector


def test_adopts_requested_page_size() -> None:
    collector = _collector(500)
    collector._sync_server_page_size(ParsedResponse(kind="list", url="u", page_size=500))
    assert collector.page_size == 500
    assert collector.session_stats["effective_page_size"] == 500


def test_follows_server_clamp() -> None:
    collector = _collector(500)
    collector._sync_server_page_size(ParsedResponse(kind="list", url="u", page_size=200))
    assert collector.page_size == 200
    assert collector.session_stats["effective_page_size"] == 200


def test_ignores_missing_page_size() -> None:
    collector = _collector(500)
    collector._sync_server_page_size(ParsedResponse(kind="list", url="u", page_size=None))
    assert collector.page_size == 500
    assert collector._page_size_synced is False


def test_click_next_page_stops_at_server_total_pages() -> None:
    """大页模式下前端不会禁用下一页按钮，应在超过服务端总页数时直接返回 end。"""
    collector = _collector(1000)
    # 传入 None 作为 page：若试图访问 DOM 会立刻抛错，证明已提前截断
    assert collector._click_next_page(None, 121, "中标候选人公示", remote_total_pages=120) == "end"


def test_recover_oversized_page_bisects_poison_record_and_bridges_resume(tmp_path) -> None:
    """第 35 页（1000 条/页）含单条 >5MB 坏记录时，应二分拆页找回 975 条并无缝跳过坏片续采至第 48 页。"""
    import dataclasses
    from pathlib import Path
    from miit_tenders.config import load_config

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()

    collector = BrowserCollector(cfg, console=Console(record=True), page_size=1000)
    collector._sleep_interval = lambda _a, _b: None  # type: ignore[method-assign]
    collector.current_filter_hash = "default"
    spec = cfg.subtypes["bid_bulletin"]

    # 预置第 1~34 页与第 36~47 页已覆盖，仅第 35 页 [34000, 35000) 是缺口
    for pg in [*range(1, 35), *range(36, 48)]:
        collector.state_db.record_list_page(
            category="bid",
            subtype="bid_bulletin",
            page_num=pg,
            total_count=126_963,
            total_pages=127,
            item_count=1000,
            request_body={"page": pg, "limit": 1000},
            filter_hash="default",
        )
    assert collector._resume_page("bid", "bid_bulletin") == 35

    # 模拟偏移 34,580 处存在 1 条触发 Jackson >5MB 上限的坏记录
    poison_offset = 34_580
    seen_jumps: list[tuple[int, int]] = []

    class _DummyPage:
        def is_closed(self) -> bool:
            return False

    def fake_jump(
        _page,
        target_page: int,
        _label: str,
        *,
        page_size_override: int | None = None,
    ) -> str:
        sub_limit = page_size_override or 1000
        seen_jumps.append((target_page, sub_limit))
        lo = (target_page - 1) * sub_limit
        hi = target_page * sub_limit
        if lo <= poison_offset < hi:
            return "oversized"
        collector.state_db.record_list_page(
            category="bid",
            subtype="bid_bulletin",
            page_num=target_page,
            total_count=126_963,
            total_pages=(126_963 + sub_limit - 1) // sub_limit,
            item_count=sub_limit,
            request_body={"page": target_page, "limit": sub_limit},
            filter_hash="default",
        )
        collector.last_list_event = ParsedResponse(
            kind="list",
            url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
            category="bid",
            subtype="bid_bulletin",
            page_num=target_page,
            page_size=sub_limit,
            total_count=126_963,
            total_pages=(126_963 + sub_limit - 1) // sub_limit,
            list_items=[],
        )
        collector.session_stats["new_items"] += sub_limit
        return "ok"

    collector._jump_to_page = fake_jump  # type: ignore[method-assign]
    try:
        res = collector._recover_oversized_page(
            _DummyPage(),
            spec,
            failed_page=35,
            failed_page_size=1000,
            total_count=126_963,
        )
        assert res["recovered_items"] == 975
        assert res["skipped_items"] == 25
        assert res["sub_pages_ok"] == 7
        assert len(seen_jumps) == 11
        assert collector._route_list_override is None
        # 拆页后恢复 1000 条/页的总页数换算必须仍为 127，不能被 25 条/页的 5079 污染
        assert collector._resolve_total_pages() == 127
        # 缺口第 35 页已桥接完毕，断点应直接跨越已采的 36~47 页跳至第 48 页
        assert collector._resume_page("bid", "bid_bulletin") == 48
    finally:
        collector.close()


def test_response_listener_detects_stream_constraints_on_http_500_and_200(tmp_path) -> None:
    """无论服务端以 HTTP 500 还是 HTTP 200+code=500 返回 5MB 超限错误，监听器都应立即捕获并唤醒。"""
    import dataclasses
    import json
    from pathlib import Path
    from miit_tenders.config import load_config

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()

    collector = BrowserCollector(cfg, console=Console(record=True), page_size=1000)
    handlers: list = []

    class _FakePage:
        url = "https://txzbgl.miit.gov.cn/#/gateway/list"

        def on(self, event: str, fn) -> None:
            if event == "response":
                handlers.append(fn)

    class _FakeReq:
        def __init__(self, page_num: int, limit: int) -> None:
            self.post_data = json.dumps({"page": page_num, "limit": limit})

    class _FakeResp:
        def __init__(self, status: int, body: str, page_num: int, limit: int) -> None:
            self.url = "https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList"
            self.status = status
            self.headers = {"content-type": "application/json;charset=UTF-8"}
            self.request = _FakeReq(page_num, limit)
            self._body = body

        def text(self) -> str:
            return self._body

        def json(self):
            return json.loads(self._body)

    err_msg = (
        "Could not read JSON: String length (5046272) exceeds the maximum length (5000000); "
        "nested exception is com.fasterxml.jackson.core.exc.StreamConstraintsException"
    )
    try:
        collector._attach_response_listener(_FakePage())
        assert len(handlers) == 1
        on_resp = handlers[0]

        on_resp(_FakeResp(500, err_msg, 35, 1000))
        assert collector._oversized_seq == 1
        assert collector._last_oversized_error is not None
        assert collector._last_oversized_error["page_num"] == 35
        assert collector._last_oversized_error["page_size"] == 1000

        on_resp(_FakeResp(200, json.dumps({"code": 500, "msg": err_msg}), 70, 500))
        assert collector._oversized_seq == 2
        assert collector._last_oversized_error["page_num"] == 70
        assert collector._last_oversized_error["page_size"] == 500
    finally:
        collector.close()


def test_captcha_wait_aborts_immediately_on_oversized_and_reuses_open_modal(tmp_path) -> None:
    """滑块通过后若接口返回 5MB 超限且前端未关闭滑块弹窗，必须立即打断 wait_for_human 切入拆页。"""
    import dataclasses
    from pathlib import Path
    from miit_tenders.config import load_config

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()

    collector = BrowserCollector(cfg, console=Console(record=True), page_size=1000)
    collector.captcha_guard.rate_limit = dataclasses.replace(
        collector.captcha_guard.rate_limit, captcha_poll_interval=0.01
    )

    class _StuckModalPage:
        url = "https://txzbgl.miit.gov.cn/#/gateway/list"

        def is_closed(self) -> bool:
            return False

    page = _StuckModalPage()
    # 模拟滑块弹窗持续可见；在第 2 次轮询时后台响应监听器捕获到 5MB 超限报错
    polls = 0

    def fake_probe(_page):
        nonlocal polls
        polls += 1
        if polls >= 2:
            collector._oversized_seq += 1
        return True

    collector.captcha_guard._probe_captcha = fake_probe  # type: ignore[method-assign]
    try:
        prev = collector._oversized_seq
        res = collector.captcha_guard.wait_for_human(
            page,
            "招标公告 · 跳转至第 35 页",
            abort_check=lambda: collector._oversized_seq > prev,
        )
        assert res is False
        assert collector._oversized_seq == prev + 1

        # 进入拆页后滑块仍停留在屏幕，_jump_to_page 应直接复用该弹窗而不是点击被遮罩挡住的输入框
        collector._route_list_override = (69, 500)
        polls_reuse = 0

        def fake_probe_reuse(_page):
            nonlocal polls_reuse
            polls_reuse += 1
            if polls_reuse >= 2:
                collector.session_stats["list_pages"] += 1
                return False
            return True

        collector.captcha_guard._probe_captcha = fake_probe_reuse  # type: ignore[method-assign]
        st = collector._jump_to_page(page, 69, "招标公告 · 拆页(500条/页)", page_size_override=500)
        assert st == "ok"
    finally:
        collector.close()


def test_jump_to_page_does_not_click_query_without_route_override_and_filters_expected_pair(
    tmp_path,
) -> None:
    """普通跳页（target_page > 1 且无拆页改写）输入框同值时绝不能点“查询”退回第 1 页，且只认目标子栏目响应。"""
    import dataclasses
    from pathlib import Path
    from miit_tenders.config import load_config

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()

    collector = BrowserCollector(cfg, console=Console(record=True), page_size=500)
    query_clicked = 0
    filled_vals: list[str] = []

    class _FakeInput:
        def __init__(self) -> None:
            self.first = self

        def is_visible(self, timeout: int = 1000) -> bool:
            return True

        def input_value(self, timeout: int = 1000) -> str:
            return "10"

        def click(self) -> None:
            pass

        def fill(self, val: str) -> None:
            filled_vals.append(val)

        def press(self, _key: str) -> None:
            # 模拟先串进来 1 条 bid_bulletin（不应被当成 termination 成功），随后才是真正的 termination
            collector.session_stats["list_pages"] += 1
            collector._subtype_list_pages[("bid", "bid_bulletin")] = 1
            collector._subtype_list_pages[("bid", "termination")] = 1

    class _FakeQueryBtn:
        def __init__(self) -> None:
            self.first = self

        def is_visible(self, timeout: int = 1000) -> bool:
            return True

        def click(self) -> None:
            nonlocal query_clicked
            query_clicked += 1

    class _FakePage:
        url = "https://txzbgl.miit.gov.cn/#/gateway/list"

        def is_closed(self) -> bool:
            return False

        def locator(self, sel: str):
            if "查询" in sel:
                return _FakeQueryBtn()
            return _FakeInput()

    collector.captcha_guard.is_captcha_visible = lambda _p: False  # type: ignore[method-assign]
    collector.captcha_guard.wait_for_human = lambda *_a, **_kw: False  # type: ignore[method-assign]
    try:
        st = collector._jump_to_page(
            _FakePage(),
            10,
            "招标终止公告",
            expected_pair=("bid", "termination"),
        )
        assert st == "ok"
        assert query_clicked == 0
        assert filled_vals == ["", "10"]
    finally:
        collector.close()


def test_collect_subtype_does_not_jump_on_wrong_subtab_when_switch_fails(
    tmp_path, monkeypatch
) -> None:
    """切回「招标终止公告」未生效时，绝不能在「招标公告」页上反复跳页制造死循环，切回后再精确跳第 10 页。"""
    import dataclasses
    from pathlib import Path
    from miit_tenders.config import load_config
    from miit_tenders.models import RawListItem

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()

    collector = BrowserCollector(cfg, console=Console(record=True), page_size=500)
    collector._sleep_interval = lambda _a, _b: None  # type: ignore[method-assign]
    monkeypatch.setattr("miit_tenders.collector.browser_collector.time.sleep", lambda _s: None)
    spec = cfg.subtypes["termination"]

    # 预置招标终止公告已采 1~9 页（共 4500 条），应续采第 10 页
    for pg in range(1, 10):
        collector.state_db.record_list_page(
            category="bid",
            subtype="termination",
            page_num=pg,
            total_count=5000,
            total_pages=10,
            item_count=500,
            request_body={"page": pg, "limit": 500, "bulletinType": "23"},
            filter_hash="default",
        )

    # 验证上下文构造包含正确的同大类兄弟标签与其他大类排除标签
    ctx = collector._subtab_label_context(spec)
    assert ctx["targetLabel"] == "招标终止公告"
    assert set(ctx["siblingLabels"]) == {"招标公告", "资格预审公告", "招标终止公告"}
    assert "中标候选人公示" in ctx["otherCategoryLabels"]

    on_termination = False
    ensure_calls = 0
    jumps_seen: list[tuple[int, bool]] = []

    class _DummyPage:
        url = "https://txzbgl.miit.gov.cn/#/gateway/list"

        def is_closed(self) -> bool:
            return False

    def fake_ensure(_page, _spec, **_kw) -> bool:
        nonlocal on_termination, ensure_calls
        ensure_calls += 1
        # 第 1 次（初次进入）模拟未成功切到招标终止公告；第 2 次（恢复重试）成功切到招标终止公告
        if ensure_calls >= 2:
            on_termination = True
            return True
        return False

    def fake_on_expected(_page, _spec) -> bool:
        return on_termination

    def fake_jump(_page, target_page: int, _label: str, *, expected_pair=None, **_kw) -> str:
        jumps_seen.append((target_page, on_termination))
        assert expected_pair == ("bid", "termination")
        collector.last_list_event = ParsedResponse(
            kind="list",
            url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
            category="bid",
            subtype="termination",
            page_num=target_page,
            page_size=500,
            total_count=5000,
            total_pages=10,
            list_items=[
                RawListItem(
                    uuid="term-10-1",
                    category="bid",
                    subtype="termination",
                    title="某项目招标终止公告",
                    publish_date="2026-04-01",
                )
            ],
        )
        collector._subtype_list_pages[("bid", "termination")] = (
            collector._subtype_list_pages.get(("bid", "termination"), 0) + 1
        )
        return "ok"

    collector._ensure_on_subtype = fake_ensure  # type: ignore[method-assign]
    collector._is_on_expected_subtype = fake_on_expected  # type: ignore[method-assign]
    collector._jump_to_page = fake_jump  # type: ignore[method-assign]
    collector.captcha_guard.wait_for_human = lambda *_a, **_kw: False  # type: ignore[method-assign]

    try:
        collector._collect_subtype(
            _DummyPage(),
            spec,
            start_date="",
            end_date="",
            start_page=1,
            max_pages=0,
            resume=True,
            fetch_details=False,
            all_validity=False,
        )
        # 绝不能在 on_termination=False 时触发跳页；切回后只跳 1 次第 10 页并正常到达末页完成
        assert jumps_seen == [(10, True)]
    finally:
        collector.close()


def test_is_on_expected_subtype_uses_network_truth_and_invalidates_on_reload(tmp_path) -> None:
    """收到目标子栏目（bulletinType=23）列表响应且未刷新时不得误报离开栏目；整页重载或切走后立即失效。"""
    import dataclasses
    from pathlib import Path
    from miit_tenders.config import load_config

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()

    collector = BrowserCollector(cfg, console=Console(record=True), page_size=300)
    spec = cfg.subtypes["termination"]
    listeners: dict[str, list] = {}

    class _FakePage:
        url = "https://txzbgl.miit.gov.cn/#/gateway/list"

        def is_closed(self) -> bool:
            return False

        def on(self, event: str, fn) -> None:
            listeners.setdefault(event, []).append(fn)

    page = _FakePage()
    collector._attach_response_listener(page)
    # 模拟 DOM 样式未识别出激活态、但也没有高亮其他兄弟标签
    dom_info = {"found": True, "active": False, "otherSiblingActive": False}
    collector._inspect_subtab = lambda _p, _s, **_kw: dom_info  # type: ignore[method-assign]

    try:
        # 1) 初始仅收过招标公告（bid_bulletin），判定不在招标终止公告
        collector._handle_parsed_response(
            ParsedResponse(
                kind="list",
                url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
                category="bid",
                subtype="bid_bulletin",
                page_num=1,
                page_size=300,
                total_count=124464,
                total_pages=415,
                list_items=[],
            )
        )
        assert collector._is_on_expected_subtype(page, spec) is False

        # 2) 收到招标终止公告（termination）列表响应且未重载，应确认留在目标栏目（不再误报“页面已刷新”）
        collector._handle_parsed_response(
            ParsedResponse(
                kind="list",
                url="https://txzbgl.miit.gov.cn/zbtb/gateway/gatewayPublicity/bidBulletinList",
                category="bid",
                subtype="termination",
                page_num=1,
                page_size=300,
                total_count=13714,
                total_pages=46,
                list_items=[],
            )
        )
        assert collector._is_on_expected_subtype(page, spec) is True

        # 3) 若顶部栏明确高亮了其他兄弟标签（如人工切回招标公告），立即判定已离开
        dom_info["otherSiblingActive"] = True
        assert collector._is_on_expected_subtype(page, spec) is False
        dom_info["otherSiblingActive"] = False
        assert collector._is_on_expected_subtype(page, spec) is True

        # 4) 真正发生整页刷新（domcontentloaded）后，网络真值立即失效，正常触发自愈恢复
        for fn in listeners.get("domcontentloaded", []):
            fn()
        assert collector._is_on_expected_subtype(page, spec) is False
    finally:
        collector.close()
