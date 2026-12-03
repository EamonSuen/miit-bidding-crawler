"""步骤二并行编队与工作进程容错单元测试。"""

from __future__ import annotations

import dataclasses
import json
import sys
import types
from pathlib import Path
from typing import Any

from rich.console import Console

from miit_tenders.collector.browser_collector import BrowserCollector
from miit_tenders.collector.detail_fleet import (
    _WorkerState,
    _decay_worker_delay_scale,
    _dedupe_slots_by_ip,
    _is_site_wide_storm,
    _is_worker_stalled,
    _next_cooldown,
    _next_delay_scale,
    _next_standby_cooldown,
    _render_nodes_panel,
    _update_worker_health_from_line,
    _worker_command,
    run_fleet,
)
from miit_tenders.collector.detail_worker import (
    EXIT_CAPTCHA,
    _AdaptivePacer,
    _EtaColumn,
    _ProgressTracker,
    _SafeCountColumn,
    _SafePercentColumn,
    _backoff_seconds,
    _parse_retry_after,
    run_detail_backfill,
)
from miit_tenders.config import load_config
from miit_tenders.models import RawListItem
from miit_tenders.net.gateway import EgressSlot
from miit_tenders.net.socks_probe import ProbeResult
from miit_tenders.net.vless import parse_links


def test_dedupe_slots_by_ip_keeps_fastest_per_ip() -> None:
    s1 = EgressSlot(index=0, name="A", socks_port=21000, http_port=22000, egress_ip="1.1.1.1", latency_ms=420.0)
    s2 = EgressSlot(index=1, name="B", socks_port=21001, http_port=22001, egress_ip="1.1.1.1", latency_ms=180.0)
    s3 = EgressSlot(index=2, name="C", socks_port=21002, http_port=22002, egress_ip="2.2.2.2", latency_ms=300.0)

    unique, skipped = _dedupe_slots_by_ip([s1, s2, s3])
    assert [s.name for s in unique] == ["B", "C"]
    assert [s.name for s in skipped] == ["A"]


def test_worker_command_headless_default_and_headed_opt_in(tmp_path: Path) -> None:
    cfg = load_config(Path(__file__).resolve().parents[1])
    slot = EgressSlot(index=0, name="S1", socks_port=21000, http_port=22000)

    cmd_default = _worker_command(
        cfg,
        slot=slot,
        worker_index=1,
        target="all",
        limit=0,
        follow=True,
        poll_interval=5.0,
        concurrency=1,
        delay_min=0.8,
        delay_max=1.2,
        channel="chrome",
    )
    assert "--headless" in cmd_default
    assert "--follow" in cmd_default
    assert "--proxy" in cmd_default and slot.socks_url in cmd_default

    cmd_headed = _worker_command(
        cfg,
        slot=slot,
        worker_index=1,
        target="all",
        limit=10,
        follow=False,
        poll_interval=5.0,
        concurrency=1,
        delay_min=0.8,
        delay_max=1.2,
        channel="chrome",
        headless=False,
    )
    assert "--headless" not in cmd_headed
    assert "--follow" not in cmd_headed


class _FakePage:
    def __init__(self, handler: Any) -> None:
        self.url = "https://txzbgl.miit.gov.cn/#/gateway"
        self._handler = handler
        self._closed = False
        self.goto_calls: list[tuple[str, str]] = []

    def is_closed(self) -> bool:
        return self._closed

    def goto(self, url: str, wait_until: str = "domcontentloaded", timeout: int = 35_000) -> None:
        self.goto_calls.append((url, wait_until))

    def evaluate(self, _js: str, arg: dict[str, Any]) -> list[dict[str, Any]]:
        assert "items" in arg and "timeoutMs" in arg
        return self._handler(arg["items"])


class _FakeContext:
    def __init__(self, page: _FakePage) -> None:
        self.pages = [page]
        self.routed = False

    def route(self, _pattern: str, _handler: Any) -> None:
        self.routed = True

    def close(self) -> None:
        self.pages[0]._closed = True


class _FakePlaywrightCM:
    def __init__(self, ctx: _FakeContext) -> None:
        self._ctx = ctx

    def __enter__(self) -> object:
        return object()

    def __exit__(self, *_: object) -> None:
        pass


def _make_isolated_collector(tmp_path: Path, monkeypatch: Any, page: _FakePage) -> BrowserCollector:
    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)

    collector = BrowserCollector(cfg, console=Console(record=True), worker_label="test-w1", headless=True)
    ctx = _FakeContext(page)
    monkeypatch.setattr(collector, "_launch_context", lambda _pw: ctx)
    monkeypatch.setattr(collector, "_sleep_interval", lambda _a, _b: None)

    fake_pw_mod = types.ModuleType("playwright.sync_api")
    fake_pw_mod.sync_playwright = lambda: _FakePlaywrightCM(ctx)  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "playwright", types.ModuleType("playwright"))
    monkeypatch.setitem(sys.modules, "playwright.sync_api", fake_pw_mod)
    return collector


def test_detail_worker_limit_does_not_overclaim_and_succeeds(tmp_path: Path, monkeypatch: Any) -> None:
    """--limit 2 时只领取 2 条（不会多领成 3 条导致其他 worker 饥饿或队列空洞）。"""
    seen_uuids: list[str] = []

    def handler(items: list[dict[str, str]]) -> list[dict[str, Any]]:
        out = []
        for it in items:
            seen_uuids.append(it["uuid"])
            body = json.dumps(
                {
                    "code": 0,
                    "msg": "success",
                    "data": {
                        "uuid": it["uuid"],
                        "title": f"公告 {it['uuid']}",
                        "publicityComment": "<p>完整正文内容测试</p>",
                    },
                }
            )
            out.append({"uuid": it["uuid"], "status": 200, "contentType": "application/json", "text": body, "error": ""})
        return out

    page = _FakePage(handler)
    collector = _make_isolated_collector(tmp_path, monkeypatch, page)
    try:
        collector.state_db.upsert_list_items(
            [
                RawListItem(
                    uuid=f"u-{i:03d}",
                    category="award",
                    subtype="candidate_publicity",
                    title=f"公告 {i}",
                    publish_date=f"2026-01-{i:02d}",
                )
                for i in range(1, 7)
            ]
        )
        claimed_sizes: list[int] = []
        orig_claim = collector.state_db.claim_details

        def spy_claim(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            rows = orig_claim(*args, **kwargs)
            claimed_sizes.append(len(rows))
            return rows

        monkeypatch.setattr(collector.state_db, "claim_details", spy_claim)

        rc = run_detail_backfill(
            collector,
            target="candidate_publicity",
            limit=2,
            follow=False,
            concurrency=1,
        )
        assert rc == 0
        assert claimed_sizes == [2]
        assert len(seen_uuids) == 2
        assert page.goto_calls == [(collector.config.gateway_url, "domcontentloaded")]
        # 退出后无残留租约与心跳
        assert collector.state_db.active_detail_workers(120.0) == []
    finally:
        collector.close()


def test_detail_worker_breaks_immediately_on_consecutive_failures_and_releases_claims(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """连续失败达到阈值后必须立刻跳出本批循环、释放剩余租约并返回退出码 1。"""
    call_count = 0

    def handler(items: list[dict[str, str]]) -> list[dict[str, Any]]:
        nonlocal call_count
        call_count += 1
        return [
            {"uuid": it["uuid"], "status": 0, "contentType": "", "text": "", "error": "请求超时 (25s)"}
            for it in items
        ]

    page = _FakePage(handler)
    collector = _make_isolated_collector(tmp_path, monkeypatch, page)
    monkeypatch.setattr("miit_tenders.collector.detail_worker.time.sleep", lambda _s: None)
    try:
        collector.state_db.upsert_list_items(
            [
                RawListItem(
                    uuid=f"fail-{i:03d}",
                    category="award",
                    subtype="candidate_publicity",
                    title=f"公告 {i}",
                    publish_date=f"2026-01-{i:02d}",
                )
                for i in range(1, 13)
            ]
        )
        rc = run_detail_backfill(
            collector,
            target="candidate_publicity",
            limit=0,
            follow=False,
            concurrency=1,
        )
        assert rc == 1
        # 达到 MAX_CONSECUTIVE_FAILURES=5 立即退出，不会把本批 12 条全跑完
        assert call_count == 5
        # 所有 12 条的租约都已释放，其他进程可立即接手
        rows = collector.state_db.claim_details("other-w", [("award", "candidate_publicity")], limit=20)
        assert len(rows) == 12
    finally:
        collector.close()


def test_cli_fleet_child_and_direct_do_not_recurse_into_fleet(tmp_path: Path, monkeypatch: Any) -> None:
    """MIIT_FLEET_CHILD=1 或 --direct 时即使存在 MIIT_EGRESS_LINKS / links.txt 也不得进入 run_fleet。"""
    from miit_tenders import cli

    links_file = tmp_path / "links.txt"
    links_file.write_text(
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@hk.example.com:443?type=tcp&security=tls#HK\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("MIIT_EGRESS_LINKS", str(links_file))

    entered_fleet = False
    entered_single = False

    def fake_fleet(*_a: Any, **_kw: Any) -> int:
        nonlocal entered_fleet
        entered_fleet = True
        return 0

    def fake_single(self: Any, **_kw: Any) -> int:
        nonlocal entered_single
        entered_single = True
        return 0

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.run_fleet", fake_fleet)
    monkeypatch.setattr(BrowserCollector, "run_details_backfill", fake_single)

    # 1) MIIT_FLEET_CHILD=1（子进程）绝不递归进 fleet
    monkeypatch.setenv("MIIT_FLEET_CHILD", "1")
    rc1 = cli.main(["--root", str(tmp_path), "details", "--target", "award", "--limit", "1", "--proxy", "socks5://127.0.0.1:21000"])
    assert rc1 == 0
    assert entered_fleet is False
    assert entered_single is True

    # 2) --direct 忽略 links.txt 和 MIIT_EGRESS_LINKS
    monkeypatch.delenv("MIIT_FLEET_CHILD", raising=False)
    entered_single = False
    rc2 = cli.main(["--root", str(tmp_path), "details", "--target", "award", "--limit", "1", "--direct"])
    assert rc2 == 0
    assert entered_fleet is False
    assert entered_single is True


def test_next_cooldown_exponential_backoff_and_caps() -> None:
    assert [_next_cooldown(i) for i in range(1, 7)] == [30.0, 60.0, 120.0, 240.0, 300.0, 300.0]
    assert [_next_cooldown(i, is_captcha=True) for i in range(1, 6)] == [
        120.0,
        240.0,
        480.0,
        600.0,
        600.0,
    ]


def test_fleet_auto_respawns_failed_worker_after_cooldown_and_reprobe(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """节点异常退出后，编队应冷却 → 重探测 → 自动拉起，而不是让该节点彻底闲置。"""
    import io
    from miit_tenders.storage import StateDB

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="pending-1",
                    category="award",
                    subtype="candidate_publicity",
                    title="待采公告",
                    publish_date="2026-01-01",
                )
            ]
        )

    endpoints, _ = parse_links(
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@hk.example.com:443?type=tcp&security=tls#HK-1"
    )
    slot = EgressSlot(index=0, name="HK-1", socks_port=21000, http_port=22000, egress_ip="1.2.3.4", latency_ms=100.0, ok=True)

    stopped_gw: list[bool] = []
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.running_state", lambda _r: None)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.start", lambda self, probe=True: [slot])
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.read_state", lambda _r: {})
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.stop", lambda self: stopped_gw.append(True) or True)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.BASE_RESTART_COOLDOWN_S", 0.05)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.StateDB.detect_concurrent_writer", lambda self, w=3.0: False)

    # 模拟探测：第一次重探测失败，第二次恢复成功
    probe_calls = 0

    def fake_probe(_host: str, _port: int, timeout: float = 10.0, **_kw: Any) -> ProbeResult:
        nonlocal probe_calls
        probe_calls += 1
        if probe_calls == 1:
            raise RuntimeError("temporary network glitch")
        return ProbeResult(ip="1.2.3.4", latency_ms=90.0, source="test")

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.fetch_egress_ip", fake_probe)

    # 模拟子进程：首次启动返回退出码 1（异常），恢复拉起后返回 0（正常完成）
    spawn_calls = 0

    class _FakePopen:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            nonlocal spawn_calls
            spawn_calls += 1
            self._code = 1 if spawn_calls == 1 else 0
            self.stdout = io.StringIO(f"run {spawn_calls}\n")

        def poll(self) -> int:
            return self._code

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.subprocess.Popen", _FakePopen)

    console = Console(force_terminal=True, record=True, width=120)
    rc = run_fleet(cfg, console, endpoints=endpoints, target="candidate_publicity", limit=0, follow=False)
    assert rc == 0
    assert spawn_calls == 2
    assert probe_calls == 2
    assert stopped_gw == [True]
    assert EXIT_CAPTCHA == 3
    rendered = console.export_text()
    assert "并行拉取全文" in rendered
    assert "链路已恢复" in rendered
    assert "w1" in rendered
    assert "1.2.3.4" in rendered


def test_nodes_panel_renders_live_health_and_countdown() -> None:
    now = 1000.0
    w1 = _WorkerState(
        index=1,
        prefix="[w1]",
        slot=EgressSlot(index=0, name="N1", socks_port=21000, http_port=22000, egress_ip="95.163.197.49"),
        quota=0,
        status="running",
    )
    _update_worker_health_from_line(w1, "✓ 2026-12-01 | 某招标公告")
    w1.last_ok_at = now - 2.0

    w2 = _WorkerState(
        index=2,
        prefix="[w2]",
        slot=EgressSlot(index=1, name="N2", socks_port=21001, http_port=22001, egress_ip="104.243.23.221"),
        quota=0,
        status="cooling",
        next_retry_at=now + 18.0,
        total_restarts=0,
    )
    _update_worker_health_from_line(w2, "返回内容非 JSON（HTTP 200）")

    w3 = _WorkerState(
        index=3,
        prefix="[w3]",
        slot=EgressSlot(index=2, name="N3", socks_port=21002, http_port=22002, egress_ip="162.248.79.28"),
        quota=0,
        status="probing",
    )

    c = Console(force_terminal=True, record=True, width=120)
    c.print(_render_nodes_panel([w1, w2, w3], now))
    out = c.export_text()
    assert "w1" in out and "正常" in out and "+1 条" in out and "95.163.197.49" in out
    assert "w2" in out and "冷却 18s" in out and "非JSON重试" in out and "第1次恢复" in out
    assert "w3" in out and "探测中" in out


def test_adaptive_pacer_balances_fast_and_slow_nodes_and_aimd() -> None:
    pacer = _AdaptivePacer(0.8, 1.2, batch_size=1)
    assert pacer.target_cycle > pacer.floor_cycle

    # 快节点（RTT 0.1s）会被平滑限速到目标周期；慢节点（RTT 1.3s）只需极短呼吸间隔
    fast_lo, fast_hi = pacer.sleep_range(elapsed=0.1)
    slow_lo, slow_hi = pacer.sleep_range(elapsed=1.3)
    assert fast_lo > 1.0 and fast_hi > fast_lo
    assert slow_lo == pacer.min_post_gap
    assert slow_hi < fast_lo

    # 命中限流后乘性降速，并记住安全下界（learned_floor）
    before = pacer.target_cycle
    slowed = pacer.on_throttle(severe=True)
    assert slowed > before
    assert pacer.learned_floor > before

    # 连续稳定成功会逐步回探提速，但不会在短时间内跌穿 learned_floor
    for _ in range(100):
        pacer.on_success()
    assert pacer.target_cycle < slowed
    assert pacer.target_cycle >= pacer.learned_floor

    # 长时间零告警运行后，learned_floor 才会缓慢松动回调
    prev_floor = pacer.learned_floor
    for _ in range(120):
        pacer.on_success()
    assert pacer.learned_floor < prev_floor


def test_backoff_seconds_exponential_by_outcome() -> None:
    assert [_backoff_seconds(i, "backoff") for i in range(1, 6)] == [12.0, 24.0, 48.0, 75.0, 75.0]
    assert [_backoff_seconds(i, "soft_limit") for i in range(1, 6)] == [10.0, 20.0, 40.0, 60.0, 60.0]
    gw_seq = [_backoff_seconds(i, "gateway") for i in range(1, 6)]
    assert gw_seq[0] == 4.0 and gw_seq == sorted(gw_seq) and gw_seq[-1] == 45.0
    assert _backoff_seconds(1, "session_refresh") == 12.0
    retry_seq = [_backoff_seconds(i, "retry") for i in range(1, 5)]
    assert retry_seq[0] == 3.0 and retry_seq == sorted(retry_seq) and retry_seq[-1] <= 30.0
    # Retry-After 与抖动融合
    assert _backoff_seconds(1, "backoff", retry_after=35.0) == 35.0
    jittered = [_backoff_seconds(1, "backoff", jitter=True) for _ in range(20)]
    assert all(9.5 <= v <= 14.5 for v in jittered)
    assert _parse_retry_after("42") == 42.0
    assert _parse_retry_after("999") == 120.0
    assert _parse_retry_after("") == 0.0


def test_detail_worker_throttles_remembers_slower_pace_and_recovers(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """遇到 2 次限流后应自动退避、刷新首页并放缓后续节拍，而不是直接退出或原速猛冲。"""
    attempt = 0

    def handler(items: list[dict[str, str]]) -> list[dict[str, Any]]:
        nonlocal attempt
        attempt += 1
        out = []
        for it in items:
            if attempt in (2, 3):
                out.append(
                    {"uuid": it["uuid"], "status": 429, "contentType": "text/plain", "text": "rate limit", "error": ""}
                )
            else:
                body = json.dumps(
                    {
                        "code": 0,
                        "msg": "success",
                        "data": {
                            "uuid": it["uuid"],
                            "title": f"公告 {it['uuid']}",
                            "publicityComment": "<p>完整正文内容</p>",
                        },
                    }
                )
                out.append(
                    {"uuid": it["uuid"], "status": 200, "contentType": "application/json", "text": body, "error": ""}
                )
        return out

    page = _FakePage(handler)
    collector = _make_isolated_collector(tmp_path, monkeypatch, page)
    recorded_sleeps: list[tuple[float, float]] = []
    backoff_sleeps: list[float] = []
    monkeypatch.setattr(collector, "_sleep_interval", lambda a, b: recorded_sleeps.append((a, b)))
    monkeypatch.setattr(
        "miit_tenders.collector.detail_worker.time.sleep", lambda s: backoff_sleeps.append(s)
    )
    try:
        collector.state_db.upsert_list_items(
            [
                RawListItem(
                    uuid=f"ok-{i:03d}",
                    category="award",
                    subtype="candidate_publicity",
                    title=f"公告 {i}",
                    publish_date=f"2026-01-{i:02d}",
                )
                for i in range(1, 4)
            ]
        )
        rc = run_detail_backfill(
            collector,
            target="candidate_publicity",
            limit=3,
            follow=False,
            concurrency=1,
            delay_min=0.8,
            delay_max=1.2,
        )
        assert rc == 0
        # 2 次 429 后应退避并触发第 2 次 open_origin 刷新会话
        assert len(backoff_sleeps) >= 2
        assert len(page.goto_calls) == 2
        # 限流恢复后的休眠区间应明显高于限流前，证明 AIMD 降速记忆生效
        assert len(recorded_sleeps) >= 2
        assert recorded_sleeps[-1][0] > recorded_sleeps[0][0]
    finally:
        collector.close()


def test_next_delay_scale_and_fleet_remembers_pace_on_respawn(
    tmp_path: Path, monkeypatch: Any
) -> None:
    assert _next_delay_scale(1.0, is_captcha=True) == 1.5
    assert _next_delay_scale(1.0, throttled=True, ran_for=60.0) == 1.25
    assert _next_delay_scale(1.0, throttled=True, ran_for=60.0, site_wide_storm=True) == 1.0
    assert _next_delay_scale(1.0, throttled=False, ran_for=60.0) == 1.0
    assert _next_delay_scale(1.5, throttled=False, ran_for=300.0) < 1.5

    import io
    from miit_tenders.storage import StateDB

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="pending-scale-1",
                    category="award",
                    subtype="candidate_publicity",
                    title="待采公告",
                    publish_date="2026-01-01",
                )
            ]
        )

    endpoints, _ = parse_links(
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@hk.example.com:443?type=tcp&security=tls#HK-1"
    )
    slot = EgressSlot(
        index=0, name="HK-1", socks_port=21000, http_port=22000, egress_ip="1.2.3.4", latency_ms=80.0, ok=True
    )

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.running_state", lambda _r: None)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.start", lambda self, probe=True: [slot])
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.read_state", lambda _r: {})
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.stop", lambda self: True)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.CAPTCHA_RESTART_COOLDOWN_S", 0.05)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.StateDB.detect_concurrent_writer", lambda self, w=3.0: False)
    monkeypatch.setattr(
        "miit_tenders.collector.detail_fleet.fetch_egress_ip",
        lambda *_a, **_kw: ProbeResult(ip="1.2.3.4", latency_ms=80.0, source="test"),
    )

    spawned_cmds: list[list[str]] = []

    class _FakePopen:
        def __init__(self, cmd: list[str], *_a: Any, **_kw: Any) -> None:
            spawned_cmds.append(cmd)
            self._code = EXIT_CAPTCHA if len(spawned_cmds) == 1 else 0
            self.stdout = io.StringIO("触发滑块验证\n" if len(spawned_cmds) == 1 else "ok\n")

        def poll(self) -> int:
            return self._code

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.subprocess.Popen", _FakePopen)

    console = Console(force_terminal=False, record=True, width=120)
    rc = run_fleet(
        cfg,
        console,
        endpoints=endpoints,
        target="candidate_publicity",
        limit=0,
        follow=False,
        delay_min=0.8,
        delay_max=1.2,
    )
    assert rc == 0
    assert len(spawned_cmds) == 2
    first_min = float(spawned_cmds[0][spawned_cmds[0].index("--delay-min") + 1])
    second_min = float(spawned_cmds[1][spawned_cmds[1].index("--delay-min") + 1])
    # 基准 --delay-min 保持不变，降速倍率通过独立的 --pace-scale 传递，允许子进程完整回探
    assert first_min == 0.8
    assert second_min == 0.8
    assert "--pace-scale" not in spawned_cmds[0]
    assert float(spawned_cmds[1][spawned_cmds[1].index("--pace-scale") + 1]) == 1.5


def test_fleet_defers_respawn_when_reprobed_ip_conflicts_with_active_worker(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """动态代理重探测到的出口 IP 若与当前活跃节点冲突，应暂缓拉起避免同 IP 互踩。"""
    import io
    from miit_tenders.storage import StateDB

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="pending-ip-1",
                    category="award",
                    subtype="candidate_publicity",
                    title="待采公告",
                    publish_date="2026-01-01",
                )
            ]
        )

    endpoints, _ = parse_links(
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@a.example.com:443?type=tcp&security=tls#A\n"
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@b.example.com:443?type=tcp&security=tls#B\n"
    )
    slots = [
        EgressSlot(index=0, name="A", socks_port=21000, http_port=22000, egress_ip="1.1.1.1", latency_ms=80.0, ok=True),
        EgressSlot(index=1, name="B", socks_port=21001, http_port=22001, egress_ip="2.2.2.2", latency_ms=90.0, ok=True),
    ]

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.running_state", lambda _r: None)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.start", lambda self, probe=True: slots)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.read_state", lambda _r: {})
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.stop", lambda self: True)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.BASE_RESTART_COOLDOWN_S", 0.05)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.StateDB.detect_concurrent_writer", lambda self, w=3.0: False)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.time.sleep", lambda _s: None)

    probe_ips = iter(["1.1.1.1", "3.3.3.3"])

    def fake_probe(_host: str, _port: int, timeout: float = 10.0, **_kw: Any) -> ProbeResult:
        return ProbeResult(ip=next(probe_ips), latency_ms=90.0, source="test")

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.fetch_egress_ip", fake_probe)

    w1_proc: Any = None
    spawned_labels: list[str] = []

    class _FakePopen:
        def __init__(self, cmd: list[str], *_a: Any, **_kw: Any) -> None:
            nonlocal w1_proc
            label = cmd[cmd.index("--worker-label") + 1]
            spawned_labels.append(label)
            self.label = label
            self.stdout = io.StringIO("run\n")
            if label == "w1":
                self._code: int | None = None
                w1_proc = self
            elif spawned_labels.count("w2") == 1:
                self._code = 1
            else:
                self._code = 0
                if w1_proc is not None:
                    w1_proc._code = 0

        def poll(self) -> int | None:
            return self._code

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.subprocess.Popen", _FakePopen)

    console = Console(force_terminal=False, record=True, width=120)
    rc = run_fleet(cfg, console, endpoints=endpoints, target="candidate_publicity", limit=0, follow=False)
    assert rc == 0
    assert spawned_labels == ["w1", "w2", "w2"]
    assert "冲突" in console.export_text()


def test_progress_tracker_excludes_historical_base_and_resets_follow_waves() -> None:
    """历史已采 12 万条时切到新栏目 1,000 条，进度条必须从 0% 起步，且新波次自动重置。"""
    tracker = _ProgressTracker(
        session_start_done=120_000, started_at=100.0, limit=0, follow=True
    )

    # 启动时已有 1,000 条待采：0/1,000（而非 120,000/121,000 = 99.2% → 100%）
    s0 = tracker.snapshot(120_000, 1_000, 100.0)
    assert s0.completed == 0 and s0.total == 1_000 and not s0.idle and not s0.reset_task

    # 采完 400 条（剩 600 条）：400/1,000 = 40.0%
    s1 = tracker.snapshot(120_400, 600, 220.0)
    assert s1.completed == 400 and s1.total == 1_000 and round(s1.rate_per_min) == 200

    # 步骤一同时新入库 1,000 条（待采涨到 1,600）：分母平滑扩大到 2,000
    s2 = tracker.snapshot(120_400, 1_600, 222.0)
    assert s2.completed == 400 and s2.total == 2_000 and not s2.reset_task

    # 全部采完进入等待：2,000/2,000，idle=True
    s3 = tracker.snapshot(122_000, 0, 700.0)
    assert s3.completed == 2_000 and s3.total == 2_000 and s3.idle

    # 长时间等待后切到下一个栏目写入 500 条（且在两次刷新间已被拉取 5 条）：
    # 自动开启新一波进度 5/500，并通知重置进度条计时器
    s4 = tracker.snapshot(122_000, 0, 1298.0)
    assert s4.idle
    s5 = tracker.snapshot(122_005, 495, 1300.0)
    assert s5.reset_task is True
    assert s5.completed == 5 and s5.total == 500 and not s5.idle
    assert round(s5.rate_per_min) == 150


def test_progress_tracker_idle_start_and_limit_mode() -> None:
    # 1) --follow 空闲启动时 total=None（脉冲等待），首波到来后重置为 0/800
    idle_tracker = _ProgressTracker(
        session_start_done=50_000, started_at=10.0, limit=0, follow=True
    )
    a0 = idle_tracker.snapshot(50_000, 0, 10.0)
    assert a0.total is None and a0.completed == 0 and a0.idle
    a1 = idle_tracker.snapshot(50_000, 800, 30.0)
    assert a1.reset_task is True and a1.total == 800 and a1.completed == 0 and not a1.idle

    # 2) --limit 200 模式直接追踪 0 -> 200，不混入历史 50,000
    lim_tracker = _ProgressTracker(
        session_start_done=50_000, started_at=0.0, limit=200, follow=False
    )
    b0 = lim_tracker.snapshot(50_000, 5_000, 0.0)
    assert b0.completed == 0 and b0.total == 200
    b1 = lim_tracker.snapshot(50_100, 4_900, 60.0)
    assert b1.completed == 100 and b1.total == 200 and round(b1.rate_per_min) == 100

    # 3) --limit 大于实际待采条数时，分母封顶为实际待采数，避免卡在半途
    small_tracker = _ProgressTracker(
        session_start_done=50_000, started_at=0.0, limit=500, follow=False
    )
    c0 = small_tracker.snapshot(50_000, 120, 0.0)
    assert c0.completed == 0 and c0.total == 120


def test_safe_percent_column_never_rounds_incomplete_to_100() -> None:
    """只要还有哪怕 1 条未采，百分比必须封顶 99.9%，绝不四舍五入显示 100%。"""
    from rich.progress import BarColumn, Progress, TextColumn

    buf_console = Console(force_terminal=True, record=True, width=120)
    prog = Progress(
        TextColumn("{task.description}"),
        BarColumn(bar_width=20),
        _SafePercentColumn(),
        _SafeCountColumn(),
        _EtaColumn(),
        console=buf_console,
    )
    prog.add_task("未完成", total=10_000, completed=9_999)
    prog.add_task("刚完成", total=10_000, completed=10_000)
    prog.add_task("待命", total=None, completed=0)
    buf_console.print(prog)
    rendered = buf_console.export_text()
    lines = [line for line in rendered.splitlines() if line.strip()]
    assert "99.9%" in lines[0] and "100" not in lines[0] and "9,999/10,000" in lines[0]
    assert "100.0%" in lines[1] and "10,000/10,000" in lines[1] and "预计" not in lines[1]
    assert "--.-%" in lines[2] and "0/0" in lines[2] and "预计" not in lines[2]


def test_detail_worker_posts_raw_list_json_for_performance_publicity(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """中标业绩公示详情应使用 POST getAchieveDetail 并携带原始列表记录 JSON。"""
    seen_reqs: list[dict[str, Any]] = []

    def handler(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for it in items:
            seen_reqs.append(it)
            body = json.dumps(
                {
                    "code": 0,
                    "bidRecordTEntity": {
                        "bidProjectName": "2026年中标业绩测试项目",
                        "bidUser": "某省联通",
                        "bidProjectCode": "LT-01",
                        "zbData": [
                            {
                                "uuid": "p1",
                                "bidPackageName": "标段1",
                                "acceptanceBidder": "某通信工程公司",
                                "winningPrice": "500万元",
                                "bidShare": "100%",
                                "bidAcceptanceNotificaiton": "2026-12-01",
                            }
                        ],
                    },
                }
            )
            out.append({"uuid": it["uuid"], "status": 200, "contentType": "application/json", "text": body, "error": ""})
        return out

    page = _FakePage(handler)
    collector = _make_isolated_collector(tmp_path, monkeypatch, page)
    try:
        collector.state_db.upsert_list_items(
            [
                RawListItem(
                    uuid="perf-001",
                    category="award",
                    subtype="performance_publicity",
                    title="2026年中标业绩测试项目",
                    publish_date="2026-12-01",
                    raw_json={"uuid": "perf-001", "bidProjectName": "2026年中标业绩测试项目", "extend3": "2026-12-01 09:00:00"},
                )
            ]
        )
        rc = run_detail_backfill(
            collector,
            target="performance_publicity",
            limit=1,
            follow=False,
            concurrency=1,
        )
        assert rc == 0
        assert len(seen_reqs) == 1
        assert seen_reqs[0]["method"] == "POST"
        assert seen_reqs[0]["url"].endswith("/zbtb/gateway/gatewayExpert/getAchieveDetail")
        sent_body = json.loads(seen_reqs[0]["body"])
        assert sent_body["uuid"] == "perf-001"
        assert sent_body["extend3"] == "2026-12-01"
        assert collector.state_db.is_detail_fetched("perf-001")
    finally:
        collector.close()


def test_adaptive_pacer_solo_mode_boosts_concurrency_and_backs_off_on_throttle() -> None:
    """单一节点模式应自动提升并发与节奏，遇限流则平滑降并发降速，切回多节点后恢复原并发。"""
    pacer = _AdaptivePacer(0.8, 1.2, batch_size=1)
    assert pacer.effective_batch_size == 1

    assert pacer.set_solo_mode(True) is True
    assert pacer.effective_batch_size == 3
    assert pacer.active_target_cycle < pacer.target_cycle

    # 连续稳定成功 60 条后自动探测升至 4 并发
    for _ in range(20):
        pacer.on_success(3)
    assert pacer.effective_batch_size == 4

    # 命中限流立刻降并发并抬高周期
    prev_cycle = pacer.active_target_cycle
    slowed = pacer.on_throttle(severe=True)
    assert pacer.effective_batch_size == 3
    assert slowed > prev_cycle

    # 有其他节点上线切回多节点模式时恢复基准并发
    assert pacer.set_solo_mode(False) is True
    assert pacer.effective_batch_size == 1


def test_detail_worker_solo_mode_skips_claims_and_switches_when_peer_joins(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """单节点时免去 claim_details 分配并以更高并发直读拉取；有第 2 节点加入后立刻切回领取模式。"""
    batch_sizes_seen: list[int] = []
    claim_calls = 0
    direct_calls = 0

    def handler(items: list[dict[str, str]]) -> list[dict[str, Any]]:
        batch_sizes_seen.append(len(items))
        out = []
        for it in items:
            body = json.dumps(
                {
                    "code": 0,
                    "msg": "success",
                    "data": {
                        "uuid": it["uuid"],
                        "title": f"公告 {it['uuid']}",
                        "publicityComment": "<p>单节点免分配提速测试正文</p>",
                    },
                }
            )
            out.append(
                {
                    "key": it.get("key", it["uuid"]),
                    "uuid": it["uuid"],
                    "status": 200,
                    "contentType": "application/json",
                    "text": body,
                    "error": "",
                }
            )
        return out

    page = _FakePage(handler)
    collector = _make_isolated_collector(tmp_path, monkeypatch, page)
    monkeypatch.setattr("miit_tenders.collector.detail_worker.SOLO_CHECK_INTERVAL_SECONDS", 0.0)
    try:
        collector.state_db.upsert_list_items(
            [
                RawListItem(
                    uuid=f"solo-{i:03d}",
                    category="award",
                    subtype="candidate_publicity",
                    title=f"公告 {i}",
                    publish_date=f"2026-01-{i:02d}",
                )
                for i in range(1, 6)
            ]
        )

        orig_claim = collector.state_db.claim_details
        orig_direct = collector.state_db.fetch_pending_details_direct

        def spy_claim(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            nonlocal claim_calls
            claim_calls += 1
            return orig_claim(*args, **kwargs)

        def spy_direct(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            nonlocal direct_calls
            direct_calls += 1
            rows = orig_direct(*args, **kwargs)
            # 第一波直读后模拟第 2 个节点实时上线，验证下一轮自动切回多节点领取模式
            if direct_calls == 1:
                collector.state_db.register_detail_worker("peer:9999:w2", pid=9999, host="peer")
            return rows

        monkeypatch.setattr(collector.state_db, "claim_details", spy_claim)
        monkeypatch.setattr(collector.state_db, "fetch_pending_details_direct", spy_direct)

        rc = run_detail_backfill(
            collector,
            target="candidate_publicity",
            limit=5,
            follow=False,
            concurrency=1,
            solo_boost=True,
        )
        assert rc == 0
        assert direct_calls == 1
        assert claim_calls >= 1
        # 首波在单节点免分配模式下一次并发 3 条，随后第 2 节点加入后切回 1 条/批
        assert batch_sizes_seen[0] == 3
        assert batch_sizes_seen[1:] == [1, 1]
    finally:
        collector.close()


def test_fleet_keeps_offline_standby_slots_and_joins_them_live(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """启动时探测失败的节点（如瞬时抖动的直连节点）不得被丢弃，恢复后应实时加入队列争夺。"""
    import io
    from miit_tenders.net.vless import DirectEndpoint
    from miit_tenders.storage import StateDB

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="live-join-1",
                    category="award",
                    subtype="candidate_publicity",
                    title="待采公告",
                    publish_date="2026-01-01",
                )
            ]
        )

    proxy_eps, _ = parse_links(
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@hk.example.com:443?type=tcp&security=tls#HK-1"
    )
    endpoints = [*proxy_eps, DirectEndpoint(name="本地大陆直连")]
    slots = [
        EgressSlot(index=0, name="HK-1", socks_port=21000, http_port=22000, egress_ip="1.2.3.4", latency_ms=200.0, ok=True),
        EgressSlot(index=1, name="本地大陆直连", socks_port=21001, http_port=22001, egress_ip="", latency_ms=0.0, ok=False, error="timeout", is_direct=True),
    ]

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.running_state", lambda _r: None)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.start", lambda self, probe=True: slots)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.read_state", lambda _r: {})
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.stop", lambda self: True)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.DIRECT_STANDBY_INITIAL_PROBE_S", 0.02)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.STANDBY_INITIAL_PROBE_S", 0.02)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.StateDB.detect_concurrent_writer", lambda self, w=3.0: False)
    monkeypatch.setattr(
        "miit_tenders.collector.detail_fleet.fetch_egress_ip",
        lambda _h, port, **_kw: ProbeResult(ip="111.194.6.72", latency_ms=95.0, source="direct"),
    )

    spawned_proxies: list[str] = []
    w1_proc: Any = None

    class _FakePopen:
        def __init__(self, cmd: list[str], *_a: Any, **_kw: Any) -> None:
            nonlocal w1_proc
            proxy_url = cmd[cmd.index("--proxy") + 1]
            spawned_proxies.append(proxy_url)
            self.pid = 40000 + len(spawned_proxies)
            self.stdout = io.StringIO("✓ 2026-01-01 | 测试\n")
            if proxy_url.endswith(":21000"):
                self._code: int | None = None
                w1_proc = self
            else:
                # 备用直连节点实时加入后完成任务，双方正常退出
                self._code = 0
                if w1_proc is not None:
                    w1_proc._code = 0

        def poll(self) -> int | None:
            return self._code

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.subprocess.Popen", _FakePopen)

    console = Console(force_terminal=False, record=True, width=120)
    rc = run_fleet(cfg, console, endpoints=endpoints, target="candidate_publicity", limit=0, follow=False)
    assert rc == 0
    assert spawned_proxies == ["socks5://127.0.0.1:21000", "socks5://127.0.0.1:21001"]
    rendered = console.export_text()
    assert "单节点免分配提速" in rendered
    assert "实时加入队列争夺" in rendered


def test_fleet_stall_watchdog_and_standby_cooldown() -> None:
    """看门狗应准确识别启动卡死与运行卡死，无待采时不误报；饥饿时缩短备选探测上限。"""
    assert _next_standby_cooldown(1, starved=True) == 15.0
    assert _next_standby_cooldown(5, starved=True) == 60.0
    assert _next_standby_cooldown(5, starved=False) == 180.0

    slot = EgressSlot(index=0, name="S1", socks_port=21000, http_port=22000, egress_ip="1.1.1.1", ok=True)
    ws = _WorkerState(index=1, prefix="[w1]", slot=slot, quota=0, status="running", started_at=100.0)
    ws.proc = object()  # type: ignore[assignment]

    assert _is_worker_stalled(ws, 210.0, has_pending=True)[0] is False
    assert _is_worker_stalled(ws, 225.0, has_pending=True)[0] is True
    assert _is_worker_stalled(ws, 225.0, has_pending=False)[0] is False

    ws.run_fetched = 5
    ws.last_ok_at = 300.0
    assert _is_worker_stalled(ws, 470.0, has_pending=True)[0] is False
    assert _is_worker_stalled(ws, 490.0, has_pending=True)[0] is True


def test_fleet_follow_mode_survives_all_offline_startup_and_recovers(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """--follow 模式下即使启动瞬间全部节点离线，也应持续探测直至任意节点恢复后自动上线。"""
    import io
    from miit_tenders.storage import StateDB

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="all-off-1",
                    category="award",
                    subtype="candidate_publicity",
                    title="待采公告",
                    publish_date="2026-01-01",
                )
            ]
        )

    endpoints, _ = parse_links(
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@hk.example.com:443?type=tcp&security=tls#HK-1"
    )
    slots = [
        EgressSlot(index=0, name="HK-1", socks_port=21000, http_port=22000, ok=False, error="timeout")
    ]

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.running_state", lambda _r: None)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.start", lambda self, probe=True: slots)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.read_state", lambda _r: {})
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.stop", lambda self: True)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.STANDBY_INITIAL_PROBE_S", 0.02)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.StateDB.detect_concurrent_writer", lambda self, w=3.0: False)
    monkeypatch.setattr(
        "miit_tenders.collector.detail_fleet.fetch_egress_ip",
        lambda *_a, **_kw: ProbeResult(ip="9.9.9.9", latency_ms=110.0, source="test"),
    )

    spawned = 0

    class _FakePopen:
        def __init__(self, *_a: Any, **_kw: Any) -> None:
            nonlocal spawned
            spawned += 1
            self.pid = 41000 + spawned
            self.stdout = io.StringIO("ok\n")

        def poll(self) -> int:
            return 0

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.subprocess.Popen", _FakePopen)

    console = Console(force_terminal=False, record=True, width=120)
    rc = run_fleet(cfg, console, endpoints=endpoints, target="candidate_publicity", limit=0, follow=True)
    assert rc == 0
    assert spawned == 1
    assert "自动探测池" in console.export_text()


def test_adaptive_pacer_episode_dedup_reversible_scale_and_transient_tier() -> None:
    """同一次限流窗口内不连环叠乘；initial_scale 不锁死 floor_cycle；临时抖动不抬高下界。"""
    pacer = _AdaptivePacer(0.8, 1.2, batch_size=1)
    base_floor = pacer.floor_cycle
    base_target = pacer.target_cycle

    # 1) 临时网关抖动（transient）不抬高 learned_floor
    pacer.on_throttle(severity="transient", now=100.0)
    assert pacer.learned_floor == base_floor
    assert pacer.target_cycle > base_target
    pacer.on_success(1, elapsed=0.2, now=102.0)

    # 2) 同一次连续封控窗口内连续 4 次硬限流，锚定在撞线前周期，不会指数滚雪球打成龟速
    anchor = pacer.target_cycle
    for i in range(4):
        pacer.on_throttle(severity="hard", now=200.0 + i * 15.0)
    assert pacer.target_cycle <= round(anchor * 1.70, 3)
    assert pacer.learned_floor <= round(anchor * 1.25, 3)

    # 3) 带 initial_scale=1.8 重启时，绝对下界 floor_cycle 仍锚定原始基准，且可通过条数+时长完整恢复
    restarted = _AdaptivePacer(0.8, 1.2, batch_size=1, initial_scale=1.8)
    assert restarted.floor_cycle == base_floor
    assert restarted.pace_scale == 1.8
    t = 1000.0
    for _ in range(180):
        t += 1.5
        restarted.on_success(1, elapsed=0.25, now=t)
    assert restarted.learned_floor == base_floor
    assert restarted.target_cycle == base_floor
    assert restarted.pace_scale == 1.0

    # 4) 慢节点（长周期）在稳定 90s + 15 条时也能触发时长兜底松动 learned_floor，避免越慢越难恢复
    slow_pacer = _AdaptivePacer(0.8, 1.2, batch_size=1, initial_scale=2.0)
    prev_floor = slow_pacer.learned_floor
    slow_pacer.on_success(1, now=500.0)
    for k in range(14):
        slow_pacer.on_success(1, now=500.0 + (k + 1) * 7.0)
    assert slow_pacer.learned_floor < prev_floor

    # 5) RTT 突增时单次 sleep_range 附加温和缓冲，但不改变 target_cycle
    normal_lo, _ = restarted.sleep_range(elapsed=0.3)
    spike_lo, _ = restarted.sleep_range(elapsed=3.2)
    assert spike_lo > restarted.min_post_gap
    assert normal_lo >= restarted.min_post_gap
    assert restarted.target_cycle == base_floor


def test_detail_worker_first_non_json_refreshes_session_and_502_uses_gateway_tier(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """首次非 JSON 应立即刷新首页而非按重度限流硬等，502 走轻度网关波动退避。"""
    attempt = 0

    def handler(items: list[dict[str, str]]) -> list[dict[str, Any]]:
        nonlocal attempt
        attempt += 1
        out = []
        for it in items:
            if attempt == 1:
                # 首次非 JSON（疑似会话过期）
                out.append(
                    {"uuid": it["uuid"], "status": 200, "contentType": "text/html", "text": "<html>login</html>", "error": ""}
                )
            elif attempt == 2:
                # 偶发 502 代理/网关抖动
                out.append(
                    {"uuid": it["uuid"], "status": 502, "contentType": "text/html", "text": "Bad Gateway", "error": ""}
                )
            else:
                body = json.dumps(
                    {
                        "code": 0,
                        "msg": "success",
                        "data": {
                            "uuid": it["uuid"],
                            "title": f"公告 {it['uuid']}",
                            "publicityComment": "<p>恢复后正文</p>",
                        },
                    }
                )
                out.append(
                    {"uuid": it["uuid"], "status": 200, "contentType": "application/json", "text": body, "error": ""}
                )
        return out

    page = _FakePage(handler)
    collector = _make_isolated_collector(tmp_path, monkeypatch, page)
    backoff_sleeps: list[float] = []
    monkeypatch.setattr(
        "miit_tenders.collector.detail_worker.time.sleep", lambda s: backoff_sleeps.append(s)
    )
    monkeypatch.setattr(
        "miit_tenders.collector.detail_worker.SESSION_REFRESH_COOLDOWN_SECONDS", 0.0
    )
    try:
        collector.state_db.upsert_list_items(
            [
                RawListItem(
                    uuid="recover-001",
                    category="award",
                    subtype="candidate_publicity",
                    title="公告 1",
                    publish_date="2026-01-01",
                )
            ]
        )
        rc = run_detail_backfill(
            collector,
            target="candidate_publicity",
            limit=1,
            follow=False,
            concurrency=1,
        )
        assert rc == 0
        # 初始 open_origin + 首次非 JSON 立即刷新 + 第 2 次失败保护刷新，至少 2 次 goto
        assert len(page.goto_calls) >= 2
        # 首次非 JSON 等待应充分冷却（12s ±20%，排除 open_origin 自身的 0.8s 渲染停顿）
        real_waits = [s for s in backoff_sleeps if s > 1.0]
        assert real_waits and 9.5 <= real_waits[0] <= 14.5
        output = collector.console.export_text()
        assert "疑似会话失效" in output
        assert "上游/代理网关波动" in output
    finally:
        collector.close()


def test_fleet_online_decay_ip_rotation_reset_and_site_storm(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """编队应支持运行期在线衰减、日志同步回探倍率、站点级风暴防误罚以及 IP 轮换清零。"""
    # 1) 日志实时同步降速与回探恢复
    slot1 = EgressSlot(index=0, name="N1", socks_port=21000, http_port=22000, egress_ip="1.1.1.1", ok=True)
    ws1 = _WorkerState(index=1, prefix="[w1]", slot=slot1, quota=0, status="running", started_at=100.0)
    _update_worker_health_from_line(
        ws1, "第 1/5 次退避：等待 12s，并将本节点节拍放缓至 2.02s/批（1.40x，并发 1）。"
    )
    assert ws1.delay_scale == 1.4
    _update_worker_health_from_line(ws1, "节拍回探恢复至 1.20s/批（1.00x，并发 1）。")
    assert ws1.delay_scale == 1.0

    # 2) 运行期在线衰减
    ws1.delay_scale = 1.6
    ws1.health = "ok"
    ws1.warn_streak = 0
    ws1.fetched_since_throttle = 25
    ws1.last_throttle_at = 100.0
    ws1.last_hard_throttle_at = 100.0
    ws1.last_scale_decay_at = 100.0
    assert _decay_worker_delay_scale(ws1, 150.0) is False  # 未满 90s
    assert _decay_worker_delay_scale(ws1, 200.0) is True
    assert ws1.delay_scale < 1.6

    # 3) 站点级风暴识别：3 个不同 IP 中 >=2 个在 45s 内异常才判为站点级波动
    s2 = EgressSlot(index=1, name="N2", socks_port=21001, http_port=22001, egress_ip="2.2.2.2", ok=True)
    s3 = EgressSlot(index=2, name="N3", socks_port=21002, http_port=22002, egress_ip="3.3.3.3", ok=True)
    ws2 = _WorkerState(index=2, prefix="[w2]", slot=s2, quota=0, status="running", last_throttle_at=0.0)
    ws3 = _WorkerState(index=3, prefix="[w3]", slot=s3, quota=0, status="running", last_throttle_at=0.0)
    assert _is_site_wide_storm([ws1, ws2, ws3], ws1, 300.0) is False
    ws2.last_throttle_at = 285.0
    assert _is_site_wide_storm([ws1, ws2, ws3], ws1, 300.0) is True

    # 4) IP 轮换清零：节点触发验证码拿到 1.5x 后，重探测发现新出口 IP 应清零为 1.0x
    import io
    from miit_tenders.storage import StateDB

    repo_root = Path(__file__).resolve().parents[1]
    base_cfg = load_config(repo_root)
    cfg = dataclasses.replace(base_cfg, root_dir=tmp_path)
    cfg.ensure_dirs()
    with StateDB(cfg.state_db_path) as db:
        db.upsert_list_items(
            [
                RawListItem(
                    uuid="ip-rot-1",
                    category="award",
                    subtype="candidate_publicity",
                    title="待采公告",
                    publish_date="2026-01-01",
                )
            ]
        )

    endpoints, _ = parse_links(
        "vless://6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10@hk.example.com:443?type=tcp&security=tls#HK-ROT"
    )
    slot = EgressSlot(
        index=0, name="HK-ROT", socks_port=21000, http_port=22000, egress_ip="1.2.3.4", latency_ms=80.0, ok=True
    )
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.running_state", lambda _r: None)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.start", lambda self, probe=True: [slot])
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.read_state", lambda _r: {})
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.EgressGateway.stop", lambda self: True)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.CAPTCHA_RESTART_COOLDOWN_S", 0.05)
    monkeypatch.setattr("miit_tenders.collector.detail_fleet.StateDB.detect_concurrent_writer", lambda self, w=3.0: False)
    monkeypatch.setattr(
        "miit_tenders.collector.detail_fleet.fetch_egress_ip",
        lambda *_a, **_kw: ProbeResult(ip="9.8.7.6", latency_ms=70.0, source="test"),
    )

    spawned_cmds: list[list[str]] = []

    class _FakePopen:
        def __init__(self, cmd: list[str], *_a: Any, **_kw: Any) -> None:
            spawned_cmds.append(cmd)
            self._code = EXIT_CAPTCHA if len(spawned_cmds) == 1 else 0
            self.stdout = io.StringIO("触发滑块验证\n" if len(spawned_cmds) == 1 else "ok\n")

        def poll(self) -> int:
            return self._code

    monkeypatch.setattr("miit_tenders.collector.detail_fleet.subprocess.Popen", _FakePopen)
    console = Console(force_terminal=False, record=True, width=120)
    rc = run_fleet(cfg, console, endpoints=endpoints, target="candidate_publicity", limit=0, follow=False)
    assert rc == 0
    assert len(spawned_cmds) == 2
    assert "--pace-scale" not in spawned_cmds[1]
    assert "IP已轮换" in console.export_text()
