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
    _dedupe_slots_by_ip,
    _next_cooldown,
    _next_delay_scale,
    _render_nodes_panel,
    _update_worker_health_from_line,
    _worker_command,
    run_fleet,
)
from miit_tenders.collector.detail_worker import (
    EXIT_CAPTCHA,
    _AdaptivePacer,
    _backoff_seconds,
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
    assert [_backoff_seconds(i, "backoff") for i in range(1, 6)] == [15.0, 30.0, 60.0, 90.0, 90.0]
    assert [_backoff_seconds(i, "soft_limit") for i in range(1, 6)] == [10.0, 20.0, 40.0, 75.0, 75.0]
    retry_seq = [_backoff_seconds(i, "retry") for i in range(1, 5)]
    assert retry_seq[0] == 5.0 and retry_seq == sorted(retry_seq) and retry_seq[-1] <= 45.0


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
    assert _next_delay_scale(1.0, throttled=True, ran_for=60.0) == 1.35
    assert _next_delay_scale(1.0, throttled=False, ran_for=60.0) == 1.0
    assert _next_delay_scale(1.5, throttled=False, ran_for=400.0) < 1.5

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
    assert first_min == 0.8
    assert second_min == 1.2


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
