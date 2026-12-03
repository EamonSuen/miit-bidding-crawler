"""VLESS 链接解析与网关配置生成。"""

from __future__ import annotations

import pytest

from miit_tenders.net.gateway import EgressGateway
from miit_tenders.net.socks_probe import _extract_ip
from miit_tenders.net.vless import (
    DirectEndpoint,
    ShadowsocksEndpoint,
    VlessParseError,
    parse_direct_uri,
    parse_links,
    parse_ss_uri,
    parse_vless_uri,
)

UUID = "6f1d0f4e-0c5a-4c6e-9d3b-8f2a1c7e5b10"

TCP_TLS = (
    f"vless://{UUID}@hk.example.com:443"
    "?encryption=none&security=tls&sni=cdn.example.com&fp=chrome"
    "&alpn=h2%2Chttp%2F1.1&type=tcp&flow=xtls-rprx-vision#HK-01"
)
WS_TLS = (
    f"vless://{UUID}@jp.example.com:8443"
    "?encryption=none&security=tls&sni=jp.example.com&type=ws"
    "&host=jp.example.com&path=%2Fws%3Fed%3D2048#JP-02"
)
REALITY = (
    f"vless://{UUID}@sg.example.com:443"
    "?encryption=none&security=reality&sni=www.microsoft.com&fp=safari"
    "&pbk=abcDEF1234567890&sid=1a2b&spx=%2F&type=tcp&flow=xtls-rprx-vision#SG-03"
)
GRPC = (
    f"vless://{UUID}@us.example.com:443"
    "?encryption=none&security=tls&sni=us.example.com&type=grpc"
    "&serviceName=grpcsvc&mode=multi#US-04"
)
UPGRADE = (
    f"vless://{UUID}@de.example.com:2096"
    "?encryption=none&security=tls&sni=de.example.com&type=httpupgrade"
    "&host=de.example.com&path=%2Fup#DE-05"
)


def test_parse_tcp_tls() -> None:
    endpoint = parse_vless_uri(TCP_TLS)
    assert endpoint.server == "hk.example.com"
    assert endpoint.port == 443
    assert endpoint.network == "tcp"
    assert endpoint.security == "tls"
    assert endpoint.sni == "cdn.example.com"
    assert endpoint.fingerprint == "chrome"
    assert endpoint.flow == "xtls-rprx-vision"
    assert endpoint.alpn == ("h2", "http/1.1")
    assert endpoint.name == "HK-01"

    outbound = endpoint.outbound("vless-0")
    assert outbound["protocol"] == "vless"
    assert outbound["settings"]["vnext"][0]["address"] == "hk.example.com"
    assert outbound["settings"]["vnext"][0]["users"][0]["flow"] == "xtls-rprx-vision"
    stream = outbound["streamSettings"]
    assert stream["network"] == "tcp"
    assert stream["security"] == "tls"
    assert stream["tlsSettings"]["serverName"] == "cdn.example.com"
    assert stream["tlsSettings"]["alpn"] == ["h2", "http/1.1"]


def test_parse_ws_with_path_and_host() -> None:
    endpoint = parse_vless_uri(WS_TLS)
    assert endpoint.network == "ws"
    assert endpoint.path == "/ws?ed=2048"
    assert endpoint.host == "jp.example.com"
    stream = endpoint.outbound("vless-1")["streamSettings"]
    assert stream["wsSettings"]["path"] == "/ws?ed=2048"
    assert stream["wsSettings"]["headers"]["Host"] == "jp.example.com"


def test_parse_reality() -> None:
    endpoint = parse_vless_uri(REALITY)
    assert endpoint.security == "reality"
    assert endpoint.public_key == "abcDEF1234567890"
    assert endpoint.short_id == "1a2b"
    reality = endpoint.outbound("vless-2")["streamSettings"]["realitySettings"]
    assert reality["publicKey"] == "abcDEF1234567890"
    assert reality["shortId"] == "1a2b"
    assert reality["serverName"] == "www.microsoft.com"


def test_parse_grpc_and_httpupgrade() -> None:
    grpc = parse_vless_uri(GRPC)
    grpc_settings = grpc.outbound("vless-3")["streamSettings"]["grpcSettings"]
    assert grpc_settings["serviceName"] == "grpcsvc"
    assert grpc_settings["multiMode"] is True

    upgrade = parse_vless_uri(UPGRADE)
    upgrade_settings = upgrade.outbound("vless-4")["streamSettings"]["httpupgradeSettings"]
    assert upgrade_settings["path"] == "/up"
    assert upgrade_settings["host"] == "de.example.com"


def test_ipv6_host_is_normalized() -> None:
    endpoint = parse_vless_uri(f"vless://{UUID}@[2001:db8::1]:443?encryption=none&type=tcp")
    assert endpoint.server == "2001:db8::1"
    assert endpoint.security == "none"


@pytest.mark.parametrize(
    "uri",
    [
        "vless://not-a-uuid@example.com:443?type=tcp",
        f"vless://{UUID}@example.com:443?security=reality&sni=a.com",  # 缺 pbk
        f"vless://{UUID}@example.com:443?type=quic",
        f"vless://{UUID}@example.com:70000",
        "https://example.com",
    ],
)
def test_invalid_links_raise(uri: str) -> None:
    with pytest.raises(VlessParseError):
        parse_vless_uri(uri)


def test_parse_links_ignores_comments_and_duplicates() -> None:
    text = "\n".join(
        [
            "# 订阅：2026 年",
            "",
            TCP_TLS,
            TCP_TLS,
            "not a link",
            f"vless://bad@example.com:443",
            WS_TLS,
        ]
    )
    endpoints, errors = parse_links(text)
    assert [ep.name for ep in endpoints] == ["HK-01", "JP-02"]
    assert len(errors) == 1
    assert "UUID 非法" in errors[0]


def test_gateway_config_maps_each_inbound_to_its_own_outbound(tmp_path) -> None:
    endpoints, _ = parse_links("\n".join([TCP_TLS, WS_TLS, REALITY]))
    gateway = EgressGateway(tmp_path, endpoints, base_port=21000)
    config = gateway.build_config()

    socks = [ib for ib in config["inbounds"] if ib["protocol"] == "socks"]
    http = [ib for ib in config["inbounds"] if ib["protocol"] == "http"]
    assert [ib["port"] for ib in socks] == [21000, 21001, 21002]
    assert [ib["port"] for ib in http] == [22000, 22001, 22002]
    assert all(ib["listen"] == "127.0.0.1" for ib in config["inbounds"])

    vless_out = [ob for ob in config["outbounds"] if ob["protocol"] == "vless"]
    assert [ob["tag"] for ob in vless_out] == ["vless-0", "vless-1", "vless-2"]
    assert {ob["tag"] for ob in config["outbounds"]} >= {"direct", "block"}

    rules = config["routing"]["rules"]
    assert len(rules) == 3
    for index, rule in enumerate(rules):
        assert rule["inboundTag"] == [f"socks-{index}", f"http-{index}"]
        assert rule["outboundTag"] == f"vless-{index}"


def test_slots_expose_socks_and_http_urls(tmp_path) -> None:
    endpoints, _ = parse_links("\n".join([TCP_TLS, WS_TLS]))
    gateway = EgressGateway(tmp_path, endpoints, base_port=23000)
    slots = gateway.slots()
    assert slots[0].socks_url == "socks5://127.0.0.1:23000"
    assert slots[0].http_url == "http://127.0.0.1:24000"
    assert slots[1].socks_port == 23001
    assert len({slot.link_key for slot in slots}) == 2


def test_gateway_start_cleans_up_xray_if_interrupted_during_probe(tmp_path, monkeypatch) -> None:
    """探测阶段若被 Ctrl+C 中断，必须立即终止刚拉起的 xray，不留后台残留进程。"""
    endpoints, _ = parse_links(TCP_TLS)
    gateway = EgressGateway(tmp_path, endpoints, base_port=23500)

    terminated: list[int] = []

    class _FakeProc:
        pid = 99999

        def poll(self):
            return None

    monkeypatch.setattr("miit_tenders.net.gateway.ensure_binary", lambda _r, _c=None: tmp_path / "xray")
    monkeypatch.setattr("miit_tenders.net.gateway._port_free", lambda _p: True)
    monkeypatch.setattr("miit_tenders.net.gateway._port_open", lambda _p, **_kw: True)
    monkeypatch.setattr("miit_tenders.net.gateway.xray_version", lambda _b: "Xray test")
    monkeypatch.setattr("miit_tenders.net.gateway.subprocess.Popen", lambda *a, **kw: _FakeProc())
    monkeypatch.setattr(gateway, "_terminate", lambda pid, grace=5.0: terminated.append(pid))
    monkeypatch.setattr(gateway, "probe", lambda **kw: (_ for _ in ()).throw(KeyboardInterrupt()))

    with pytest.raises(KeyboardInterrupt):
        gateway.start(probe=True)

    assert terminated == [99999]
    state = EgressGateway.read_state(tmp_path)
    assert state is not None and state.get("stopped") is True


def test_parse_shadowsocks_sip002_legacy_and_2022(tmp_path) -> None:
    import base64

    # 1) SIP002 base64 userinfo（常见格式）
    userinfo_b64 = base64.urlsafe_b64encode(b"aes-256-gcm:my:pass@word").decode().rstrip("=")
    ss_sip002 = f"ss://{userinfo_b64}@ss1.example.com:8388#SS-HK"
    ep1 = parse_ss_uri(ss_sip002)
    assert isinstance(ep1, ShadowsocksEndpoint)
    assert (ep1.server, ep1.port, ep1.method, ep1.password, ep1.name) == (
        "ss1.example.com",
        8388,
        "aes-256-gcm",
        "my:pass@word",
        "SS-HK",
    )
    out1 = ep1.outbound("ss-0")
    assert out1 == {
        "tag": "ss-0",
        "protocol": "shadowsocks",
        "settings": {
            "servers": [
                {
                    "address": "ss1.example.com",
                    "port": 8388,
                    "method": "aes-256-gcm",
                    "password": "my:pass@word",
                }
            ]
        },
    }

    # 2) 传统整段 Base64 格式（JMS 等常见）
    legacy_b64 = base64.b64encode(b"chacha20-ietf-poly1305:sec@ret@ss2.example.com:12345").decode()
    ss_legacy = f"ss://{legacy_b64}#SS-JP"
    ep2 = parse_ss_uri(ss_legacy)
    assert (ep2.server, ep2.port, ep2.method, ep2.password, ep2.name) == (
        "ss2.example.com",
        12345,
        "chacha20-ietf-poly1305",
        "sec@ret",
        "SS-JP",
    )

    # 3) SS-2022 明文 method:key@host:port（支持 IPv6 与多段冒号密钥）
    ss_2022 = "ss://2022-blake3-aes-128-gcm:k1:k2@[2001:db8::9]:9443#SS-2022"
    ep3 = parse_ss_uri(ss_2022)
    assert (ep3.server, ep3.port, ep3.method, ep3.password) == (
        "2001:db8::9",
        9443,
        "2022-blake3-aes-128-gcm",
        "k1:k2",
    )

    # 4) VLESS + Shadowsocks 混写进同一份 links 并生成 Xray 配置
    endpoints, errors = parse_links("\n".join([TCP_TLS, ss_sip002, ss_legacy]))
    assert errors == []
    assert len(endpoints) == 3
    gw = EgressGateway(tmp_path, endpoints, base_port=24000)
    cfg = gw.build_config()
    tags_and_protos = [(ob["tag"], ob["protocol"]) for ob in cfg["outbounds"][:3]]
    assert tags_and_protos == [
        ("vless-0", "vless"),
        ("ss-1", "shadowsocks"),
        ("ss-2", "shadowsocks"),
    ]
    assert [r["outboundTag"] for r in cfg["routing"]["rules"]] == ["vless-0", "ss-1", "ss-2"]


@pytest.mark.parametrize(
    "bad_ss",
    [
        "ss://not-valid-base64!!!",
        "ss://unknown-cipher:pass@example.com:8388",
        "ss://aes-256-gcm:pass@example.com:8388/?plugin=obfs-local%3Bobfs%3Dhttp",
        "ss://aes-256-gcm:@example.com:8388",
        "ss://aes-256-gcm:pass@example.com",
    ],
)
def test_invalid_ss_links_raise(bad_ss: str) -> None:
    with pytest.raises(VlessParseError):
        parse_ss_uri(bad_ss)


def test_parse_direct_endpoint_and_cn_ip_extraction(tmp_path) -> None:
    ep = parse_direct_uri("direct://#本地大陆直连")
    assert isinstance(ep, DirectEndpoint)
    assert ep.is_direct is True
    assert ep.label == "本地大陆直连"
    assert ep.outbound("direct-0") == {"tag": "direct-0", "protocol": "freedom", "settings": {}}

    endpoints, errors = parse_links("direct://#本地直连\n" + TCP_TLS)
    assert errors == []
    assert len(endpoints) == 2
    gw = EgressGateway(tmp_path, endpoints, base_port=24200)
    slots = gw.slots()
    assert slots[0].is_direct is True
    assert slots[1].is_direct is False
    cfg = gw.build_config()
    assert cfg["outbounds"][0]["tag"] == "direct-0"
    assert cfg["outbounds"][0]["protocol"] == "freedom"

    # 验证国内回显页纯文本 IP 提取
    assert _extract_ip("当前 IP：221.219.213.98  来自于：中国 北京 联通".encode(), "https://myip.ipip.net") == "221.219.213.98"
    assert _extract_ip(b"Current IP Address: 221.219.213.98\n", "https://ddns.oray.com/checkip") == "221.219.213.98"
    assert _extract_ip(b"221.219.213.98\n", "http://ip.3322.net") == "221.219.213.98"


def test_fetch_egress_ip_direct_fallback_to_target_url(monkeypatch) -> None:
    """直连槽位第三方 IP 回显全挂但目标站可达时，应通过兜底探测判定链路可用。"""
    from miit_tenders.net import socks_probe

    called_urls: list[str] = []

    def fake_get(_host: str, _port: int, url: str, **_kw):
        called_urls.append(url)
        if "txzbgl.miit.gov.cn" in url:
            return 200, b"<html>ok</html>"
        raise socks_probe.SocksProbeError("timeout")

    monkeypatch.setattr(socks_probe, "socks5_http_get", fake_get)
    res = socks_probe.fetch_egress_ip(
        "127.0.0.1",
        21005,
        urls=("https://ddns.oray.com/checkip",),
        timeout=3.0,
        fallback_target_url="https://txzbgl.miit.gov.cn/",
        fallback_ip="direct",
    )
    assert res.ip == "direct"
    assert "txzbgl.miit.gov.cn" in res.source
    assert called_urls == ["https://ddns.oray.com/checkip", "https://txzbgl.miit.gov.cn/"]
