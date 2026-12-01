"""出口网络层：VLESS 链接解析、Xray 多槽位网关与 SOCKS 出口探测。"""

from .gateway import (
    DEFAULT_BASE_PORT,
    EgressGateway,
    EgressSlot,
    GatewayError,
    render_slots,
)
from .socks_probe import ProbeResult, SocksProbeError, fetch_egress_ip
from .vless import (
    DirectEndpoint,
    ProxyEndpoint,
    ShadowsocksEndpoint,
    VlessEndpoint,
    VlessParseError,
    load_links_file,
    merge_endpoints,
    parse_direct_uri,
    parse_links,
    parse_proxy_uri,
    parse_ss_uri,
    parse_vless_uri,
)
from .xray_runtime import XrayRuntimeError, ensure_binary, find_binary

__all__ = [
    "DEFAULT_BASE_PORT",
    "DirectEndpoint",
    "EgressGateway",
    "EgressSlot",
    "GatewayError",
    "ProbeResult",
    "ProxyEndpoint",
    "ShadowsocksEndpoint",
    "SocksProbeError",
    "VlessEndpoint",
    "VlessParseError",
    "XrayRuntimeError",
    "ensure_binary",
    "fetch_egress_ip",
    "find_binary",
    "load_links_file",
    "merge_endpoints",
    "parse_direct_uri",
    "parse_links",
    "parse_proxy_uri",
    "parse_ss_uri",
    "parse_vless_uri",
    "render_slots",
]
