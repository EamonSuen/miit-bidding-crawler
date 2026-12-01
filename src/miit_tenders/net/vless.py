"""出口代理链接解析：把 ``vless://`` 与 ``ss://`` (Shadowsocks) URI 转成 Xray 出站配置。

只做「解析 + 映射」，不负责启动进程；进程管理见 :mod:`miit_tenders.net.gateway`。
VLESS 支持的传输：tcp / ws / grpc / httpupgrade / xhttp(splithttp) / kcp / http(h2)；
VLESS 支持的安全层：none / tls / reality。
Shadowsocks 支持 SIP002（base64 或明文 userinfo，含 SS-2022）与传统整段 base64 格式。
"""

from __future__ import annotations

import base64
import hashlib
import re
import urllib.parse
import uuid as uuid_lib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Union

SUPPORTED_NETWORKS = ("tcp", "ws", "grpc", "httpupgrade", "xhttp", "kcp")
SUPPORTED_SECURITY = ("none", "tls", "reality")
SUPPORTED_SS_METHODS = (
    "aes-128-gcm",
    "aes-256-gcm",
    "chacha20-ietf-poly1305",
    "chacha20-poly1305",
    "xchacha20-ietf-poly1305",
    "xchacha20-poly1305",
    "2022-blake3-aes-128-gcm",
    "2022-blake3-aes-256-gcm",
    "2022-blake3-chacha20-poly1305",
    "aes-128-cfb",
    "aes-192-cfb",
    "aes-256-cfb",
    "aes-128-ctr",
    "aes-256-ctr",
    "chacha20-ietf",
    "chacha20",
    "rc4-md5",
    "none",
    "plain",
)
SUPPORTED_SCHEMES = ("vless://", "ss://", "direct://")

_TRANSPORT_ALIASES = {
    "": "tcp",
    "raw": "tcp",
    "tcp": "tcp",
    "ws": "ws",
    "websocket": "ws",
    "grpc": "grpc",
    "httpupgrade": "httpupgrade",
    "xhttp": "xhttp",
    "splithttp": "xhttp",
    "kcp": "kcp",
    "mkcp": "kcp",
    "http": "tcp",
    "h2": "tcp",
}

_SECURITY_ALIASES = {
    "": "none",
    "none": "none",
    "tls": "tls",
    "xtls": "tls",
    "reality": "reality",
}


class VlessParseError(ValueError):
    """链接缺字段或字段取值不受支持。"""


@dataclass(frozen=True)
class VlessEndpoint:
    """一条 VLESS 出口链路。"""

    raw: str
    name: str
    server: str
    port: int
    uuid: str
    network: str = "tcp"
    security: str = "none"
    flow: str = ""
    sni: str = ""
    fingerprint: str = ""
    alpn: tuple[str, ...] = ()
    public_key: str = ""
    short_id: str = ""
    spider_x: str = ""
    allow_insecure: bool = False
    path: str = ""
    host: str = ""
    service_name: str = ""
    mode: str = ""
    header_type: str = ""
    seed: str = ""

    # ------------------------------------------------------------------
    @property
    def tag_prefix(self) -> str:
        return "vless"

    @property
    def label(self) -> str:
        return self.name or f"{self.server}:{self.port}"

    @property
    def fingerprint_for_log(self) -> str:
        """便于日志比对链接是否变化，同时不泄露 UUID。"""
        digest = hashlib.sha256(self.raw.encode("utf-8")).hexdigest()[:10]
        return f"{self.server}:{self.port}#{digest}"

    # ------------------------------------------------------------------
    def stream_settings(self) -> dict[str, Any]:
        network = self.network
        settings: dict[str, Any] = {"network": network, "security": self.security}

        if self.security == "tls":
            tls: dict[str, Any] = {
                "serverName": self.sni or self.host or self.server,
                "allowInsecure": self.allow_insecure,
                "fingerprint": self.fingerprint or "chrome",
            }
            if self.alpn:
                tls["alpn"] = list(self.alpn)
            settings["tlsSettings"] = tls
        elif self.security == "reality":
            settings["realitySettings"] = {
                "serverName": self.sni or self.host or self.server,
                "fingerprint": self.fingerprint or "chrome",
                "publicKey": self.public_key,
                "shortId": self.short_id,
                "spiderX": self.spider_x or "/",
            }

        if network == "tcp":
            if self.header_type.lower() == "http":
                path = self.path or "/"
                settings["tcpSettings"] = {
                    "header": {
                        "type": "http",
                        "request": {
                            "path": [path],
                            "headers": {"Host": [self.host or self.sni or self.server]},
                        },
                    }
                }
        elif network == "ws":
            ws: dict[str, Any] = {"path": self.path or "/"}
            host_header = self.host or self.sni
            if host_header:
                ws["headers"] = {"Host": host_header}
            settings["wsSettings"] = ws
        elif network == "grpc":
            grpc: dict[str, Any] = {"serviceName": self.service_name or self.path.lstrip("/")}
            if self.mode.lower() in ("multi", "multi-mode", "multimode"):
                grpc["multiMode"] = True
            settings["grpcSettings"] = grpc
        elif network == "httpupgrade":
            upgrade: dict[str, Any] = {"path": self.path or "/"}
            if self.host or self.sni:
                upgrade["host"] = self.host or self.sni
            settings["httpupgradeSettings"] = upgrade
        elif network == "xhttp":
            xhttp: dict[str, Any] = {"path": self.path or "/"}
            if self.host or self.sni:
                xhttp["host"] = self.host or self.sni
            if self.mode:
                xhttp["mode"] = self.mode
            settings["xhttpSettings"] = xhttp
        elif network == "kcp":
            kcp: dict[str, Any] = {}
            if self.seed:
                kcp["seed"] = self.seed
            if self.header_type:
                kcp["header"] = {"type": self.header_type}
            settings["kcpSettings"] = kcp

        return settings

    def outbound(self, tag: str) -> dict[str, Any]:
        user: dict[str, Any] = {"id": self.uuid, "encryption": "none"}
        if self.flow:
            user["flow"] = self.flow
        return {
            "tag": tag,
            "protocol": "vless",
            "settings": {
                "vnext": [
                    {
                        "address": self.server,
                        "port": self.port,
                        "users": [user],
                    }
                ]
            },
            "streamSettings": self.stream_settings(),
        }


@dataclass(frozen=True)
class ShadowsocksEndpoint:
    """一条 Shadowsocks (ss://) 出口链路。"""

    raw: str
    name: str
    server: str
    port: int
    method: str
    password: str

    @property
    def tag_prefix(self) -> str:
        return "ss"

    @property
    def label(self) -> str:
        return self.name or f"{self.server}:{self.port}"

    @property
    def fingerprint_for_log(self) -> str:
        """便于日志比对链接是否变化，同时不泄露密码。"""
        digest = hashlib.sha256(self.raw.encode("utf-8")).hexdigest()[:10]
        return f"{self.server}:{self.port}#{digest}"

    def outbound(self, tag: str) -> dict[str, Any]:
        return {
            "tag": tag,
            "protocol": "shadowsocks",
            "settings": {
                "servers": [
                    {
                        "address": self.server,
                        "port": self.port,
                        "method": self.method,
                        "password": self.password,
                    }
                ]
            },
        }


@dataclass(frozen=True)
class DirectEndpoint:
    """本机直连出口（通过 Xray freedom 出站，绕过系统 HTTP 代理直连国内目标站）。"""

    raw: str = "direct://#本地直连"
    name: str = "本地直连"

    @property
    def tag_prefix(self) -> str:
        return "direct"

    @property
    def is_direct(self) -> bool:
        return True

    @property
    def label(self) -> str:
        return self.name or "本地直连"

    @property
    def fingerprint_for_log(self) -> str:
        digest = hashlib.sha256(self.raw.encode("utf-8")).hexdigest()[:10]
        return f"direct#{digest}"

    def outbound(self, tag: str) -> dict[str, Any]:
        return {"tag": tag, "protocol": "freedom", "settings": {}}


ProxyEndpoint = Union[VlessEndpoint, ShadowsocksEndpoint, DirectEndpoint]


def _decode_base64_text(token: str) -> str:
    """兼容标准与 URL-safe、缺省填充符的 Base64 解码。"""
    cleaned = token.strip().replace("-", "+").replace("_", "/")
    pad = (-len(cleaned)) % 4
    if pad:
        cleaned += "=" * pad
    try:
        raw = base64.b64decode(cleaned, validate=True)
    except Exception as exc:
        raise VlessParseError(f"Shadowsocks Base64 解码失败：{exc}") from exc
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise VlessParseError(f"Shadowsocks 内容非 UTF-8：{exc}") from exc


# ----------------------------------------------------------------------
# 解析
# ----------------------------------------------------------------------
def split_links(text: str) -> list[str]:
    """从文本中提取所有支持的代理链接（vless:// / ss://），忽略空行与注释。"""
    links: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line.startswith("//"):
            continue
        # 允许一行里粘贴多条链接（以空白分隔）
        for token in re.split(r"\s+", line):
            low = token.lower()
            if any(low.startswith(scheme) for scheme in SUPPORTED_SCHEMES):
                links.append(token)
    return links


def parse_ss_uri(uri: str) -> ShadowsocksEndpoint:
    """解析 Shadowsocks 链接（支持 SIP002 与传统整段 Base64 格式）。"""
    raw = uri.strip()
    if not raw.lower().startswith("ss://"):
        raise VlessParseError("不是 ss:// 链接")

    body = raw[5:]
    name = ""
    if "#" in body:
        body, frag = body.split("#", 1)
        name = urllib.parse.unquote(frag).strip()

    query_str = ""
    if "?" in body:
        body, query_str = body.split("?", 1)
    if query_str:
        params = {
            str(k).lower(): str(v)
            for k, v in urllib.parse.parse_qsl(query_str, keep_blank_values=True)
        }
        plugin = params.get("plugin", "").strip()
        if plugin:
            raise VlessParseError(f"暂不支持带 SIP003 plugin 参数的 Shadowsocks 链接：{plugin}")

    main = body.rstrip("/")
    if not main:
        raise VlessParseError("Shadowsocks 链接内容为空")

    if "@" in main:
        # SIP002: ss://<base64(method:password)>@host:port 或 ss://method:password@host:port
        userinfo_part, hostport = main.rsplit("@", 1)
        userinfo_unquoted = urllib.parse.unquote(userinfo_part)
        if ":" in userinfo_unquoted:
            userinfo = userinfo_unquoted
        else:
            userinfo = _decode_base64_text(userinfo_unquoted)
    else:
        # 传统格式: ss://<base64(method:password@host:port)>
        decoded = _decode_base64_text(urllib.parse.unquote(main))
        if "@" not in decoded:
            raise VlessParseError("Shadowsocks 链接缺少 @ 分隔的服务器地址")
        userinfo, hostport = decoded.rsplit("@", 1)

    if ":" not in userinfo:
        raise VlessParseError("Shadowsocks 链接缺少加密方式与密码（method:password）")
    method, password = userinfo.split(":", 1)
    method = method.strip().lower()
    if method not in SUPPORTED_SS_METHODS:
        raise VlessParseError(f"暂不支持的 Shadowsocks 加密方式：{method or '<空>'}")
    if not password and method not in ("none", "plain"):
        raise VlessParseError("Shadowsocks 链接缺少密码")

    hp = urllib.parse.urlsplit(f"ss://{hostport}")
    try:
        host = hp.hostname or ""
        port = hp.port
    except ValueError as exc:
        raise VlessParseError(f"端口非法：{exc}") from exc
    if not host:
        raise VlessParseError("缺少服务器地址")
    if port is None or not (0 < port < 65536):
        raise VlessParseError(f"端口缺失或超出范围：{port}")

    return ShadowsocksEndpoint(
        raw=raw,
        name=name or f"{host}:{port}",
        server=host,
        port=port,
        method=method,
        password=password,
    )


def parse_direct_uri(uri: str) -> DirectEndpoint:
    """解析本机直连占位链接（如 ``direct://`` 或 ``direct://#本地直连``）。"""
    raw = uri.strip()
    if not raw.lower().startswith("direct://"):
        raise VlessParseError("不是 direct:// 链接")
    parts = urllib.parse.urlsplit(raw)
    name = urllib.parse.unquote(parts.fragment or "").strip() or "本地直连"
    return DirectEndpoint(raw=raw, name=name)


def parse_proxy_uri(uri: str) -> ProxyEndpoint:
    raw = uri.strip()
    low = raw.lower()
    if low.startswith("vless://"):
        return parse_vless_uri(raw)
    if low.startswith("ss://"):
        return parse_ss_uri(raw)
    if low.startswith("direct://"):
        return parse_direct_uri(raw)
    raise VlessParseError("暂仅支持 vless://、ss:// 与 direct:// 链接")


def parse_vless_uri(uri: str) -> VlessEndpoint:
    raw = uri.strip()
    if not raw.lower().startswith("vless://"):
        raise VlessParseError("不是 vless:// 链接")

    parts = urllib.parse.urlsplit(raw)
    try:
        host = parts.hostname or ""
        port = parts.port or 443
    except ValueError as exc:  # 端口非法
        raise VlessParseError(f"端口非法：{exc}") from exc
    if not host:
        raise VlessParseError("缺少服务器地址")
    if not (0 < port < 65536):
        raise VlessParseError(f"端口超出范围：{port}")

    user_id = urllib.parse.unquote(parts.username or "")
    try:
        uuid_lib.UUID(user_id)
    except (ValueError, AttributeError) as exc:
        raise VlessParseError(f"UUID 非法：{user_id or '<空>'}") from exc

    params = {
        str(k).lower(): str(v)
        for k, v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
    }

    def pick(*keys: str) -> str:
        for key in keys:
            value = params.get(key)
            if value:
                return value
        return ""

    network_raw = pick("type", "network", "transport").lower()
    if network_raw not in _TRANSPORT_ALIASES:
        raise VlessParseError(f"暂不支持的传输类型：{network_raw}")
    network = _TRANSPORT_ALIASES[network_raw]

    security_raw = pick("security").lower()
    if security_raw not in _SECURITY_ALIASES:
        raise VlessParseError(f"暂不支持的安全层：{security_raw}")
    security = _SECURITY_ALIASES[security_raw]
    if security == "none" and pick("pbk", "publickey"):
        security = "reality"

    flow = pick("flow")
    flow = flow.replace("-udp443", "")
    if flow and flow != "xtls-rprx-vision":
        raise VlessParseError(f"暂不支持的 flow：{flow}")
    if flow and security == "none":
        raise VlessParseError("flow=xtls-rprx-vision 需要 security=tls 或 reality")

    public_key = pick("pbk", "publickey")
    short_id = pick("sid", "shortid")
    if security == "reality":
        if not public_key:
            raise VlessParseError("reality 链接缺少 pbk（公钥）")
        if not (pick("sni", "serverName", "servername") or pick("host")):
            raise VlessParseError("reality 链接缺少 sni")

    alpn_raw = pick("alpn")
    alpn = tuple(x.strip() for x in alpn_raw.split(",") if x.strip()) if alpn_raw else ()

    name = urllib.parse.unquote(parts.fragment or "").strip()
    insecure = pick("allowinsecure", "insecure", "skip-cert-verify", "allow_insecure")

    header_type = pick("headertype")
    if network_raw in ("http", "h2") and not header_type:
        header_type = "http"
    path = pick("path")
    service_name = pick("servicename", "service_name")
    if network == "grpc" and not service_name and path:
        service_name = path.lstrip("/")
    if network in ("ws", "httpupgrade", "xhttp") and not path:
        path = "/"

    return VlessEndpoint(
        raw=raw,
        name=name or f"{host}:{port}",
        server=host,
        port=port,
        uuid=user_id,
        network=network,
        security=security,
        flow=flow,
        sni=pick("sni", "servername", "peer"),
        fingerprint=pick("fp", "fingerprint"),
        alpn=alpn,
        public_key=public_key,
        short_id=short_id,
        spider_x=pick("spx", "spiderx"),
        allow_insecure=insecure in ("1", "true", "yes"),
        path=path,
        host=pick("host"),
        service_name=service_name,
        mode=pick("mode"),
        header_type=header_type,
        seed=pick("seed"),
    )


def parse_links(text: str) -> tuple[list[ProxyEndpoint], list[str]]:
    """解析整段文本（支持 vless:// 与 ss:// 混写），返回 (有效链路, 错误描述)。"""
    endpoints: list[ProxyEndpoint] = []
    errors: list[str] = []
    seen: set[str] = set()
    for link in split_links(text):
        try:
            endpoint = parse_proxy_uri(link)
        except VlessParseError as exc:
            host = urllib.parse.urlsplit(link).hostname or link[:32]
            errors.append(f"{host}: {exc}")
            continue
        if endpoint.raw in seen:
            continue
        seen.add(endpoint.raw)
        endpoints.append(endpoint)
    return endpoints, errors


def load_links_file(path: Path) -> tuple[list[ProxyEndpoint], list[str]]:
    if not path.exists():
        raise FileNotFoundError(f"链接文件不存在：{path}")
    return parse_links(path.read_text(encoding="utf-8"))


def merge_endpoints(*groups: Iterable[ProxyEndpoint]) -> list[ProxyEndpoint]:
    merged: list[ProxyEndpoint] = []
    seen: set[str] = set()
    for group in groups:
        for endpoint in group:
            if endpoint.raw in seen:
                continue
            seen.add(endpoint.raw)
            merged.append(endpoint)
    return merged
