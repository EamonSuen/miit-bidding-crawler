"""最小 SOCKS5 客户端与出口 IP 探测（不依赖 curl / requests）。

只用于健康检查：确认某个 SOCKS 端口能出网，并拿到该链路对外显示的 IP。
"""

from __future__ import annotations

import json
import re
import socket
import ssl
import time
import urllib.parse
from dataclasses import dataclass

IP_ECHO_URLS: tuple[str, ...] = (
    "https://api.ipify.org?format=json",
    "https://ipinfo.io/json",
    "https://www.cloudflare.com/cdn-cgi/trace",
)

# 直连槽位优先使用国内回显站：在小火箭/Clash 规则分流模式下，国内站与目标站
# txzbgl.miit.gov.cn 走同一条直连出口，才能准确探测到本机大陆 IP（而非代理 IP）。
DIRECT_IP_ECHO_URLS: tuple[str, ...] = (
    "https://ddns.oray.com/checkip",
    "https://myip.ipip.net",
    *IP_ECHO_URLS,
)

_JSON_IP_KEYS = ("ip", "origin", "query", "ip_addr")
_IPV4_RE = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")


class SocksProbeError(RuntimeError):
    """SOCKS 握手或 HTTP 请求失败。"""


@dataclass(frozen=True)
class ProbeResult:
    ip: str
    latency_ms: float
    source: str


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise SocksProbeError("SOCKS 连接被提前关闭")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def socks5_http_get(
    proxy_host: str,
    proxy_port: int,
    url: str,
    *,
    timeout: float = 12.0,
    max_bytes: int = 1 << 20,
) -> tuple[int, bytes]:
    """经 SOCKS5 代理发起一次 GET，返回 (状态码, 响应体)。"""
    parts = urllib.parse.urlsplit(url)
    if parts.scheme not in ("http", "https"):
        raise SocksProbeError(f"只支持 http/https：{url}")
    host = parts.hostname or ""
    port = parts.port or (443 if parts.scheme == "https" else 80)
    path = urllib.parse.urlunsplit(("", "", parts.path or "/", parts.query, ""))

    sock = socket.create_connection((proxy_host, proxy_port), timeout=timeout)
    try:
        sock.sendall(b"\x05\x01\x00")
        if _recv_exact(sock, 2) != b"\x05\x00":
            raise SocksProbeError("SOCKS5 代理拒绝了无认证握手")

        host_bytes = host.encode("idna") if not _is_ip(host) else host.encode()
        atyp = b"\x01" if _is_ipv4(host) else b"\x04" if _is_ipv6(host) else b"\x03"
        if atyp == b"\x03":
            addr = bytes([len(host_bytes)]) + host_bytes
        elif atyp == b"\x01":
            addr = socket.inet_pton(socket.AF_INET, host)
        else:
            addr = socket.inet_pton(socket.AF_INET6, host)
        sock.sendall(b"\x05\x01\x00" + atyp + addr + port.to_bytes(2, "big"))

        head = _recv_exact(sock, 4)
        if head[1] != 0x00:
            raise SocksProbeError(f"SOCKS5 CONNECT 失败（code={head[1]}）")
        if head[3] == 0x01:
            _recv_exact(sock, 4 + 2)
        elif head[3] == 0x04:
            _recv_exact(sock, 16 + 2)
        elif head[3] == 0x03:
            length = _recv_exact(sock, 1)[0]
            _recv_exact(sock, length + 2)

        stream: socket.socket = sock
        if parts.scheme == "https":
            context = ssl.create_default_context()
            stream = context.wrap_socket(sock, server_hostname=host)

        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {parts.netloc}\r\n"
            "User-Agent: miit-tenders-egress-probe/1.0\r\n"
            "Accept: */*\r\n"
            "Connection: close\r\n\r\n"
        )
        stream.sendall(request.encode("utf-8"))
        raw = b""
        while len(raw) < max_bytes:
            chunk = stream.recv(65536)
            if not chunk:
                break
            raw += chunk
        if stream is not sock:
            stream.close()
    finally:
        sock.close()

    header_end = raw.find(b"\r\n\r\n")
    if header_end < 0:
        raise SocksProbeError("HTTP 响应不完整")
    header_blob = raw[:header_end].decode("iso-8859-1", errors="replace")
    body = raw[header_end + 4 :]
    status_line = header_blob.splitlines()[0] if header_blob else ""
    try:
        status = int(status_line.split()[1])
    except (IndexError, ValueError):
        raise SocksProbeError(f"无法解析 HTTP 状态行：{status_line!r}") from None

    if "transfer-encoding: chunked" in header_blob.lower():
        body = _dechunk(body)
    return status, body


def _dechunk(data: bytes) -> bytes:
    out = b""
    while True:
        line_end = data.find(b"\r\n")
        if line_end < 0:
            break
        try:
            size = int(data[:line_end].split(b";")[0], 16)
        except ValueError:
            break
        if size == 0:
            break
        start = line_end + 2
        out += data[start : start + size]
        data = data[start + size + 2 :]
    return out


def _is_ipv4(host: str) -> bool:
    try:
        socket.inet_pton(socket.AF_INET, host)
        return True
    except OSError:
        return False


def _is_ipv6(host: str) -> bool:
    try:
        socket.inet_pton(socket.AF_INET6, host)
        return True
    except OSError:
        return False


def _is_ip(host: str) -> bool:
    return _is_ipv4(host) or _is_ipv6(host)


def _extract_ip(body: bytes, url: str) -> str:
    text = body.decode("utf-8", errors="replace").strip()
    try:
        payload = json.loads(text)
    except ValueError:
        payload = None
    if isinstance(payload, dict):
        for key in _JSON_IP_KEYS:
            value = str(payload.get(key) or "").strip()
            if value:
                return value.split(",")[0].strip()
    if isinstance(payload, str) and payload:
        return payload.split(",")[0].strip()
    if "cdn-cgi/trace" in url:
        for line in text.splitlines():
            if line.startswith("ip="):
                return line[3:].strip()
    m = _IPV4_RE.search(text)
    if m and _is_ipv4(m.group(0)):
        return m.group(0)
    first = text.splitlines()[0].strip() if text else ""
    return first


def fetch_egress_ip(
    proxy_host: str,
    proxy_port: int,
    *,
    urls: tuple[str, ...] = IP_ECHO_URLS,
    timeout: float = 12.0,
    fallback_target_url: str = "",
    fallback_ip: str = "direct",
) -> ProbeResult:
    """通过指定 SOCKS5 端口探测出口 IP；失败时抛 :class:`SocksProbeError`。

    若指定了 ``fallback_target_url``（通常用于本机直连槽位兜底探测目标站），
    当第三方 IP 回显站暂时不可达但目标站可正常连通时，仍判定该链路可用。
    """
    errors: list[str] = []
    for url in urls:
        started = time.monotonic()
        try:
            status, body = socks5_http_get(proxy_host, proxy_port, url, timeout=timeout)
        except ConnectionRefusedError as exc:
            raise SocksProbeError(f"SOCKS5 端口未监听：{exc}") from exc
        except (OSError, SocksProbeError, ssl.SSLError) as exc:
            errors.append(f"{url} → {exc}")
            continue
        if status != 200:
            errors.append(f"{url} → HTTP {status}")
            continue
        ip = _extract_ip(body, url)
        if not ip:
            errors.append(f"{url} → 响应中没有 IP")
            continue
        return ProbeResult(
            ip=ip, latency_ms=(time.monotonic() - started) * 1000.0, source=url
        )

    if fallback_target_url:
        started = time.monotonic()
        try:
            status, _body = socks5_http_get(
                proxy_host,
                proxy_port,
                fallback_target_url,
                timeout=timeout,
                max_bytes=4096,
            )
            if 200 <= status < 500:
                return ProbeResult(
                    ip=fallback_ip,
                    latency_ms=(time.monotonic() - started) * 1000.0,
                    source=fallback_target_url,
                )
            errors.append(f"{fallback_target_url} → HTTP {status}")
        except (OSError, SocksProbeError, ssl.SSLError) as exc:
            errors.append(f"{fallback_target_url} → {exc}")

    detail = "；".join(errors[-3:]) if errors else "未知错误"
    raise SocksProbeError(f"出口探测失败：{detail}")
