"""多链路出口网关：把 N 条 VLESS 链接变成 N 个本地 SOCKS5 / HTTP 端口。

每个槽位（slot）对应一条独立链路，互不影响：

    slot 0 → 127.0.0.1:21000 (socks5) / 127.0.0.1:21100 (http)
    slot 1 → 127.0.0.1:21001 (socks5) / 127.0.0.1:21101 (http)
    ...

任何支持代理的程序都可以直接使用这些端口；本项目的 ``details --links`` 会
自动启动网关并给每个工作进程分配一个槽位，从而让并发请求走不同出口 IP。
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import signal
import socket
import subprocess
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterator

from miit_tenders.models import utc_now_iso

from .socks_probe import DIRECT_IP_ECHO_URLS, IP_ECHO_URLS, ProbeResult, fetch_egress_ip
from .vless import ProxyEndpoint
from .xray_runtime import ensure_binary, version as xray_version

DEFAULT_BASE_PORT = 21000
HTTP_PORT_OFFSET = 1000


class GatewayError(RuntimeError):
    """网关启动、复用或停止失败。"""


@dataclass
class EgressSlot:
    """一条出口链路在本机的映射。"""

    index: int
    name: str
    socks_port: int
    http_port: int
    link_key: str = ""
    egress_ip: str = ""
    latency_ms: float = 0.0
    ok: bool = True
    error: str = ""
    is_direct: bool = False

    @property
    def socks_url(self) -> str:
        return f"socks5://127.0.0.1:{self.socks_port}"

    @property
    def http_url(self) -> str:
        return f"http://127.0.0.1:{self.http_port}"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "EgressSlot":
        known = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in payload.items() if k in known})


# ----------------------------------------------------------------------
# 小工具
# ----------------------------------------------------------------------
def _port_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def _port_open(port: int, host: str = "127.0.0.1", timeout: float = 0.4) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(timeout)
        return sock.connect_ex((host, port)) == 0


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _pid_matches(pid: int, needle: str) -> bool:
    """确认 pid 仍是我们的 xray 进程（防止 pid 被复用后误杀）。

    ``ps`` 在受限沙箱里可能不可执行；此时退化为「进程存在 + 端口在监听」双重判断，
    由 :meth:`EgressGateway.running_state` 补上端口检查。
    """
    if not _pid_alive(pid):
        return False
    try:
        out = subprocess.run(
            ["ps", "-p", str(pid), "-o", "command="],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return True
    command = (out.stdout or "").strip()
    if not command:
        return False
    return needle in command if needle else "xray" in command


def _links_hash(endpoints: list[ProxyEndpoint]) -> str:
    canonical = "\n".join(sorted(ep.raw for ep in endpoints))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


# ----------------------------------------------------------------------
# 网关
# ----------------------------------------------------------------------
class EgressGateway:
    """由 Xray-core 支撑的本地多端口出口网关。"""

    def __init__(
        self,
        root: Path,
        endpoints: list[ProxyEndpoint],
        *,
        base_port: int = DEFAULT_BASE_PORT,
        console: Any = None,
    ) -> None:
        if not endpoints:
            raise GatewayError("没有可用的代理链接（支持 vless:// 与 ss://）")
        if not (1024 <= base_port <= 60000):
            raise GatewayError(f"base_port 超出可用范围：{base_port}")
        self.root = root
        self.endpoints = endpoints
        self.base_port = base_port
        self.console = console
        self.direct_fallback_url: str = ""
        self._proc: subprocess.Popen[bytes] | None = None

    # -- 路径 ----------------------------------------------------------
    @property
    def state_dir(self) -> Path:
        return self.root / "data" / "state" / "egress"

    @property
    def config_path(self) -> Path:
        return self.state_dir / "xray_config.json"

    @property
    def state_path(self) -> Path:
        return self.state_dir / "state.json"

    @property
    def log_path(self) -> Path:
        return self.root / "logs" / "egress.log"

    @property
    def links_hash(self) -> str:
        return _links_hash(self.endpoints)

    def slots(self) -> list[EgressSlot]:
        result: list[EgressSlot] = []
        for index, endpoint in enumerate(self.endpoints):
            result.append(
                EgressSlot(
                    index=index,
                    name=endpoint.label,
                    socks_port=self.base_port + index,
                    http_port=self.base_port + HTTP_PORT_OFFSET + index,
                    link_key=endpoint.fingerprint_for_log,
                    is_direct=bool(getattr(endpoint, "is_direct", False)),
                )
            )
        return result

    # -- 配置 ----------------------------------------------------------
    def build_config(self) -> dict[str, Any]:
        inbounds: list[dict[str, Any]] = []
        outbounds: list[dict[str, Any]] = []
        rules: list[dict[str, Any]] = []
        for slot, endpoint in zip(self.slots(), self.endpoints):
            socks_tag = f"socks-{slot.index}"
            http_tag = f"http-{slot.index}"
            out_tag = f"{getattr(endpoint, 'tag_prefix', 'vless')}-{slot.index}"
            inbounds.append(
                {
                    "tag": socks_tag,
                    "listen": "127.0.0.1",
                    "port": slot.socks_port,
                    "protocol": "socks",
                    "settings": {"auth": "noauth", "udp": False},
                }
            )
            inbounds.append(
                {
                    "tag": http_tag,
                    "listen": "127.0.0.1",
                    "port": slot.http_port,
                    "protocol": "http",
                    "settings": {},
                }
            )
            outbounds.append(endpoint.outbound(out_tag))
            rules.append(
                {
                    "type": "field",
                    "inboundTag": [socks_tag, http_tag],
                    "outboundTag": out_tag,
                }
            )
        outbounds.append({"tag": "direct", "protocol": "freedom"})
        outbounds.append({"tag": "block", "protocol": "blackhole"})
        return {
            "log": {"loglevel": "warning", "access": "none"},
            "inbounds": inbounds,
            "outbounds": outbounds,
            "routing": {"domainStrategy": "AsIs", "rules": rules},
        }

    # -- 启动 / 停止 ----------------------------------------------------
    @contextmanager
    def _start_lock(self) -> Iterator[None]:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        lock_path = self.state_dir / "gateway.lock"
        with open(lock_path, "w", encoding="utf-8") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                raise GatewayError("另一个进程正在启动出口网关，请稍后重试") from exc
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def start(
        self,
        *,
        probe: bool = True,
        wait_timeout: float = 25.0,
        probe_timeout: float = 8.0,
        direct_fallback_url: str = "",
    ) -> list[EgressSlot]:
        with self._start_lock():
            existing = self.running_state(self.root)
            if existing is not None:
                raise GatewayError(
                    "已有出口网关在运行（pid={}）。请先执行 `miit-tenders egress down`。".format(
                        existing.get("pid")
                    )
                )
            busy = [
                slot.socks_port
                for slot in self.slots()
                if not _port_free(slot.socks_port)
            ] + [slot.http_port for slot in self.slots() if not _port_free(slot.http_port)]
            if busy:
                raise GatewayError(
                    f"本地端口已被占用：{sorted(busy)}；可用 `--base-port` 换一组端口。"
                )

            binary = ensure_binary(self.root, self.console)
            self.state_dir.mkdir(parents=True, exist_ok=True)
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            self.config_path.write_text(
                json.dumps(self.build_config(), ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            self.config_path.chmod(0o600)

            with open(self.log_path, "a", encoding="utf-8") as log:
                log.write(f"\n===== {utc_now_iso()} 启动出口网关 =====\n")
                log.flush()
                self._proc = subprocess.Popen(
                    [str(binary), "run", "-c", str(self.config_path)],
                    stdout=log,
                    stderr=log,
                    start_new_session=True,
                )

            slots = self.slots()
            try:
                deadline = time.monotonic() + wait_timeout
                while time.monotonic() < deadline:
                    if self._proc.poll() is not None:
                        raise GatewayError(
                            "Xray 启动失败：\n" + self._log_tail()
                        )
                    if all(_port_open(slot.socks_port) for slot in slots):
                        break
                    time.sleep(0.2)
                else:
                    raise GatewayError(
                        f"等待 Xray 监听端口超时（{wait_timeout:.0f}s）：\n" + self._log_tail()
                    )

                self.save_state(slots, pid=self._proc.pid, binary=str(binary))
                if self.console is not None:
                    self.console.print(
                        f"[green]出口网关已启动[/green]（pid {self._proc.pid}，"
                        f"{xray_version(binary) or 'xray'}，{len(slots)} 条链路）"
                    )
                if probe:
                    slots = self.probe(
                        timeout=probe_timeout,
                        direct_fallback_url=direct_fallback_url or self.direct_fallback_url,
                    )
                    self.save_state(slots, pid=self._proc.pid, binary=str(binary))
                return slots
            except BaseException:
                # 无论启动超时、异常还是探测阶段 Ctrl+C，都必须立刻停掉刚拉起的 xray，绝不残留后台进程
                if self._proc is not None:
                    self._terminate(self._proc.pid)
                    self.state_path.write_text(
                        json.dumps(
                            {"stopped": True, "stopped_at": utc_now_iso()},
                            ensure_ascii=False,
                        ),
                        encoding="utf-8",
                    )
                raise

    def probe(
        self, *, timeout: float = 8.0, direct_fallback_url: str = ""
    ) -> list[EgressSlot]:
        """并发探测每个槽位的出口 IP，返回带结果的槽位列表。"""
        from concurrent.futures import ThreadPoolExecutor

        slots = self.slots()

        def _probe(slot: EgressSlot) -> EgressSlot:
            try:
                urls = DIRECT_IP_ECHO_URLS if slot.is_direct else IP_ECHO_URLS
                kwargs: dict[str, Any] = {"urls": urls, "timeout": timeout}
                if slot.is_direct and direct_fallback_url:
                    kwargs["fallback_target_url"] = direct_fallback_url
                    kwargs["fallback_ip"] = "direct"
                result: ProbeResult = fetch_egress_ip(
                    "127.0.0.1", slot.socks_port, **kwargs
                )
                slot.egress_ip = result.ip
                slot.latency_ms = round(result.latency_ms, 1)
                slot.ok = True
                slot.error = ""
            except Exception as exc:  # noqa: BLE001 - 单条链路失败不影响其他链路
                slot.ok = False
                slot.egress_ip = ""
                slot.latency_ms = 0.0
                slot.error = str(exc)
            return slot

        with ThreadPoolExecutor(max_workers=min(8, len(slots))) as pool:
            return list(pool.map(_probe, slots))

    def stop(self) -> bool:
        state = self.running_state(self.root)
        if state is None:
            return False
        pid = int(state.get("pid") or 0)
        self._terminate(pid)
        self.state_path.write_text(
            json.dumps({"stopped": True, "stopped_at": utc_now_iso()}, ensure_ascii=False),
            encoding="utf-8",
        )
        if self.console is not None:
            self.console.print("[green]出口网关已停止。[/green]")
        return True

    # -- 状态 ----------------------------------------------------------
    def save_state(
        self,
        slots: list[EgressSlot],
        *,
        pid: int,
        binary: str,
        started_at: str | None = None,
        owner: str = "manual",
    ) -> None:
        payload = {
            "pid": pid,
            "binary": binary,
            "config": str(self.config_path),
            "started_at": started_at or utc_now_iso(),
            "base_port": self.base_port,
            "links_hash": self.links_hash,
            "owner": owner,
            "slots": [slot.to_dict() for slot in slots],
        }
        self.state_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )

    @staticmethod
    def read_state(root: Path) -> dict[str, Any] | None:
        path = root / "data" / "state" / "egress" / "state.json"
        if not path.exists():
            return None
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return payload if isinstance(payload, dict) else None

    @staticmethod
    def running_state(root: Path) -> dict[str, Any] | None:
        payload = EgressGateway.read_state(root)
        if not payload or payload.get("stopped"):
            return None
        pid = int(payload.get("pid") or 0)
        config = str(payload.get("config") or payload.get("config_path") or "")
        if not config:
            state_dir = root / "data" / "state" / "egress"
            config = str(state_dir / "xray_config.json")
        if not _pid_matches(pid, config):
            return None
        # PID 可能被系统复用：再要求至少一个 SOCKS 端口在监听，才算真的在跑
        ports = [
            int(slot.get("socks_port") or 0)
            for slot in payload.get("slots") or []
            if isinstance(slot, dict)
        ]
        if ports and not any(_port_open(port) for port in ports if port > 0):
            return None
        return payload

    @staticmethod
    def slots_from_state(state: dict[str, Any]) -> list[EgressSlot]:
        return [EgressSlot.from_dict(item) for item in state.get("slots") or []]

    @staticmethod
    def probe_state(
        state: dict[str, Any],
        *,
        timeout: float = 8.0,
        direct_fallback_url: str = "",
    ) -> list[EgressSlot]:
        from concurrent.futures import ThreadPoolExecutor

        slots = EgressGateway.slots_from_state(state)

        def _probe(slot: EgressSlot) -> EgressSlot:
            try:
                urls = DIRECT_IP_ECHO_URLS if slot.is_direct else IP_ECHO_URLS
                kwargs: dict[str, Any] = {"urls": urls, "timeout": timeout}
                if slot.is_direct and direct_fallback_url:
                    kwargs["fallback_target_url"] = direct_fallback_url
                    kwargs["fallback_ip"] = "direct"
                result = fetch_egress_ip("127.0.0.1", slot.socks_port, **kwargs)
                slot.egress_ip = result.ip
                slot.latency_ms = round(result.latency_ms, 1)
                slot.ok = True
                slot.error = ""
            except Exception as exc:  # noqa: BLE001
                slot.ok = False
                slot.egress_ip = ""
                slot.error = str(exc)
            return slot

        with ThreadPoolExecutor(max_workers=min(8, max(1, len(slots)))) as pool:
            return list(pool.map(_probe, slots))

    @staticmethod
    def stop_state(root: Path) -> bool:
        state = EgressGateway.running_state(root)
        if state is None:
            return False
        pid = int(state.get("pid") or 0)
        EgressGateway._terminate_static(pid)
        path = root / "data" / "state" / "egress" / "state.json"
        path.write_text(
            json.dumps({"stopped": True, "stopped_at": utc_now_iso()}, ensure_ascii=False),
            encoding="utf-8",
        )
        return True

    # -- 进程终止 ------------------------------------------------------
    @staticmethod
    def _terminate_static(pid: int, grace: float = 5.0) -> None:
        if pid <= 0:
            return
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            time.sleep(0.1)
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def _terminate(self, pid: int, grace: float = 5.0) -> None:
        self._terminate_static(pid, grace=grace)

    def _log_tail(self, lines: int = 15) -> str:
        if not self.log_path.exists():
            return "（无日志）"
        try:
            content = self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return "（日志不可读）"
        tail = [ln for ln in content.strip().splitlines() if ln.strip()][-lines:]
        return "\n".join(tail) or "（无日志）"


# ----------------------------------------------------------------------
# 展示
# ----------------------------------------------------------------------
def render_slots(slots: list[EgressSlot], *, title: str = "出口链路") -> Any:
    from rich.table import Table

    table = Table(title=title)
    table.add_column("#", justify="right", style="cyan")
    table.add_column("链路", style="magenta", max_width=24, overflow="ellipsis")
    table.add_column("SOCKS5")
    table.add_column("HTTP")
    table.add_column("出口 IP", style="green")
    table.add_column("延迟", justify="right")
    table.add_column("状态")
    for slot in slots:
        if not slot.ok:
            status = f"[red]失败[/red] {slot.error[:40]}"
        elif slot.egress_ip:
            status = "[green]可用[/green]"
        else:
            status = "[yellow]未探测[/yellow]"
        latency = f"{slot.latency_ms:.0f} ms" if slot.latency_ms else "-"
        table.add_row(
            str(slot.index + 1),
            slot.name,
            slot.socks_url,
            slot.http_url,
            slot.egress_ip or "-",
            latency,
            status,
        )
    return table
