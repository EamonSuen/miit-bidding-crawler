"""Xray-core 运行时的定位与按需下载。

优先级：环境变量 ``MIIT_XRAY_BIN`` → 项目内 ``tools/xray/xray`` → ``PATH`` 中的 ``xray``。
项目内没有二进制时，首次使用会自动从 GitHub Releases 下载对应平台的最新版。
"""

from __future__ import annotations

import os
import platform
import shutil
import stat
import subprocess
import sys
import urllib.request
import zipfile
from pathlib import Path
from typing import Any

RELEASE_LATEST = "https://github.com/XTLS/Xray-core/releases/latest/download"
BIN_RELATIVE = Path("tools") / "xray"


class XrayRuntimeError(RuntimeError):
    """找不到或无法启动 Xray-core。"""


def _asset_name() -> str:
    system = platform.system().lower()
    machine = platform.machine().lower()
    arm = machine in ("arm64", "aarch64")
    if system == "darwin":
        return "Xray-macos-arm64-v8a.zip" if arm else "Xray-macos-64.zip"
    if system == "linux":
        return "Xray-linux-arm64-v8a.zip" if arm else "Xray-linux-64.zip"
    if system == "windows":
        return "Xray-windows-arm64-v8a.zip" if arm else "Xray-windows-64.zip"
    raise XrayRuntimeError(f"暂不支持自动下载 Xray-core 的平台：{system}/{machine}")


def find_binary(root: Path) -> Path | None:
    env_bin = os.environ.get("MIIT_XRAY_BIN") or os.environ.get("XRAY_BIN")
    if env_bin:
        path = Path(env_bin).expanduser()
        return path if path.exists() else None
    local = root / BIN_RELATIVE / ("xray.exe" if sys.platform.startswith("win") else "xray")
    if local.exists():
        return local
    which = shutil.which("xray")
    return Path(which) if which else None


def version(binary: Path) -> str:
    try:
        out = subprocess.run(
            [str(binary), "version"], capture_output=True, text=True, timeout=15
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    first = (out.stdout or out.stderr or "").strip().splitlines()
    return first[0] if first else ""


def ensure_binary(root: Path, console: Any = None) -> Path:
    """返回可执行的 xray 路径；缺失时自动下载到 ``tools/xray/``。"""
    found = find_binary(root)
    if found:
        return found

    target_dir = root / BIN_RELATIVE
    target_dir.mkdir(parents=True, exist_ok=True)
    asset = _asset_name()
    url = f"{RELEASE_LATEST}/{asset}"
    zip_path = target_dir / f"{asset}.tmp"
    if console is not None:
        console.print(f"[cyan]首次使用：正在下载 Xray-core（{asset}）…[/cyan]")
    try:
        with urllib.request.urlopen(url, timeout=120) as resp, zip_path.open("wb") as fh:
            shutil.copyfileobj(resp, fh, length=1 << 20)
        with zipfile.ZipFile(zip_path) as archive:
            member = next(
                (n for n in archive.namelist() if n.lower() in ("xray", "xray.exe")),
                None,
            )
            if member is None:
                raise XrayRuntimeError(f"压缩包结构异常，未找到 xray 可执行文件：{asset}")
            with archive.open(member) as src, open(target_dir / "xray.part", "wb") as dst:
                shutil.copyfileobj(src, dst)
    except Exception as exc:  # noqa: BLE001 - 统一转成可读错误
        raise XrayRuntimeError(
            f"下载 Xray-core 失败（{exc}）。\n"
            f"可手动下载 {url} 解压后放到 {target_dir / 'xray'}，"
            "或用 Homebrew 安装后重试（brew install xray）。"
        ) from exc

    binary = target_dir / "xray"
    os.replace(target_dir / "xray.part", binary)
    binary.chmod(binary.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    try:
        zip_path.unlink()
    except OSError:
        pass

    if console is not None:
        console.print(f"[green]Xray-core 已就绪：{version(binary) or binary}[/green]")
    return binary
