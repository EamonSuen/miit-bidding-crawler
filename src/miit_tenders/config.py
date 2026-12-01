"""项目路径、栏目元数据与运行参数配置。"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


def find_project_root(start: Path | None = None) -> Path:
    """向上定位包含 pyproject.toml 的项目根目录。"""
    current = (start or Path.cwd()).resolve()
    for candidate in (current, *current.parents):
        if (candidate / "pyproject.toml").exists():
            return candidate
    return Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class SubtypeSpec:
    key: str
    category: str
    label: str
    sidebar_label: str
    detail_route: str = ""
    known_detail_endpoints: tuple[str, ...] = ()


@dataclass(frozen=True)
class RateLimitConfig:
    detail_delay_min: float = 1.0
    detail_delay_max: float = 2.0
    details_delay_min: float = 0.8
    details_delay_max: float = 1.2
    page_delay_min: float = 1.0
    page_delay_max: float = 2.0
    list_only_page_delay_min: float = 0.25
    list_only_page_delay_max: float = 0.45
    captcha_poll_interval: float = 0.2
    captcha_wait_timeout: int = 3600


@dataclass(frozen=True)
class AppConfig:
    root_dir: Path
    base_url: str
    gateway_url: str
    list_url: str
    page_size: int
    subtypes: dict[str, SubtypeSpec]
    category_subtypes: dict[str, tuple[str, ...]]
    sidebar_labels: dict[str, str]
    captcha_endpoints: tuple[str, ...]
    dictionary_endpoints: tuple[str, ...]
    related_endpoints: tuple[str, ...]
    ignore_endpoints: tuple[str, ...]
    rate_limit: RateLimitConfig
    export_author: str = "孙翊铭"
    export_company: str = "孙翊铭"
    raw_config: dict[str, Any] = field(default_factory=dict, repr=False)

    @property
    def data_dir(self) -> Path:
        return self.root_dir / "data"

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def raw_lists_dir(self) -> Path:
        return self.raw_dir / "lists"

    @property
    def raw_details_dir(self) -> Path:
        return self.raw_dir / "details"

    @property
    def raw_dicts_dir(self) -> Path:
        return self.raw_dir / "dictionaries"

    @property
    def state_dir(self) -> Path:
        return self.data_dir / "state"

    @property
    def state_db_path(self) -> Path:
        return self.state_dir / "crawl_state.db"

    @property
    def processed_dir(self) -> Path:
        return self.data_dir / "processed"

    @property
    def structured_db_path(self) -> Path:
        return self.processed_dir / "structured_announcements.db"

    @property
    def browser_profile_dir(self) -> Path:
        return self.data_dir / "browser_profile"

    @property
    def logs_dir(self) -> Path:
        return self.root_dir / "logs"

    def ensure_dirs(self) -> None:
        for path in (
            self.raw_lists_dir,
            self.raw_details_dir,
            self.raw_dicts_dir,
            self.state_dir,
            self.processed_dir,
            self.browser_profile_dir,
            self.logs_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)

    def resolve_subtype_by_label(self, label: str) -> SubtypeSpec | None:
        normalized = label.strip()
        for spec in self.subtypes.values():
            if spec.label == normalized:
                return spec
        for spec in self.subtypes.values():
            if spec.label and spec.label in normalized:
                return spec
        return None

    def list_target_subtypes(self, target: str) -> list[SubtypeSpec]:
        """解析 CLI 传入的目标（支持逗号分隔，如 result_publicity,performance_publicity）。"""
        parts = [p.strip().lower() for p in target.split(",") if p.strip()]
        if not parts:
            raise ValueError("采集目标不能为空")
        ordered: list[SubtypeSpec] = []
        seen: set[str] = set()
        for key in parts:
            batch: list[SubtypeSpec]
            if key == "all":
                batch = []
                for cat in ("award", "bid"):
                    batch.extend(self.subtypes[s] for s in self.category_subtypes.get(cat, ()))
            elif key in self.category_subtypes:
                batch = [self.subtypes[s] for s in self.category_subtypes[key]]
            elif key in self.subtypes:
                batch = [self.subtypes[key]]
            else:
                valid = ["all", *self.category_subtypes.keys(), *self.subtypes.keys()]
                raise ValueError(f"未知目标 '{key}'，可选值：{', '.join(valid)}")
            for spec in batch:
                if spec.key not in seen:
                    seen.add(spec.key)
                    ordered.append(spec)
        return ordered


def load_config(root_dir: Path | None = None, config_path: Path | None = None) -> AppConfig:
    if root_dir is not None and (root_dir / "config" / "categories.yaml").exists():
        root = root_dir.resolve()
    else:
        root = find_project_root(root_dir)
    cfg_file = config_path or (root / "config" / "categories.yaml")
    with cfg_file.open("r", encoding="utf-8") as fh:
        raw: dict[str, Any] = yaml.safe_load(fh)

    site = raw.get("site", {})
    subtypes: dict[str, SubtypeSpec] = {}
    category_subtypes: dict[str, tuple[str, ...]] = {}
    sidebar_labels: dict[str, str] = {}

    cats_raw = raw.get("categories", {})
    ordered_cats = sorted(cats_raw.items(), key=lambda kv: kv[1].get("priority", 99))
    for cat_key, cat_val in ordered_cats:
        sidebar_label = cat_val["sidebar_label"]
        sidebar_labels[cat_key] = sidebar_label
        keys: list[str] = []
        for sub_key, sub_val in cat_val.get("subtypes", {}).items():
            spec = SubtypeSpec(
                key=sub_key,
                category=cat_key,
                label=sub_val["label"],
                sidebar_label=sidebar_label,
                detail_route=sub_val.get("detail_route", ""),
                known_detail_endpoints=tuple(sub_val.get("known_detail_endpoints", ())),
            )
            subtypes[sub_key] = spec
            keys.append(sub_key)
        category_subtypes[cat_key] = tuple(keys)

    ep = raw.get("endpoints", {})
    rl_raw = raw.get("rate_limit", {})
    rl = RateLimitConfig(
        detail_delay_min=float(rl_raw.get("detail_delay_min", 1.0)),
        detail_delay_max=float(rl_raw.get("detail_delay_max", 2.0)),
        details_delay_min=float(rl_raw.get("details_delay_min", 0.8)),
        details_delay_max=float(rl_raw.get("details_delay_max", 1.2)),
        page_delay_min=float(rl_raw.get("page_delay_min", 1.0)),
        page_delay_max=float(rl_raw.get("page_delay_max", 2.0)),
        list_only_page_delay_min=float(rl_raw.get("list_only_page_delay_min", 0.25)),
        list_only_page_delay_max=float(rl_raw.get("list_only_page_delay_max", 0.45)),
        captcha_poll_interval=float(rl_raw.get("captcha_poll_interval", 0.2)),
        captcha_wait_timeout=int(rl_raw.get("captcha_wait_timeout", 3600)),
    )
    export_raw = raw.get("export", {})

    return AppConfig(
        root_dir=root,
        base_url=site.get("base_url", "https://txzbgl.miit.gov.cn"),
        gateway_url=site.get("gateway_url", "https://txzbgl.miit.gov.cn/#/gateway"),
        list_url=site.get("list_url", "https://txzbgl.miit.gov.cn/#/gateway/list"),
        page_size=int(site.get("page_size", 15)),
        subtypes=subtypes,
        category_subtypes=category_subtypes,
        sidebar_labels=sidebar_labels,
        captcha_endpoints=tuple(ep.get("captcha", ())),
        dictionary_endpoints=tuple(ep.get("dictionaries", ())),
        related_endpoints=tuple(ep.get("related", ())),
        ignore_endpoints=tuple(ep.get("ignore", ())),
        rate_limit=rl,
        export_author=str(export_raw.get("author", "孙翊铭")),
        export_company=str(export_raw.get("company", "孙翊铭")),
        raw_config=raw,
    )
