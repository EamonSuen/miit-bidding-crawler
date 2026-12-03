"""步骤二（全文补采）的工作循环：领取任务、请求、落库、去重。

浏览器交互仍由 :class:`BrowserCollector` 提供，这里只负责排队与去重：

1. **下载前**：领取任务时跳过已采/已永久跳过的记录；领取到的记录若本地
   ``data/raw/details`` 里已有同 UUID 文件，直接补标记，不再联网。
2. **下载中**：SQLite ``BEGIN IMMEDIATE`` 领取 + 租约，保证同一条公告在同一时刻
   只属于一个进程；本进程异常退出后租约到期自动可被其他进程接手。
3. **下载后**：落盘 + 标记一次完成；无法解析或超长的记录写入持久跳过标记，
   下一轮（以及其他并行进程）都不会再重复下载。
"""

from __future__ import annotations

import json
import math
import os
import random
import socket
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any, Callable

from rich.progress import (
    BarColumn,
    Progress,
    ProgressColumn,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.text import Text

if TYPE_CHECKING:  # pragma: no cover - 仅用于类型提示
    from .browser_collector import BrowserCollector

CLAIM_LEASE_SECONDS = 300.0
CLAIM_RENEW_INTERVAL_SECONDS = 90.0
SOLO_CHECK_INTERVAL_SECONDS = 8.0
SOLO_DEFAULT_CONCURRENCY = 3
SOLO_MAX_CONCURRENCY = 4
SOLO_CONCURRENCY_PROMOTE_STREAK = 35
SOLO_CONCURRENCY_PROMOTE_MIN_ITEMS = 20
SOLO_CONCURRENCY_PROMOTE_SECONDS = 45.0
MAX_CONSECUTIVE_FAILURES = 5
RATE_LIMIT_BACKOFF_SECONDS = 12.0
SOFT_LIMIT_BACKOFF_SECONDS = 10.0
GATEWAY_BACKOFF_SECONDS = 4.0
SESSION_REFRESH_BACKOFF_SECONDS = 12.0
RETRY_BACKOFF_SECONDS = 3.0
SESSION_REFRESH_COOLDOWN_SECONDS = 45.0
FETCH_TIMEOUT_MS = 25_000
HEARTBEAT_INTERVAL_SECONDS = 20.0
HARD_RATE_LIMIT_STATUS = {403, 409, 429}
GATEWAY_TRANSIENT_STATUS = {502, 503, 504}
RATE_LIMIT_STATUS = HARD_RATE_LIMIT_STATUS | GATEWAY_TRANSIENT_STATUS
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_CAPTCHA = 3
EXIT_INTERRUPTED = 130


class _SafePercentColumn(ProgressColumn):
    """显示精确到 0.1% 的完成率，且在仍有未完成记录时封顶 99.9%，绝不虚报 100%。"""

    def render(self, task: Any) -> Text:
        if task.total is None:
            return Text(" --.-%", style="dim")
        if task.total <= 0:
            return Text("  0.0%", style="progress.percentage")
        if task.completed >= task.total:
            return Text("100.0%", style="progress.percentage")
        pct = min(
            99.9,
            math.floor((max(float(task.completed), 0.0) / float(task.total)) * 1000.0) / 10.0,
        )
        return Text(f"{pct:5.1f}%", style="progress.percentage")


class _SafeCountColumn(ProgressColumn):
    """带千分位分隔符的完成/总数计数列；等待新记录时显示 0/0 而非 0/?。"""

    def render(self, task: Any) -> Text:
        if task.total is None:
            return Text("0/0", style="progress.download")
        return Text(
            f"{int(task.completed):,}/{int(task.total):,}",
            style="progress.download",
        )


class _EtaColumn(TimeRemainingColumn):
    """仅在进行中显示“预计 HH:MM:SS”，等待或已完成时保持空白。"""

    def render(self, task: Any) -> Text:
        if task.total is None or task.finished or task.completed >= task.total:
            return Text("", style="dim")
        return Text("预计 ", style="dim") + super().render(task)


@dataclass(frozen=True)
class ProgressSnapshot:
    """一次进度条刷新所需的归一化数据。"""

    completed: int
    total: int | None
    session_delta: int
    wave_done: int
    rate_per_min: float
    reset_task: bool
    idle: bool


@dataclass
class _ProgressTracker:
    """追踪步骤二本轮（及 --follow 新波次）的真实队列进度。

    不把启动前历史已采的大基数混入进度条分子分母，避免在 ``--target all`` 下
    切换到新栏目时进度条起步就显示 99.5%+（四舍五入为 100%）。
    """

    session_start_done: int
    started_at: float
    limit: int = 0
    follow: bool = False
    wave_start_done: int = 0
    wave_started_at: float = 0.0
    idle_done: int = 0
    last_idle_at: float = 0.0
    was_idle: bool = False
    _initialized: bool = False

    def __post_init__(self) -> None:
        self.wave_start_done = self.session_start_done
        self.wave_started_at = self.started_at
        self.idle_done = self.session_start_done
        self.last_idle_at = self.started_at

    def snapshot(
        self, done_now: int, eff_pending: int, now_ts: float
    ) -> ProgressSnapshot:
        done = max(0, int(done_now))
        pending = max(0, int(eff_pending))
        if done < self.session_start_done:
            self.session_start_done = done
        if done < self.wave_start_done:
            self.wave_start_done = done
        if done < self.idle_done:
            self.idle_done = done

        session_delta = max(done - self.session_start_done, 0)

        # 有限额模式（--limit N）：进度条直接展示本轮 0 → N
        if self.limit > 0:
            self._initialized = True
            completed = min(session_delta, self.limit)
            if self.follow:
                total: int | None = self.limit
            else:
                avail = session_delta + pending
                total = min(self.limit, avail) if avail > 0 else None
            idle = self.follow and pending == 0 and completed < self.limit
            elapsed_s = now_ts - self.started_at
            rate = (
                0.0
                if (idle or session_delta == 0 or elapsed_s < 1.0)
                else (session_delta / (elapsed_s / 60.0))
            )
            return ProgressSnapshot(
                completed=completed,
                total=total,
                session_delta=session_delta,
                wave_done=completed,
                rate_per_min=rate,
                reset_task=False,
                idle=idle,
            )

        # 不限额模式（--limit 0）：追踪当前待采波次，历史已完成量单独显示为“累计”
        reset_task = False
        if not self._initialized:
            self._initialized = True
            if pending == 0:
                self.was_idle = True
                self.idle_done = done
                self.last_idle_at = now_ts
        else:
            if pending == 0:
                self.was_idle = True
                self.idle_done = done
                self.last_idle_at = now_ts
            elif self.follow and self.was_idle:
                # 队列清空进入等待后迎来新一波记录（如切换到新栏目），重新从 0% 计当前波次
                self.wave_start_done = min(self.idle_done, done)
                self.wave_started_at = self.last_idle_at
                self.was_idle = False
                reset_task = True

        wave_done = max(done - self.wave_start_done, 0)
        wave_total = wave_done + pending
        total = wave_total if wave_total > 0 else None
        idle = self.follow and pending == 0
        elapsed_s = now_ts - self.wave_started_at
        rate = (
            0.0
            if (idle or wave_done == 0 or elapsed_s < 1.0)
            else (wave_done / (elapsed_s / 60.0))
        )
        return ProgressSnapshot(
            completed=wave_done,
            total=total,
            session_delta=session_delta,
            wave_done=wave_done,
            rate_per_min=rate,
            reset_task=reset_task,
            idle=idle,
        )


@dataclass(frozen=True)
class _ChunkResult:
    """单批次拉取结果摘要。"""

    outcome: str
    ok_count: int = 0
    retry_after: float = 0.0


@dataclass
class _AdaptivePacer:
    """单节点自适应节拍器（起止周期控频 + 事件级 AIMD + 双向可逆回探）。

    核心思路：
    1. **基准与惩罚解耦**：``floor_cycle`` / ``base_target_cycle`` 始终锚定原始 ``delay_min/delay_max``，
       ``initial_scale`` 仅作为重启起步倍率与温和软下界，持续稳定后可完整回探至 ``1.0x``；
    2. **事件级降速（Episode-aware）**：同一次连续封控窗口内只按“撞线前真实稳定周期”计算降速与软下界，
       后续连续重试只拉长退避等待，不再连环叠乘把节点打成龟速；
    3. **错误分级响应**：区分硬限流（429/403/409）、软限流（持续非 JSON/异常码）与临时抖动（502-504/会话刷新），
       临时抖动不抬高 ``learned_floor``；
    4. **条数 + 时长双触发渐进恢复**：结合稳定条数与持续无错时长加速释放软下界，避免“越慢恢复越久”。
    """

    delay_min: float
    delay_max: float
    batch_size: int = 1
    initial_scale: float = 1.0
    solo_mode: bool = False
    base_batch_size: int = 1
    solo_batch_size: int = 1
    solo_max_batch_size: int = SOLO_MAX_CONCURRENCY
    min_post_gap: float = 0.0
    floor_cycle: float = 0.0
    base_target_cycle: float = 0.0
    max_cycle: float = 0.0
    target_cycle: float = 0.0
    learned_floor: float = 0.0
    solo_min_post_gap: float = 0.12
    solo_floor_cycle: float = 0.0
    solo_base_target_cycle: float = 0.0
    solo_target_cycle: float = 0.0
    solo_learned_floor: float = 0.0
    clean_streak: int = 0
    long_clean_streak: int = 0
    solo_clean_streak: int = 0
    floor_decay_stage: int = 0
    throttle_events: int = 0
    in_throttle_episode: bool = False
    episode_hits: int = 0
    episode_solo_drops: int = 0
    episode_anchor_cycle: float = 0.0
    episode_solo_anchor_cycle: float = 0.0
    last_recovery_ts: float = 0.0
    last_floor_decay_ts: float = 0.0
    solo_promote_ts: float = 0.0
    ewma_rtt: float = 0.0

    def __post_init__(self) -> None:
        d_min = max(0.4, float(self.delay_min))
        d_max = max(d_min, float(self.delay_max))
        init_scale = max(1.0, min(3.0, float(self.initial_scale)))
        self.delay_min = d_min
        self.delay_max = d_max
        self.initial_scale = round(init_scale, 2)
        self.base_batch_size = max(1, min(int(self.batch_size), SOLO_MAX_CONCURRENCY))
        self.batch_size = self.base_batch_size
        self.solo_max_batch_size = max(
            self.base_batch_size, min(int(self.solo_max_batch_size), SOLO_MAX_CONCURRENCY)
        )
        scale = 1.0 + 0.55 * max(0, self.base_batch_size - 1)
        self.min_post_gap = round(max(0.20, min(0.40, d_min * 0.35)), 3)
        self.floor_cycle = round(max(d_min * 1.35, d_max * 1.0) * scale, 3)
        self.base_target_cycle = round(max(d_min * 1.65, d_max * 1.20) * scale, 3)
        self.max_cycle = round(max(6.0 * scale, self.base_target_cycle * 3.5), 3)

        # initial_scale 仅作为起步节拍倍率与温和软下界，不污染绝对下界 floor_cycle
        soft_floor_scale = 1.0 + (init_scale - 1.0) * 0.5
        self.learned_floor = round(
            min(
                self.max_cycle,
                max(self.floor_cycle, self.floor_cycle * soft_floor_scale),
            ),
            3,
        )
        self.target_cycle = round(
            min(
                self.max_cycle,
                max(self.learned_floor, self.base_target_cycle * init_scale),
            ),
            3,
        )

        # 单节点独享提速参数：无降速惩罚时起步 3 并发，携带降速倍率重启则保守起步 2 并发
        init_solo_batch = (
            SOLO_DEFAULT_CONCURRENCY
            if (d_min <= 1.0 and init_scale <= 1.15)
            else min(2, self.solo_max_batch_size)
        )
        self.solo_batch_size = min(
            self.solo_max_batch_size, max(self.base_batch_size, init_solo_batch)
        )
        self._recompute_solo_cycles(preserve_learned=False)
        if init_scale > 1.0:
            solo_soft_scale = 1.0 + (min(init_scale, 2.2) - 1.0) * 0.45
            self.solo_learned_floor = round(
                min(
                    self.max_cycle,
                    max(self.solo_floor_cycle, self.solo_floor_cycle * solo_soft_scale),
                ),
                3,
            )
            self.solo_target_cycle = round(
                min(
                    self.max_cycle,
                    max(
                        self.solo_learned_floor,
                        self.solo_base_target_cycle * min(init_scale, 2.2),
                    ),
                ),
                3,
            )

    def _recompute_solo_cycles(self, *, preserve_learned: bool) -> None:
        solo_scale = 1.0 + 0.22 * max(0, self.solo_batch_size - 1)
        self.solo_min_post_gap = round(max(0.10, min(0.25, self.delay_min * 0.18)), 3)
        self.solo_floor_cycle = round(max(0.45, self.delay_min * 0.65) * solo_scale, 3)
        self.solo_base_target_cycle = round(
            max(0.60, self.delay_min * 0.85) * solo_scale, 3
        )
        if not preserve_learned or self.solo_learned_floor <= 0:
            self.solo_learned_floor = self.solo_floor_cycle
            self.solo_target_cycle = max(
                self.solo_learned_floor, self.solo_base_target_cycle
            )
        else:
            self.solo_learned_floor = max(self.solo_floor_cycle, self.solo_learned_floor)
            self.solo_target_cycle = max(self.solo_learned_floor, self.solo_target_cycle)

    @property
    def effective_batch_size(self) -> int:
        return self.solo_batch_size if self.solo_mode else self.base_batch_size

    @property
    def active_target_cycle(self) -> float:
        return self.solo_target_cycle if self.solo_mode else self.target_cycle

    @property
    def pace_scale(self) -> float:
        """当前有效节拍相对原始基准周期的倍率（>= 1.0，供日志与编队状态栏同步）。"""
        if self.solo_mode:
            ref = max(self.solo_base_target_cycle, 0.1)
            return round(max(1.0, self.solo_target_cycle / ref), 2)
        ref = max(self.base_target_cycle, 0.1)
        return round(max(1.0, self.target_cycle / ref), 2)

    def set_solo_mode(self, enabled: bool) -> bool:
        target = bool(enabled)
        if target == self.solo_mode:
            return False
        self.solo_mode = target
        return True

    def on_success(
        self,
        count: int = 1,
        *,
        elapsed: float | None = None,
        now: float | None = None,
    ) -> bool:
        inc = max(1, int(count))
        ts = time.monotonic() if now is None else float(now)
        self.in_throttle_episode = False
        self.episode_hits = 0
        self.episode_solo_drops = 0
        if elapsed is not None and elapsed > 0.0:
            e = float(elapsed)
            self.ewma_rtt = (
                e if self.ewma_rtt <= 0.0 else (0.8 * self.ewma_rtt + 0.2 * e)
            )
        if self.last_recovery_ts <= 0.0:
            self.last_recovery_ts = ts
        if self.last_floor_decay_ts <= 0.0:
            self.last_floor_decay_ts = ts
        if self.solo_promote_ts <= 0.0:
            self.solo_promote_ts = ts

        self.clean_streak += inc
        self.long_clean_streak += inc
        changed = False

        if self.solo_mode:
            self.solo_clean_streak += inc
            floor_due = self.long_clean_streak >= 45 or (
                self.long_clean_streak >= 15 and (ts - self.last_floor_decay_ts) >= 90.0
            )
            if floor_due:
                if self.solo_learned_floor > self.solo_floor_cycle:
                    gap = self.solo_learned_floor - self.solo_floor_cycle
                    if gap <= 0.05:
                        self.solo_learned_floor = self.solo_floor_cycle
                    else:
                        idx = min(self.floor_decay_stage, 2)
                        ratio = (0.22, 0.32, 0.45)[idx]
                        min_step = (0.06, 0.10, 0.14)[idx]
                        step = max(min_step, gap * ratio)
                        self.solo_learned_floor = round(
                            max(self.solo_floor_cycle, self.solo_learned_floor - step), 3
                        )
                    self.floor_decay_stage += 1
                    changed = True
                self.long_clean_streak = 0
                self.last_floor_decay_ts = ts

            target_due = self.clean_streak >= 10 or (
                self.clean_streak >= 4 and (ts - self.last_recovery_ts) >= 20.0
            )
            if target_due:
                if self.solo_target_cycle > self.solo_learned_floor:
                    gap = self.solo_target_cycle - self.solo_learned_floor
                    if gap <= 0.04:
                        self.solo_target_cycle = self.solo_learned_floor
                    else:
                        step = max(0.05, gap * 0.25)
                        self.solo_target_cycle = round(
                            max(self.solo_learned_floor, self.solo_target_cycle - step), 3
                        )
                    changed = True
                self.clean_streak = 0
                self.last_recovery_ts = ts

            promote_due = self.solo_clean_streak >= SOLO_CONCURRENCY_PROMOTE_STREAK or (
                self.solo_clean_streak >= SOLO_CONCURRENCY_PROMOTE_MIN_ITEMS
                and (ts - self.solo_promote_ts) >= SOLO_CONCURRENCY_PROMOTE_SECONDS
            )
            if promote_due and self.solo_batch_size < self.solo_max_batch_size:
                self.solo_batch_size += 1
                self.solo_clean_streak = 0
                self.solo_promote_ts = ts
                self._recompute_solo_cycles(preserve_learned=True)
                changed = True
            return changed

        floor_due = self.long_clean_streak >= 45 or (
            self.long_clean_streak >= 15 and (ts - self.last_floor_decay_ts) >= 90.0
        )
        if floor_due:
            if self.learned_floor > self.floor_cycle:
                gap = self.learned_floor - self.floor_cycle
                if gap <= 0.05:
                    self.learned_floor = self.floor_cycle
                else:
                    idx = min(self.floor_decay_stage, 2)
                    ratio = (0.22, 0.32, 0.45)[idx]
                    min_step = (0.08, 0.12, 0.18)[idx]
                    step = max(min_step, gap * ratio)
                    self.learned_floor = round(
                        max(self.floor_cycle, self.learned_floor - step), 3
                    )
                self.floor_decay_stage += 1
                changed = True
            self.long_clean_streak = 0
            self.last_floor_decay_ts = ts

        target_due = self.clean_streak >= 10 or (
            self.clean_streak >= 4 and (ts - self.last_recovery_ts) >= 20.0
        )
        if target_due:
            if self.target_cycle > self.learned_floor:
                gap = self.target_cycle - self.learned_floor
                if gap <= 0.04:
                    self.target_cycle = self.learned_floor
                else:
                    step = max(0.08, gap * 0.25)
                    self.target_cycle = round(
                        max(self.learned_floor, self.target_cycle - step), 3
                    )
                changed = True
            self.clean_streak = 0
            self.last_recovery_ts = ts
        return changed

    def on_throttle(
        self,
        *,
        severe: bool = True,
        severity: str | None = None,
        now: float | None = None,
    ) -> float:
        level = (severity or ("hard" if severe else "soft")).strip().lower()
        if level not in ("hard", "soft", "transient"):
            level = "hard" if severe else "soft"
        ts = time.monotonic() if now is None else float(now)

        if not self.in_throttle_episode:
            self.in_throttle_episode = True
            self.episode_hits = 1
            self.episode_solo_drops = 0
            self.episode_anchor_cycle = self.target_cycle
            self.episode_solo_anchor_cycle = self.solo_target_cycle
        else:
            self.episode_hits += 1

        self.clean_streak = 0
        self.last_recovery_ts = ts
        if level == "transient":
            self.long_clean_streak = self.long_clean_streak // 2
            self.solo_clean_streak = self.solo_clean_streak // 2
        else:
            self.long_clean_streak = 0
            self.solo_clean_streak = 0
            self.floor_decay_stage = 0
            self.last_floor_decay_ts = ts
            self.solo_promote_ts = ts
            self.throttle_events += 1

        hit_idx = min(self.episode_hits - 1, 2)
        if level == "transient":
            factor = 1.12 + 0.06 * hit_idx
            floor_margin = 0.0
        elif level == "soft":
            factor = 1.25 + 0.08 * hit_idx
            floor_margin = 1.08 + 0.03 * hit_idx
        else:
            factor = 1.40 + 0.12 * hit_idx
            floor_margin = 1.15 + 0.04 * hit_idx

        if self.solo_mode:
            anchor = self.episode_solo_anchor_cycle or self.solo_target_cycle
            drop_concurrency = self.solo_batch_size > 1 and (
                (level == "transient" and self.episode_hits >= 2 and self.episode_solo_drops == 0)
                or (
                    level in ("soft", "hard")
                    and (
                        self.episode_solo_drops == 0
                        or (self.episode_hits >= 3 and self.episode_solo_drops == 1)
                    )
                )
            )
            if drop_concurrency:
                self.solo_batch_size -= 1
                self.episode_solo_drops += 1
                self._recompute_solo_cycles(preserve_learned=True)
            if floor_margin > 0.0:
                self.solo_learned_floor = round(
                    min(
                        self.max_cycle,
                        max(self.solo_learned_floor, anchor * floor_margin),
                    ),
                    3,
                )
                # 仅在首次真实限流时温和抬高多节点软下界，防止切回多节点瞬间再撞线
                if self.episode_hits == 1:
                    self.learned_floor = round(
                        min(
                            self.max_cycle,
                            max(self.learned_floor, self.floor_cycle * 1.08),
                        ),
                        3,
                    )
            self.solo_target_cycle = round(
                min(
                    self.max_cycle,
                    max(self.solo_learned_floor, self.solo_target_cycle, anchor * factor),
                ),
                3,
            )
            return self.solo_target_cycle

        anchor = self.episode_anchor_cycle or self.target_cycle
        if floor_margin > 0.0:
            self.learned_floor = round(
                min(self.max_cycle, max(self.learned_floor, anchor * floor_margin)),
                3,
            )
        self.target_cycle = round(
            min(
                self.max_cycle,
                max(self.learned_floor, self.target_cycle, anchor * factor),
            ),
            3,
        )
        return self.target_cycle

    def sleep_range(self, elapsed: float) -> tuple[float, float]:
        elapsed_s = max(0.0, float(elapsed))
        spike_pad = 0.0
        if self.ewma_rtt > 0.05 and elapsed_s > max(2.5, self.ewma_rtt * 2.5):
            spike_pad = min(0.6, (elapsed_s - self.ewma_rtt) * 0.15)
        if self.solo_mode:
            lo_cycle = self.solo_target_cycle * 0.85
            hi_cycle = self.solo_target_cycle * 1.15
            min_gap = self.solo_min_post_gap + spike_pad * 0.6
            sleep_min = max(min_gap, lo_cycle - elapsed_s)
            sleep_max = max(sleep_min + 0.08, hi_cycle - elapsed_s)
            return round(sleep_min, 3), round(sleep_max, 3)
        lo_cycle = self.target_cycle * 0.85
        hi_cycle = self.target_cycle * 1.15
        min_gap = self.min_post_gap + spike_pad
        sleep_min = max(min_gap, lo_cycle - elapsed_s)
        sleep_max = max(sleep_min + 0.12, hi_cycle - elapsed_s)
        return round(sleep_min, 3), round(sleep_max, 3)


def _parse_retry_after(raw: Any) -> float:
    """解析 HTTP Retry-After 响应头（支持秒数或 HTTP-date），上限 120s。"""
    text = str(raw or "").strip()
    if not text:
        return 0.0
    try:
        secs = float(text)
    except ValueError:
        try:
            dt = parsedate_to_datetime(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            secs = (dt - datetime.now(timezone.utc)).total_seconds()
        except Exception:  # noqa: BLE001
            return 0.0
    if not math.isfinite(secs) or secs <= 0.0:
        return 0.0
    return round(min(120.0, max(1.0, secs)), 2)


def _backoff_seconds(
    consecutive_failures: int,
    outcome: str,
    *,
    retry_after: float = 0.0,
    jitter: bool = False,
) -> float:
    """按连续失败次数与异常类型计算分层退避秒数（可选 ±20% 抖动与 Retry-After 融合）。"""
    step = max(0, int(consecutive_failures) - 1)
    if outcome == "backoff":
        base = min(75.0, RATE_LIMIT_BACKOFF_SECONDS * (2**step))
    elif outcome == "soft_limit":
        base = min(60.0, SOFT_LIMIT_BACKOFF_SECONDS * (2**step))
    elif outcome == "gateway":
        base = min(45.0, GATEWAY_BACKOFF_SECONDS * (2.2**step))
    elif outcome == "session_refresh":
        base = SESSION_REFRESH_BACKOFF_SECONDS
    else:
        base = min(30.0, RETRY_BACKOFF_SECONDS * (2.1**step))
    wait_s = max(float(base), max(0.0, float(retry_after)))
    if jitter and wait_s > 0.0:
        wait_s = max(1.0, wait_s * random.uniform(0.8, 1.2))
    return round(wait_s, 2)


def _sleep_with_heartbeat(
    seconds: float,
    touch_fn: Callable[[], None],
    *,
    step: float = HEARTBEAT_INTERVAL_SECONDS,
) -> None:
    """分段休眠并在长退避期间持续刷新心跳（按步长扣减，兼容单测 mock time.sleep）。"""
    remaining = max(0.0, float(seconds))
    chunk_s = max(1.0, float(step))
    while remaining > 0.0:
        nap = min(remaining, chunk_s)
        time.sleep(nap)
        remaining -= nap
        if remaining > 0.0:
            touch_fn()

_FETCH_JS = """
async ({ items, timeoutMs }) => {
    const limitMs = Math.max(3000, Number(timeoutMs) || 25000);
    return await Promise.all(items.map(async (item) => {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), limitMs);
        try {
            const method = item.method || 'GET';
            const headers = { 'Accept': 'application/json, text/plain, */*' };
            const opts = {
                method,
                credentials: 'include',
                signal: controller.signal,
                headers
            };
            if (method === 'POST') {
                headers['Content-Type'] = 'application/json;charset=UTF-8';
                opts.body = item.body || '{}';
            }
            const resp = await fetch(item.url, opts);
            const text = await resp.text();
            const contentType = resp.headers.get('content-type') || '';
            const retryAfter = resp.headers.get('retry-after') || '';
            return { key: item.key || item.uuid, uuid: item.uuid, status: resp.status, contentType, retryAfter, text, error: '' };
        } catch (e) {
            const msg = (e && e.name === 'AbortError')
                ? `请求超时 (${Math.round(limitMs / 1000)}s)`
                : String(e);
            return { key: item.key || item.uuid, uuid: item.uuid, status: 0, contentType: '', retryAfter: '', text: '', error: msg };
        } finally {
            clearTimeout(timer);
        }
    }));
}
"""


def run_detail_backfill(
    collector: "BrowserCollector",
    *,
    target: str = "award",
    limit: int = 200,
    follow: bool = False,
    poll_interval: float = 5.0,
    concurrency: int = 1,
    delay_min: float = 0.8,
    delay_max: float = 1.2,
    retry_skipped: bool = False,
    reconcile: bool = False,
    solo_boost: bool = False,
    pace_scale: float = 1.0,
) -> int:
    """在单个浏览器上下文里跑全文补采；可与其他进程并行。返回退出码（0 正常，1 异常中止，130 中断）。"""
    from playwright.sync_api import sync_playwright

    console = collector.console
    state_db = collector.state_db
    raw_store = collector.raw_store
    config = collector.config
    owner = collector.claim_owner

    batch_size = max(1, min(int(concurrency), 4))
    delay_min_s = max(0.4, float(delay_min))
    delay_max_s = max(delay_min_s, float(delay_max))
    pacer = _AdaptivePacer(
        delay_min_s, delay_max_s, batch_size=batch_size, initial_scale=pace_scale
    )
    claim_size = max(batch_size * 4, 12)
    plain = not console.is_terminal

    specs = config.list_target_subtypes(target)
    target_pairs = [(spec.category, spec.key) for spec in specs]

    if retry_skipped:
        cleared = state_db.clear_detail_skips(target_pairs)
        console.print(f"[yellow]已重置 {cleared} 条历史跳过记录，本轮会重新尝试。[/yellow]")
    if reconcile:
        stats = state_db.reconcile_detail_state(raw_store, target_pairs)
        console.print(
            f"[cyan]对账完成：raw 已有但库未标记 → 补标记 {stats['absorbed_existing_file']} 条；"
            f"库标记已采但文件缺失 → 退回待采 {stats['reset_missing_file']} 条。[/cyan]"
        )

    # 清掉本进程名（host:pid:worker）上次残留的领取，避免异常退出后长期占坑
    state_db.release_detail_claims(owner)

    done_now, pending_now, skipped_total = state_db.count_details_summary(target_pairs)
    pending_effective = max(pending_now - skipped_total, 0)
    if pending_effective == 0 and not follow:
        console.print("[green]当前没有待补采的公告全文。[/green]")
        return 0

    mode_hint = f"持续监听（每 {poll_interval:.0f}s 轮询）" if follow else "单次补采"
    proxy_hint = f" | 出口 {collector.proxy}" if collector.proxy else ""
    console.print(
        f"[cyan]全文补采已启动 | 模式：{mode_hint} | 并发：{batch_size} | 自适应周期："
        f"~{pacer.target_cycle:.2f}s/批（基准 {delay_min_s:.2f}～{delay_max_s:.2f}s）"
        f"{proxy_hint}（Ctrl+C 可安全退出）[/cyan]"
    )

    start_ts = time.monotonic()
    tracker = _ProgressTracker(
        session_start_done=done_now,
        started_at=start_ts,
        limit=limit,
        follow=follow,
    )
    progress: Progress | None = None
    task_id: Any = None
    if not plain:
        init_snap = tracker.snapshot(done_now, pending_effective, start_ts)
        progress = Progress(
            SpinnerColumn(),
            TextColumn("[bold cyan]{task.description}"),
            BarColumn(bar_width=24),
            _SafePercentColumn(),
            _SafeCountColumn(),
            TextColumn("[dim]累计 {task.fields[total_done]}"),
            TextColumn("[green]{task.fields[rate]}"),
            TimeElapsedColumn(),
            _EtaColumn(),
            console=console,
            refresh_per_second=4,
        )
        progress.start()
        init_desc = "等待新记录" if init_snap.idle else "拉取全文"
        task_id = progress.add_task(
            init_desc,
            total=init_snap.total,
            completed=init_snap.completed,
            total_done=f"{done_now:,}",
            rate="待命" if init_snap.idle else "0 条/分",
        )

    def report(message: str) -> None:
        (progress.console if progress is not None else console).print(message)

    fetched_count = 0
    absorbed_count = 0
    skipped_count = 0
    local_blocked: set[tuple[str, str, str]] = set()

    def _row_key(row: dict[str, Any]) -> tuple[str, str, str]:
        return (str(row["category"]), str(row["subtype"]), str(row["uuid"]))

    def refresh_progress(description: str | None = None, extra_rate: str | None = None) -> None:
        if progress is None or task_id is None:
            return
        now_ts = time.monotonic()
        done_cnt, pending_cnt, skip_cnt = state_db.count_details_summary(target_pairs)
        eff_pending = max(pending_cnt - skip_cnt, 0)
        if limit > 0:
            completed = min(fetched_count, limit)
            if follow:
                total: int | None = limit
            else:
                avail = fetched_count + eff_pending
                total = min(limit, avail) if avail > 0 else None
            idle = follow and eff_pending == 0 and completed < limit
            desc = description or ("等待新记录" if idle else "拉取全文")
            elapsed_s = now_ts - start_ts
            rate_text = (
                "待命"
                if idle
                else (
                    extra_rate
                    or (
                        f"{fetched_count / (elapsed_s / 60.0):.0f} 条/分"
                        if (fetched_count > 0 and elapsed_s >= 1.0)
                        else "0 条/分"
                    )
                )
            )
            progress.update(
                task_id,
                description=desc,
                total=total,
                completed=completed,
                total_done=f"{done_cnt:,}",
                rate=rate_text,
            )
            return

        snap = tracker.snapshot(done_cnt, eff_pending, now_ts)
        desc = description or ("等待新记录" if snap.idle else "拉取全文")
        rate_text = (
            "待命"
            if snap.idle
            else (extra_rate or f"{snap.rate_per_min:.0f} 条/分")
        )
        if snap.reset_task:
            progress.reset(
                task_id,
                total=snap.total,
                completed=snap.completed,
                description=desc,
                total_done=f"{done_cnt:,}",
                rate=rate_text,
            )
        else:
            progress.update(
                task_id,
                description=desc,
                total=snap.total,
                completed=snap.completed,
                total_done=f"{done_cnt:,}",
                rate=rate_text,
            )

    def absorb_existing(row: dict[str, Any]) -> bool:
        """本地已有该 UUID 的 raw 文件 → 直接补标记，跳过联网。"""
        candidates = [raw_store.detail_path_for(row["category"], row["subtype"], row["uuid"])]
        recorded = str(row.get("detail_file_path") or "").strip()
        if recorded:
            rec_path = config.root_dir / recorded if not os.path.isabs(recorded) else config.root_dir.joinpath(recorded)
            if rec_path not in candidates:
                candidates.append(rec_path)
        path = next((p for p in candidates if p.exists()), None)
        if path is None:
            return False
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return False
        if str(payload.get("uuid") or "") != str(row["uuid"]):
            return False
        if payload.get("subtype") and str(payload.get("subtype")) != str(row["subtype"]):
            return False
        try:
            stored = str(path.relative_to(config.root_dir))
        except ValueError:
            stored = str(path)
        state_db.mark_detail_fetched(
            uuid=str(row["uuid"]),
            category=str(row["category"]),
            subtype=str(row["subtype"]),
            detail_file_path=stored,
            title=str(row.get("title") or ""),
            publish_date=str(row.get("publish_date") or ""),
            bid_id=str(row.get("bid_id") or ""),
            bid_package_id=str(row.get("bid_package_id") or ""),
        )
        return True

    def open_origin(page: Any) -> bool:
        """进入平台首页以建立同源 fetch 上下文（代理链路较慢时自动重试）。"""
        for attempt in range(1, 4):
            try:
                page.goto(config.gateway_url, wait_until="domcontentloaded", timeout=45_000)
                time.sleep(0.8)
                return True
            except Exception as exc:  # noqa: BLE001
                report(
                    f"[yellow]打开站点首页失败（第 {attempt}/3 次）：{str(exc).splitlines()[0][:120]}[/yellow]"
                )
                if attempt < 3 and not page.is_closed():
                    time.sleep(3.0 * attempt)
        return False

    def process_chunk(
        page: Any, chunk: list[dict[str, Any]], *, claimed: bool = True
    ) -> _ChunkResult:
        """处理一批（≤4 条）请求，返回分级结果（含部分成功与 Retry-After 信息）。"""
        nonlocal fetched_count, skipped_count

        chunk_keys = [_row_key(row) for row in chunk]

        req_items: list[dict[str, str]] = []
        row_by_key: dict[str, tuple[dict[str, Any], str, Any]] = {}
        for row in chunk:
            row_key = _row_key(row)
            req_key = f"{row_key[0]}|{row_key[1]}|{row_key[2]}"
            endpoint = collector._resolve_detail_endpoint(row_key[1])
            if not endpoint:
                if claimed:
                    state_db.release_detail_claims(owner, [row_key])
                local_blocked.add(row_key)
                report(
                    f"[yellow]跳过 {row['subtype']}：尚未获取该栏目的详情接口地址。[/yellow]"
                )
                continue
            if "getachievedetail" in endpoint.lower():
                post_body: dict[str, Any] = {}
                raw_json_str = str(row.get("raw_list_json") or "").strip()
                if raw_json_str:
                    try:
                        loaded = json.loads(raw_json_str)
                        if isinstance(loaded, dict):
                            post_body = loaded
                    except ValueError:
                        post_body = {}
                if not post_body.get("uuid"):
                    post_body["uuid"] = row_key[2]
                ext3 = post_body.get("extend3")
                if isinstance(ext3, str) and " " in ext3:
                    post_body["extend3"] = ext3.split(" ")[0]
                req_url = endpoint
                req_items.append(
                    {
                        "key": req_key,
                        "uuid": row_key[2],
                        "url": req_url,
                        "method": "POST",
                        "body": json.dumps(post_body, ensure_ascii=False),
                    }
                )
                row_by_key[req_key] = (row, req_url, post_body)
            else:
                req_url = (
                    f"{endpoint}&uuid={row_key[2]}"
                    if "?" in endpoint
                    else f"{endpoint}?uuid={row_key[2]}"
                )
                req_items.append({"key": req_key, "uuid": row_key[2], "url": req_url})
                row_by_key[req_key] = (row, req_url, None)

        if not req_items:
            return _ChunkResult("ok")

        try:
            results = page.evaluate(
                _FETCH_JS, {"items": req_items, "timeoutMs": FETCH_TIMEOUT_MS}
            )
        except Exception as exc:  # noqa: BLE001
            if claimed:
                state_db.release_detail_claims(owner, chunk_keys)
            msg = str(exc).splitlines()[0][:140]
            if page.is_closed() or "closed" in msg.lower():
                report(f"[red]浏览器上下文已断开（{msg}），释放任务并退出。[/red]")
                return _ChunkResult("fatal")
            report(f"[yellow]页面执行请求异常（{msg}），释放任务准备重试。[/yellow]")
            return _ChunkResult("retry")

        retry_keys: list[tuple[str, str, str]] = []
        backoff = False
        gateway_err = False
        soft_limit = False
        need_retry = False
        captcha_hit = False
        ok_in_chunk = 0
        retry_after_s = 0.0
        for res in results:
            res_key = str(res.get("key") or "")
            if res_key not in row_by_key:
                # 兼容旧版测试 mock（仅返回 uuid）
                fallback_uid = str(res.get("uuid") or "")
                res_key = next(
                    (k for k, (r, _, _) in row_by_key.items() if str(r["uuid"]) == fallback_uid),
                    "",
                )
            if not res_key or res_key not in row_by_key:
                continue
            row, req_url, req_body_obj = row_by_key[res_key]
            category = str(row["category"])
            subtype = str(row["subtype"])
            uuid = str(row["uuid"])
            row_key = (category, subtype, uuid)

            if res.get("error"):
                report(f"[yellow]请求异常（{res['error']}），已释放该条任务等待重试。[/yellow]")
                retry_keys.append(row_key)
                need_retry = True
                continue

            status = int(res.get("status") or 0)
            text = res.get("text") or ""

            if status == 500 and "StreamConstraintsException" in text:
                state_db.mark_detail_skipped(
                    uuid, "服务端单条响应超过 5MB 上限", category=category, subtype=subtype
                )
                skipped_count += 1
                report(f"[yellow]已永久跳过超长公告（UUID: {uuid}）。[/yellow]")
                continue

            if status in HARD_RATE_LIMIT_STATUS:
                retry_keys.append(row_key)
                backoff = True
                retry_after_s = max(retry_after_s, _parse_retry_after(res.get("retryAfter")))
                report(
                    f"[yellow]出口被限流（HTTP {status}），释放任务并降速退避。[/yellow]"
                )
                continue

            if status in GATEWAY_TRANSIENT_STATUS:
                retry_keys.append(row_key)
                gateway_err = True
                retry_after_s = max(retry_after_s, _parse_retry_after(res.get("retryAfter")))
                report(
                    f"[yellow]上游/代理网关波动（HTTP {status}），释放任务短暂退避重试。[/yellow]"
                )
                continue

            if status != 200:
                snippet = text.strip().replace("\n", " ")[:120]
                fail_cnt, auto_skipped = state_db.record_detail_failure(
                    owner, uuid, f"HTTP {status}", category=category, subtype=subtype
                )
                if auto_skipped:
                    skipped_count += 1
                    report(
                        f"[yellow]公告连续 {fail_cnt} 次返回异常（HTTP {status}），已自动跳过（UUID: {uuid}）。[/yellow]"
                    )
                else:
                    defer_note = f"（第 {fail_cnt} 次，已延后重试）" if fail_cnt >= 2 else ""
                    report(
                        f"[yellow]接口异常（HTTP {status}，{res.get('contentType', '')}）| "
                        f"返回摘要：{snippet or '<空>'}，已释放任务等待重试{defer_note}。[/yellow]"
                    )
                    need_retry = True
                continue

            try:
                payload = json.loads(text)
            except json.JSONDecodeError:
                snippet = text.strip().replace("\n", " ")[:120]
                report(
                    f"[yellow]返回内容非 JSON（HTTP 200，type={res.get('contentType', '')}，"
                    f"摘要：{snippet or '<空>'}），可能会话失效或限流，释放任务准备恢复重试。[/yellow]"
                )
                retry_keys.append(row_key)
                soft_limit = True
                continue

            if not isinstance(payload, dict) or (
                payload.get("code") not in (0, None)
                or (payload.get("code") is None and "bidRecordTEntity" not in payload)
            ):
                code = payload.get("code") if isinstance(payload, dict) else "?"
                report(
                    f"[yellow]接口返回异常状态码（code={code}），释放任务准备恢复重试。[/yellow]"
                )
                retry_keys.append(row_key)
                soft_limit = True
                continue

            collector.active_category = category
            collector.active_subtype = subtype
            collector.pending_click_title = str(row.get("title") or "")
            collector.pending_click_date = str(row.get("publish_date") or "")
            parsed = collector.router.classify_and_parse(
                url=req_url,
                payload=payload,
                request_body=req_body_obj,
                active_category=category,
                active_subtype=subtype,
                active_page_url=page.url,
                fallback_title=collector.pending_click_title,
                fallback_publish_date=collector.pending_click_date,
            )
            if parsed.kind == "captcha":
                retry_keys.append(row_key)
                report(
                    "[yellow]触发滑块验证：本进程停止，请人工完成验证后重新运行。[/yellow]"
                )
                captcha_hit = True
                continue

            if parsed.kind == "detail" and parsed.detail_record is not None:
                # 保持落盘目录与状态库 (category, subtype) 一致，杜绝跨目录重复文件
                if parsed.detail_record.category == category:
                    parsed.detail_record.subtype = subtype
                collector._handle_parsed_response(parsed)
                fetched_count += 1
                ok_in_chunk += 1
                rec = parsed.detail_record
                if plain:
                    report(f"✓ [dim]{rec.publish_date or '----'}[/dim] | {rec.title or rec.uuid}")
            else:
                state_db.mark_detail_skipped(
                    uuid, f"详情接口未返回正文（{parsed.kind}）", category=category, subtype=subtype
                )
                skipped_count += 1
                report(
                    f"[yellow]已永久跳过无正文公告（UUID: {uuid}，kind={parsed.kind}）。[/yellow]"
                )

        if retry_keys and claimed:
            state_db.release_detail_claims(owner, retry_keys)
        if captcha_hit:
            return _ChunkResult("captcha", ok_in_chunk, retry_after_s)
        if backoff:
            return _ChunkResult(
                "partial_backoff" if ok_in_chunk > 0 else "backoff",
                ok_in_chunk,
                retry_after_s,
            )
        if soft_limit:
            return _ChunkResult(
                "partial_soft" if ok_in_chunk > 0 else "soft_limit",
                ok_in_chunk,
                retry_after_s,
            )
        if gateway_err:
            return _ChunkResult(
                "partial_gateway" if ok_in_chunk > 0 else "gateway",
                ok_in_chunk,
                retry_after_s,
            )
        if need_retry:
            return _ChunkResult(
                "partial_retry" if ok_in_chunk > 0 else "retry",
                ok_in_chunk,
                retry_after_s,
            )
        return _ChunkResult("ok", ok_in_chunk, retry_after_s)

    stop_requested = False
    aborted = False
    captcha_aborted = False
    interrupted = False
    consecutive_failures = 0
    last_heartbeat = 0.0
    last_solo_check = 0.0
    last_origin_refresh_at = 0.0
    last_reported_scale = pacer.pace_scale

    def maybe_touch(force: bool = False) -> None:
        nonlocal last_heartbeat
        now = time.monotonic()
        if force or (now - last_heartbeat >= HEARTBEAT_INTERVAL_SECONDS):
            state_db.touch_detail_worker(owner)
            last_heartbeat = now

    def sync_solo_mode(force: bool = False) -> bool:
        """动态感知当前活跃节点数：仅单一节点在线时自动免去领取分配并提速。"""
        nonlocal last_solo_check
        if not solo_boost:
            return False
        now = time.monotonic()
        if not force and last_solo_check > 0 and (now - last_solo_check < SOLO_CHECK_INTERVAL_SECONDS):
            return pacer.solo_mode
        last_solo_check = now
        active_cnt = state_db.count_active_detail_workers(ttl_seconds=60.0)
        want_solo = active_cnt <= 1
        if pacer.set_solo_mode(want_solo):
            if want_solo:
                report(
                    f"[green]当前仅本节点在线：启用单节点免分配提速模式"
                    f"（并发 {pacer.effective_batch_size}，周期 ~{pacer.active_target_cycle:.2f}s/批）。[/green]"
                )
            else:
                report(
                    f"[cyan]检测到多节点在线（{active_cnt} 个）：切换为多节点领取争夺模式"
                    f"（并发 {pacer.effective_batch_size}）。[/cyan]"
                )
        return pacer.solo_mode

    def _apply_chunk_outcome(
        page: Any, chunk_res: _ChunkResult, chunk_len: int, chunk_elapsed: float
    ) -> bool:
        """处理单个批次的分级限流/退避/会话刷新/成功回探；返回 True 表示应中止补采循环。"""
        nonlocal stop_requested, aborted, captcha_aborted, consecutive_failures
        nonlocal last_origin_refresh_at, last_reported_scale
        outcome = chunk_res.outcome
        if outcome in ("captcha", "fatal"):
            stop_requested = True
            aborted = True
            if outcome == "captcha":
                captcha_aborted = True
            return True

        # 批次内已有成功记录但个别条目异常：不按全批挂掉重罚，温和微调后继续
        if outcome in ("partial_retry", "partial_gateway", "partial_soft", "partial_backoff"):
            consecutive_failures = 0
            if outcome in ("partial_backoff", "partial_soft"):
                new_cycle = pacer.on_throttle(severity="soft")
                wait_s = _backoff_seconds(
                    1,
                    "soft_limit",
                    retry_after=chunk_res.retry_after,
                    jitter=True,
                )
                wait_s = round(max(2.5, wait_s * 0.65), 2)
                last_reported_scale = pacer.pace_scale
                report(
                    f"[yellow]批次部分受限（成功 {chunk_res.ok_count}/{chunk_len}）："
                    f"短暂停顿 {wait_s:.0f}s，节拍调整为 {new_cycle:.2f}s/批"
                    f"（{pacer.pace_scale:.2f}x，并发 {pacer.effective_batch_size}）。[/yellow]"
                )
                _sleep_with_heartbeat(wait_s, lambda: maybe_touch(force=True))
            else:
                pacer.on_throttle(severity="transient")
                collector._sleep_interval(1.2, 2.4)
            return False

        if outcome in ("retry", "gateway", "soft_limit", "backoff"):
            consecutive_failures += 1
            now_ts = time.monotonic()

            # 首次非 JSON / 异常状态码常见于会话过期或短时软限流：先充分冷却再刷新首页，不急于锁死下界
            if (
                outcome == "soft_limit"
                and consecutive_failures == 1
                and not page.is_closed()
                and (now_ts - last_origin_refresh_at) >= SESSION_REFRESH_COOLDOWN_SECONDS
            ):
                new_cycle = pacer.on_throttle(severity="transient", now=now_ts)
                wait_s = _backoff_seconds(1, "session_refresh", jitter=True)
                report(
                    f"[yellow]疑似会话失效，等待 {wait_s:.0f}s 后刷新首页重试"
                    f"（临时节拍 {new_cycle:.2f}s/批，{pacer.pace_scale:.2f}x）。[/yellow]"
                )
                _sleep_with_heartbeat(wait_s, lambda: maybe_touch(force=True))
                if not page.is_closed():
                    open_origin(page)
                    last_origin_refresh_at = time.monotonic()
                return False

            if outcome == "backoff":
                new_cycle = pacer.on_throttle(severity="hard", now=now_ts)
            elif outcome == "soft_limit":
                new_cycle = pacer.on_throttle(severity="soft", now=now_ts)
            elif outcome == "gateway":
                sev = "transient" if consecutive_failures <= 2 else "soft"
                new_cycle = pacer.on_throttle(severity=sev, now=now_ts)
            else:
                new_cycle = pacer.active_target_cycle

            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                report(
                    f"[red]连续失败 {consecutive_failures} 次，本工作进程退出并释放剩余任务。[/red]"
                )
                stop_requested = True
                aborted = True
                return True

            wait_s = _backoff_seconds(
                consecutive_failures,
                outcome,
                retry_after=chunk_res.retry_after,
                jitter=True,
            )
            if outcome == "backoff":
                last_reported_scale = pacer.pace_scale
                report(
                    f"[yellow]第 {consecutive_failures}/{MAX_CONSECUTIVE_FAILURES} 次退避："
                    f"等待 {wait_s:.0f}s，并将本节点节拍放缓至 {new_cycle:.2f}s/批"
                    f"（{pacer.pace_scale:.2f}x，并发 {pacer.effective_batch_size}）。[/yellow]"
                )
            elif outcome == "soft_limit":
                last_reported_scale = pacer.pace_scale
                report(
                    f"[yellow]第 {consecutive_failures}/{MAX_CONSECUTIVE_FAILURES} 次退避："
                    f"等待 {wait_s:.0f}s，并将本节点节拍调整为 {new_cycle:.2f}s/批"
                    f"（{pacer.pace_scale:.2f}x，并发 {pacer.effective_batch_size}）。[/yellow]"
                )
            elif outcome == "gateway":
                report(
                    f"[yellow]上游/代理网关波动（第 {consecutive_failures}/{MAX_CONSECUTIVE_FAILURES} 次）："
                    f"等待 {wait_s:.0f}s，临时节拍 {new_cycle:.2f}s/批"
                    f"（{pacer.pace_scale:.2f}x，并发 {pacer.effective_batch_size}）。[/yellow]"
                )
            _sleep_with_heartbeat(wait_s, lambda: maybe_touch(force=True))
            if consecutive_failures == 2 and not page.is_closed():
                open_origin(page)
                last_origin_refresh_at = time.monotonic()
            return False

        consecutive_failures = 0
        improved = pacer.on_success(chunk_len, elapsed=chunk_elapsed)
        cur_scale = pacer.pace_scale
        if improved and (
            (last_reported_scale - cur_scale) >= 0.15
            or (last_reported_scale > 1.05 and cur_scale <= 1.02)
        ):
            last_reported_scale = cur_scale
            report(
                f"[dim]节拍回探恢复至 {pacer.active_target_cycle:.2f}s/批"
                f"（{cur_scale:.2f}x，并发 {pacer.effective_batch_size}）。[/dim]"
            )
        if limit > 0 and fetched_count >= limit:
            return False
        sleep_min, sleep_max = pacer.sleep_range(chunk_elapsed)
        collector._sleep_interval(sleep_min, sleep_max)
        return False

    # 心跳登记：让其他进程/编队能识别「这是新版领取式进程」，可与它安全共存
    state_db.register_detail_worker(owner, pid=os.getpid(), host=socket.gethostname())
    last_heartbeat = time.monotonic()
    try:
        with sync_playwright() as pw:
            context = collector._launch_context(pw)
            try:
                def _block_heavy_assets(route: Any) -> None:
                    if route.request.resource_type in ("image", "media", "font", "stylesheet"):
                        route.abort()
                    else:
                        route.continue_()

                context.route("**/*", _block_heavy_assets)
            except Exception:  # noqa: BLE001
                pass
            page = context.pages[0] if context.pages else context.new_page()
            collector._quiet_detail_log = True

            try:
                if not open_origin(page):
                    report("[red]无法连接到平台首页，本工作进程退出。[/red]")
                    aborted = True
                    stop_requested = True
                else:
                    last_origin_refresh_at = time.monotonic()

                while not stop_requested and not page.is_closed():
                    maybe_touch()
                    remaining = (limit - fetched_count) if limit > 0 else None
                    if remaining is not None and remaining <= 0:
                        break

                    in_solo = sync_solo_mode(force=(last_solo_check == 0.0))
                    if in_solo:
                        # 单节点独享模式：免去多节点领取/续租/释放写锁分配，直接按动态并发批量拉取
                        eff_batch = pacer.effective_batch_size
                        want = eff_batch if remaining is None else min(eff_batch, remaining)
                        raw_rows = state_db.fetch_pending_details_direct(
                            target_pairs, limit=want + len(local_blocked)
                        )
                        rows = [
                            r for r in raw_rows if _row_key(r) not in local_blocked
                        ][:want]
                        if not rows:
                            refresh_progress("等待新记录" if follow else "全部完成")
                            if not follow:
                                break
                            time.sleep(max(1.0, float(poll_interval)))
                            continue

                        pending_rows = []
                        absorbed_now = 0
                        for row in rows:
                            if absorb_existing(row):
                                absorbed_now += 1
                            else:
                                pending_rows.append(row)
                        absorbed_count += absorbed_now
                        if absorbed_now:
                            refresh_progress()
                        if not pending_rows:
                            continue

                        chunk_started = time.monotonic()
                        chunk_res = process_chunk(page, pending_rows, claimed=False)
                        chunk_elapsed = time.monotonic() - chunk_started
                        maybe_touch()
                        elapsed_min = max((time.monotonic() - start_ts) / 60.0, 1e-6)
                        refresh_progress(
                            "单节点提速拉取",
                            extra_rate=f"{fetched_count / elapsed_min:.0f} 条/分",
                        )
                        if _apply_chunk_outcome(
                            page, chunk_res, len(pending_rows), chunk_elapsed
                        ):
                            break
                        continue

                    want = claim_size if remaining is None else min(claim_size, remaining)
                    rows = state_db.claim_details(
                        owner, target_pairs, limit=want, lease_seconds=CLAIM_LEASE_SECONDS
                    )
                    if not rows:
                        refresh_progress("等待新记录" if follow else "全部完成")
                        if not follow:
                            break
                        time.sleep(max(1.0, float(poll_interval)))
                        continue

                    claim_renewed_at = time.monotonic()
                    force_renew = False
                    pending_rows = []
                    absorbed_now = 0
                    for row in rows:
                        if absorb_existing(row):
                            absorbed_now += 1
                        else:
                            pending_rows.append(row)
                    absorbed_count += absorbed_now
                    if absorbed_now:
                        refresh_progress()
                    if not pending_rows:
                        continue

                    processed_upto = 0
                    for offset in range(0, len(pending_rows), batch_size):
                        if stop_requested or page.is_closed():
                            break
                        # 仅在租约临近续期间隔或退避休眠后才续租，减少热路径 WAL 写锁竞争
                        if force_renew or (
                            time.monotonic() - claim_renewed_at >= CLAIM_RENEW_INTERVAL_SECONDS
                        ):
                            remaining_keys = [_row_key(r) for r in pending_rows[offset:]]
                            if (
                                state_db.renew_detail_claims(
                                    owner,
                                    remaining_keys,
                                    lease_seconds=CLAIM_LEASE_SECONDS,
                                )
                                < len(remaining_keys)
                            ):
                                state_db.release_detail_claims(owner, remaining_keys)
                                processed_upto = len(pending_rows)
                                break
                            claim_renewed_at = time.monotonic()
                            force_renew = False

                        chunk = pending_rows[offset : offset + batch_size]
                        if limit > 0:
                            chunk = chunk[: max(0, limit - fetched_count)]
                            if not chunk:
                                break
                        chunk_started = time.monotonic()
                        chunk_res = process_chunk(page, chunk, claimed=True)
                        chunk_elapsed = time.monotonic() - chunk_started
                        processed_upto = offset + len(chunk)
                        maybe_touch()
                        elapsed_min = max((time.monotonic() - start_ts) / 60.0, 1e-6)
                        refresh_progress(
                            "拉取全文", extra_rate=f"{fetched_count / elapsed_min:.0f} 条/分"
                        )
                        if chunk_res.outcome != "ok":
                            force_renew = True
                        if _apply_chunk_outcome(page, chunk_res, len(chunk), chunk_elapsed):
                            break
                        if limit > 0 and fetched_count >= limit:
                            break
                        # 若运行期间其他节点都下线了，立刻释放尾部领取并切入单节点提速模式
                        if solo_boost and sync_solo_mode():
                            break

                    # 提前退出、切换单节点模式或达到上限时，立刻释放本批尚未处理的领取
                    if processed_upto < len(pending_rows):
                        leftover = [_row_key(r) for r in pending_rows[processed_upto:]]
                        state_db.release_detail_claims(owner, leftover)
                    if stop_requested:
                        break
            except KeyboardInterrupt:
                interrupted = True
                console.print(
                    "\n[yellow]已暂停补采，任务领取已释放，下次运行将自动继续。[/yellow]"
                )
            finally:
                collector._quiet_detail_log = False
                try:
                    state_db.release_detail_claims(owner)
                except Exception:  # noqa: BLE001 - 退出阶段不掩盖原始异常
                    pass
                try:
                    context.close()
                except Exception:  # noqa: BLE001
                    pass
    except KeyboardInterrupt:
        interrupted = True
        console.print("\n[yellow]已暂停补采，任务领取已释放。[/yellow]")
    finally:
        try:
            state_db.unregister_detail_worker(owner)
        except Exception:  # noqa: BLE001 - 退出阶段不掩盖原始异常
            pass
        if progress is not None:
            progress.stop()

    skip_note = f"，永久跳过 {skipped_count} 条" if skipped_count else ""
    absorb_note = f"，本地已存在补标记 {absorbed_count} 条" if absorbed_count else ""
    console.print(
        f"[green]全文补采结束：本次新增保存 {fetched_count} 条公告"
        f"{absorb_note}{skip_note}。[/green]"
    )
    if interrupted:
        return EXIT_INTERRUPTED
    if captcha_aborted:
        return EXIT_CAPTCHA
    return EXIT_ERROR if aborted else EXIT_OK
