"""Pre-Warm engine core — chunks-only head+tail warm planning.

Standard library only so the core stays testable without Telegram or
the web stack. Driven manually by ``/prewarm`` in
``Backend/pyrofork/plugins/prewarm_hooks.py``.

What pre-warming does: fetches the head and tail chunks of a file into
the shared chunk cache when you reply ``/prewarm`` to a file in DM, so
playback starts and seeks instantly with zero metadata/TMDB fetches and
no unasked background channel triggers.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import date
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

MiB = 1024 * 1024
CHUNK_SIZE = 1024 * 1024

DEFAULT_HEAD_MB = 24
DEFAULT_TAIL_MB = 8

RANGES = {
    "prewarm_head_mb": (1, 256),
    "prewarm_tail_mb": (0, 128),
    # Kept for backwards-compatibility with saved settings docs:
    "prewarm_mb_per_file": (16, 4096),
    "prewarm_episodes_ahead": (1, 2),
    "prewarm_trigger_pct": (10, 95),
    "prewarm_daily_budget_mb": (0, 102400),
}

PROFILES: Dict[str, Dict[str, Any]] = {
    "lite":       {"head_mb": 8,  "tail_mb": 0,  "full_next": False, "ingest_head": False},
    "balanced":   {"head_mb": 24, "tail_mb": 8,  "full_next": False, "ingest_head": True},
    "aggressive": {"head_mb": 48, "tail_mb": 16, "full_next": True,  "ingest_head": True},
    "smart":      {"head_mb": 24, "tail_mb": 8,  "full_next": False, "ingest_head": True},
}
DEFAULT_PROFILE = "smart"


def _as_int(value: Any, default: int) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return default
    return default


def _clamp_key(data: Dict[str, Any], key: str, default: int) -> int:
    low, high = RANGES[key]
    return max(low, min(high, _as_int(data.get(key), default)))


@dataclass(frozen=True)
class PrewarmPolicy:
    """Effective configuration for manual head+tail chunk pre-warming."""

    enabled: bool = False
    head_mb: int = DEFAULT_HEAD_MB
    tail_mb: int = DEFAULT_TAIL_MB


def build_policy(data: Optional[Dict[str, Any]] = None) -> PrewarmPolicy:
    """Resolve a PrewarmPolicy from raw settings data (all clamped)."""
    data = data or {}
    return PrewarmPolicy(
        enabled=bool(data.get("prewarm_enabled", False)),
        head_mb=_clamp_key(data, "prewarm_head_mb", DEFAULT_HEAD_MB),
        tail_mb=_clamp_key(data, "prewarm_tail_mb", DEFAULT_TAIL_MB),
    )


def warm_plan(file_size: int, policy: PrewarmPolicy,
              chunk_size: int = CHUNK_SIZE) -> List[Tuple[int, int]]:
    """Chunk-aligned (offset, part_count) head + tail ranges for a file."""
    if file_size <= 0 or chunk_size <= 0:
        return []

    def parts(nbytes: int) -> int:
        return max(1, -(-nbytes // chunk_size))

    head_bytes = min(policy.head_mb * MiB, file_size)
    plan = [(0, parts(head_bytes))]
    tail_bytes = policy.tail_mb * MiB
    if tail_bytes and file_size > head_bytes + tail_bytes:
        tail_start = file_size - tail_bytes
        aligned = tail_start - (tail_start % chunk_size)
        plan.append((aligned, parts(file_size - aligned)))
    return plan


def plan_mb(plan: List[Tuple[int, int]], chunk_size: int = CHUNK_SIZE) -> float:
    """Upper-bound MiB a warm plan will fetch."""
    return sum(count for _, count in plan) * chunk_size / MiB


@dataclass
class WarmItem:
    chat_id: int
    msg_id: int
    size: int
    est_mb: float
    name: str = ""
    use_userbot: bool = False
    reply_chat_id: int = 0
    reply_msg_id: int = 0

    @property
    def key(self) -> Tuple[int, int]:
        return (self.chat_id, self.msg_id)


class WarmPlanner:
    """Queue and daily counters for manual /prewarm requests."""

    def __init__(self) -> None:
        self._queue: Deque[WarmItem] = deque()
        self._active_keys: Set[Tuple[int, int]] = set()
        self._used_mb = 0.0
        self._warmed_today = 0
        self._day: Optional[date] = None

    def _roll(self, today: date) -> None:
        if self._day != today:
            self._day = today
            self._used_mb = 0.0
            self._warmed_today = 0

    def offer(self, item: WarmItem, policy: PrewarmPolicy, today: date) -> bool:
        self._roll(today)
        if not policy.enabled:
            return False
        if item.key in self._active_keys:
            return False
        self._active_keys.add(item.key)
        self._queue.append(item)
        return True

    def next(self) -> Optional[WarmItem]:
        if self._queue:
            return self._queue.popleft()
        return None

    def requeue(self, item: WarmItem) -> None:
        self._queue.appendleft(item)

    def complete(self, item: WarmItem, actual_mb: float) -> None:
        self._active_keys.discard(item.key)
        self._used_mb += max(0.0, float(actual_mb))
        if actual_mb > 0:
            self._warmed_today += 1

    def cancel_all(self) -> int:
        count = len(self._queue)
        self._queue.clear()
        self._active_keys.clear()
        return count

    def stats(self, today: Optional[date] = None) -> Dict[str, Any]:
        if today is not None:
            self._roll(today)
        return {
            "queued": len(self._queue),
            "used_mb_today": round(self._used_mb, 1),
            "warmed_today": self._warmed_today,
        }
