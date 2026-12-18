"""Shared background-job tracker, active-stream yield check, and DM notifier.

Used by both ``local_download_hooks`` (Save jobs) and ``prewarm_hooks``
(Pre-Warm jobs) so job-registry lifecycle, generation guarding, throttled
progress callbacks, real-stream yielding, and DM notifications live in one
place.
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Optional


def load_dl_common(caller_file: str) -> Any:
    """Load ``Backend.pyrofork.plugins._dl_common`` or cached standalone fallback.

    Never imports ``Backend.pyrofork.plugins`` unless it is already initialized
    as a package in ``sys.modules``, so standalone test loads never trigger
    ``Backend/__init__.py``.
    """
    full_name = "Backend.pyrofork.plugins._dl_common"
    if full_name in sys.modules:
        return sys.modules[full_name]
    plugins_pkg = sys.modules.get("Backend.pyrofork.plugins")
    if hasattr(plugins_pkg, "__path__"):
        from Backend.pyrofork.plugins import _dl_common
        return _dl_common
    cached = sys.modules.get("_dl_common_standalone")
    if cached is not None:
        return cached
    path = Path(caller_file).resolve().with_name("_dl_common.py")
    spec = importlib.util.spec_from_file_location("_dl_common_standalone", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load _dl_common from {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["_dl_common_standalone"] = mod
    spec.loader.exec_module(mod)
    return mod


def real_stream_active() -> bool:
    """Return True when a non-prewarm playback stream is currently active."""
    try:
        from Backend.helper.custom_dl import ACTIVE_STREAMS
    except Exception:
        return False
    for info in ACTIVE_STREAMS.values():
        if info.get("status") == "active" and not (info.get("meta") or {}).get("prewarm"):
            return True
    return False


async def notify_dm(chat_id: int, reply_to: Optional[int], text: str) -> None:
    """Best-effort HTML DM notification via ``StreamBot``."""
    if not chat_id:
        return
    try:
        import Backend.pyrofork.bot as botmod
        from pyrogram import enums

        client = getattr(botmod, "StreamBot", None)
        if client is not None:
            await client.send_message(
                chat_id,
                text,
                reply_to_message_id=reply_to or None,
                parse_mode=enums.ParseMode.HTML,
                disable_web_page_preview=True,
            )
    except Exception:
        pass


class BackgroundJobTracker:
    """Generation-guarded registry for background Save and Pre-Warm jobs."""

    def __init__(self, *, max_jobs: int = 128, throttle_s: float = 3.0) -> None:
        self.jobs: Dict[str, Dict[str, Any]] = {}
        self.generation: int = 0
        self.max_jobs = max_jobs
        self.throttle_s = throttle_s

    def register(
        self,
        job_id: str,
        total: int,
        initial_state: str,
        on_progress: Optional[Callable[[Dict[str, Any]], Any]] = None,
        **extra_fields: Any,
    ) -> Dict[str, Any]:
        """Create or reset a tracked job in the current generation."""
        while len(self.jobs) >= self.max_jobs:
            oldest = next(iter(self.jobs))
            self.jobs.pop(oldest, None)
        job: Dict[str, Any] = {
            "job_id": job_id,
            "gen": self.generation,
            "total": max(1, int(total or 1)),
            "done": 0,
            "state": initial_state,
            "last_edit_ts": 0.0,
            "on_progress": on_progress,
            **extra_fields,
        }
        self.jobs[job_id] = job
        return job

    def get(self, job_id: str) -> Optional[Dict[str, Any]]:
        """Return the job dict only if it belongs to the active generation."""
        job = self.jobs.get(job_id)
        if not job or job.get("gen") != self.generation:
            return None
        return job

    def is_active(
        self,
        job_id: str,
        active_states: tuple[str, ...] = ("warming", "ready"),
    ) -> bool:
        job = self.get(job_id)
        return bool(job and job.get("state") in active_states)

    def finalize_total(self, job_id: str, queued_total: int) -> None:
        """Set exact queued count for a registered job, or drop it if zero."""
        if queued_total <= 0:
            self.jobs.pop(job_id, None)
            return
        job = self.jobs.get(job_id)
        if job is not None:
            job["total"] = int(queued_total)

    def clear(self) -> int:
        """Bump generation so in-flight jobs ignore stale callbacks and clear registry."""
        self.generation += 1
        self.jobs.clear()
        return self.generation

    async def notify_progress(
        self,
        job: Dict[str, Any],
        *,
        force: bool = False,
    ) -> None:
        """Invoke ``on_progress`` respecting the tracker's throttle interval."""
        now = time.time()
        if not force and (now - job["last_edit_ts"]) < self.throttle_s:
            return
        job["last_edit_ts"] = now
        cb = job.get("on_progress")
        if cb is None:
            return
        try:
            await cb(dict(job))
        except Exception:
            pass

    def mark_cancelled(
        self,
        job_ids: Optional[Iterable[str]] = None,
        *,
        from_state: str | tuple[str, ...] = ("saving", "paused"),
        to_state: str = "cancelled",
        dispatch_async: bool = True,
    ) -> list[Dict[str, Any]]:
        """Transition matching active-generation jobs and optionally notify async."""
        ids = set(job_ids) if job_ids is not None else set(self.jobs.keys())
        states = (from_state,) if isinstance(from_state, str) else tuple(from_state)
        updated: list[Dict[str, Any]] = []
        loop = None
        if dispatch_async:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
        for jid in ids:
            job = self.get(jid)
            if not job or job.get("state") not in states:
                continue
            job["state"] = to_state
            updated.append(job)
            cb = job.get("on_progress")
            if dispatch_async and cb is not None and loop is not None:
                try:
                    loop.create_task(cb(dict(job)))
                except Exception:
                    pass
        return updated
