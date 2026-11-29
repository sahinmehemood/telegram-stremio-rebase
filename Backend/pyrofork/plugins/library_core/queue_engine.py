"""Queue engine + bookkeeping (REBUILT fresh in the package).

Bookkeeping lives ONLY in the tracking DB collections
`library_queue` / `library_queue_history` (existing names, reused).
The queue writes ONLY its own bookkeeping rows; each item runs the
one shared act (act.run_act) — the filer, placement gates and the
db_lock filing path do not exist here.

Pacing/flood rules EXTRACTED from the live queue (library_queue.py):
per-channel 1.0s pace floor (IN-MEMORY only — the pace value and the
last-edit timestamps live in this process; design §9 requires
persistence for the flood pause only), per-channel flood pause that
PERSISTS (the library_meta doc queue_flood_state in the tracking
DB) so a restart honours it, mid-flight items returned to pending
on boot, daily cap FAILS remaining items with daily_cap_reached
(never holds them).

Switch (Gate 5 fix round 1, B2): the run loop re-reads the
`library_enabled` setting on EVERY iteration through the injected
enabled_getter (wired in routes.py to the same SettingsManager
snapshot the bridge routes use). While it reads off, the loop
processes nothing — items stay queued — and resumes by itself when
the setting flips back on.
"""
from __future__ import annotations

import asyncio
import time
import uuid
from datetime import datetime, timezone

QUEUE_COLL = "library_queue"
HISTORY_COLL = "library_queue_history"
META_COLL = "library_meta"
PACE_SECONDS = 1.0


def _utcnow():
    return datetime.now(timezone.utc)


def _day_key(dt=None):
    return (dt or _utcnow()).strftime("%Y-%m-%d")


class QueueEngine:
    def __init__(self, *, tracking_db, act_runner, cap_getter,
                 pace=PACE_SECONDS, sleep=asyncio.sleep, clock=time.time,
                 enabled_getter=None):
        self._db = tracking_db
        self._act = act_runner
        self._cap = cap_getter
        # None = always enabled (tests / direct construction); the
        # production wiring in routes.py passes the settings check.
        self._enabled = enabled_getter
        self._pace = float(pace)
        self._sleep = sleep
        self._clock = clock
        self._task = None
        self._stopped = False
        self._last_edit_by_channel = {}
        self._flood_until_by_channel = {}

    # ----- persistence helpers (bookkeeping only) -----
    def _queue(self):
        return self._db[QUEUE_COLL]

    def _history(self):
        return self._db[HISTORY_COLL]

    def _meta(self):
        return self._db[META_COLL]

    async def _load_flood_state(self):
        doc = await self._meta().find_one({"_id": "queue_flood_state"})
        if doc:
            self._flood_until_by_channel = {
                int(k): float(v) for k, v in (doc.get("by_channel") or {}).items()}

    async def _save_flood_state(self):
        await self._meta().update_one(
            {"_id": "queue_flood_state"},
            {"$set": {"by_channel": {str(k): v for k, v in
                                     self._flood_until_by_channel.items()}}},
            upsert=True)

    async def _today_count(self):
        key = _day_key()
        n = 0
        for coll in (self._queue(), self._history()):
            n += await coll.count_documents(
                {"cap_day": key, "cap_counted": True})
        return n

    # ----- surface -----
    async def submit(self, items):
        now = _utcnow()
        ids = []
        for item in items:
            row_id = uuid.uuid4().hex
            await self._queue().insert_one({
                "_id": row_id, "status": "pending", "decision": item,
                "channel_id": item["channel_id"],
                "message_id": item["message_id"],
                "submitted_at": now, "outcome": None, "timings": None,
                "cap_counted": False, "cap_day": _day_key(now)})
            ids.append(row_id)
        self.ensure_running()
        return ids

    async def list_items(self, status=None, limit=200):
        query = {"status": status} if status else {}
        rows = []
        async for doc in self._queue().find(query).sort("submitted_at", 1).limit(limit):
            rows.append(_public_row(doc))
        async for doc in self._history().find(query).sort("submitted_at", 1).limit(limit):
            rows.append(_public_row(doc))
        return rows

    # ----- immediate mode shares the daily cap (Gate 6 fix, m2) -----
    async def immediate_cap_reached(self):
        """True when today's counted fixes (queue + immediate) have
        reached the daily cap — the SAME counter the queue checks."""
        return await self._today_count() >= int(self._cap())

    async def record_immediate(self, decision, result):
        """Bookkeeping for one immediate-mode act (design §4 step 5):
        a successful immediate edit lands in the queue history with
        cap_counted set, so it counts toward the shared daily cap
        exactly like a queue-finished item. Failed/refused immediate
        edits are recorded in the response only and never counted."""
        if result.get("outcome") not in ("edited", "already_matches"):
            return
        decision = decision if isinstance(decision, dict) else {}
        now = _utcnow()
        await self._history().insert_one({
            "_id": uuid.uuid4().hex, "status": "done", "mode": "immediate",
            "decision": decision,
            "channel_id": decision.get("channel_id"),
            "message_id": decision.get("message_id"),
            "submitted_at": now, "finished_at": now,
            "outcome": result.get("outcome"),
            "caption": result.get("caption"),
            "timings": result.get("timings"), "error": None,
            "cap_counted": True, "cap_day": _day_key(now)})

    async def control(self, action, channel_id=None):
        if action == "stop":
            self._stopped = True
            if self._task:
                task, self._task = self._task, None
                task.cancel()
                # Wait for the loop to actually unwind, then return
                # any in-flight row to pending NOW (Gate 6 fix, m4)
                # — not only at the next boot's start() recovery.
                await asyncio.gather(task, return_exceptions=True)
            await self._queue().update_many(
                {"status": "running"},
                {"$set": {"status": "pending", "outcome": None}})
            return {"ok": True, "stopped": True}
        if action == "resume":
            self._stopped = False
            self.ensure_running()
            return {"ok": True, "stopped": False}
        if action == "status":
            return {"ok": True, "stopped": self._stopped,
                    "running": bool(self._task and not self._task.done()),
                    "flood_paused_channels": [
                        c for c, u in self._flood_until_by_channel.items()
                        if u > self._clock()]}
        return {"ok": False, "error": f"unknown control action: {action!r}"}

    # ----- runner -----
    def ensure_running(self):
        if self._stopped:
            return
        if self._task is None or self._task.done():
            self._task = asyncio.ensure_future(self._run())

    async def start(self):
        """Boot: honour persisted flood state; mid-flight -> pending."""
        await self._load_flood_state()
        await self._queue().update_many(
            {"status": "running"},
            {"$set": {"status": "pending", "outcome": None}})
        self.ensure_running()

    def _is_enabled(self):
        if self._enabled is None:
            return True
        try:
            return bool(self._enabled())
        except Exception:
            return False  # unreadable setting = off (fail-closed)

    def _paused_channels(self):
        now = self._clock()
        return {cid for cid, until in self._flood_until_by_channel.items()
                if until > now}

    async def _claim(self):
        """Claim the oldest CLAIMABLE row (Gate 6 fix, M1).

        Claim-time eligibility: a row whose channel is inside a
        persisted flood pause (until its resume time) is NOT
        claimable, so a paused channel can never head-of-line block
        the loop — other channels' rows keep processing (design
        §4). Returns (row, wait): row is the claimed row or None;
        wait is the suggested idle sleep when nothing is claimable
        (bounded by the earliest pause expiry, so the loop waits
        without busy-spinning and wakes when a pause lifts)."""
        paused = self._paused_channels()
        saw_paused_row = False
        cursor = self._queue().find(
            {"status": {"$in": ["pending", "flood_paused"]}}
        ).sort("submitted_at", 1)
        async for candidate in cursor:
            if candidate.get("channel_id") in paused:
                saw_paused_row = True
                continue
            row = await self._queue().find_one_and_update(
                {"_id": candidate["_id"],
                 "status": {"$in": ["pending", "flood_paused"]}},
                {"$set": {"status": "running"}},
                return_document=True)
            if row is not None:
                return row, 0.0
        if saw_paused_row and paused:
            earliest = min(
                until for cid, until in self._flood_until_by_channel.items()
                if cid in paused)
            return None, max(0.05, min(earliest - self._clock(), 5.0))
        return None, 0.25

    async def _run(self):
        await self._load_flood_state()
        while not self._stopped:
            if not self._is_enabled():
                # library_enabled off: process nothing; items stay
                # queued until the setting flips back (B2).
                await self._sleep(0.25)
                continue
            row, wait = await self._claim()
            if row is None:
                await self._sleep(wait)
                continue
            await self._process(row)

    async def _process(self, row):
        channel_id = row["channel_id"]
        # Daily cap: fail, never hold (design §4).
        if await self._today_count() >= int(self._cap()):
            await self._finish(row, "failed", error="daily_cap_reached")
            return
        # No flood-pause check here: _claim only hands out rows
        # whose channel is not flood-paused (M1). A flood outcome
        # below pauses the channel for the NEXT claims.
        # Per-channel pace floor 1.0s.
        last = self._last_edit_by_channel.get(channel_id, 0.0)
        wait = self._pace - (self._clock() - last)
        if wait > 0:
            await self._sleep(wait)
        result = await self._act(row["decision"])
        self._last_edit_by_channel[channel_id] = self._clock()
        if result.get("outcome") == "flood_wait":
            seconds = float(result.get("flood_wait") or 30)
            self._flood_until_by_channel[channel_id] = self._clock() + seconds
            await self._save_flood_state()
            # Park the row as flood_paused and return WITHOUT
            # sleeping (M1): _claim skips this channel until the
            # pause expires, then the row is claimable again.
            await self._queue().update_one(
                {"_id": row["_id"]},
                {"$set": {"status": "flood_paused",
                          "outcome": "flood_wait",
                          "resume_at": self._flood_until_by_channel[channel_id],
                          "timings": result.get("timings")}})
            return
        await self._finish(row, result.get("outcome") or "failed",
                           caption=result.get("caption"),
                           timings=result.get("timings"),
                           error=result.get("error"),
                           counted=result.get("outcome") in ("edited", "already_matches"))

    async def _finish(self, row, outcome, caption=None, timings=None,
                      error=None, counted=False):
        update = {"status": "done" if outcome in ("edited", "already_matches") else "failed",
                  "outcome": outcome, "caption": caption, "timings": timings,
                  "error": error, "finished_at": _utcnow(),
                  "cap_counted": bool(counted), "cap_day": _day_key()}
        await self._queue().update_one({"_id": row["_id"]}, {"$set": update})
        doc = await self._queue().find_one({"_id": row["_id"]})
        if doc is not None:
            await self._history().replace_one({"_id": row["_id"]}, doc, upsert=True)
            await self._queue().delete_one({"_id": row["_id"]})


def _public_row(doc):
    return {"id": str(doc.get("_id")), "status": doc.get("status"),
            "channel_id": doc.get("channel_id"),
            "message_id": doc.get("message_id"),
            "outcome": doc.get("outcome"), "caption": doc.get("caption"),
            "error": doc.get("error"), "timings": doc.get("timings")}
