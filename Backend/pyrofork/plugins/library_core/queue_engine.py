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
on boot. There is NO daily cap (Yan's ruling 2026-11-30: the cap
is removed entirely) — the queue drains what is submitted, at the
per-channel pace, until empty.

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


class QueueEngine:
    def __init__(self, *, tracking_db, act_runner,
                 pace=PACE_SECONDS, sleep=asyncio.sleep, clock=time.time,
                 enabled_getter=None):
        self._db = tracking_db
        self._act = act_runner
        # None = always enabled (tests / direct construction); the
        # production wiring in routes.py passes the settings check.
        self._enabled = enabled_getter
        self._pace = float(pace)
        self._sleep = sleep
        self._clock = clock
        self._task = None
        self._stopped = False
        self._paused = False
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
            loaded = {}
            for k, v in (doc.get("by_channel") or {}).items():
                try:
                    loaded[int(k)] = float(v)
                except (TypeError, ValueError):
                    continue
            self._flood_until_by_channel = loaded

    async def _save_flood_state(self):
        await self._meta().update_one(
            {"_id": "queue_flood_state"},
            {"$set": {"by_channel": {str(k): v for k, v in
                                     self._flood_until_by_channel.items()}}},
            upsert=True)

    # ----- surface -----
    async def submit(self, items):
        now = _utcnow()
        existing_keys = set()
        async for doc in self._queue().find(
            {"status": {"$in": ["pending", "running", "flood_paused"]}}
        ):
            existing_keys.add((doc.get("channel_id"), doc.get("message_id")))
        ids = []
        for item in items:
            key = (item["channel_id"], item["message_id"])
            if key in existing_keys:
                continue
            existing_keys.add(key)
            row_id = uuid.uuid4().hex
            await self._queue().insert_one({
                "_id": row_id, "status": "pending", "decision": item,
                "channel_id": item["channel_id"],
                "message_id": item["message_id"],
                "submitted_at": now, "outcome": None, "kind": None,
                "timings": None})
            ids.append(row_id)
        if ids:
            self.ensure_running()
        return ids

    async def list_items(self, status=None, limit=200):
        query = {"status": status} if status else {}
        rows = []
        async for doc in self._queue().find(query).sort("submitted_at", 1).limit(limit):
            rows.append(_public_row(doc))
        history_rows = []
        async for doc in self._history().find(query).sort("submitted_at", -1).limit(limit):
            history_rows.append(_public_row(doc))
        history_rows.reverse()
        rows.extend(history_rows)
        return rows

    async def _counts(self):
        counts = {"new": 0, "already": 0, "overwritten": 0, "failed": 0}
        async for doc in self._history().find({}):
            if doc.get("status") == "failed":
                counts["failed"] += 1
                continue
            kind = doc.get("kind")
            if kind in counts:
                counts[kind] += 1
            elif doc.get("outcome") == "already_matches":
                counts["already"] += 1
            elif doc.get("outcome") == "edited":
                counts["new"] += 1
        return counts

    async def control(self, action, channel_id=None, *, pace=None):
        if action == "stop":
            self._stopped = True
            self._paused = False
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
            return {"ok": True, "stopped": True, "paused": False}
        if action == "pause":
            self._paused = True
            return {"ok": True, "paused": True, "stopped": self._stopped}
        if action == "resume":
            self._stopped = False
            self._paused = False
            self.ensure_running()
            return {"ok": True, "stopped": False, "paused": False}
        if action == "pace":
            if pace is None:
                return {"ok": False, "error": "pace (seconds) is required"}
            try:
                val = float(pace)
            except (TypeError, ValueError):
                return {"ok": False, "error": f"invalid pace: {pace!r}"}
            if val < 0.0 or val > 60.0:
                return {"ok": False, "error": "pace must be between 0.0 and 60.0 seconds"}
            self._pace = val
            return {"ok": True, "pace_seconds": self._pace}
        if action == "retry_failed":
            requeued = 0
            now = _utcnow()
            failed_docs = []
            async for doc in self._history().find({"status": "failed"}):
                failed_docs.append(doc)
            for doc in failed_docs:
                decision = doc.get("decision")
                if not decision:
                    continue
                new_doc = {
                    "_id": doc["_id"],
                    "status": "pending",
                    "decision": decision,
                    "channel_id": doc.get("channel_id"),
                    "message_id": doc.get("message_id"),
                    "submitted_at": now,
                    "outcome": None,
                    "kind": None,
                    "timings": None,
                }
                await self._queue().replace_one({"_id": doc["_id"]}, new_doc, upsert=True)
                await self._history().delete_one({"_id": doc["_id"]})
                requeued += 1
            if requeued:
                self.ensure_running()
            return {"ok": True, "requeued": requeued}
        if action == "clear_done":
            cleared = 0
            done_ids = []
            async for doc in self._history().find({"status": "done"}):
                done_ids.append(doc["_id"])
            for did in done_ids:
                await self._history().delete_one({"_id": did})
                cleared += 1
            return {"ok": True, "cleared": cleared}
        if action == "status":
            queued = await self._queue().count_documents({})
            counts = await self._counts()
            return {"ok": True, "stopped": self._stopped,
                    "paused": self._paused,
                    "pace_seconds": self._pace,
                    "queued": queued,
                    "counts": counts,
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
            self._task = asyncio.create_task(self._run())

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
        """Claim the oldest CLAIMABLE row (Gate 6 fix, M1)."""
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
        try:
            await self._load_flood_state()
        except Exception:
            pass
        while not self._stopped:
            if self._paused or not self._is_enabled():
                # library_enabled off or paused: process nothing; items stay queued.
                await self._sleep(0.25)
                continue
            row, wait = await self._claim()
            if row is None:
                await self._sleep(wait)
                continue
            try:
                await self._process(row)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                try:
                    await self._finish(
                        row, "failed",
                        error=f"{type(exc).__name__}: {exc}")
                except Exception:
                    pass

    async def _process(self, row):
        channel_id = row["channel_id"]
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
            await self._queue().update_one(
                {"_id": row["_id"]},
                {"$set": {"status": "flood_paused",
                          "outcome": "flood_wait",
                          "resume_at": self._flood_until_by_channel[channel_id],
                          "timings": result.get("timings")}})
            return
        await self._finish(row, result.get("outcome") or "failed",
                           kind=result.get("kind"),
                           caption=result.get("caption"),
                           timings=result.get("timings"),
                           error=result.get("error"))

    async def _finish(self, row, outcome, kind=None, caption=None,
                      timings=None, error=None):
        update = {"status": "done" if outcome in ("edited", "already_matches") else "failed",
                  "outcome": outcome, "kind": kind, "caption": caption,
                  "timings": timings, "error": error, "finished_at": _utcnow()}
        await self._queue().update_one({"_id": row["_id"]}, {"$set": update})
        doc = await self._queue().find_one({"_id": row["_id"]})
        if doc is not None:
            await self._history().replace_one({"_id": row["_id"]}, doc, upsert=True)
            await self._queue().delete_one({"_id": row["_id"]})


def _public_row(doc):
    return {"id": str(doc.get("_id")), "status": doc.get("status"),
            "channel_id": doc.get("channel_id"),
            "message_id": doc.get("message_id"),
            "outcome": doc.get("outcome"), "kind": doc.get("kind"),
            "caption": doc.get("caption"),
            "error": doc.get("error"), "timings": doc.get("timings")}
