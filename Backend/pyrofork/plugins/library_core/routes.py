"""Bridge routes for library_core (REBUILT fresh in the package).

Mounted by ONE hook line in Backend/fastapi/main.py. Every call
presents the bridge secret (settings key `library_bridge_secret`,
read from the TRACKING settings snapshot only; the value is never
printed or returned). When `library_enabled` is off, every call
answers {"ok": False, "disabled": True, ...} and the queue does not
run (design v3.3 §8A + re-base Phase 5 hook (c)).

Wire shape (kept as the bot expects): POST /library/<tool> with a
JSON body {"secret": ..., ...payload} -> JSON result.
"""
from __future__ import annotations

import hmac

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from .act import run_act
from .intake import validate_decisions
from .queue_engine import QueueEngine
from .reads import ReadSurface

router = APIRouter(prefix="/library", tags=["library_core"])

_state = {"engine": None, "reads": None, "writer": None}


# ----- production wiring (lazy; tests inject via configure()) -----
def _settings():
    from Backend.helper.settings_manager import SettingsManager
    return SettingsManager.current()


def _tracking_db():
    from Backend import db
    return db.dbs["tracking"]


def _userbot():
    from Backend.pyrofork import bot as botmod
    return botmod.Userbot


def configure(*, reads=None, writer=None, engine=None, settings_getter=None,
              tracking_db_getter=None):
    """Test seam: inject production-shaped fakes."""
    if reads is not None:
        _state["reads"] = reads
    if writer is not None:
        _state["writer"] = writer
    if engine is not None:
        _state["engine"] = engine
    if settings_getter is not None:
        _state["settings"] = settings_getter
    if tracking_db_getter is not None:
        _state["tracking_db"] = tracking_db_getter


def _get_settings():
    getter = _state.get("settings")
    return getter() if getter else _settings()


def _get_reads():
    if _state["reads"] is None:
        _state["reads"] = ReadSurface(_userbot)
    return _state["reads"]


def _get_writer():
    if _state["writer"] is None:
        from .writer import CaptionWriter
        _state["writer"] = CaptionWriter()
    return _state["writer"]


def _get_engine():
    if _state["engine"] is None:
        getter = _state.get("tracking_db")
        tracking = getter() if getter else _tracking_db()
        settings = _get_settings()
        _state["engine"] = QueueEngine(
            tracking_db=tracking,
            act_runner=lambda d: run_act(
                d, reads=_get_reads(), writer=_get_writer(),
                episode_meta_getter=_get_episode_meta()),
            cap_getter=lambda: _get_settings().library_fix_cap_per_day,
            enabled_getter=lambda: bool(
                getattr(_get_settings(), "library_enabled", False)))
    return _state["engine"]


async def start_engine():
    """Boot wiring (Gate 5 fix round 1, B2/M3): called once from the
    FastAPI startup registration added beside the bridge mount in
    Backend/fastapi/main.py. Constructs the engine (once — _get_engine
    caches it) and calls start(), which performs the design §9
    mid-flight -> pending recovery and loads the persisted flood
    state. Idempotent: a second call re-runs the same recovery and
    ensure_running() is a no-op while the loop task is alive."""
    await _get_engine().start()


def _get_episode_meta():
    """The design §5 local episode-meta lookup (M2), bound to the
    app's real DB handles, resolved lazily like everything else."""
    from .episode_meta import local_episode_meta

    async def _lookup(item):
        from Backend import db
        getter = _state.get("tracking_db")
        tracking = getter() if getter else _tracking_db()
        return await local_episode_meta(
            item, all_dbs=db.dbs, tracking_db=tracking)

    return _lookup


async def _guard(request):
    """-> (payload, None) when the call may proceed, else
    (error dict, HTTP status)."""
    try:
        payload = await request.json()
    except Exception:
        payload = {}
    if not isinstance(payload, dict):
        # A non-object JSON body can carry no secret and no payload:
        # a clean 400 refusal, never a 500 (Gate 5 minor m3).
        return {"ok": False,
                "error": "request body must be a JSON object"}, 400
    settings = _get_settings()
    secret = str(getattr(settings, "library_bridge_secret", "") or "")
    given = str((payload or {}).get("secret") or "")
    if not secret or not hmac.compare_digest(given, secret):
        return {"ok": False, "error": "unauthorised"}, 401
    if not bool(getattr(settings, "library_enabled", False)):
        return {"ok": False, "disabled": True,
                "error": "library is disabled"}, 200
    return payload, None


async def _dispatch(request, handler):
    guarded = await _guard(request)
    if guarded[1] is not None:
        # Keep the guard's HTTP status (401 unauthorised / 400 bad
        # body) — Gate 5 minor m1: it used to be discarded, so
        # unauthorised calls answered HTTP 200.
        return JSONResponse(content=guarded[0], status_code=guarded[1])
    payload = guarded[0]
    try:
        return await handler(payload)
    except LookupError as exc:
        return {"ok": False, "error": str(exc)}
    except Exception as exc:  # honest failure shape, no leak of internals
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


# ----- write surface -----
@router.post("/apply_edit")
async def apply_edit(request: Request):
    async def handler(payload):
        # Gate 6 fix (m2): immediate mode shares the queue's daily
        # cap — the same counter (design §8: the cap is unchanged).
        # At the cap the edit is refused with daily_cap_reached,
        # exactly as a queue item fails; a successful immediate edit
        # is recorded by the engine and increments the counter.
        engine = _get_engine()
        if await engine.immediate_cap_reached():
            return {"ok": False, "outcome": "failed",
                    "error": "daily_cap_reached", "caption": None,
                    "timings": None, "reasons": None, "flood_wait": None}
        decision = payload.get("decision") or payload
        result = await run_act(decision,
                               reads=_get_reads(), writer=_get_writer(),
                               episode_meta_getter=_get_episode_meta())
        await engine.record_immediate(decision, result)
        return {"ok": result["ok"], "outcome": result["outcome"],
                "caption": result.get("caption"),
                "timings": result.get("timings"),
                "error": result.get("error"),
                "reasons": result.get("reasons"),
                "flood_wait": result.get("flood_wait")}
    return await _dispatch(request, handler)


@router.post("/render_preview")
async def render_preview(request: Request):
    async def handler(payload):
        result = await run_act(payload.get("decision") or payload,
                               reads=_get_reads(), writer=_get_writer(),
                               episode_meta_getter=_get_episode_meta(),
                               dry_run=True)
        return {"ok": result["ok"], "outcome": result["outcome"],
                "caption": result.get("caption"),
                "already_matches": result["outcome"] == "already_matches",
                "reasons": result.get("reasons"),
                "error": result.get("error")}
    return await _dispatch(request, handler)


@router.post("/submit_decisions")
async def submit_decisions(request: Request):
    async def handler(payload):
        valid, rejected, duplicates = validate_decisions(payload.get("items") or [])
        ids = await _get_engine().submit(valid)
        return {"ok": True, "queued": len(ids), "ids": ids,
                "rejected": rejected, "duplicates_dropped": duplicates}
    return await _dispatch(request, handler)


@router.post("/get_queue")
async def get_queue(request: Request):
    async def handler(payload):
        rows = await _get_engine().list_items(status=payload.get("status"))
        return {"ok": True, "items": rows}
    return await _dispatch(request, handler)


@router.post("/control")
async def control(request: Request):
    async def handler(payload):
        return await _get_engine().control(
            payload.get("action") or "status", payload.get("channel_id"))
    return await _dispatch(request, handler)


@router.post("/library_status")
async def library_status(request: Request):
    async def handler(payload):
        settings = _get_settings()
        engine_status = await _get_engine().control("status")
        return {"ok": True, "enabled": True,
                "channels": list(settings.library_channels),
                "fix_cap_per_day": settings.library_fix_cap_per_day,
                "queue": engine_status}
    return await _dispatch(request, handler)


# ----- read surface (rows 1-10) -----
@router.post("/fetch_post")
async def fetch_post(request: Request):
    async def handler(payload):
        row = await _get_reads().fetch_post(payload["channel_id"], payload["message_id"])
        if row is None:
            return {"ok": True, "found": False, "post": None}
        return {"ok": True, "found": True, "post": row}
    return await _dispatch(request, handler)


@router.post("/fetch_posts")
async def fetch_posts(request: Request):
    async def handler(payload):
        rows = await _get_reads().fetch_posts(payload["channel_id"], payload["message_ids"])
        return {"ok": True, "posts": rows}
    return await _dispatch(request, handler)


@router.post("/browse_posts")
async def browse_posts(request: Request):
    async def handler(payload):
        page = await _get_reads().browse_posts(
            payload["channel_id"], mode=payload.get("mode") or "latest",
            limit=payload.get("limit") or 20, cursor=payload.get("cursor"),
            from_id=payload.get("from_id"), to_id=payload.get("to_id"),
            count=payload.get("count"),
            direction=payload.get("direction"))
        return {"ok": True, **page}
    return await _dispatch(request, handler)


@router.post("/search_posts")
async def search_posts(request: Request):
    async def handler(payload):
        page = await _get_reads().search_posts(
            payload["channel_id"], payload.get("query") or "",
            limit=payload.get("limit") or 20, cursor=payload.get("cursor"))
        return {"ok": True, **page}
    return await _dispatch(request, handler)


@router.post("/list_channels")
async def list_channels(request: Request):
    async def handler(payload):
        settings = _get_settings()
        channels = await _get_reads().list_channels(list(settings.library_channels))
        return {"ok": True, "channels": channels}
    return await _dispatch(request, handler)


@router.post("/is_indexed")
async def is_indexed(request: Request):
    async def handler(payload):
        from .index_check import is_indexed as _check
        getter = _state.get("tracking_db")
        result = await _check(payload["channel_id"], payload["message_id"],
                              tracking_db_getter=getter)
        return {"ok": True, **result}
    return await _dispatch(request, handler)
