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
        _state["engine"] = QueueEngine(
            tracking_db=tracking,
            act_runner=lambda d: run_act(
                d, reads=_get_reads(), writer=_get_writer()),
            enabled_getter=lambda: bool(
                getattr(_get_settings(), "library_enabled", False)))
    return _state["engine"]


async def start_engine():
    """Boot wiring: constructs the engine once and recovers mid-flight rows."""
    await _get_engine().start()


def _norm_channel(cid) -> int | None:
    try:
        return int(cid)
    except (TypeError, ValueError):
        return None


def _protected_channels(settings) -> set[int]:
    out = set()
    for attr in ("skip_channel", "announcement_channel", "dl_channel_id"):
        val = getattr(settings, attr, None)
        if val not in (None, ""):
            n = _norm_channel(val)
            if n is not None:
                out.add(n)
    return out


def _channel_write_error(channel_id, settings) -> str | None:
    cid = _norm_channel(channel_id)
    if cid is None:
        return "channel_id must be an integer"
    if cid in _protected_channels(settings):
        return f"channel {cid} is a protected channel (skip / announcement / dl) and cannot be edited by Library"
    allowed = {
        n for n in (_norm_channel(c) for c in (getattr(settings, "library_channels", None) or []))
        if n is not None
    }
    if cid not in allowed:
        return f"channel {cid} is not in library_channels"
    return None


async def _check_edit_permissions(channels: list[int]) -> dict[str, dict]:
    """Best-effort check whether StreamBot can edit messages in each library channel."""
    perms: dict[str, dict] = {}
    if not channels:
        return perms
    try:
        from Backend.pyrofork import bot as botmod
        bot = getattr(botmod, "StreamBot", None)
        if bot is None or not getattr(bot, "is_connected", False):
            return perms
        me = getattr(bot, "me", None) or await bot.get_me()
        bot_id = me.id
    except Exception:
        return perms

    for cid in channels:
        try:
            member = await bot.get_chat_member(cid, bot_id)
            status = str(getattr(getattr(member, "status", ""), "value",
                                 getattr(member, "status", ""))).lower()
            priv = getattr(member, "privileges", None)
            can_edit = status in ("creator", "owner") or (
                status == "administrator"
                and bool(getattr(priv, "can_edit_messages", True))
            )
            perms[str(cid)] = {"can_edit": can_edit, "status": status or "unknown"}
        except Exception as exc:
            perms[str(cid)] = {"can_edit": False, "status": f"error: {type(exc).__name__}"}
    return perms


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
        return JSONResponse(content=guarded[0], status_code=guarded[1])
    payload = guarded[0]
    try:
        return await handler(payload)
    except KeyError as exc:
        return JSONResponse(
            content={"ok": False, "error": f"missing required field: {exc.args[0]}"},
            status_code=400,
        )
    except LookupError as exc:
        return {"ok": False, "error": str(exc)}
    except Exception as exc:  # honest failure shape, no leak of internals
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


# ----- write surface -----
@router.post("/apply_edit")
async def apply_edit(request: Request):
    async def handler(payload):
        decision = payload.get("decision") or payload
        settings = _get_settings()
        if isinstance(decision, dict) and decision.get("channel_id") is not None:
            ch_err = _channel_write_error(decision.get("channel_id"), settings)
            if ch_err:
                return {"ok": False, "outcome": "refused", "caption": None,
                        "reasons": [ch_err], "error": ch_err}
        result = await run_act(decision,
                               reads=_get_reads(), writer=_get_writer())
        return {"ok": result["ok"], "outcome": result["outcome"],
                "kind": result.get("kind"),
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
                               dry_run=True)
        return {"ok": result["ok"], "outcome": result["outcome"],
                "kind": result.get("kind"),
                "caption": result.get("caption"),
                "already_matches": result["outcome"] == "already_matches",
                "reasons": result.get("reasons"),
                "error": result.get("error")}
    return await _dispatch(request, handler)


@router.post("/submit_decisions")
async def submit_decisions(request: Request):
    async def handler(payload):
        settings = _get_settings()
        valid, rejected, duplicates = validate_decisions(payload.get("items") or [])
        allowed_items = []
        for item in valid:
            ch_err = _channel_write_error(item["channel_id"], settings)
            if ch_err:
                rejected.append({
                    "channel_id": item["channel_id"],
                    "message_id": item["message_id"],
                    "reasons": [ch_err],
                })
            else:
                allowed_items.append(item)
        ids = await _get_engine().submit(allowed_items)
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
            payload.get("action") or "status",
            payload.get("channel_id"),
            pace=payload.get("pace"))
    return await _dispatch(request, handler)


@router.post("/library_status")
async def library_status(request: Request):
    async def handler(payload):
        settings = _get_settings()
        channels = list(settings.library_channels)
        engine_status = await _get_engine().control("status")
        perms = await _check_edit_permissions(channels)
        return {"ok": True, "enabled": True,
                "channels": channels,
                "permissions": perms,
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
