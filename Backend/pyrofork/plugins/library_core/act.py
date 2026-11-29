"""The single shared act (design §4) — used by BOTH modes.

door validation -> step 0 harvest from the live Telegram message ->
render locally (parser-level proof for ALL slot kinds; validate_slot
is NEVER called and no provider entry is fetched) -> compare ->
ONE Telegram edit -> outcome + timings.

The act writes NOTHING except the Telegram caption edit. No filing,
no placement gates, no database lock, no notebook access.
"""
from __future__ import annotations

import time

from .intake import validate_decision
from .render import RenderError, render_caption, validate_rendering


async def run_act(decision, *, reads, writer, dry_run=False,
                  episode_meta_getter=None):
    """Run the act for one raw decision dict.

    reads: ReadSurface-shaped (fetch_post + harvest source client).
    writer: CaptionWriter-shaped (edit_caption).
    episode_meta_getter: optional async (item) -> {"title", ...}
    local-only lookup (design §5, episode_meta.py); consulted ONLY
    when the decision omits the episode title. Read-only, no
    network; a miss renders without the title segment (§13.3).
    Returns {ok, outcome, caption, timings, reasons?/error?}.
    Outcomes: edited | already_matches | flood_wait | failed | refused.
    """
    timings = {}
    started = time.perf_counter()

    item, reasons = validate_decision(decision)
    if reasons:
        return {"ok": False, "outcome": "refused", "caption": None,
                "reasons": reasons, "timings": {"total_ms": 0.0}}
    timings["validate_ms"] = (time.perf_counter() - started) * 1000.0

    # Step 0 — harvest from the live Telegram message.
    t0 = time.perf_counter()
    client = reads._client()
    message = await client.get_messages(item["channel_id"], item["message_id"])
    timings["harvest_ms"] = (time.perf_counter() - t0) * 1000.0
    if message is None or getattr(message, "empty", False):
        return {"ok": False, "outcome": "failed", "caption": None,
                "error": "post not found on Telegram",
                "timings": timings}
    from .reads import harvest
    facts = harvest(message)

    # Render locally — zero network. Parser-level proof only.
    t0 = time.perf_counter()
    slot = item["slot"]
    part = None
    if facts["part"].get("position") in ("front", "end"):
        part = facts["part"].get("index")
    # Design §5 episode title: the decision's inline fact first;
    # only when it is absent, the local sources (episode_meta.py —
    # stored series doc, then the provider cache; read-only).
    episode_title = item.get("episode_title")
    if not episode_title and episode_meta_getter is not None:
        try:
            meta = await episode_meta_getter(item)
        except Exception:
            meta = None
        episode_title = (meta or {}).get("title") or None
    try:
        caption = render_caption(
            name=item["name"], media_type=item["media_type"], slot=slot,
            ids=item["ids"], quality=facts["quality"],
            preserve_tokens=item.get("preserve_tokens") or (),
            episode_title=episode_title, part=part,
            year=item.get("year"), stamp=item.get("stamp"))
        ok, error, _proof = validate_rendering(
            caption, media_type=item["media_type"], slot=slot,
            ids=item["ids"], stamp=item.get("stamp"))
        if not ok:
            raise RenderError(error or "rendered caption failed parser-level proof")
    except RenderError as exc:
        timings["render_ms"] = (time.perf_counter() - t0) * 1000.0
        return {"ok": False, "outcome": "failed", "caption": None,
                "error": f"render refused: {exc}", "timings": timings}
    timings["render_ms"] = (time.perf_counter() - t0) * 1000.0

    # Compare against the LIVE caption.
    if caption == facts["caption"] and not item.get("overwrite"):
        timings["total_ms"] = (time.perf_counter() - started) * 1000.0
        return {"ok": True, "outcome": "already_matches", "caption": caption,
                "timings": timings}
    if dry_run:
        timings["total_ms"] = (time.perf_counter() - started) * 1000.0
        return {"ok": True, "outcome": "would_edit", "caption": caption,
                "timings": timings}

    # ONE Telegram edit — the whole act.
    t0 = time.perf_counter()
    result = await writer.edit_caption(item["channel_id"], item["message_id"], caption)
    timings["edit_ms"] = (time.perf_counter() - t0) * 1000.0
    timings["total_ms"] = (time.perf_counter() - started) * 1000.0
    if result.get("flood_wait") is not None:
        return {"ok": False, "outcome": "flood_wait", "caption": caption,
                "flood_wait": result["flood_wait"],
                "error": result.get("error"), "timings": timings}
    if not result.get("ok"):
        return {"ok": False, "outcome": "failed", "caption": caption,
                "error": result.get("error"), "timings": timings}
    return {"ok": True, "outcome": "edited", "caption": caption,
            "timings": timings}
