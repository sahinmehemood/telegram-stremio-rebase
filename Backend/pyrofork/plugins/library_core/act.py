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

from Backend.helper.metadata.common import extract_default_id

from .intake import validate_decision
from .render import RenderError, render_caption, validate_rendering


async def run_act(decision, *, reads, writer, dry_run=False):
    """Run the act for one raw decision dict.

    reads: ReadSurface-shaped (harvest source client).
    writer: CaptionWriter-shaped (edit_caption).
    Returns {ok, outcome, kind, caption, timings, reasons?/error?}.
    Outcomes: edited | already_matches | would_edit | flood_wait | failed | refused.
    Kinds: new | already | overwritten.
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
    quality = item.get("quality") or facts.get("quality")
    if not quality:
        timings["render_ms"] = (time.perf_counter() - t0) * 1000.0
        timings["total_ms"] = (time.perf_counter() - started) * 1000.0
        return {"ok": False, "outcome": "failed", "caption": None,
                "error": "no quality supplied in decision or readable from file metadata",
                "timings": timings}
    is_zip = item["is_zip"] if "is_zip" in item else bool(facts.get("is_zip"))
    try:
        caption = render_caption(
            name=item["name"], media_type=item["media_type"], slot=slot,
            ids=item["ids"], quality=quality,
            preserve_tokens=item.get("preserve_tokens") or (),
            part=part, is_zip=is_zip,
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
    if caption == facts["caption"]:
        timings["total_ms"] = (time.perf_counter() - started) * 1000.0
        return {"ok": True, "outcome": "already_matches", "kind": "already",
                "caption": caption, "timings": timings}
    kind = "overwritten" if (item.get("overwrite") or extract_default_id(facts["caption"])) else "new"
    if dry_run:
        timings["total_ms"] = (time.perf_counter() - started) * 1000.0
        return {"ok": True, "outcome": "would_edit", "kind": kind,
                "caption": caption, "timings": timings}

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
    if result.get("not_modified"):
        return {"ok": True, "outcome": "already_matches", "kind": "already",
                "caption": caption, "timings": timings}
    return {"ok": True, "outcome": "edited", "kind": kind,
            "caption": caption, "timings": timings}
