"""Read surface (design §3, rows 1–10) + step-0 harvest.

Every read rides the userbot client (Telegram refuses history reads
to bot accounts). A read writes NOTHING. The row builder copies the
full field set — caption + file_name + file_size + mime_type +
duration/width/height where Telegram exposes them + ids + sent_at +
source (the duration/resolution extension the design's §3 build
note requires).
"""
from __future__ import annotations

import random
import re
from datetime import datetime, timezone

EPOCH_CURSOR = "0"


def _media_of(message):
    for attr in ("video", "document", "audio", "photo", "animation", "voice"):
        media = getattr(message, attr, None)
        if media is not None:
            return attr, media
    return None, None


def _document_video_fields(message):
    """(duration, width, height) from a document post's RAW message.

    A parsed pyrofork ``Document`` carries NO duration/width/height
    of its own — and NO ``attributes`` attribute at all (Phase 6
    attempt 4, verified live: ``hasattr(document, 'attributes')``
    is False; round 1 of this fix read it there and therefore
    always saw an empty list on real messages). For a video sent
    as a file, Telegram exposes those fields only on the
    ``DocumentAttributeVideo`` entry of the RAW document's
    ``attributes`` list, reached via the parsed message's ``.raw``:
    ``message.raw.media.document.attributes`` — raw TL shapes:
    ``raw.types.Message`` (.media, message.py), ``MessageMedia-
    Document`` (.document), ``raw.types.Document`` (.attributes),
    ``DocumentAttributeVideo`` (fields ``duration``/``w``/``h`` —
    the dimensions are named ``w``/``h``, not ``width``/``height``).
    Returns (None, None, None) honestly when any link of the raw
    chain is absent or no video attribute is present (TOHG 4421's
    raw document carries only DocumentAttributeFilename).
    """
    raw = getattr(message, "raw", None)
    raw_media = getattr(raw, "media", None) if raw is not None else None
    raw_document = (getattr(raw_media, "document", None)
                    if raw_media is not None else None)
    attributes = (getattr(raw_document, "attributes", None)
                  if raw_document is not None else None)
    for attr in attributes or []:
        if type(attr).__name__ != "DocumentAttributeVideo" and not (
                getattr(attr, "duration", None) is not None
                and (getattr(attr, "w", None) is not None
                     or getattr(attr, "width", None) is not None)):
            continue
        width = getattr(attr, "width", None)
        if width is None:
            width = getattr(attr, "w", None)
        height = getattr(attr, "height", None)
        if height is None:
            height = getattr(attr, "h", None)
        return getattr(attr, "duration", None), width, height
    return None, None, None


def message_to_row(message, channel_id=None):
    """Telegram message -> the design §3 full-field post row."""
    if message is None:
        return None
    kind_attr, media = _media_of(message)
    if media is not None:
        kind = {"video": "video", "document": "document", "audio": "audio",
                "photo": "photo", "animation": "video", "voice": "audio"}[kind_attr]
    else:
        kind = "text"
    duration = getattr(media, "duration", None) if media is not None else None
    width = getattr(media, "width", None) if media is not None else None
    height = getattr(media, "height", None) if media is not None else None
    if kind_attr == "document" and (duration is None or width is None
                                    or height is None):
        d_duration, d_width, d_height = _document_video_fields(message)
        if duration is None:
            duration = d_duration
        if width is None:
            width = d_width
        if height is None:
            height = d_height
    date = getattr(message, "date", None)
    sent_at = None
    if isinstance(date, datetime):
        sent_at = date.astimezone(timezone.utc).isoformat() if date.tzinfo else date.isoformat()
    elif date is not None:
        sent_at = str(date)
    chat = getattr(message, "chat", None)
    return {
        "channel_id": channel_id if channel_id is not None else (getattr(chat, "id", None)),
        "message_id": getattr(message, "id", None),
        "kind": kind,
        "caption": getattr(message, "caption", None) or getattr(message, "text", None) or "",
        "file_name": getattr(media, "file_name", None) if media is not None else None,
        "file_size": getattr(media, "file_size", None) if media is not None else None,
        "mime_type": getattr(media, "mime_type", None) if media is not None else None,
        "duration_seconds": duration,
        "width": width,
        "height": height,
        "sent_at": sent_at,
        "source": "telegram",
    }


def _quality_from_height(height) -> str | None:
    try:
        h = int(height or 0)
    except (TypeError, ValueError):
        return None
    if h <= 0:
        return None
    for threshold, label in (
        (1800, "4K"),
        (1200, "1440p"),
        (900, "1080p"),
        (620, "720p"),
        (400, "480p"),
        (260, "360p"),
    ):
        if h >= threshold:
            return label
    return "240p"


def _is_zip_name(file_name) -> bool:
    if not file_name:
        return False
    low = str(file_name).lower().strip()
    return low.endswith(".zip") or bool(re.search(r"\.zip\.\d{2,3}$", low))


def harvest(message):
    """Step 0 (design §4): file name, current caption, real quality from
    the live Telegram message — never guesses a hardcoded fallback."""
    from .render import file_name_quality, caption_quality, analyse_part_marker

    row = message_to_row(message)
    if row is None:
        return None
    quality = (
        caption_quality(row.get("caption"))
        or file_name_quality(row.get("file_name"))
        or _quality_from_height(row.get("height"))
    )
    part = analyse_part_marker(row.get("file_name") or row.get("caption"))
    is_zip = _is_zip_name(row.get("file_name"))
    return {
        "row": row,
        "file_name": row.get("file_name"),
        "caption": row.get("caption") or "",
        "quality": quality,
        "quality_assumed": False,
        "part": part,
        "is_zip": is_zip,
    }


class ReadSurface:
    """Rows 1–8 + 10 against an injected userbot-shaped client."""

    def __init__(self, userbot_getter):
        self._get_userbot = userbot_getter

    def _client(self):
        client = self._get_userbot()
        if client is None:
            raise LookupError("userbot unavailable")
        return client

    async def fetch_post(self, channel_id, message_id):
        client = self._client()
        message = await client.get_messages(channel_id, int(message_id))
        if message is None or getattr(message, "empty", False):
            return None
        return message_to_row(message, channel_id)

    async def fetch_posts(self, channel_id, message_ids):
        client = self._client()
        ids = [int(i) for i in message_ids]
        messages = await client.get_messages(channel_id, ids)
        if not isinstance(messages, (list, tuple)):
            messages = [messages]
        by_id = {}
        for message in messages or []:
            if message is not None and not getattr(message, "empty", False):
                by_id[getattr(message, "id", None)] = message_to_row(message, channel_id)
        return [by_id.get(i) for i in ids]

    async def browse_posts(self, channel_id, mode="latest", limit=20,
                           cursor=None, from_id=None, to_id=None,
                           count=None, rng=None, direction=None):
        client = self._client()
        limit = max(1, min(int(limit or 20), 100))
        if mode == "random":
            return await self._random(client, channel_id,
                                      int(count or limit), rng or random)
        if mode == "range":
            # Design row 4: direction is the order the results are
            # presented in ("forward" = ascending ids, "backward" =
            # descending). Without it, the from_id->to_id order is
            # kept (the historical swap convention).
            if direction not in (None, "forward", "backward"):
                raise ValueError(f"unknown direction: {direction!r}")
            lo, hi = int(from_id), int(to_id)
            span = list(range(min(lo, hi), max(lo, hi) + 1))
            if direction == "forward":
                ids = span
            elif direction == "backward":
                ids = span[::-1]
            else:
                ids = span if lo <= hi else span[::-1]
            start = int(cursor) if cursor else 0
            page_ids = ids[start:start + limit]
            rows = [r for r in await self.fetch_posts(channel_id, page_ids) if r]
            nxt = start + limit
            return {"posts": rows,
                    "next_cursor": str(nxt) if nxt < len(ids) else None}
        if mode == "beginning":
            # Forward walk by id-windows (design row 3 fallback, named
            # in the design): ids only increase; empty ids skipped.
            # Cursor rules (Gate 6 M2 + Phase 8 fix, Proof 4d):
            # (a) rows TRUNCATED by limit -> cursor = last returned
            #     id + 1 (the M2 property: fetched-but-unreturned
            #     rows are re-fetched by the next page, never
            #     silently dropped);
            # (b) every fetched row returned (page not truncated) ->
            #     cursor = the probe position: the whole probed
            #     window is accounted for, so an all-empty window
            #     ADVANCES the walk past the gap instead of
            #     dead-ending it (live channels have huge id gaps:
            #     content at id 1, then nothing until ~3939);
            # (c) termination (next_cursor None) ONLY when the probe
            #     has passed the channel's newest id (known from a
            #     newest-first history probe) and every fetched row
            #     was returned — a probe that has not reached the
            #     newest id always yields a continuation cursor.
            start = int(cursor) if cursor else 1
            newest = None
            async for message in client.get_chat_history(
                    channel_id, limit=1):
                newest = getattr(message, "id", None)
            if newest is None or start > int(newest):
                return {"posts": [], "next_cursor": None}
            newest = int(newest)
            rows, probe = [], start
            while len(rows) < limit and probe < start + limit * 10:
                window = list(range(probe, probe + limit))
                fetched = await self.fetch_posts(channel_id, window)
                rows.extend(r for r in fetched if r)
                probe += limit
            truncated = len(rows) > limit
            rows = rows[:limit]
            if truncated:
                next_cursor = str(rows[-1]["message_id"] + 1)
            elif probe > newest:
                next_cursor = None  # probed past the newest post: done
            else:
                next_cursor = str(probe)
            return {"posts": rows, "next_cursor": next_cursor}
        # latest: newest-first history walk.
        offset_id = int(cursor) if cursor else 0
        rows = []
        async for message in client.get_chat_history(
                channel_id, limit=limit, offset_id=offset_id):
            rows.append(message_to_row(message, channel_id))
        next_cursor = str(rows[-1]["message_id"]) if len(rows) == limit and rows else None
        return {"posts": rows, "next_cursor": next_cursor}

    async def _random(self, client, channel_id, count, rng):
        # Message count via history probe: pyrofork exposes
        # get_chat_history_count on some builds; fall back to random
        # message ids (design row 5 fallback).
        total = None
        counter = getattr(client, "get_chat_history_count", None)
        if counter is not None:
            try:
                total = await counter(channel_id)
            except Exception:
                total = None
        rows, seen = [], set()
        if total:
            positions = rng.sample(range(1, int(total) + 1),
                                   min(count, int(total)))
            for pos in positions:
                async for message in client.get_chat_history(
                        channel_id, limit=1, offset=pos - 1):
                    row = message_to_row(message, channel_id)
                    if row and row["message_id"] not in seen:
                        seen.add(row["message_id"])
                        rows.append(row)
        else:
            # Fallback: probe the newest id, sample ids beneath it.
            newest = None
            async for message in client.get_chat_history(channel_id, limit=1):
                newest = getattr(message, "id", None)
            if newest:
                picks = rng.sample(range(1, int(newest) + 1),
                                   min(count * 3, int(newest)))
                fetched = await self.fetch_posts(channel_id, picks)
                rows = [r for r in fetched if r][:count]
        return {"posts": rows, "next_cursor": None, "sampling": True}

    async def search_posts(self, channel_id, query, limit=20, cursor=None):
        client = self._client()
        limit = max(1, min(int(limit or 20), 100))
        # Pyrofork's real SearchMessages.search_messages signature is
        # (chat_id, query="", offset=0, filter=..., limit=0,
        # from_user=None, thread_id=None) — there is NO offset_id
        # parameter (the Phase 6 staging TypeError). Its `offset` is
        # a sequential position in the result set, so the opaque
        # cursor for this row is a result offset, not a message id.
        offset = int(cursor) if cursor else 0
        rows = []
        async for message in client.search_messages(
                channel_id, query=query, limit=limit, offset=offset):
            rows.append(message_to_row(message, channel_id))
        next_cursor = str(offset + len(rows)) if len(rows) == limit and rows else None
        return {"posts": rows, "next_cursor": next_cursor}

    async def list_channels(self, channel_ids):
        client = self._client()
        out = []
        for channel_id in channel_ids or []:
            entry = {"channel_id": channel_id, "title": None,
                     "type": None, "members": None}
            try:
                chat = await client.get_chat(channel_id)
                entry.update({
                    "title": getattr(chat, "title", None),
                    "type": str(getattr(chat, "type", "") or "") or None,
                    "members": getattr(chat, "members_count", None)})
            except Exception:
                pass  # honest partial answer (design §3 degradation)
            out.append(entry)
        return out
