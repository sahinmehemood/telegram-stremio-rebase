"""Batch playlists (.m3u), natural episode ordering, and playlist persistence."""

from __future__ import annotations

import logging
import re
import secrets
import sys
import time
from typing import Dict, List, Optional, Tuple

if "Backend.logger" in sys.modules or hasattr(sys.modules.get("Backend"), "__path__"):
    from Backend.logger import LOGGER
else:
    LOGGER = logging.getLogger(__name__)

_MEMORY_PLAYLISTS: Dict[str, dict] = {}
_MAX_MEMORY_PLAYLISTS = 256
_SE_PATTERN = re.compile(r"[Ss](\d{1,2})[ ._-]*[Ee](\d{1,4})\b")
_EXPLICIT_EP_PATTERN = re.compile(
    r"(?:^|[\W_])(?:[Ee][Pp](?:isode)?\.?\s*|#[ ]*|[Ee])(\d{1,4})(?=\D|$)"
)
_NOISE_TOKENS_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:480|720|1080|1440|2160|[48]k)(?![A-Za-z0-9])|"
    r"(?<![A-Za-z0-9])(?:480|720|1080|1440|2160)p(?![A-Za-z0-9])|"
    r"(?<![A-Za-z0-9])(?:x264|x265|h\.?264|h\.?265|av1|hevc|avc|aac|ac3|eac3|dts|ddp?\d(?:\.\d)?|"
    r"8bit|10bit|12bit|\d{2,3}fps|v\d+)(?![A-Za-z0-9])|"
    r"(?<![A-Za-z0-9])(?:19\d{2}|20\d{2})(?:[-./]\d{1,2}(?:[-./]\d{1,2})?)?(?![A-Za-z0-9])|"
    r"[\[(][0-9a-fA-F]{6,8}[\])]|"
    r"(?<![A-Za-z0-9])\d+(?:\.\d+)?\s*(?:gb|mb|kb|gib|mib|kib)(?![A-Za-z0-9])",
    re.IGNORECASE,
)
_BARE_EP_PATTERNS = (
    re.compile(r"(?:\s-\s|_)(\d{1,4})(?:v\d+)?(?=\s|\[|\(|_|\.|$)"),
    re.compile(r"^\s*[\[(]?(\d{1,3})[\])]?[ ._-]+"),
    re.compile(r"[\[(](\d{1,3})[\])]"),
)


def _strip_tech_noise(text: str) -> str:
    cleaned = _NOISE_TOKENS_RE.sub(" ", str(text or ""))
    # Drop file extension suffix so ".mp4" / ".mkv" doesn't interfere
    return re.sub(r"\.[a-z0-9]{2,4}$", "", cleaned, flags=re.IGNORECASE)


def extract_episode_info(name: str, caption: str = "") -> Tuple[Optional[int], Optional[int], str]:
    """Detect (season, episode, display_label) from filename and optional Telegram caption."""
    sources = [str(name or "").strip(), str(caption or "").strip()]
    for src in sources:
        if not src:
            continue
        m = _SE_PATTERN.search(src)
        if m:
            s_num, e_num = int(m.group(1)), int(m.group(2))
            return s_num, e_num, f"S{s_num:02d}E{e_num:02d}"
    for src in sources:
        if not src:
            continue
        cleaned = _strip_tech_noise(src)
        m = _EXPLICIT_EP_PATTERN.search(cleaned)
        if m:
            e_num = int(m.group(1))
            if 0 < e_num <= 1900:
                return 1, e_num, f"Ep {e_num:02d}"
    for src in sources:
        if not src:
            continue
        cleaned = _strip_tech_noise(src)
        for pat in _BARE_EP_PATTERNS:
            m = pat.search(cleaned)
            if m:
                e_num = int(m.group(1))
                if 0 < e_num <= 1900:
                    return 1, e_num, f"Ep {e_num:02d}"
    return None, None, ""


def natural_sort_key(name: str, msg_id: int = 0, caption: str = "") -> Tuple[int, int, int, int, str]:
    """Order files naturally by S/E number (filename + caption), falling back to msg_id."""
    text = str(name or "")
    s_num, e_num, _lbl = extract_episode_info(text, caption)
    if e_num is not None:
        return (0, int(s_num or 1), int(e_num), int(msg_id or 0), text.lower())
    return (1, 0, int(msg_id or 0), 0, text.lower())


def render_m3u(entries: List[Tuple[str, str]]) -> str:
    """Standard UTF-8 CRLF #EXTM3U playlist cleanly accepted by MX Player Pro."""
    lines = ["#EXTM3U"]
    for name, link in entries:
        safe = " ".join(str(name).replace(",", " ").splitlines()).strip() or "file"
        lines.append(f"#EXTINF:-1,{safe}")
        lines.append(str(link).strip())
    return "\r\n".join(lines) + "\r\n"


def _playlist_coll():
    try:
        from Backend import db

        tracking = (getattr(db, "dbs", None) or {}).get("tracking")
        return tracking["dl_playlists"] if tracking is not None else None
    except Exception:
        return None


async def save_playlist(entries: List[dict], ttl_days: int = 7) -> str:
    """Persist a batch playlist snapshot in tracking.dl_playlists (+ memory fallback)."""
    batch_id = secrets.token_urlsafe(8).replace("-", "").replace("_", "")[:10] or secrets.token_hex(5)
    now = time.time()
    doc = {
        "_id": batch_id,
        "entries": list(entries),
        "created_at": now,
    }
    _MEMORY_PLAYLISTS[batch_id] = doc
    if len(_MEMORY_PLAYLISTS) > _MAX_MEMORY_PLAYLISTS:
        oldest = sorted(_MEMORY_PLAYLISTS.items(), key=lambda kv: kv[1].get("created_at", 0))
        for k, _v in oldest[: len(_MEMORY_PLAYLISTS) - _MAX_MEMORY_PLAYLISTS]:
            _MEMORY_PLAYLISTS.pop(k, None)

    coll = _playlist_coll()
    if coll is not None:
        try:
            await coll.update_one({"_id": batch_id}, {"$set": doc}, upsert=True)
            if ttl_days > 0:
                cutoff = now - ttl_days * 86400
                if hasattr(coll, "delete_many"):
                    await coll.delete_many({"created_at": {"$lt": cutoff}})
        except Exception as exc:
            LOGGER.debug(f"[PLAYLIST] save_playlist failed: {exc}")
    return batch_id


async def get_playlist(batch_id: str) -> Optional[dict]:
    """Fetch a persisted batch playlist from MongoDB or the in-memory fallback."""
    if not batch_id:
        return None
    coll = _playlist_coll()
    if coll is not None:
        try:
            doc = await coll.find_one({"_id": batch_id})
            if doc is not None:
                return doc
        except Exception:
            pass
    return _MEMORY_PLAYLISTS.get(batch_id)


async def update_playlist_messages(batch_id: str, chat_id: int, msg_ids: List[int]) -> None:
    """Persist Telegram chunk message IDs for a batch so route toggles update every chunk."""
    if not batch_id:
        return
    clean_ids = [int(m) for m in (msg_ids or []) if int(m or 0) > 0]
    mem = _MEMORY_PLAYLISTS.get(batch_id)
    if mem is not None:
        mem["msg_chat_id"] = int(chat_id or 0)
        mem["msg_ids"] = clean_ids
    coll = _playlist_coll()
    if coll is not None:
        try:
            await coll.update_one(
                {"_id": batch_id},
                {"$set": {"msg_chat_id": int(chat_id or 0), "msg_ids": clean_ids}},
            )
        except Exception as exc:
            LOGGER.debug(f"[PLAYLIST] update_playlist_messages failed: {exc}")


async def clear_playlists() -> int:
    """Clear all cached in-memory and MongoDB batch playlists."""
    count = len(_MEMORY_PLAYLISTS)
    _MEMORY_PLAYLISTS.clear()
    coll = _playlist_coll()
    if coll is not None:
        try:
            if hasattr(coll, "delete_many"):
                res = await coll.delete_many({})
                return int(getattr(res, "deleted_count", count))
        except Exception:
            pass
    return count
