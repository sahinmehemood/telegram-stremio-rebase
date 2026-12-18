"""Local Storage Downloads & Home LAN Routing Core.

* Local storage: tracks full files downloaded via ``/download`` in MongoDB
  (``tracking.local_media_map``), writes safely via ``.part`` files inside
  ``local_dl_dir`` (default ``/sdcard/Download/dl-links``), enforces expiry &
  disk budget (default 20 GB / 3 days, respecting pinned files), and serves HTTP
  Range streams directly from disk with minimal RAM and zero Telegram traffic.
* LAN routing, batch playlists (.m3u), and Android player launchers live in
  focused sibling modules (``lan_routing``, ``playlists``, ``player_launchers``)
  and are re-exported here for backwards compatibility.
"""

from __future__ import annotations

import importlib.util
import logging
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiofiles

if "Backend.logger" in sys.modules or hasattr(sys.modules.get("Backend"), "__path__"):
    from Backend.logger import LOGGER
else:
    LOGGER = logging.getLogger(__name__)

if "Backend.helper.policy_utils" in sys.modules:
    _pu = sys.modules["Backend.helper.policy_utils"]
elif hasattr(sys.modules.get("Backend.helper"), "__path__"):
    from Backend.helper import policy_utils as _pu
else:
    _pu = sys.modules.get("_backend_helper_policy_utils")
    if _pu is None:
        _spec = importlib.util.spec_from_file_location(
            "_backend_helper_policy_utils",
            Path(__file__).resolve().with_name("policy_utils.py"),
        )
        _pu = importlib.util.module_from_spec(_spec)
        sys.modules["_backend_helper_policy_utils"] = _pu
        _spec.loader.exec_module(_pu)

_lan_routing = _pu.load_sibling("lan_routing", __file__)
_playlists = _pu.load_sibling("playlists", __file__)
_player_launchers = _pu.load_sibling("player_launchers", __file__)

# Re-export LAN routing helpers
LAN_MODES = _lan_routing.LAN_MODES
_TAILSCALE_NET = _lan_routing._TAILSCALE_NET
_is_lan_ipv4 = _lan_routing._is_lan_ipv4
detect_wifi_ip = _lan_routing.detect_wifi_ip
detect_lan_base_url = _lan_routing.detect_lan_base_url
resolve_stream_bases = _lan_routing.resolve_stream_bases
primary_stream_base_url = _lan_routing.primary_stream_base_url
resolve_request_base_url = _lan_routing.resolve_request_base_url

# Re-export playlist & episode ordering helpers
_MEMORY_PLAYLISTS = _playlists._MEMORY_PLAYLISTS
_MAX_MEMORY_PLAYLISTS = _playlists._MAX_MEMORY_PLAYLISTS
_SE_PATTERN = _playlists._SE_PATTERN
_EXPLICIT_EP_PATTERN = _playlists._EXPLICIT_EP_PATTERN
_NOISE_TOKENS_RE = _playlists._NOISE_TOKENS_RE
_BARE_EP_PATTERNS = _playlists._BARE_EP_PATTERNS
_strip_tech_noise = _playlists._strip_tech_noise
extract_episode_info = _playlists.extract_episode_info
natural_sort_key = _playlists.natural_sort_key
render_m3u = _playlists.render_m3u
_playlist_coll = _playlists._playlist_coll
save_playlist = _playlists.save_playlist
get_playlist = _playlists.get_playlist
update_playlist_messages = _playlists.update_playlist_messages
clear_playlists = _playlists.clear_playlists

# Re-export Android player launcher helpers
build_player_intent_uri = _player_launchers.build_player_intent_uri
build_mx_intent_uri = _player_launchers.build_mx_intent_uri
build_vlc_intent_uri = _player_launchers.build_vlc_intent_uri
_render_app_launcher_html = _player_launchers._render_app_launcher_html
render_mx_launcher_html = _player_launchers.render_mx_launcher_html
render_vlc_launcher_html = _player_launchers.render_vlc_launcher_html
_human_bytes = _player_launchers._human_bytes
_is_duplicate_caption = _player_launchers._is_duplicate_caption
render_batch_episodes_html = _player_launchers.render_batch_episodes_html

DEFAULT_LOCAL_DIR = "/sdcard/Download/dl-links"
DEFAULT_MAX_GB = 20
DEFAULT_EXPIRE_DAYS = 3

RANGES = {
    "local_dl_max_gb": (1, 500),
    "local_dl_expire_days": (0, 3650),
}

_GIB = 1024 * 1024 * 1024
_READ_CHUNK = 256 * 1024

_as_int = _pu.as_int


def _clamp_key(data: Dict[str, Any], key: str, default: int) -> int:
    return _pu.clamp_key(data, key, default, RANGES)


@dataclass(frozen=True)
class LocalPolicy:
    """Effective configuration for local phone storage downloads."""

    enabled: bool = True
    directory: str = DEFAULT_LOCAL_DIR
    max_gb: int = DEFAULT_MAX_GB
    expire_days: int = DEFAULT_EXPIRE_DAYS

    @property
    def max_bytes(self) -> int:
        return self.max_gb * _GIB


def build_local_policy(data: Optional[Dict[str, Any]] = None) -> LocalPolicy:
    """Resolve a clamped ``LocalPolicy`` from raw settings data."""
    data = data or {}
    raw_dir = str(data.get("local_dl_dir") or "").strip() or DEFAULT_LOCAL_DIR
    return LocalPolicy(
        enabled=bool(data.get("local_dl_enabled", True)),
        directory=raw_dir,
        max_gb=_clamp_key(data, "local_dl_max_gb", DEFAULT_MAX_GB),
        expire_days=_clamp_key(data, "local_dl_expire_days", DEFAULT_EXPIRE_DAYS),
    )


# ── MongoDB collection & filename helpers ────────────────────────────────────

def _coll():
    try:
        from Backend import db

        tracking = (getattr(db, "dbs", None) or {}).get("tracking")
        return tracking["local_media_map"] if tracking is not None else None
    except Exception:
        return None


def make_key(chat_id: int, msg_id: int) -> str:
    return f"{int(chat_id)}:{int(msg_id)}"


def _truncate_utf8(text: str, max_bytes: int) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", "ignore")


def safe_filename(name: str, fallback: str = "media.mkv") -> str:
    """Sanitize a filename and keep UTF-8 byte length safely below NAME_MAX."""
    raw = os.path.basename(str(name or "").replace("\\", "/").replace("\x00", "")).strip()
    raw = re.sub(r'[<>:"|?*]+', "_", raw).strip(". ")
    if not raw:
        raw = fallback
    # Cap well under 255-byte Android/Linux NAME_MAX so _{suffix}.part never overflows
    if len(raw.encode("utf-8")) > 190:
        stem, ext = os.path.splitext(raw)
        if len(ext.encode("utf-8")) > 32:
            ext = _truncate_utf8(ext, 32)
        budget = max(16, 190 - len(ext.encode("utf-8")))
        raw = _truncate_utf8(stem, budget) + ext
    return raw or fallback


def allocate_file_path(directory: str, name: str, key: str) -> str:
    """Create ``directory`` if needed and pick a non-colliding file path."""
    os.makedirs(directory, exist_ok=True)
    clean = safe_filename(name)
    candidate = os.path.join(directory, clean)
    if not os.path.exists(candidate) and not os.path.exists(candidate + ".part"):
        return candidate
    stem, ext = os.path.splitext(clean)
    suffix = re.sub(r"[^A-Za-z0-9_-]", "_", key)[-12:]
    return os.path.join(directory, f"{stem}_{suffix}{ext}")


async def get_doc(key: str) -> Optional[dict]:
    coll = _coll()
    if coll is None or not key:
        return None
    try:
        return await coll.find_one({"_id": key})
    except Exception:
        return None


async def find_ready_by_unique_id(file_unique_id: str) -> Optional[dict]:
    coll = _coll()
    if coll is None or not file_unique_id:
        return None
    try:
        doc = await coll.find_one({"file_unique_id": file_unique_id, "status": "ready"})
        if doc and _verify_disk_doc(doc):
            return doc
    except Exception:
        pass
    return None


async def find_ready_by_name_size(name: str, size: int) -> Optional[dict]:
    coll = _coll()
    if coll is None or not name or int(size or 0) <= 0:
        return None
    try:
        doc = await coll.find_one({"name": str(name), "size": int(size), "status": "ready"})
        if doc and _verify_disk_doc(doc):
            return doc
    except Exception:
        pass
    return None


async def find_ready_any(
    *,
    chat_id: int = 0,
    msg_id: int = 0,
    unique_id: Optional[str] = None,
    name: str = "",
    size: int = 0,
) -> Optional[dict]:
    """Check (chat_id, msg_id), then file_unique_id, then (name, size) against verified disk files."""
    if chat_id and msg_id:
        doc = await get_ready_file(chat_id, msg_id)
        if doc is not None:
            return doc
    if unique_id:
        doc = await find_ready_by_unique_id(unique_id)
        if doc is not None:
            return doc
    if name and int(size or 0) > 0:
        doc = await find_ready_by_name_size(name, int(size))
        if doc is not None:
            return doc
    return None


def _verify_disk_doc(doc: dict) -> bool:
    if doc.get("status") != "ready":
        return False
    path = doc.get("file_path") or ""
    if not path or not os.path.isfile(path):
        return False
    expected = int(doc.get("size") or 0)
    try:
        actual = os.path.getsize(path)
    except OSError:
        return False
    if expected > 0 and actual != expected:
        return False
    return actual > 0


async def get_ready_file(chat_id: int, msg_id: int) -> Optional[dict]:
    key = make_key(chat_id, msg_id)
    doc = await get_doc(key)
    if doc is None:
        coll = _coll()
        if coll is not None:
            try:
                doc = await coll.find_one({"source_key": key, "status": "ready"})
            except Exception:
                doc = None
    if doc is None:
        return None
    if _verify_disk_doc(doc):
        return doc
    if doc.get("status") == "ready":
        # File vanished or truncated externally on disk -> drop stale mapping seamlessly
        coll = _coll()
        if coll is not None:
            try:
                await coll.delete_one({"_id": doc.get("_id") or key})
            except Exception:
                pass
    return None


async def upsert_doc(key: str, fields: dict, insert_only: Optional[dict] = None) -> None:
    coll = _coll()
    if coll is None:
        return
    try:
        update: Dict[str, Any] = {"$set": fields}
        if insert_only:
            update["$setOnInsert"] = insert_only
        await coll.update_one({"_id": key}, update, upsert=True)
    except Exception as exc:
        LOGGER.warning(f"[LOCAL] upsert failed for {key}: {exc}")


async def touch_played(key: str) -> None:
    coll = _coll()
    if coll is None:
        return
    try:
        await coll.update_one({"_id": key}, {"$set": {"last_played_at": time.time()}})
    except Exception:
        pass


async def list_local_files(limit: int = 200) -> List[dict]:
    coll = _coll()
    if coll is None:
        return []
    docs: List[dict] = []
    stale_keys: List[str] = []
    now = time.time()
    try:
        async for doc in coll.find({}):
            status = doc.get("status")
            if status == "ready" and not _verify_disk_doc(doc):
                if doc.get("_id"):
                    stale_keys.append(doc["_id"])
                continue
            if status in ("downloading", "paused"):
                started = float(doc.get("queued_at") or 0)
                if started and (now - started) > 6 * 3600 and not os.path.isfile((doc.get("file_path") or "") + ".part"):
                    if doc.get("_id"):
                        stale_keys.append(doc["_id"])
                    continue
            docs.append(doc)
    except Exception:
        return []

    for sk in stale_keys:
        try:
            await coll.delete_one({"_id": sk})
        except Exception:
            pass

    docs.sort(key=lambda d: float(d.get("downloaded_at") or d.get("queued_at") or 0), reverse=True)
    return docs[:limit] if limit > 0 else docs


async def set_pinned(key: str, pinned: bool) -> Optional[dict]:
    coll = _coll()
    if coll is None:
        return None
    doc = await get_doc(key)
    if doc is None:
        return None
    try:
        await coll.update_one({"_id": key}, {"$set": {"pinned": bool(pinned)}})
        doc["pinned"] = bool(pinned)
        return doc
    except Exception:
        return None


def _remove_file_quiet(path: Optional[str]) -> None:
    if not path:
        return
    for candidate in (path, path + ".part"):
        try:
            if os.path.isfile(candidate):
                os.remove(candidate)
        except OSError:
            pass


async def delete_local_file(key: str) -> bool:
    doc = await get_doc(key)
    coll = _coll()
    if doc:
        _remove_file_quiet(doc.get("file_path"))
    if coll is not None:
        try:
            res = await coll.delete_one({"_id": key})
            return bool(doc or getattr(res, "deleted_count", 0))
        except Exception:
            return False
    return bool(doc)


async def prune_expired_and_over_budget(policy: LocalPolicy, reserve_bytes: int = 0) -> Tuple[int, int]:
    """Delete expired (>expire_days) unpinned files first, then oldest unpinned until <= budget."""
    docs = await list_local_files(limit=0)
    ready = [d for d in docs if d.get("status") == "ready"]
    now = time.time()
    deleted_expired = 0
    deleted_budget = 0

    if policy.expire_days > 0:
        cutoff = now - policy.expire_days * 86400
        remaining_ready = []
        for d in ready:
            if not d.get("pinned") and float(d.get("downloaded_at") or 0) < cutoff:
                if await delete_local_file(d["_id"]):
                    deleted_expired += 1
            else:
                remaining_ready.append(d)
        ready = remaining_ready

    total_bytes = sum(int(d.get("size") or 0) for d in ready)
    limit = policy.max_bytes
    if total_bytes + max(0, int(reserve_bytes)) > limit:
        unpinned = [d for d in ready if not d.get("pinned")]
        unpinned.sort(key=lambda d: float(d.get("last_played_at") or d.get("downloaded_at") or 0))
        for d in unpinned:
            if total_bytes + max(0, int(reserve_bytes)) <= limit:
                break
            sz = int(d.get("size") or 0)
            if await delete_local_file(d["_id"]):
                deleted_budget += 1
                total_bytes = max(0, total_bytes - sz)

    if deleted_expired or deleted_budget:
        LOGGER.info(f"[LOCAL] pruned {deleted_expired} expired, {deleted_budget} over-budget file(s)")
    return deleted_expired, deleted_budget


# ── Non-blocking disk HTTP range streaming ────────────────────────────────────

async def iter_local_file(file_path: str, start: int, end: int, chunk_size: int = _READ_CHUNK):
    """Yield exact [start, end] byte range from disk cleanly with minimal RAM."""
    remaining = max(0, (int(end) - int(start)) + 1)
    if remaining <= 0:
        return
    async with aiofiles.open(file_path, "rb") as fh:
        await fh.seek(int(start))
        while remaining > 0:
            to_read = min(chunk_size, remaining)
            data = await fh.read(to_read)
            if not data:
                break
            remaining -= len(data)
            yield data
