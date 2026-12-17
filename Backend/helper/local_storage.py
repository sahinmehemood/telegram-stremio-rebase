"""Local Storage Downloads & Home LAN Routing Core.

* LAN routing: ``resolve_stream_bases(settings)`` switches /dl links and Stremio
  streams seamlessly between Tailscale (``tailnet``), home Wi-Fi (``lan``), or
  side-by-side (``both``).
* Local storage: tracks full files downloaded via ``/download`` in MongoDB
  (``tracking.local_media_map``), writes safely via ``.part`` files inside
  ``local_dl_dir`` (default ``/sdcard/Download/dl-links``), enforces expiry &
  disk budget (default 20 GB / 3 days, respecting pinned files), and serves HTTP
  Range streams directly from disk with minimal RAM and zero Telegram traffic.
"""

from __future__ import annotations

import asyncio
import ipaddress
import os
import re
import socket
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import aiofiles

from Backend.logger import LOGGER

DEFAULT_LOCAL_DIR = "/sdcard/Download/dl-links"
DEFAULT_MAX_GB = 20
DEFAULT_EXPIRE_DAYS = 3
LAN_MODES = ("tailnet", "lan", "both")

RANGES = {
    "local_dl_max_gb": (1, 500),
    "local_dl_expire_days": (0, 3650),
}

_GIB = 1024 * 1024 * 1024
_READ_CHUNK = 256 * 1024
_TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")


def _as_int(value: Any, default: int) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return default
    return default


def _clamp_key(data: Dict[str, Any], key: str, default: int) -> int:
    lo, hi = RANGES[key]
    return max(lo, min(hi, _as_int(data.get(key), default)))


@dataclass(frozen=True)
class LocalPolicy:
    enabled: bool = True
    directory: str = DEFAULT_LOCAL_DIR
    max_gb: int = DEFAULT_MAX_GB
    expire_days: int = DEFAULT_EXPIRE_DAYS

    @property
    def max_bytes(self) -> int:
        return self.max_gb * _GIB


def build_local_policy(data: Optional[Dict[str, Any]] = None) -> LocalPolicy:
    data = data or {}
    raw_dir = str(data.get("local_dl_dir") or "").strip() or DEFAULT_LOCAL_DIR
    return LocalPolicy(
        enabled=bool(data.get("local_dl_enabled", True)),
        directory=raw_dir,
        max_gb=_clamp_key(data, "local_dl_max_gb", DEFAULT_MAX_GB),
        expire_days=_clamp_key(data, "local_dl_expire_days", DEFAULT_EXPIRE_DAYS),
    )


# ── Wi-Fi LAN IP detection & URL resolution ──────────────────────────────────

def _is_lan_ipv4(ip_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    return (
        ip.version == 4
        and not ip.is_loopback
        and not ip.is_link_local
        and ip not in _TAILSCALE_NET
        and ip.is_private
    )


def detect_wifi_ip() -> Optional[str]:
    """Best-effort private LAN IPv4 (ignores loopback and Tailscale 100.64/10)."""
    # 1) Try psutil if present
    try:
        import psutil
        addrs = psutil.net_if_addrs()
        preferred = []
        fallback = []
        for ifname, items in addrs.items():
            low = ifname.lower()
            if "tun" in low or "tailscale" in low or "lo" == low:
                continue
            for item in items:
                if item.family == socket.AF_INET and _is_lan_ipv4(item.address):
                    target = preferred if ("wlan" in low or "wifi" in low or "eth" in low or "en" in low) else fallback
                    target.append(item.address)
        if preferred:
            return preferred[0]
        if fallback:
            return fallback[0]
    except Exception:
        pass

    # 2) Fallback: `ip -4 addr` (works cleanly in Termux without root)
    try:
        out = subprocess.check_output(["ip", "-4", "-o", "addr", "show"], text=True, timeout=3)
        for line in out.splitlines():
            m = re.search(r"^\d+:\s+(\S+)\s+inet\s+(\d+\.\d+\.\d+\.\d+)/", line)
            if not m:
                continue
            ifname, addr = m.group(1).lower(), m.group(2)
            if "tun" in ifname or "tailscale" in ifname or ifname == "lo":
                continue
            if _is_lan_ipv4(addr):
                return addr
    except Exception:
        pass

    # 3) Last resort UDP connect trick
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("192.168.1.1", 80))
            ip = s.getsockname()[0]
            if _is_lan_ipv4(ip):
                return ip
    except Exception:
        pass
    return None


def detect_lan_base_url(current_base_url: str = "") -> Optional[str]:
    ip = detect_wifi_ip()
    if not ip:
        return None
    port = 8000
    if current_base_url:
        try:
            parsed = urlparse(current_base_url if "://" in current_base_url else f"http://{current_base_url}")
            if parsed.port:
                port = parsed.port
        except Exception:
            pass
    return f"http://{ip}:{port}"


def resolve_stream_bases(settings: Any, *, force_lan: bool = False) -> List[Tuple[str, str]]:
    """Return ordered list of ``(label, base_url)`` pairs for stream/DL URL generation."""
    tail_url = str(getattr(settings, "base_url", "") or "").rstrip("/")
    lan_url = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    mode = str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
    if mode not in LAN_MODES:
        mode = "tailnet"

    if force_lan and lan_url:
        return [("LAN", lan_url)]
    if mode == "lan" and lan_url:
        return [("LAN", lan_url)]
    if mode == "both" and lan_url:
        if tail_url and lan_url != tail_url:
            return [("LAN", lan_url), ("Tailnet", tail_url)]
        return [("LAN", lan_url)]
    return [("", tail_url)]


def primary_stream_base_url(settings: Any) -> str:
    """Single active base URL for artwork/subtitles (respects ``lan`` mode; keeps ``tailnet`` in ``both``)."""
    mode = str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
    tail_url = str(getattr(settings, "base_url", "") or "").rstrip("/")
    lan_url = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    if mode == "lan" and lan_url:
        return lan_url
    return tail_url or lan_url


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
            if status == "downloading":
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
