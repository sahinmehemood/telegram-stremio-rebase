"""Local Storage /download & Home LAN /lan bot plugin.

* ``/download`` (reply to file): downloads the full media file onto local phone
  storage (default ``/sdcard/Download/dl-links``), maps it in MongoDB
  (``tracking.local_media_map``), and lets ``media_streamer`` serve HTTP Range
  requests directly from disk with zero Telegram network and <2 MB RAM.
* ``/download status|list|pin|unpin|cancel|clear`` & ``/downloads`` alias.
* ``/lan [on|off|both|detect|<url>]`` switches both ``/dl`` and Stremio streams
  between Tailnet, Home Wi-Fi LAN, or Both side-by-side.
"""

from __future__ import annotations

import asyncio
import math
import os
import time
from collections import deque
from dataclasses import dataclass
from html import escape
from typing import Dict, List, Optional
from urllib.parse import quote, urlparse

import aiofiles
from pyrogram import Client, enums, filters
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

import Backend.pyrofork.bot as botmod
from Backend import db
from Backend.helper import local_storage as ls
from Backend.helper import prewarm as pw
from Backend.helper.custom_dl import ACTIVE_STREAMS
from Backend.helper.encrypt import encode_string
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER

_DL_CHUNK_BYTES = 1024 * 1024  # 1 MiB Telegram MTProto chunk size


@dataclass
class DownloadItem:
    key: str
    chat_id: int
    msg_id: int
    size: int
    name: str
    mime_type: str
    file_unique_id: Optional[str]
    use_userbot: bool
    token: str
    encoded: str
    reply_chat_id: int
    reply_msg_id: int
    dl_id: Optional[int] = None
    source_key: Optional[str] = None
    status_message: Optional[Message] = None
    on_ready_edit: Optional[tuple] = None  # (msg_obj, markup_builder_args)
    silent: bool = False
    job_id: str = ""


_queue: deque[DownloadItem] = deque()
_queued_keys: set[str] = set()
_worker_task: Optional[asyncio.Task] = None
_active_task: Optional[asyncio.Task] = None
_current: Optional[Dict] = None
_cancel_keys: set[str] = set()
_SAVE_JOBS: Dict[str, Dict] = {}
_MAX_SAVE_JOBS = 128
_save_generation = 0
_MSG_LIVE: Dict[tuple[int, int], Dict[str, Any]] = {}
_MAX_MSG_LIVE = 256


def _msg_live_key(msg: Optional[Message]) -> Optional[tuple[int, int]]:
    if msg is None:
        return None
    chat = getattr(msg, "chat", None)
    cid = getattr(chat, "id", None) if chat is not None else None
    mid = getattr(msg, "id", None)
    if cid is None or mid is None:
        return None
    return (int(cid), int(mid))


def _remember_msg_live(msg: Optional[Message], **updates) -> None:
    k = _msg_live_key(msg)
    if k is None:
        return
    entry = _MSG_LIVE.setdefault(k, {})
    for uk, uv in updates.items():
        if uv is not None:
            entry[uk] = uv
    while len(_MSG_LIVE) > _MAX_MSG_LIVE:
        _MSG_LIVE.pop(next(iter(_MSG_LIVE)), None)


def _live_msg_route(msg: Optional[Message]) -> str:
    k = _msg_live_key(msg)
    live = _MSG_LIVE.get(k, {}).get("route", "") if k is not None else ""
    return live or _current_msg_route(msg)


def _live_msg_states(msg: Optional[Message]) -> tuple[bool, str, str]:
    saved, warm_label, save_label = _current_msg_states(msg)
    k = _msg_live_key(msg)
    ov = _MSG_LIVE.get(k) if k is not None else None
    if ov:
        if "saved" in ov:
            saved = bool(ov["saved"])
        if "warm_label" in ov:
            warm_label = str(ov["warm_label"] or "")
        if "save_label" in ov:
            save_label = str(ov["save_label"] or "")
    return saved, warm_label, save_label


def _is_not_modified_error(exc: Exception) -> bool:
    return "MESSAGE_NOT_MODIFIED" in str(exc).upper()


def _is_button_url_error(exc: Exception) -> bool:
    msg = str(exc).upper()
    return any(tok in msg for tok in ("BUTTON_URL_INVALID", "URL_INVALID", "REPLY_MARKUP_INVALID", "WEBMARKUP"))


async def _edit_msg_saved_state(
    msg: Optional[Message],
    chat_id: int,
    msg_id: int,
    *,
    pinned: bool,
    active_route: str,
    token: str,
    encoded: str,
    name: str,
    size: int,
) -> None:
    if msg is None:
        return
    from Backend.pyrofork.plugins.dl_link import human_size
    links = _links_for_route(token, encoded, name, route=active_route)
    saved_text = (
        f"<blockquote expandable>💾 <b>Saved to storage</b> · <b>{escape(name)}</b> · <b>{human_size(size)}</b>\n\n"
        f"{_format_links_html(links)}</blockquote>\n\n"
        "<i>Streaming from disk · zero Telegram fetch</i>"
    )
    saved_mk = build_saved_dl_markup(
        chat_id, msg_id, pinned=pinned, active_route=active_route,
        token=token, encoded=encoded, name=name,
    )
    _remember_msg_live(msg, saved=True, save_label="✓Done", route=active_route or None)
    try:
        await msg.edit_text(
            saved_text, parse_mode=enums.ParseMode.HTML,
            disable_web_page_preview=True, reply_markup=saved_mk,
        )
    except Exception as exc:
        if _is_not_modified_error(exc):
            return
        try:
            await msg.edit_reply_markup(saved_mk)
        except Exception:
            pass


def register_save_job(job_id: str, total: int, on_progress=None) -> Dict:
    while len(_SAVE_JOBS) >= _MAX_SAVE_JOBS:
        oldest = next(iter(_SAVE_JOBS))
        _SAVE_JOBS.pop(oldest, None)
    job = {
        "job_id": job_id,
        "gen": _save_generation,
        "total": max(1, int(total or 1)),
        "done": 0,
        "errors": 0,
        "pct": 0,
        "written": 0,
        "total_size": 0,
        "speed_mbs": 0.0,
        "active_name": "",
        "state": "saving",
        "last_edit_ts": 0.0,
        "on_progress": on_progress,
    }
    _SAVE_JOBS[job_id] = job
    return job


def finalize_save_job_total(job_id: str, queued_total: int) -> None:
    if queued_total <= 0:
        _SAVE_JOBS.pop(job_id, None)
        return
    job = _SAVE_JOBS.get(job_id)
    if job is not None:
        job["total"] = int(queued_total)


def get_save_job_toast(job_id: str) -> Optional[str]:
    job = _SAVE_JOBS.get(job_id)
    if not job or job.get("gen") != _save_generation:
        return None
    if job.get("state") == "ready":
        if job["total"] > 1:
            return f"💾 Saved {job['done']}/{job['total']} file(s) to storage"
        return "💾 Saved to phone storage"
    if job.get("state") == "failed":
        return "⚠️ Save failed — tap Save again to retry"
    if job.get("state") == "cancelled":
        return "🛑 Save cancelled — tap Save again to retry"
    if job.get("state") == "partial":
        ok_n = max(0, int(job["done"]) - int(job.get("errors", 0)))
        return f"⚠️ Saved {ok_n}/{job['total']} ({job.get('errors', 0)} failed)"
    if job.get("state") == "saving":
        if job["total"] > 1:
            cur_part = f" · {job['active_name'][:24]} {job['pct']}% ({job['speed_mbs']:.1f} MB/s)" if job.get("active_name") else ""
            return f"💾 Saving {job['done']}/{job['total']}{cur_part}"
        if job.get("total_size"):
            mb_d = job["written"] / (1024 * 1024)
            mb_t = job["total_size"] / (1024 * 1024)
            return f"💾 Saving {job['pct']}% · {mb_d:.0f}/{mb_t:.0f} MB ({job['speed_mbs']:.1f} MB/s)"
        return "⏳ Queued for download…"
    return None


async def _advance_save_job(
    item: DownloadItem,
    *,
    written: int = 0,
    total_size: int = 0,
    speed_mbs: float = 0.0,
    done: bool = False,
    error: bool = False,
    cancelled: bool = False,
) -> None:
    jid = getattr(item, "job_id", "") or ""
    if not jid:
        return
    job = _SAVE_JOBS.get(jid)
    if not job or job.get("gen") != _save_generation:
        return
    job["active_name"] = item.name or ""
    job["written"] = int(written or 0)
    job["total_size"] = int(total_size or item.size or 0)
    job["speed_mbs"] = float(speed_mbs or 0.0)
    if done and not error and not cancelled:
        job["pct"] = 100
    elif total_size and not error and not cancelled:
        job["pct"] = int(min(100, round(100.0 * written / total_size)))
    elif not error and not cancelled:
        job["pct"] = 0
    if done or error or cancelled:
        job["done"] = min(job["total"], job["done"] + 1)
        if error or cancelled:
            job["errors"] = job.get("errors", 0) + 1
        if job["done"] >= job["total"]:
            errs = int(job.get("errors", 0))
            if errs == 0:
                job["state"] = "ready"
                job["pct"] = 100
            elif cancelled and errs >= job["total"]:
                job["state"] = "cancelled"
            elif errs >= job["total"]:
                job["state"] = "failed"
            else:
                job["state"] = "partial"
    now = time.time()
    finished = job["state"] in ("ready", "failed", "cancelled", "partial")
    if not finished and not done and not error and not cancelled and (now - job["last_edit_ts"]) < 4.2:
        return
    job["last_edit_ts"] = now
    cb = job.get("on_progress")
    if cb is not None:
        try:
            await cb(dict(job))
        except Exception:
            pass


def _policy() -> ls.LocalPolicy:
    return ls.build_local_policy(SettingsManager.current().to_dict())


def _real_stream_active() -> bool:
    for info in ACTIVE_STREAMS.values():
        if info.get("status") == "active" and not (info.get("meta") or {}).get("prewarm"):
            return True
    return False


def _build_links_for_item(token: str, encoded: str, name: str, *, force_lan: bool = False) -> List[tuple[str, str]]:
    from Backend.pyrofork.plugins.dl_link import build_link

    settings = SettingsManager.current()
    bases = ls.resolve_stream_bases(settings, force_lan=force_lan)
    return [(label, build_link(base, token, encoded, name)) for label, base in bases if base]


def _valid_tg_button_url(url: str) -> bool:
    if not url or not url.startswith(("http://", "https://")):
        return False
    host = (urlparse(url).hostname or "").strip().lower()
    if not host or host in ("localhost", "127.0.0.1", "0.0.0.0", "::1"):
        return False
    return True


def _pick_route_base(active_route: str = "") -> tuple[str, str]:
    """Return (base_url, route_qs) matching the message's active route."""
    settings = SettingsManager.current()
    tail_url = str(getattr(settings, "base_url", "") or "").rstrip("/")
    lan_url = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    mode = active_route or str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
    if mode == "lan" and lan_url:
        return lan_url, "lan"
    if mode == "tailnet" and tail_url:
        return tail_url, "tailnet"
    if mode == "both" and lan_url and not tail_url:
        return lan_url, "lan"
    return (tail_url or lan_url), ""


def _single_launcher_url(token: str, encoded: str, name: str, kind: str, active_route: str = "") -> Optional[str]:
    if not token or not encoded:
        return None
    base, qs_rt = _pick_route_base(active_route)
    if not base:
        return None
    qs = f"?route={qs_rt}" if qs_rt else ""
    url = f"{base}/dl/{token}/{kind}/{encoded}/{quote(str(name or 'video.mkv'), safe='')}{qs}"
    return url if _valid_tg_button_url(url) else None


def _mx_pro_url(token: str, encoded: str, name: str, active_route: str = "") -> Optional[str]:
    return _single_launcher_url(token, encoded, name, "mx", active_route)


def _vlc_single_url(token: str, encoded: str, name: str, active_route: str = "") -> Optional[str]:
    return _single_launcher_url(token, encoded, name, "vlc", active_route)


def _batch_launcher_url(token: str, batch_id: str, kind: str, active_route: str = "") -> Optional[str]:
    if not token or not batch_id:
        return None
    base, qs_rt = _pick_route_base(active_route)
    if not base:
        return None
    qs = f"?route={qs_rt}" if qs_rt else ""
    url = f"{base}/dl/{token}/{kind}/{batch_id}{qs}"
    return url if _valid_tg_button_url(url) else None


def _mx_playlist_url(token: str, batch_id: str, active_route: str = "") -> Optional[str]:
    return _batch_launcher_url(token, batch_id, "mx-playlist", active_route)


def _vlc_playlist_url(token: str, batch_id: str, active_route: str = "") -> Optional[str]:
    return _batch_launcher_url(token, batch_id, "vlc-playlist", active_route)


def _current_msg_states(msg: Optional[Message]) -> tuple[bool, str, str]:
    """Read (saved, warm_label, save_label) from an existing single or batch inline keyboard."""
    rm = getattr(msg, "reply_markup", None) if msg is not None else None
    rows = getattr(rm, "inline_keyboard", None) or []
    saved = False
    warm_label = ""
    save_label = ""
    for row in rows:
        for btn in row:
            txt = str(getattr(btn, "text", "") or "")
            cd = str(getattr(btn, "callback_data", "") or "")
            if txt.startswith(("✓ Saved", "✓Done", "✓ Save")) or "📌 Pin" in txt:
                saved = True
            if cd.startswith(("dlact:sv:", "dlact:sb:")) and txt not in ("↓ Save", "↓Save"):
                save_label = txt
            if cd.startswith(("dlact:wm:", "dlact:wb:")) and txt not in ("⚡ Warm", "⚡Warm", "⚡Pre"):
                warm_label = txt
    return saved, warm_label, save_label


def _current_batch_states(msg: Optional[Message]) -> tuple[bool, bool]:
    saved, warm_label, _save_lbl = _current_msg_states(msg)
    return saved, bool(warm_label)


def _current_msg_route(msg: Optional[Message]) -> str:
    rm = getattr(msg, "reply_markup", None) if msg is not None else None
    rows = getattr(rm, "inline_keyboard", None) or []
    for row in rows:
        for btn in row:
            cd = str(getattr(btn, "callback_data", "") or "")
            if cd.startswith(("dlact:rt:", "dlact:rb:")):
                next_rt = cd.rsplit(":", 1)[-1]
                # If button offers switching back to tailnet, active route is lan
                return "lan" if next_rt == "tailnet" else "tailnet"
    return ""


def _strip_url_buttons(markup: Optional[InlineKeyboardMarkup]) -> Optional[InlineKeyboardMarkup]:
    if markup is None:
        return None
    rows = []
    for row in markup.inline_keyboard:
        clean = [b for b in row if not getattr(b, "url", None)]
        if clean:
            rows.append(clean)
    return InlineKeyboardMarkup(rows) if rows else None


def _route_toggle_meta(active_route: str = "", *, compact: bool = False) -> Optional[tuple[str, str]]:
    """Return (button_label, next_route) when LAN URL is configured, else None."""
    settings = SettingsManager.current()
    lan_url = getattr(settings, "lan_base_url", "")
    if not lan_url:
        return None
    cur = active_route or getattr(settings, "lan_mode", "tailnet")
    if cur == "lan":
        return ("⇄ TS" if compact else "⇄ Tailnet"), "tailnet"
    return "⇄ LAN", "lan"


def _links_for_route(token: str, encoded: str, name: str, route: str = "") -> List[tuple[str, str]]:
    from Backend.pyrofork.plugins.dl_link import build_link
    settings = SettingsManager.current()
    if route == "lan" and getattr(settings, "lan_base_url", ""):
        bases = [("LAN", settings.lan_base_url)]
    elif route == "tailnet" and getattr(settings, "base_url", ""):
        bases = [("", settings.base_url)]
    else:
        bases = ls.resolve_stream_bases(settings)
    non_empty = [b for b in bases if b[1]]
    chosen = non_empty or bases
    return [(lbl, build_link(base, token, encoded, name)) for lbl, base in chosen]


def build_single_dl_markup(
    chat_id: int,
    msg_id: int,
    *,
    saved: bool = False,
    save_label: str = "",
    warmed: bool = False,
    warm_label: str = "",
    active_route: str = "",
    token: str = "",
    encoded: str = "",
    name: str = "",
) -> Optional[InlineKeyboardMarkup]:
    settings = SettingsManager.current()
    row = []
    vlc = _vlc_single_url(token, encoded, name, active_route)
    if vlc:
        row.append(InlineKeyboardButton("▶VLC", url=vlc))
    mx = _mx_pro_url(token, encoded, name, active_route)
    if mx:
        row.append(InlineKeyboardButton("▶ MX", url=mx))
    if getattr(settings, "local_dl_enabled", True):
        s_lbl = save_label or ("✓Done" if saved else "↓Save")
        row.append(InlineKeyboardButton(s_lbl, callback_data=f"dlact:sv:{int(chat_id)}:{int(msg_id)}"))
    if getattr(settings, "prewarm_enabled", False):
        lbl = warm_label or ("⚡ On" if warmed else "⚡Pre")
        row.append(InlineKeyboardButton(lbl, callback_data=f"dlact:wm:{int(chat_id)}:{int(msg_id)}"))
    rt = _route_toggle_meta(active_route, compact=True)
    if rt is not None:
        lbl, next_rt = rt
        row.append(InlineKeyboardButton(lbl, callback_data=f"dlact:rt:{int(chat_id)}:{int(msg_id)}:{next_rt}"))
    return InlineKeyboardMarkup([row]) if row else None


def build_batch_dl_markup(
    batch_id: str,
    *,
    saved: bool = False,
    save_label: str = "",
    warmed: bool = False,
    warm_label: str = "",
    active_route: str = "",
    token: str = "",
) -> Optional[InlineKeyboardMarkup]:
    settings = SettingsManager.current()
    row = []
    vlc = _vlc_playlist_url(token, batch_id, active_route)
    if vlc:
        row.append(InlineKeyboardButton("▶VLC", url=vlc))
    mx = _mx_playlist_url(token, batch_id, active_route)
    if mx:
        row.append(InlineKeyboardButton("☰ Eps", url=mx))
    if getattr(settings, "local_dl_enabled", True) and batch_id:
        s_lbl = save_label or ("✓Done" if saved else "↓Save")
        row.append(InlineKeyboardButton(s_lbl, callback_data=f"dlact:sb:{batch_id}"))
    if getattr(settings, "prewarm_enabled", False) and batch_id:
        lbl = warm_label or ("⚡ On" if warmed else "⚡Pre")
        row.append(InlineKeyboardButton(lbl, callback_data=f"dlact:wb:{batch_id}"))
    rt = _route_toggle_meta(active_route, compact=True)
    if rt is not None and batch_id:
        lbl, next_rt = rt
        row.append(InlineKeyboardButton(lbl, callback_data=f"dlact:rb:{batch_id}:{next_rt}"))
    return InlineKeyboardMarkup([row]) if row else None


def build_saved_dl_markup(
    chat_id: int,
    msg_id: int,
    *,
    pinned: bool = False,
    active_route: str = "",
    token: str = "",
    encoded: str = "",
    name: str = "",
) -> Optional[InlineKeyboardMarkup]:
    row = []
    vlc = _vlc_single_url(token, encoded, name, active_route)
    if vlc:
        row.append(InlineKeyboardButton("▶VLC", url=vlc))
    mx = _mx_pro_url(token, encoded, name, active_route)
    if mx:
        row.append(InlineKeyboardButton("▶ MX", url=mx))
    row.append(
        InlineKeyboardButton(
            "📌 Pinned ✓" if pinned else "📌 Pin",
            callback_data=f"dlact:pn:{int(chat_id)}:{int(msg_id)}",
        )
    )
    rt = _route_toggle_meta(active_route, compact=True)
    if rt is not None:
        lbl, next_rt = rt
        row.append(InlineKeyboardButton(lbl, callback_data=f"dlact:rt:{int(chat_id)}:{int(msg_id)}:{next_rt}"))
    return InlineKeyboardMarkup([row])


def _progress_bar(ratio: float, width: int = 10) -> str:
    ratio = max(0.0, min(1.0, ratio))
    filled = int(round(ratio * width))
    return "█" * filled + "░" * (width - filled)


def _format_links_html(links: List[tuple[str, str]]) -> str:
    if not links:
        return ""
    if len(links) == 1 and not links[0][0]:
        return f"<code>{escape(links[0][1])}</code>"
    return "\n".join(
        f"{'<b>' + escape(lbl) + '</b>: ' if lbl else ''}<code>{escape(url)}</code>"
        for lbl, url in links
    )


def _ensure_worker() -> None:
    global _worker_task
    if _worker_task is None or _worker_task.done():
        _worker_task = asyncio.create_task(_worker())


async def _notify_dm(chat_id: int, reply_to: Optional[int], text: str) -> None:
    if not chat_id:
        return
    try:
        client = getattr(botmod, "StreamBot", None)
        if client is not None:
            await client.send_message(
                chat_id,
                text,
                reply_to_message_id=reply_to or None,
                parse_mode=enums.ParseMode.HTML,
                disable_web_page_preview=True,
            )
    except Exception:
        pass


async def _worker() -> None:
    global _current, _active_task
    while True:
        if not _queue:
            _current = None
            await asyncio.sleep(1.0)
            continue
        item = _queue.popleft()
        _queued_keys.discard(item.key)
        if item.key in _cancel_keys:
            _cancel_keys.discard(item.key)
            continue
        task = asyncio.create_task(_run_download(item))
        _active_task = task
        try:
            await task
        except asyncio.CancelledError:
            await ls.delete_local_file(item.key)
            await _advance_save_job(item, cancelled=True)
        except Exception as exc:
            LOGGER.warning(f"[LOCAL] download failed for {item.key}: {exc}")
            await ls.delete_local_file(item.key)
            await _advance_save_job(item, error=True)
            if not getattr(item, "silent", False):
                await _notify_dm(
                    item.reply_chat_id,
                    item.reply_msg_id,
                    f"⚠️ <b>Download failed</b> — <code>{escape(item.name)}</code>\n{escape(str(exc))}",
                )
        finally:
            _active_task = None
            _current = None
            _cancel_keys.discard(item.key)
        await asyncio.sleep(0.25)


async def _run_download(item: DownloadItem) -> None:
    global _current
    policy = _policy()
    if not policy.enabled:
        return

    existing = await ls.find_ready_any(
        chat_id=item.chat_id, msg_id=item.msg_id,
        unique_id=item.file_unique_id, name=item.name, size=item.size,
    )
    if existing is not None:
        await _advance_save_job(item, written=int(existing.get("size") or item.size or 0), total_size=int(existing.get("size") or item.size or 0), done=True)
        if not getattr(item, "silent", False):
            links = _build_links_for_item(item.token, item.encoded, item.name)
            await _notify_dm(
                item.reply_chat_id,
                item.reply_msg_id,
                f"<blockquote expandable>💾 <b>Already on disk</b> · <b>{escape(item.name)}</b>\n\n{_format_links_html(links)}</blockquote>",
            )
        return

    if _real_stream_active():
        _queue.appendleft(item)
        _queued_keys.add(item.key)
        await asyncio.sleep(10.0)
        return

    await ls.prune_expired_and_over_budget(policy, reserve_bytes=item.size)
    file_path = ls.allocate_file_path(policy.directory, item.name, item.key)
    part_path = file_path + ".part"

    from Backend.fastapi.routes.stream_routes import (
        _get_streamer,
        _get_userbot_streamer,
        gather_extra_clients,
        get_parallel_prefetch,
        select_best_client,
    )
    from Backend.pyrofork.bot import USERBOT_CLIENT_INDEX, multi_clients

    if item.use_userbot:
        streamer = _get_userbot_streamer()
        if streamer is None:
            raise RuntimeError("Userbot streamer unavailable.")
        index = USERBOT_CLIENT_INDEX
        extras = []
        parallelism, prefetch = 1, 1
    else:
        if not multi_clients:
            raise RuntimeError("No pool bot clients active.")
        index = select_best_client(0)
        streamer = _get_streamer(multi_clients[index], index)
        parallelism, prefetch = get_parallel_prefetch(len(multi_clients))
        extras = await gather_extra_clients(
            multi_clients, index, item.chat_id, item.msg_id, parallelism=parallelism
        )

    file_id = await streamer.get_file_properties(chat_id=item.chat_id, message_id=item.msg_id)
    total_size = int(getattr(file_id, "file_size", 0) or item.size or 0)
    if total_size <= 0:
        raise RuntimeError("File size unknown.")
    if total_size > policy.max_bytes:
        raise RuntimeError(
            f"File ({total_size / (1024 ** 3):.2f} GB) exceeds Max Storage ({policy.max_gb} GB)."
        )

    mime_type = getattr(file_id, "mime_type", None) or item.mime_type or "application/octet-stream"
    await ls.upsert_doc(
        item.key,
        {
            "chat_id": item.chat_id,
            "msg_id": item.msg_id,
            "file_unique_id": item.file_unique_id,
            "file_path": file_path,
            "name": item.name,
            "size": total_size,
            "mime_type": mime_type,
            "status": "downloading",
            "progress_bytes": 0,
            "dl_channel_id": item.dl_id,
            "dl_msg_id": item.msg_id,
            "encoded": item.encoded,
            **({"source_key": item.source_key} if item.source_key else {}),
        },
        insert_only={"queued_at": time.time(), "pinned": False},
    )

    _current = {
        "key": item.key,
        "name": item.name,
        "size": total_size,
        "downloaded": 0,
        "started_at": time.time(),
    }

    part_count = math.ceil(total_size / _DL_CHUNK_BYTES)
    last_part_cut = (total_size % _DL_CHUNK_BYTES) or _DL_CHUNK_BYTES

    gen = await streamer.prefetch_stream(
        file_id=file_id,
        client_index=index,
        offset=0,
        first_part_cut=0,
        last_part_cut=last_part_cut,
        part_count=part_count,
        chunk_size=_DL_CHUNK_BYTES,
        prefetch=prefetch,
        parallelism=parallelism,
        stream_id=f"localdl-{item.chat_id}-{item.msg_id}",
        meta={"prewarm": True, "local_dl": True, "title": item.name},
        request=None,
        chat_id=item.chat_id,
        message_id=item.msg_id,
        extra_clients=extras,
    )

    written = 0
    last_flush = time.time()
    last_ui_edit = last_flush
    started_dl = last_flush
    cancelled = False
    yielded_for_stream = False
    try:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        async with aiofiles.open(part_path, "wb") as fh:
            async for chunk in gen:
                if item.key in _cancel_keys:
                    cancelled = True
                    break
                if _real_stream_active():
                    yielded_for_stream = True
                    break
                if not chunk:
                    continue
                remaining = total_size - written
                if remaining <= 0:
                    break
                if len(chunk) > remaining:
                    chunk = chunk[:remaining]
                await fh.write(chunk)
                written += len(chunk)
                if _current is not None:
                    _current["downloaded"] = written
                now = time.time()
                if now - last_flush >= 1.5:
                    last_flush = now
                    await ls.upsert_doc(item.key, {"progress_bytes": written})
                if now - last_ui_edit >= 4.5:
                    last_ui_edit = now
                    pct = (100.0 * written / total_size) if total_size else 0.0
                    mb_done = written / (1024 * 1024)
                    mb_tot = total_size / (1024 * 1024)
                    spd = mb_done / max(0.1, now - started_dl)
                    await _advance_save_job(item, written=written, total_size=total_size, speed_mbs=spd)
                    if item.status_message is not None:
                        try:
                            await item.status_message.edit_text(
                                f"💾 <b>Saving</b> · <code>{escape(item.name)}</code>\n"
                                f"{_progress_bar(written / total_size)} <b>{pct:.0f}%</b> · "
                                f"{mb_done:.1f} / {mb_tot:.1f} MB ({spd:.1f} MB/s)",
                                parse_mode=enums.ParseMode.HTML,
                                disable_web_page_preview=True,
                            )
                        except Exception:
                            pass
    except asyncio.CancelledError:
        cancelled = True
        raise
    finally:
        try:
            await gen.aclose()
        except Exception:
            pass
        if cancelled or yielded_for_stream:
            ls._remove_file_quiet(part_path)

    if yielded_for_stream:
        await ls.delete_local_file(item.key)
        if item.key not in _queued_keys:
            _queue.appendleft(item)
            _queued_keys.add(item.key)
        await asyncio.sleep(10.0)
        return

    if cancelled:
        await ls.delete_local_file(item.key)
        c_text = f"🛑 <b>Download cancelled</b> — <code>{escape(item.name)}</code>"
        if item.status_message is not None:
            try:
                await item.status_message.edit_text(c_text, parse_mode=enums.ParseMode.HTML)
                return
            except Exception:
                pass
        await _notify_dm(item.reply_chat_id, item.reply_msg_id, c_text)
        return

    if written != total_size:
        ls._remove_file_quiet(part_path)
        await ls.delete_local_file(item.key)
        raise RuntimeError(f"Incomplete write ({written}/{total_size} bytes).")

    os.replace(part_path, file_path)
    now = time.time()
    await ls.upsert_doc(
        item.key,
        {
            "status": "ready",
            "progress_bytes": written,
            "size": written,
            "downloaded_at": now,
            "last_played_at": now,
        },
    )
    await ls.prune_expired_and_over_budget(policy)

    from Backend.pyrofork.plugins.dl_link import human_size

    await _advance_save_job(item, written=written, total_size=written, done=True)
    if getattr(item, "silent", False):
        if item.on_ready_edit is not None:
            orig_msg, rt_hint = item.on_ready_edit
            live_rt = _live_msg_route(orig_msg) or rt_hint
            await _edit_msg_saved_state(
                orig_msg, item.chat_id, item.msg_id,
                pinned=False, active_route=live_rt,
                token=item.token, encoded=item.encoded, name=item.name, size=written,
            )
        return

    links = _build_links_for_item(item.token, item.encoded, item.name)
    saved_text = (
        f"<blockquote expandable>💾 <b>Saved to storage</b> · <b>{escape(item.name)}</b> · <b>{human_size(written)}</b>\n\n"
        f"{_format_links_html(links)}</blockquote>\n\n"
        "<i>Streaming from disk · zero Telegram fetch</i>"
    )
    saved_markup = build_saved_dl_markup(
        item.chat_id, item.msg_id, pinned=False,
        token=item.token, encoded=item.encoded, name=item.name,
    )
    edited = False
    if item.status_message is not None:
        try:
            await item.status_message.edit_text(
                saved_text,
                parse_mode=enums.ParseMode.HTML,
                disable_web_page_preview=True,
                reply_markup=saved_markup,
            )
            edited = True
        except Exception:
            edited = False
    if not edited:
        try:
            client = getattr(botmod, "StreamBot", None)
            if client is not None and item.reply_chat_id:
                try:
                    await client.send_message(
                        item.reply_chat_id,
                        saved_text,
                        reply_to_message_id=item.reply_msg_id or None,
                        parse_mode=enums.ParseMode.HTML,
                        disable_web_page_preview=True,
                        reply_markup=saved_markup,
                    )
                except Exception:
                    await client.send_message(
                        item.reply_chat_id,
                        saved_text,
                        reply_to_message_id=item.reply_msg_id or None,
                        parse_mode=enums.ParseMode.HTML,
                        disable_web_page_preview=True,
                        reply_markup=_strip_url_buttons(saved_markup),
                    )
        except Exception:
            pass
    if item.on_ready_edit is not None:
        orig_msg, rt_hint = item.on_ready_edit
        try:
            await orig_msg.edit_reply_markup(
                build_single_dl_markup(
                    item.chat_id, item.msg_id, saved=True, active_route=rt_hint,
                    token=item.token, encoded=item.encoded, name=item.name,
                )
            )
        except Exception:
            pass


def _mark_jobs_cancelled(job_ids: set[str]) -> None:
    if not job_ids:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    for jid in job_ids:
        job = _SAVE_JOBS.get(jid)
        if not job or job.get("gen") != _save_generation or job.get("state") != "saving":
            continue
        job["state"] = "cancelled"
        cb = job.get("on_progress")
        if cb is not None and loop is not None:
            try:
                loop.create_task(cb(dict(job)))
            except Exception:
                pass


def cancel_local_downloads(key: Optional[str] = None) -> int:
    """Cancel a specific download by key, or all active/queued downloads when key is None."""
    if key is None:
        dropped = len(_queue)
        cancelled_jids = {getattr(it, "job_id", "") for it in _queue if getattr(it, "job_id", "")}
        _queue.clear()
        _queued_keys.clear()
        if _current is not None:
            _cancel_keys.add(_current["key"])
            dropped += 1
        if _active_task is not None and not _active_task.done():
            _active_task.cancel()
        else:
            _mark_jobs_cancelled(cancelled_jids)
        return dropped
    count = 0
    cancelled_jids: set[str] = set()
    if _current and _current.get("key") == key:
        _cancel_keys.add(key)
        if _active_task is not None and not _active_task.done():
            _active_task.cancel()
        count += 1
    kept = deque()
    while _queue:
        it = _queue.popleft()
        if it.key == key:
            _queued_keys.discard(key)
            if getattr(it, "job_id", ""):
                cancelled_jids.add(it.job_id)
            count += 1
        else:
            kept.append(it)
    _queue.extend(kept)
    _mark_jobs_cancelled(cancelled_jids)
    return count


async def clear_local_downloads(*, include_pinned: bool = False) -> dict:
    """Cancel active downloads and remove stored files from disk + Mongo."""
    global _save_generation
    _save_generation += 1
    _SAVE_JOBS.clear()
    for entry in _MSG_LIVE.values():
        entry.pop("saved", None)
        entry.pop("save_label", None)
    cancelled = cancel_local_downloads(None)
    if _active_task is not None and not _active_task.done():
        try:
            await asyncio.wait_for(asyncio.shield(_active_task), timeout=2.0)
        except Exception:
            pass
    docs = await ls.list_local_files(limit=0)
    deleted = 0
    freed_bytes = 0
    kept_pinned = 0
    for d in docs:
        if d.get("pinned") and not include_pinned:
            kept_pinned += 1
            continue
        sz = int(d.get("size") or 0)
        if await ls.delete_local_file(d["_id"]):
            deleted += 1
            freed_bytes += sz
    return {
        "cancelled": cancelled,
        "deleted": deleted,
        "kept_pinned": kept_pinned,
        "freed_gb": round(freed_bytes / (1024 ** 3), 2),
        "freed_mb": round(freed_bytes / (1024 ** 2), 1),
    }


async def local_storage_snapshot() -> dict:
    """Structured state for Settings live-stats polling & /download status."""
    policy = _policy()
    docs = await ls.list_local_files(limit=0)
    ready_docs = [d for d in docs if d.get("status") == "ready"]
    used_bytes = sum(int(d.get("size") or 0) for d in ready_docs)
    pinned_count = sum(1 for d in ready_docs if d.get("pinned"))

    active_info = None
    if _current is not None and _current.get("size", 0) > 0:
        pct = round(100.0 * _current["downloaded"] / _current["size"], 1)
        active_info = {
            "key": _current["key"],
            "name": _current["name"],
            "downloaded": _current["downloaded"],
            "size": _current["size"],
            "pct": min(100.0, pct),
        }

    now = time.time()
    files_out = []
    for d in ready_docs:
        dl_at = float(d.get("downloaded_at") or now)
        expires_in_h = None
        if policy.expire_days > 0 and not d.get("pinned"):
            expires_in_h = max(0.0, round((dl_at + policy.expire_days * 86400 - now) / 3600, 1))
        files_out.append({
            "key": d.get("_id"),
            "name": d.get("name") or "file",
            "size": int(d.get("size") or 0),
            "pinned": bool(d.get("pinned")),
            "downloaded_at": dl_at,
            "expires_in_hours": expires_in_h,
            "encoded": d.get("encoded") or "",
        })

    return {
        "enabled": policy.enabled,
        "directory": policy.directory,
        "max_gb": policy.max_gb,
        "expire_days": policy.expire_days,
        "ready_count": len(ready_docs),
        "pinned_count": pinned_count,
        "used_bytes": used_bytes,
        "used_gb": round(used_bytes / (1024 ** 3), 2),
        "queued": len(_queue),
        "active": active_info,
        "files": files_out,
    }


def _resolve_doc_target(raw_arg: str, docs: List[dict]) -> Optional[dict]:
    arg = raw_arg.strip()
    if not arg:
        return None
    if arg.isdigit():
        idx = int(arg) - 1
        if 0 <= idx < len(docs):
            return docs[idx]
    for d in docs:
        if d.get("_id") == arg:
            return d
    return None


@Client.on_message(filters.command(["download", "downloads"]) & filters.private, group=11)
async def local_download_command(client: Client, message: Message):
    from Backend.pyrofork.plugins import dl_link

    token = await dl_link._require_token(message)
    if token is None:
        return

    cmd_parts = list(getattr(message, "command", None) or [])
    invoked = (cmd_parts[0] or "download").lower()
    args = [a for a in cmd_parts[1:] if a]
    sub = args[0].lower() if args else ("list" if invoked == "downloads" else "")

    if sub == "status":
        snap = await local_storage_snapshot()
        act = snap["active"]
        act_line = (
            f"\n• Downloading: <code>{escape(act['name'])}</code> ({act['pct']}%)"
            if act else ""
        )
        await message.reply_text(
            "💾 <b>Local Storage Status</b>\n\n"
            f"• State: <b>{'ON' if snap['enabled'] else 'OFF'}</b>\n"
            f"• Folder: <code>{escape(snap['directory'])}</code>\n"
            f"• Used: <b>{snap['used_gb']} / {snap['max_gb']} GB</b> ({snap['ready_count']} files · {snap['pinned_count']} pinned)\n"
            f"• Expiry: <b>{snap['expire_days']}d</b>\n"
            f"• Queued: <b>{snap['queued']}</b>{act_line}",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    if sub == "list":
        snap = await local_storage_snapshot()
        files = snap["files"]
        if not files:
            await message.reply_text(
                "💾 <b>No saved local files yet</b>\n"
                "Reply to any file with <code>/download</code>.",
                quote=True,
                parse_mode=enums.ParseMode.HTML,
            )
            return
        lines = [
            f"💾 <b>Local Files</b> ({snap['used_gb']} / {snap['max_gb']} GB)\n"
        ]
        for idx, f in enumerate(files[:15], 1):
            badge = "📌 " if f["pinned"] else ""
            ttl = "pinned" if f["pinned"] else (
                f"{int(f['expires_in_hours'] // 24)}d {int(f['expires_in_hours'] % 24)}h left"
                if f["expires_in_hours"] is not None else "no expiry"
            )
            lines.append(
                f"{idx}. {badge}<code>{escape(f['name'])}</code> · "
                f"<b>{dl_link.human_size(f['size'])}</b> ({ttl})"
            )
        if len(files) > 15:
            lines.append(f"\n<i>+{len(files) - 15} more in Settings → Local Downloads</i>")
        lines.append("\n<code>/download pin 1</code> · <code>/download unpin 1</code> · <code>/download clear</code>")
        await message.reply_text(
            "\n".join(lines),
            quote=True,
            parse_mode=enums.ParseMode.HTML,
            disable_web_page_preview=True,
        )
        return

    if sub == "cancel":
        dropped = cancel_local_downloads(None)
        await message.reply_text(
            f"🛑 Cancelled local downloads ({dropped} active/queued cleared).",
            quote=True,
        )
        return

    if sub in ("pin", "unpin"):
        want_pin = sub == "pin"
        if len(args) < 2:
            await message.reply_text(
                f"Usage: <code>/download {sub} &lt;number from /downloads&gt;</code>",
                quote=True,
                parse_mode=enums.ParseMode.HTML,
            )
            return
        docs = [d for d in await ls.list_local_files(limit=0) if d.get("status") == "ready"]
        target_doc = _resolve_doc_target(args[1], docs)
        if target_doc is None:
            await message.reply_text("Entry not found — run <code>/downloads</code> first.", quote=True, parse_mode=enums.ParseMode.HTML)
            return
        await ls.set_pinned(target_doc["_id"], want_pin)
        state = "📌 Pinned" if want_pin else "Unpinned"
        await message.reply_text(
            f"{state}: <code>{escape(target_doc.get('name') or 'file')}</code>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    if sub == "clear":
        include_pinned = len(args) > 1 and args[1].lower() == "all"
        res = await clear_local_downloads(include_pinned=include_pinned)
        kept_note = f"\n• Kept pinned: <b>{res['kept_pinned']}</b>" if res["kept_pinned"] else ""
        await message.reply_text(
            f"🧹 <b>Local downloads cleared</b>\n"
            f"• Deleted: <b>{res['deleted']}</b> file(s)\n"
            f"• Freed: <b>{res['freed_gb']} GB</b>{kept_note}",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    policy = _policy()
    if not policy.enabled:
        await message.reply_text(
            "Local Downloads are turned off. Enable them in Settings → Local Downloads.",
            quote=True,
        )
        return

    target = message.reply_to_message
    media = dl_link.media_of(target) if target is not None else None
    if media is None:
        await message.reply_text(
            "Reply to a file with <code>/download</code> to save it to phone storage.\n"
            "<code>/downloads</code> · <code>/download status</code> · <code>/download cancel</code> · <code>/download clear</code>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    targets = [target]
    if getattr(target, "media_group_id", None) and hasattr(client, "get_media_group"):
        try:
            grp = await client.get_media_group(target.chat.id, target.id)
            media_msgs = [m for m in (grp or []) if dl_link.media_of(m) is not None]
            if media_msgs:
                media_msgs.sort(key=lambda m: ls.natural_sort_key((dl_link.media_of(m) or ("",))[0], getattr(m, "id", 0)))
                targets = media_msgs
        except Exception:
            pass

    if len(targets) > 1:
        queued_n = 0
        for t in targets:
            t_media = dl_link.media_of(t)
            if t_media is None:
                continue
            t_name, t_size = t_media
            if t_size and t_size > policy.max_bytes:
                continue
            uid = dl_link.media_unique_id(t)
            if await ls.find_ready_any(unique_id=uid, name=t_name, size=t_size) is not None:
                continue
            dl_id = dl_link._dl_channel_id()
            if dl_id is not None:
                try:
                    t_msg_id, _p = await dl_link._pool_copy(client, t, dl_id)
                except Exception:
                    continue
                t_chat_id = int(dl_id)
                t_userbot = False
                t_enc = await encode_string(dl_link.pool_payload(dl_id, t_msg_id))
            else:
                if botmod.Userbot is None:
                    continue
                await dl_link._warm_userbot_peer(client)
                bot_id = client.me.id if getattr(client, "me", None) else (await client.get_me()).id
                t_chat_id = int(bot_id)
                t_msg_id = await dl_link._resolve_userbot_msg_id(bot_id, t)
                t_userbot = True
                t_enc = await encode_string(dl_link.link_payload(bot_id, t_msg_id))
            t_key = ls.make_key(t_chat_id, t_msg_id)
            if t_key in _queued_keys or (_current and _current.get("key") == t_key):
                continue
            t_obj = getattr(t, "document", None) or getattr(t, "video", None)
            t_mime = getattr(t_obj, "mime_type", None) or "application/octet-stream"
            t_fwd = dl_link._forward_channel(t)
            t_src = ls.make_key(t_fwd[0], t_fwd[1]) if (t_fwd is not None and t_fwd[1]) else None
            _queued_keys.add(t_key)
            _queue.append(DownloadItem(
                key=t_key, chat_id=t_chat_id, msg_id=t_msg_id, size=int(t_size or 0),
                name=t_name, mime_type=t_mime, file_unique_id=uid, use_userbot=t_userbot,
                token=token, encoded=t_enc, reply_chat_id=message.chat.id,
                reply_msg_id=message.id, dl_id=dl_id, source_key=t_src,
            ))
            queued_n += 1
        if queued_n:
            _ensure_worker()
            await message.reply_text(
                f"📥 <b>Queued {queued_n} album files</b> to storage.\n"
                "<i>You will be notified cleanly as each file finishes.</i>",
                quote=True,
                parse_mode=enums.ParseMode.HTML,
            )
        else:
            await message.reply_text(
                "💾 All files in this album are already saved or queued.",
                quote=True,
            )
        return

    name, size = media
    if size and size > policy.max_bytes:
        await message.reply_text(
            f"⚠️ File is <b>{dl_link.human_size(size)}</b>, which exceeds your <b>{policy.max_gb} GB</b> storage budget.",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    unique_id = dl_link.media_unique_id(target)
    existing = await ls.find_ready_any(unique_id=unique_id, name=name, size=size)
    if existing is not None:
        enc = existing.get("encoded") or ""
        if not enc:
            ex_chat = int(existing.get("chat_id") or 0)
            ex_msg = int(existing.get("msg_id") or 0)
            payload = (
                dl_link.pool_payload(ex_chat, ex_msg)
                if str(ex_chat).startswith("-100")
                else dl_link.link_payload(ex_chat, ex_msg)
            )
            enc = await encode_string(payload)
        links = _build_links_for_item(token, enc, name)
        await message.reply_text(
            f"<blockquote expandable>💾 <b>Already saved locally</b> · <b>{escape(name)}</b> · <b>{dl_link.human_size(size)}</b>\n\n"
            f"{_format_links_html(links)}</blockquote>\n\n"
            "<i>Streaming from disk · zero Telegram fetch</i>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
            disable_web_page_preview=True,
            reply_markup=build_saved_dl_markup(
                int(existing.get("chat_id") or 0),
                int(existing.get("msg_id") or 0),
                pinned=bool(existing.get("pinned")),
                token=token,
                encoded=enc,
                name=name,
            ),
        )
        return

    dl_id = dl_link._dl_channel_id()
    if dl_id is not None:
        try:
            msg_id, _pooled = await dl_link._pool_copy(client, target, dl_id)
        except Exception as exc:
            await message.reply_text(
                f"⚠️ <b>Couldn't pool file</b>\n\n{escape(dl_link._copy_error_hint(exc))}",
                quote=True,
                parse_mode=enums.ParseMode.HTML,
            )
            return
        chat_id = int(dl_id)
        use_userbot = False
        encoded = await encode_string(dl_link.pool_payload(dl_id, msg_id))
    else:
        if botmod.Userbot is None:
            await message.reply_text(
                "⚠️ Configure a DL Channel or Userbot to use /download.",
                quote=True,
            )
            return
        await dl_link._warm_userbot_peer(client)
        bot_id = client.me.id if getattr(client, "me", None) else (await client.get_me()).id
        chat_id = int(bot_id)
        msg_id = await dl_link._resolve_userbot_msg_id(bot_id, target)
        use_userbot = True
        encoded = await encode_string(dl_link.link_payload(bot_id, msg_id))

    key = ls.make_key(chat_id, msg_id)
    if key in _queued_keys or (_current and _current.get("key") == key):
        await message.reply_text(
            f"⏳ Already downloading <code>{escape(name)}</code>.",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    media_obj = getattr(target, "document", None) or getattr(target, "video", None)
    mime = getattr(media_obj, "mime_type", None) or "application/octet-stream"
    fwd = dl_link._forward_channel(target)
    source_key = ls.make_key(fwd[0], fwd[1]) if (fwd is not None and fwd[1]) else None
    pos = len(_queue) + (1 if _current is not None else 0) + 1
    links = _build_links_for_item(token, encoded, name)
    status_msg = await message.reply_text(
        f"📥 <b>Download queued</b> (#{pos}) · <code>{escape(name)}</code> · <b>{dl_link.human_size(size)}</b>\n\n"
        f"{_format_links_html(links)}\n\n"
        "<i>Playable now; switches to phone storage automatically once saved.</i>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )
    item = DownloadItem(
        key=key,
        chat_id=chat_id,
        msg_id=msg_id,
        size=int(size or 0),
        name=name,
        mime_type=mime,
        file_unique_id=unique_id,
        use_userbot=use_userbot,
        token=token,
        encoded=encoded,
        reply_chat_id=message.chat.id,
        reply_msg_id=message.id,
        dl_id=dl_id,
        source_key=source_key,
        status_message=status_msg,
    )
    _queued_keys.add(key)
    _queue.append(item)
    _ensure_worker()


@Client.on_message(filters.command("lan") & filters.private, group=11)
async def lan_mode_command(client: Client, message: Message):
    from Backend.pyrofork.plugins import dl_link

    if await dl_link._require_token(message) is None:
        return

    args = [a for a in (getattr(message, "command", None) or [])[1:] if a]
    settings = SettingsManager.current()
    tail_url = settings.base_url
    lan_url = settings.lan_base_url
    mode = settings.lan_mode

    if not args or args[0].lower() == "status":
        detected = ls.detect_lan_base_url(tail_url)
        hint = f"\n• Detected Wi-Fi: <code>{escape(detected)}</code>" if detected else ""
        await message.reply_text(
            "📡 <b>Streaming Route</b>\n\n"
            f"• Mode: <b>{escape(mode.upper())}</b>\n"
            f"• LAN URL: <code>{escape(lan_url or 'not set')}</code>\n"
            f"• Tailnet URL: <code>{escape(tail_url or 'not set')}</code>{hint}\n\n"
            "<code>/lan on</code> · <code>/lan off</code> · <code>/lan both</code> · <code>/lan detect</code>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    arg = args[0].strip()
    low = arg.lower()
    updates: Dict[str, object] = {}

    if low == "detect":
        detected = ls.detect_lan_base_url(tail_url)
        if not detected:
            await message.reply_text(
                "⚠️ Couldn't detect a private Wi-Fi IPv4 automatically.\n"
                "Pass one explicitly: <code>/lan http://192.168.1.50:8000</code>",
                quote=True,
                parse_mode=enums.ParseMode.HTML,
            )
            return
        updates["lan_base_url"] = detected
    elif low in ("on", "lan"):
        if not lan_url:
            detected = ls.detect_lan_base_url(tail_url)
            if not detected:
                await message.reply_text(
                    "⚠️ No LAN URL saved and Wi-Fi IP couldn't be detected.\n"
                    "Set it once with <code>/lan http://192.168.1.x:8000</code>.",
                    quote=True,
                    parse_mode=enums.ParseMode.HTML,
                )
                return
            updates["lan_base_url"] = detected
        updates["lan_mode"] = "lan"
    elif low in ("off", "tailnet"):
        updates["lan_mode"] = "tailnet"
    elif low == "both":
        if not lan_url:
            detected = ls.detect_lan_base_url(tail_url)
            if not detected:
                await message.reply_text(
                    "⚠️ No LAN URL saved and Wi-Fi IP couldn't be detected.\n"
                    "Set it once with <code>/lan http://192.168.1.x:8000</code>.",
                    quote=True,
                    parse_mode=enums.ParseMode.HTML,
                )
                return
            updates["lan_base_url"] = detected
        updates["lan_mode"] = "both"
    elif low.startswith(("http://", "https://")):
        parsed = urlparse(arg)
        if not parsed.netloc:
            await message.reply_text("Invalid URL.", quote=True)
            return
        updates["lan_base_url"] = arg.rstrip("/")
    else:
        await message.reply_text(
            "Usage: <code>/lan on</code> · <code>/lan off</code> · <code>/lan both</code> · <code>/lan detect</code>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    await SettingsManager.update(db, updates)
    updated = SettingsManager.current()
    await message.reply_text(
        f"✅ <b>Route updated</b>\n"
        f"• Mode: <b>{escape(updated.lan_mode.upper())}</b>\n"
        f"• LAN URL: <code>{escape(updated.lan_base_url or 'not set')}</code>\n\n"
        "<i>Applied live to /dl and Stremio streams.</i>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )


async def _resolve_callback_media(cq: CallbackQuery, chat_id: int, msg_id: int) -> tuple[str, int, str, Optional[str], str]:
    """Return (name, size, mime, unique_id, encoded) for a dlact callback target."""
    from Backend.pyrofork.plugins import dl_link

    msg = cq.message
    orig = getattr(msg, "reply_to_message", None) if msg is not None else None
    name, size, mime, uid = "", 0, "application/octet-stream", None
    if orig is not None:
        m = dl_link.media_of(orig)
        if m is not None:
            name, size = m
            uid = dl_link.media_unique_id(orig)
            m_obj = getattr(orig, "document", None) or getattr(orig, "video", None)
            mime = getattr(m_obj, "mime_type", None) or mime
    if (not name or not uid) and int(chat_id or 0) and int(msg_id or 0):
        # Recover exact file metadata when orig was a text command like /dl rather than the media itself
        src_client = getattr(botmod, "Userbot", None) if not str(chat_id).startswith("-100") else (getattr(cq, "_client", None) or getattr(botmod, "StreamBot", None))
        if src_client is not None and hasattr(src_client, "get_messages"):
            try:
                src_msg = await src_client.get_messages(int(chat_id), int(msg_id))
                if src_msg is not None:
                    sm = dl_link.media_of(src_msg)
                    if sm is not None:
                        name = name or sm[0]
                        size = size or sm[1]
                    uid = uid or dl_link.media_unique_id(src_msg)
                    m_obj = getattr(src_msg, "document", None) or getattr(src_msg, "video", None)
                    mime = getattr(m_obj, "mime_type", None) or mime
            except Exception:
                pass
    if not name or not uid:
        doc = await ls.get_doc(ls.make_key(chat_id, msg_id))
        if doc:
            name = name or doc.get("name") or ""
            size = size or int(doc.get("size") or 0)
            mime = doc.get("mime_type") or mime
            uid = uid or doc.get("file_unique_id")
    if (not name or not uid) and str(chat_id).startswith("-100"):
        coll = dl_link._dedupe_coll()
        if coll is not None:
            try:
                dd = await coll.find_one({"msg_id": int(msg_id)})
                if dd:
                    name = name or dd.get("name") or ""
                    size = size or int(dd.get("size") or 0)
                    uid = uid or dd.get("_id")
            except Exception:
                pass
    if not name:
        name = f"file_{msg_id}.mkv"
    payload = (
        dl_link.pool_payload(chat_id, msg_id)
        if str(chat_id).startswith("-100")
        else dl_link.link_payload(chat_id, msg_id)
    )
    encoded = await encode_string(payload)
    return name, int(size or 0), mime, uid, encoded


@Client.on_callback_query(filters.regex(r"^dlact:"))
async def dlact_callback(client: Client, cq: CallbackQuery):
    from Backend.pyrofork.plugins import dl_link, prewarm_hooks

    user = getattr(cq, "from_user", None)
    if user is None:
        await cq.answer()
        return
    uid = user.id
    uname = user.first_name or user.username or f"User {uid}"
    token = await dl_link.resolve_token(uid, uname)
    if token is None:
        await cq.answer("Not authorized", show_alert=False)
        return

    parts = (cq.data or "").split(":")
    op = parts[1] if len(parts) > 1 else ""
    if op == "noop":
        await cq.answer()
        return

    msg = cq.message
    try:
        if op == "sv" and len(parts) >= 4:
            chat_id, msg_id = int(parts[2]), int(parts[3])
            job_id = f"s:{chat_id}:{msg_id}"
            existing_toast = get_save_job_toast(job_id)
            cur_job = _SAVE_JOBS.get(job_id)
            cur_rt = _live_msg_route(msg)
            _cur_s, cur_warm_label, _cur_sv_lbl = _live_msg_states(msg)
            policy = _policy()
            if not policy.enabled:
                await cq.answer("Local Downloads disabled in Settings", show_alert=True)
                return
            name, size, mime, uniq, encoded = await _resolve_callback_media(cq, chat_id, msg_id)
            if size and size > policy.max_bytes:
                await cq.answer(f"File exceeds {policy.max_gb} GB limit", show_alert=True)
                return
            existing = await ls.find_ready_any(
                chat_id=chat_id, msg_id=msg_id, unique_id=uniq, name=name, size=size,
            )
            if existing is not None:
                await _edit_msg_saved_state(
                    msg,
                    int(existing.get("chat_id") or chat_id),
                    int(existing.get("msg_id") or msg_id),
                    pinned=bool(existing.get("pinned")),
                    active_route=cur_rt, token=token, encoded=encoded, name=name,
                    size=int(existing.get("size") or size or 0),
                )
                await cq.answer("💾 Already saved on storage")
                return
            key = ls.make_key(chat_id, msg_id)
            if (cur_job and cur_job.get("gen") == _save_generation and cur_job.get("state") == "saving") or key in _queued_keys or (_current and _current.get("key") == key):
                await cq.answer(existing_toast or "⏳ Already queued / downloading")
                return

            async def _on_single_save(job: dict) -> None:
                if msg is None:
                    return
                st = job.get("state")
                if st == "ready":
                    return
                _s, live_w, _sv = _live_msg_states(msg)
                live_rt = _live_msg_route(msg)
                if st in ("failed", "cancelled"):
                    lbl = "↓Save"
                    _remember_msg_live(msg, saved=False, save_label=lbl)
                else:
                    lbl = f"↓ {job.get('pct', 0)}%"
                    _remember_msg_live(msg, save_label=lbl)
                try:
                    await msg.edit_reply_markup(build_single_dl_markup(
                        chat_id, msg_id, save_label=lbl, warm_label=(live_w or cur_warm_label),
                        active_route=(live_rt or cur_rt), token=token, encoded=encoded, name=name,
                    ))
                except Exception:
                    pass

            _remember_msg_live(msg, save_label="↓ 0%", saved=False, route=cur_rt or None)
            register_save_job(job_id, 1, on_progress=_on_single_save)
            use_userbot = not str(chat_id).startswith("-100")
            _queued_keys.add(key)
            _queue.append(DownloadItem(
                key=key, chat_id=chat_id, msg_id=msg_id, size=size, name=name,
                mime_type=mime, file_unique_id=uniq, use_userbot=use_userbot,
                token=token, encoded=encoded,
                reply_chat_id=msg.chat.id if msg else uid,
                reply_msg_id=msg.id if msg else 0,
                dl_id=chat_id if not use_userbot else None,
                on_ready_edit=(msg, cur_rt) if msg else None,
                silent=True,
                job_id=job_id,
            ))
            _ensure_worker()
            if msg is not None:
                try:
                    await msg.edit_reply_markup(build_single_dl_markup(
                        chat_id, msg_id, save_label="↓ 0%", warm_label=cur_warm_label, active_route=cur_rt,
                        token=token, encoded=encoded, name=name,
                    ))
                except Exception:
                    pass
            await cq.answer(f"💾 Saving {name}…")
            return

        if op == "wm" and len(parts) >= 4:
            chat_id, msg_id = int(parts[2]), int(parts[3])
            job_id = f"s:{chat_id}:{msg_id}"
            get_toast = getattr(prewarm_hooks, "get_warm_job_toast", None)
            is_warm_active_fn = getattr(prewarm_hooks, "is_warm_job_active", None)
            existing_toast = get_toast(job_id) if get_toast is not None else None
            if existing_toast and (is_warm_active_fn is None or is_warm_active_fn(job_id)):
                await cq.answer(existing_toast)
                return
            cur_rt = _live_msg_route(msg)
            cur_saved, _w, cur_save_lbl = _live_msg_states(msg)
            name, size, _m, uniq, encoded = await _resolve_callback_media(cq, chat_id, msg_id)
            use_userbot = not str(chat_id).startswith("-100")

            existing_disk = await ls.find_ready_any(
                chat_id=chat_id, msg_id=msg_id, unique_id=uniq, name=name, size=size,
            )
            if existing_disk is not None:
                await _edit_msg_saved_state(
                    msg,
                    int(existing_disk.get("chat_id") or chat_id),
                    int(existing_disk.get("msg_id") or msg_id),
                    pinned=bool(existing_disk.get("pinned")),
                    active_route=cur_rt, token=token, encoded=encoded, name=name,
                    size=int(existing_disk.get("size") or size or 0),
                )
                await cq.answer("💾 Already saved on storage — no Pre-Warm needed")
                return

            is_warmed_fn = getattr(prewarm_hooks, "is_already_warmed", None)
            if is_warmed_fn is not None and await is_warmed_fn(chat_id, msg_id, size, use_userbot=use_userbot):
                _remember_msg_live(msg, warm_label="⚡ On", route=cur_rt or None)
                if msg is not None:
                    try:
                        await msg.edit_reply_markup(build_single_dl_markup(
                            chat_id, msg_id, saved=cur_saved, save_label=cur_save_lbl,
                            warm_label="⚡ On", active_route=cur_rt,
                            token=token, encoded=encoded, name=name,
                        ))
                    except Exception:
                        pass
                await cq.answer("🔥 Already warmed in cache")
                return

            async def _on_single_warm(job: dict) -> None:
                if msg is None:
                    return
                live_s, _live_w, live_sv = _live_msg_states(msg)
                live_rt = _live_msg_route(msg)
                st = job.get("state")
                lbl = "⚡ On" if st == "ready" else ("⚡Pre" if st in ("stopped", "failed", "cancelled") else "⚡ …")
                _remember_msg_live(msg, warm_label=lbl)
                try:
                    await msg.edit_reply_markup(build_single_dl_markup(
                        chat_id, msg_id, saved=(live_s or cur_saved), save_label=(live_sv or cur_save_lbl),
                        warm_label=lbl, active_route=(live_rt or cur_rt), token=token, encoded=encoded, name=name,
                    ))
                except Exception:
                    pass

            _remember_msg_live(msg, warm_label="⚡ …", route=cur_rt or None)
            reg_fn = getattr(prewarm_hooks, "register_warm_job", None)
            if reg_fn is not None:
                reg_fn(job_id, 1, on_progress=_on_single_warm)
            ok, note = prewarm_hooks.enqueue_prewarm_direct(
                chat_id, msg_id, name, size,
                use_userbot=use_userbot,
                reply_chat_id=msg.chat.id if msg else uid,
                reply_msg_id=msg.id if msg else 0,
                silent=True,
                job_id=job_id,
            )
            fin_fn = getattr(prewarm_hooks, "finalize_warm_job_total", None)
            if fin_fn is not None:
                fin_fn(job_id, 1 if ok else 0)
            if ok and msg is not None:
                try:
                    await msg.edit_reply_markup(build_single_dl_markup(
                        chat_id, msg_id, saved=cur_saved, save_label=cur_save_lbl, warm_label="⚡ …",
                        active_route=cur_rt, token=token, encoded=encoded, name=name,
                    ))
                except Exception:
                    pass
            elif not ok:
                _remember_msg_live(msg, warm_label="⚡Pre")
            await cq.answer(note, show_alert=not ok)
            return

        if op == "rt" and len(parts) >= 5 and msg is not None:
            chat_id, msg_id, target_rt = int(parts[2]), int(parts[3]), parts[4]
            _remember_msg_live(msg, route=target_rt)
            cur_s, cur_warm_label, cur_save_lbl = _live_msg_states(msg)
            name, size, _m, uniq, encoded = await _resolve_callback_media(cq, chat_id, msg_id)
            links = _links_for_route(token, encoded, name, route=target_rt)
            cur_text = getattr(msg, "text", "") or ""
            doc = await ls.get_doc(ls.make_key(chat_id, msg_id))
            is_saved_msg = bool(cur_s or "Saved to storage" in cur_text or "Already saved locally" in cur_text)
            if is_saved_msg and doc is not None and doc.get("status") == "ready":
                is_pinned = bool(doc.get("pinned"))
                new_text = (
                    f"<blockquote expandable>💾 <b>Saved to storage</b> · <b>{escape(name)}</b> · <b>{dl_link.human_size(size)}</b>\n\n"
                    f"{_format_links_html(links)}</blockquote>\n\n"
                    "<i>Streaming from disk · zero Telegram fetch</i>"
                )
                markup = build_saved_dl_markup(
                    chat_id, msg_id, pinned=is_pinned, active_route=target_rt,
                    token=token, encoded=encoded, name=name,
                )
            else:
                if str(chat_id).startswith("-100"):
                    new_text = dl_link._format_pool_reply(name, size, links, already_pooled=True)
                else:
                    new_text = dl_link._format_single_reply(
                        name, size, links, "Userbot stream · keep link private",
                    )
                is_ready = (await ls.find_ready_any(chat_id=chat_id, msg_id=msg_id, unique_id=uniq, name=name, size=size)) is not None
                markup = build_single_dl_markup(
                    chat_id, msg_id, saved=is_ready, save_label=cur_save_lbl, warm_label=cur_warm_label, active_route=target_rt,
                    token=token, encoded=encoded, name=name,
                )
            try:
                await msg.edit_text(new_text, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True, reply_markup=markup)
            except Exception as exc:
                if not _is_not_modified_error(exc) and _is_button_url_error(exc):
                    try:
                        await msg.edit_text(new_text, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True, reply_markup=_strip_url_buttons(markup))
                    except Exception:
                        pass
            await cq.answer(f"Route: {target_rt.upper()}")
            return

        if op == "pn" and len(parts) >= 4 and msg is not None:
            chat_id, msg_id = int(parts[2]), int(parts[3])
            cur_rt = _current_msg_route(msg)
            key = ls.make_key(chat_id, msg_id)
            doc = await ls.get_doc(key)
            if doc is None:
                await cq.answer("File not in local storage", show_alert=True)
                return
            want = not bool(doc.get("pinned"))
            await ls.set_pinned(key, want)
            name, _sz, _m, _u, encoded = await _resolve_callback_media(cq, chat_id, msg_id)
            try:
                await msg.edit_reply_markup(build_saved_dl_markup(
                    chat_id, msg_id, pinned=want, active_route=cur_rt,
                    token=token, encoded=encoded, name=doc.get("name") or name,
                ))
            except Exception:
                pass
            await cq.answer("📌 Pinned" if want else "Unpinned")
            return

        if op == "sb" and len(parts) >= 3:
            batch_id = parts[2]
            job_id = f"b:{batch_id}"
            existing_toast = get_save_job_toast(job_id)
            cur_job = _SAVE_JOBS.get(job_id)
            if existing_toast and cur_job and cur_job.get("gen") == _save_generation and cur_job.get("state") == "saving":
                await cq.answer(existing_toast)
                return
            cur_rt = _live_msg_route(msg)
            _cur_saved, cur_warm_label, _cur_sv_lbl = _live_msg_states(msg)
            policy = _policy()
            if not policy.enabled:
                await cq.answer("Local Downloads disabled", show_alert=True)
                return
            doc = await ls.get_playlist(batch_id)
            if not doc or not doc.get("entries"):
                await cq.answer("Batch expired", show_alert=True)
                return

            async def _on_batch_save(job: dict) -> None:
                if msg is None:
                    return
                _s, live_w, _sv = _live_msg_states(msg)
                live_rt = _live_msg_route(msg)
                st = job.get("state")
                is_done = st == "ready"
                if is_done:
                    lbl = "✓Done"
                elif st in ("failed", "cancelled", "partial"):
                    ok_n = max(0, int(job.get("done", 0)) - int(job.get("errors", 0)))
                    lbl = "↓Save" if ok_n == 0 else f"⚠ {ok_n}/{job['total']}"
                else:
                    lbl = f"↓ {job['done']}/{job['total']}"
                _remember_msg_live(msg, saved=is_done, save_label=lbl)
                try:
                    await msg.edit_reply_markup(build_batch_dl_markup(
                        batch_id, saved=is_done, save_label=lbl, warm_label=(live_w or cur_warm_label),
                        active_route=(live_rt or cur_rt), token=token,
                    ))
                except Exception:
                    pass

            valid_entries = [e for e in doc["entries"] if int(e.get("chat_id") or 0) and int(e.get("msg_id") or 0)]
            register_save_job(job_id, len(valid_entries), on_progress=_on_batch_save)
            queued_n = 0
            already_n = 0
            skipped_size_n = 0
            for ent in valid_entries:
                cid = int(ent.get("chat_id") or 0)
                mid = int(ent.get("msg_id") or 0)
                ename = str(ent.get("name") or f"file_{mid}.mkv")
                esz = int(ent.get("size") or 0)
                if await ls.find_ready_any(
                    chat_id=cid, msg_id=mid, unique_id=ent.get("file_unique_id"), name=ename, size=esz,
                ) is not None:
                    already_n += 1
                    continue
                k = ls.make_key(cid, mid)
                if k in _queued_keys or (_current and _current.get("key") == k):
                    continue
                if esz and esz > policy.max_bytes:
                    skipped_size_n += 1
                    continue
                _queued_keys.add(k)
                _queue.append(DownloadItem(
                    key=k, chat_id=cid, msg_id=mid, size=esz,
                    name=ename, mime_type="application/octet-stream",
                    file_unique_id=ent.get("file_unique_id"),
                    use_userbot=not str(cid).startswith("-100"),
                    token=token, encoded=str(ent.get("encoded") or ""),
                    reply_chat_id=msg.chat.id if msg else uid,
                    reply_msg_id=msg.id if msg else 0,
                    dl_id=cid if str(cid).startswith("-100") else None,
                    silent=True,
                    job_id=job_id,
                ))
                queued_n += 1
            finalize_save_job_total(job_id, queued_n)
            if queued_n:
                _ensure_worker()
            all_done = bool(valid_entries) and queued_n == 0 and already_n == len(valid_entries)
            lbl = "✓Done" if all_done else (f"↓ 0/{queued_n}" if queued_n > 1 else ("↓ 0%" if queued_n == 1 else "↓Save"))
            _remember_msg_live(msg, saved=all_done, save_label=lbl, route=cur_rt or None)
            if msg is not None:
                try:
                    await msg.edit_reply_markup(build_batch_dl_markup(
                        batch_id, saved=all_done, save_label=lbl, warm_label=cur_warm_label, active_route=cur_rt, token=token,
                    ))
                except Exception:
                    pass
            if queued_n:
                sb_toast = f"💾 Saving {queued_n} file(s)…"
            elif skipped_size_n and already_n + skipped_size_n == len(valid_entries):
                sb_toast = f"⚠️ {skipped_size_n} file(s) exceed {policy.max_gb} GB limit"
            else:
                sb_toast = "💾 All files already saved/queued"
            await cq.answer(sb_toast, show_alert=bool(skipped_size_n and not queued_n))
            return

        if op == "wb" and len(parts) >= 3:
            batch_id = parts[2]
            job_id = f"b:{batch_id}"
            get_toast = getattr(prewarm_hooks, "get_warm_job_toast", None)
            is_warm_active_fn = getattr(prewarm_hooks, "is_warm_job_active", None)
            existing_toast = get_toast(job_id) if get_toast is not None else None
            if existing_toast and (is_warm_active_fn is None or is_warm_active_fn(job_id)):
                await cq.answer(existing_toast)
                return
            cur_rt = _live_msg_route(msg)
            cur_saved, _cur_w, cur_save_lbl = _live_msg_states(msg)
            doc = await ls.get_playlist(batch_id)
            if not doc or not doc.get("entries"):
                await cq.answer("Batch expired", show_alert=True)
                return

            async def _on_batch_warm(job: dict) -> None:
                if msg is None:
                    return
                live_s, _live_w, live_sv = _live_msg_states(msg)
                live_rt = _live_msg_route(msg)
                st = job.get("state")
                lbl = "⚡ On" if st == "ready" else ("⚡Pre" if st in ("stopped", "failed", "cancelled") else f"⚡ {job['done']}/{job['total']}")
                _remember_msg_live(msg, warm_label=lbl)
                try:
                    await msg.edit_reply_markup(build_batch_dl_markup(
                        batch_id, saved=(live_s or cur_saved), save_label=(live_sv or cur_save_lbl),
                        warm_label=lbl, active_route=(live_rt or cur_rt), token=token,
                    ))
                except Exception:
                    pass

            valid_entries = [e for e in doc["entries"] if int(e.get("chat_id") or 0) and int(e.get("msg_id") or 0)]
            reg_fn = getattr(prewarm_hooks, "register_warm_job", None)
            if reg_fn is not None and valid_entries:
                reg_fn(job_id, len(valid_entries), on_progress=_on_batch_warm)

            is_warmed_fn = getattr(prewarm_hooks, "is_already_warmed", None)
            queued_n = 0
            saved_skip = 0
            cached_skip = 0
            for ent in valid_entries:
                cid = int(ent.get("chat_id") or 0)
                mid = int(ent.get("msg_id") or 0)
                ename = str(ent.get("name") or f"file_{mid}.mkv")
                esz = int(ent.get("size") or 0)
                use_ub = not str(cid).startswith("-100")
                if await ls.find_ready_any(
                    chat_id=cid, msg_id=mid, unique_id=ent.get("file_unique_id"), name=ename, size=esz,
                ) is not None:
                    saved_skip += 1
                    continue
                if is_warmed_fn is not None and await is_warmed_fn(cid, mid, esz, use_userbot=use_ub):
                    cached_skip += 1
                    continue
                ok, note = prewarm_hooks.enqueue_prewarm_direct(
                    cid, mid, ename, esz,
                    use_userbot=use_ub,
                    reply_chat_id=msg.chat.id if msg else uid,
                    reply_msg_id=msg.id if msg else 0,
                    silent=True,
                    job_id=job_id,
                )
                if ok:
                    queued_n += 1
                elif "disabled" in (note or "").lower():
                    fin_fn = getattr(prewarm_hooks, "finalize_warm_job_total", None)
                    if fin_fn is not None:
                        fin_fn(job_id, 0)
                    await cq.answer(note, show_alert=True)
                    return

            fin_fn = getattr(prewarm_hooks, "finalize_warm_job_total", None)
            if fin_fn is not None:
                fin_fn(job_id, queued_n)
            all_saved = bool(valid_entries) and saved_skip == len(valid_entries)
            all_ready = bool(valid_entries) and not queued_n and (saved_skip + cached_skip == len(valid_entries))
            lbl = (
                f"⚡ 0/{queued_n}"
                if queued_n > 1
                else ("⚡ …" if queued_n == 1 else ("⚡ On" if all_ready else "⚡Pre"))
            )
            _remember_msg_live(msg, warm_label=lbl, route=cur_rt or None)
            if valid_entries and msg is not None:
                try:
                    await msg.edit_reply_markup(build_batch_dl_markup(
                        batch_id, saved=(cur_saved or all_saved),
                        save_label=("✓Done" if all_saved else cur_save_lbl),
                        warm_label=lbl, active_route=cur_rt, token=token,
                    ))
                except Exception:
                    pass
            if queued_n:
                toast_txt = f"🔥 Warming {queued_n} file(s)…"
            elif saved_skip == len(valid_entries) and valid_entries:
                toast_txt = "💾 All files already saved on storage"
            elif cached_skip:
                toast_txt = "🔥 All files already warmed in cache"
            else:
                toast_txt = "All files already queued/warming"
            await cq.answer(toast_txt)
            return

        if op == "rb" and len(parts) >= 4 and msg is not None:
            batch_id, target_rt = parts[2], parts[3]
            _remember_msg_live(msg, route=target_rt)
            cur_saved, cur_warm_label, cur_save_lbl = _live_msg_states(msg)
            doc = await ls.get_playlist(batch_id)
            if not doc or not doc.get("entries"):
                await cq.answer("Batch expired", show_alert=True)
                return
            blocks = []
            for ent in doc["entries"]:
                ename = str(ent.get("name") or "file.mkv")
                eenc = str(ent.get("encoded") or "")
                esz = int(ent.get("size") or 0)
                elinks = _links_for_route(token, eenc, ename, route=target_rt)
                blocks.append(f"📄 <b>{escape(ename)}</b> ({dl_link.human_size(esz)})\n{_format_links_html(elinks)}")
            mode_note = f"{'LAN' if target_rt == 'lan' else 'Tailnet'} · keep links private"
            msgs = dl_link._chunk_blocks(f"🔗 <b>Batch · {len(blocks)} links</b>", blocks, f"\n\n<i>{mode_note}</i>", max_chars=3500)
            b_markup = build_batch_dl_markup(
                batch_id, saved=cur_saved, save_label=cur_save_lbl, warm_label=cur_warm_label, active_route=target_rt, token=token,
            )

            target_chat = int(doc.get("msg_chat_id") or msg.chat.id)
            stored_ids = [int(x) for x in (doc.get("msg_ids") or []) if int(x or 0) > 0]

            async def _edit_chunk(target_mid: int, chunk_text: str, chunk_mk):
                if int(target_mid or 0) == int(getattr(msg, "id", 0) or -1):
                    try:
                        await msg.edit_text(
                            chunk_text, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
                            reply_markup=chunk_mk,
                        )
                    except Exception as exc1:
                        if not _is_not_modified_error(exc1):
                            if chunk_mk is not None and _is_button_url_error(exc1):
                                await msg.edit_text(
                                    chunk_text, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
                                    reply_markup=_strip_url_buttons(chunk_mk),
                                )
                            else:
                                LOGGER.warning(f"[DLACT] edit trigger chunk {target_mid} failed: {exc1}")
                    return int(target_mid or 0)
                try:
                    await client.edit_message_text(
                        chat_id=target_chat, message_id=int(target_mid), text=chunk_text,
                        parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
                        reply_markup=chunk_mk,
                    )
                except Exception as exc1:
                    if not _is_not_modified_error(exc1):
                        if chunk_mk is not None and _is_button_url_error(exc1):
                            await client.edit_message_text(
                                chat_id=target_chat, message_id=int(target_mid), text=chunk_text,
                                parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
                                reply_markup=_strip_url_buttons(chunk_mk),
                            )
                        else:
                            LOGGER.warning(f"[DLACT] edit chunk {target_mid} failed: {exc1}")
                return int(target_mid)

            if not stored_ids:
                # Legacy batch without tracked chunk IDs: edit the triggered message with its matching chunk
                try:
                    await _edit_chunk(getattr(msg, "id", 0), msgs[-1], b_markup)
                except Exception:
                    pass
                await cq.answer(f"Route: {target_rt.upper()}")
                return

            new_ids = []
            for idx, chunk_text in enumerate(msgs):
                chunk_mk = b_markup if idx == len(msgs) - 1 else None
                if idx < len(stored_ids):
                    try:
                        eid = await _edit_chunk(stored_ids[idx], chunk_text, chunk_mk)
                        if eid:
                            new_ids.append(eid)
                    except Exception:
                        new_ids.append(stored_ids[idx])
                else:
                    try:
                        sent = await client.send_message(
                            chat_id=msg.chat.id, text=chunk_text,
                            parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
                            reply_markup=chunk_mk,
                        )
                        if getattr(sent, "id", None):
                            new_ids.append(int(sent.id))
                    except Exception:
                        pass
            if len(stored_ids) > len(msgs) and hasattr(client, "delete_messages"):
                try:
                    await client.delete_messages(msg.chat.id, stored_ids[len(msgs):])
                except Exception:
                    pass
            if new_ids and new_ids != stored_ids:
                await ls.update_playlist_messages(batch_id, msg.chat.id, new_ids)
            await cq.answer(f"Route: {target_rt.upper()}")
            return

        await cq.answer()
    except Exception as exc:
        LOGGER.warning(f"[DLACT] callback error: {exc}")
        try:
            await cq.answer("Action failed", show_alert=False)
        except Exception:
            pass
