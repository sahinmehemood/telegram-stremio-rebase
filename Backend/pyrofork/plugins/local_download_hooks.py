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
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from pyrogram import Client, enums, filters
from pyrogram.types import CallbackQuery, Message

import Backend.pyrofork.bot as botmod
from Backend import db
from Backend.helper import local_storage as ls
from Backend.helper.dl_jobs import (
    BackgroundJobTracker,
    load_dl_common,
    notify_dm,
    real_stream_active,
)
from Backend.helper.encrypt import encode_string
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER

try:
    import aiofiles
except ImportError:
    aiofiles = None  # type: ignore[assignment]

_c = load_dl_common(__file__)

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
    on_ready_edit: Optional[tuple] = None  # (msg_obj, route_hint)
    silent: bool = False
    job_id: str = ""


_queue: deque[DownloadItem] = deque()
_queued_keys: set[str] = set()
_worker_task: Optional[asyncio.Task] = None
_active_task: Optional[asyncio.Task] = None
_current: Optional[Dict[str, Any]] = None
_cancel_keys: set[str] = set()

_save_tracker = BackgroundJobTracker(max_jobs=128, throttle_s=4.2)
_SAVE_JOBS: Dict[str, Dict[str, Any]] = _save_tracker.jobs

#----- Re-exported markup & live-state helpers (preserved for tests & callers)
_MSG_LIVE = _c._MSG_LIVE
_remember_msg_live = _c.remember_msg_live
_live_msg_route = _c.live_msg_route
_live_msg_states = _c.live_msg_states
_valid_tg_button_url = _c.valid_tg_button_url
_strip_url_buttons = _c.strip_url_buttons
build_single_dl_markup = _c.build_single_dl_markup
build_batch_dl_markup = _c.build_batch_dl_markup
build_saved_dl_markup = _c.build_saved_dl_markup


def _policy() -> ls.LocalPolicy:
    return ls.build_local_policy(SettingsManager.current().to_dict())


async def _safe_edit_text(edit_coro_factory, markup: Any, *, log_label: str = "edit") -> None:
    try:
        await edit_coro_factory(markup)
    except Exception as exc:
        if _c.is_not_modified_error(exc):
            return
        if markup is not None and _c.is_button_url_error(exc):
            try:
                await edit_coro_factory(_strip_url_buttons(markup))
                return
            except Exception:
                pass
        LOGGER.warning(f"[DLACT] {log_label} failed: {exc}")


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
    links = _c.links_for_route(token, encoded, name, route=active_route)
    saved_text = _c.render_saved_card_text(name, size, links)
    saved_mk = build_saved_dl_markup(
        chat_id, msg_id, pinned=pinned, active_route=active_route,
        token=token, encoded=encoded, name=name,
    )
    _remember_msg_live(msg, saved=True, save_label="✓Done", route=active_route or None)
    try:
        await msg.edit_text(
            saved_text,
            parse_mode=enums.ParseMode.HTML,
            disable_web_page_preview=True,
            reply_markup=saved_mk,
        )
    except Exception as exc:
        if _c.is_not_modified_error(exc):
            return
        await _c.safe_edit_markup(msg, saved_mk)


#----- Save job tracking
def register_save_job(job_id: str, total: int, on_progress=None) -> Dict[str, Any]:
    return _save_tracker.register(
        job_id,
        total,
        "saving",
        on_progress=on_progress,
        errors=0,
        pct=0,
        written=0,
        total_size=0,
        speed_mbs=0.0,
        active_name="",
    )


def finalize_save_job_total(job_id: str, queued_total: int) -> None:
    _save_tracker.finalize_total(job_id, queued_total)


def get_save_job_toast(job_id: str) -> Optional[str]:
    job = _save_tracker.get(job_id)
    if not job:
        return None
    state = job.get("state")
    if state == "ready":
        if job["total"] > 1:
            return f"💾 Saved {job['done']}/{job['total']} file(s) to storage"
        return "💾 Saved to phone storage"
    if state == "failed":
        return "⚠️ Save failed — tap Save again to retry"
    if state == "cancelled":
        return "🛑 Save cancelled — tap Save again to retry"
    if state == "partial":
        ok_n = max(0, int(job["done"]) - int(job.get("errors", 0)))
        return f"⚠️ Saved {ok_n}/{job['total']} ({job.get('errors', 0)} failed)"
    if state == "paused":
        if job["total"] > 1:
            return f"⏸ Paused {job['done']}/{job['total']} (streaming active) — auto-resumes"
        return f"⏸ Paused at {job['pct']}% (streaming active) — auto-resumes"
    if state == "saving":
        if job["total"] > 1:
            cur_part = (
                f" · {job['active_name'][:24]} {job['pct']}% ({job['speed_mbs']:.1f} MB/s)"
                if job.get("active_name") else ""
            )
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
    paused: bool = False,
) -> None:
    jid = getattr(item, "job_id", "") or ""
    if not jid:
        return
    job = _save_tracker.get(jid)
    if not job:
        return
    job["active_name"] = item.name or ""
    job["written"] = int(written or 0)
    job["total_size"] = int(total_size or item.size or 0)
    job["speed_mbs"] = float(speed_mbs or 0.0)
    was_paused = job.get("state") == "paused"
    if paused:
        if was_paused:
            return
        job["state"] = "paused"
    elif was_paused and not error and not cancelled:
        job["state"] = "saving"
    if done and not error and not cancelled:
        job["pct"] = 100
    elif total_size and not error and not cancelled:
        job["pct"] = int(min(100, round(100.0 * written / total_size)))
    elif not error and not cancelled and not paused:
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
    finished = job["state"] in ("ready", "failed", "cancelled", "partial")
    await _save_tracker.notify_progress(job, force=bool(finished or done or error or cancelled or paused))


def _progress_bar(ratio: float, width: int = 10) -> str:
    ratio = max(0.0, min(1.0, ratio))
    filled = int(round(ratio * width))
    return "█" * filled + "░" * (width - filled)


#----- Background download worker
def _ensure_worker() -> None:
    global _worker_task
    if _worker_task is None or _worker_task.done():
        _worker_task = asyncio.create_task(_worker())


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
                await notify_dm(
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
        sz = int(existing.get("size") or item.size or 0)
        await _advance_save_job(item, written=sz, total_size=sz, done=True)
        if not getattr(item, "silent", False):
            links = _c.links_for_route(item.token, item.encoded, item.name)
            await notify_dm(
                item.reply_chat_id,
                item.reply_msg_id,
                f"<blockquote expandable>💾 <b>Already on disk</b> · <b>{escape(item.name)}</b>\n\n"
                f"{_c.format_links_html(links)}</blockquote>",
            )
        return

    if real_stream_active():
        existing_doc = await ls.get_doc(item.key)
        prev_bytes = int((existing_doc or {}).get("progress_bytes") or 0)
        tot_sz = int((existing_doc or {}).get("size") or item.size or 0)
        if existing_doc:
            await ls.upsert_doc(item.key, {"status": "paused", "progress_bytes": prev_bytes})
        await _advance_save_job(item, written=prev_bytes, total_size=tot_sz, paused=True)
        _queue.appendleft(item)
        _queued_keys.add(item.key)
        await asyncio.sleep(5.0)
        return

    existing_doc = await ls.get_doc(item.key)
    prev_path = str((existing_doc or {}).get("file_path") or "")
    prev_part = prev_path + ".part" if prev_path else ""
    if prev_path and os.path.isfile(prev_part):
        file_path = prev_path
        part_path = prev_part
    else:
        await ls.prune_expired_and_over_budget(policy, reserve_bytes=item.size)
        file_path = ls.allocate_file_path(policy.directory, item.name, item.key)
        part_path = file_path + ".part"

    streamer, index, extras, parallelism, prefetch = await _c.resolve_streamer(
        use_userbot=item.use_userbot, chat_id=item.chat_id, msg_id=item.msg_id,
    )
    file_id = await streamer.get_file_properties(chat_id=item.chat_id, message_id=item.msg_id)
    total_size = int(getattr(file_id, "file_size", 0) or item.size or 0)
    if total_size <= 0:
        raise RuntimeError("File size unknown.")
    if total_size > policy.max_bytes:
        raise RuntimeError(
            f"File ({total_size / (1024 ** 3):.2f} GB) exceeds Max Storage ({policy.max_gb} GB)."
        )

    resume_raw = os.path.getsize(part_path) if os.path.isfile(part_path) else 0
    start_offset = ((min(resume_raw, total_size)) // _DL_CHUNK_BYTES) * _DL_CHUNK_BYTES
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
            "progress_bytes": start_offset,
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
        "downloaded": start_offset,
        "started_at": time.time(),
    }

    written = start_offset
    cancelled = False
    yielded_for_stream = False
    if resume_raw < total_size:
        remaining_bytes = max(0, total_size - start_offset)
        part_count = math.ceil(remaining_bytes / _DL_CHUNK_BYTES)
        last_part_cut = (total_size % _DL_CHUNK_BYTES) or _DL_CHUNK_BYTES
        gen = await streamer.prefetch_stream(
            file_id=file_id,
            client_index=index,
            offset=start_offset,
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

        last_flush = time.time()
        last_ui_edit = last_flush
        started_dl = last_flush
        await _advance_save_job(item, written=written, total_size=total_size)
        try:
            if aiofiles is None:
                raise RuntimeError("aiofiles is unavailable")
            os.makedirs(os.path.dirname(file_path), exist_ok=True)
            open_mode = "r+b" if start_offset > 0 and os.path.isfile(part_path) else "wb"
            async with aiofiles.open(part_path, open_mode) as fh:
                if open_mode == "r+b":
                    await fh.truncate(start_offset)
                    await fh.seek(start_offset)
                async for chunk in gen:
                    if item.key in _cancel_keys:
                        cancelled = True
                        break
                    if real_stream_active():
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
                        spd = ((written - start_offset) / (1024 * 1024)) / max(0.1, now - started_dl)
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
            if cancelled:
                ls._remove_file_quiet(part_path)
    else:
        written = total_size

    if yielded_for_stream:
        await ls.upsert_doc(item.key, {"status": "paused", "progress_bytes": written})
        await _advance_save_job(item, written=written, total_size=total_size, paused=True)
        if item.status_message is not None:
            pct = 100.0 * written / total_size if total_size else 0.0
            try:
                await item.status_message.edit_text(
                    f"⏸ <b>Paused ({pct:.0f}%)</b> · <code>{escape(item.name)}</code>\n"
                    "<i>Resumes automatically when streaming ends</i>",
                    parse_mode=enums.ParseMode.HTML,
                )
            except Exception:
                pass
        if item.key not in _queued_keys:
            _queue.appendleft(item)
            _queued_keys.add(item.key)
        await asyncio.sleep(5.0)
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
        await notify_dm(item.reply_chat_id, item.reply_msg_id, c_text)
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

    links = _c.links_for_route(item.token, item.encoded, item.name)
    saved_text = _c.render_saved_card_text(item.name, written, links)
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
                        item.reply_chat_id, saved_text,
                        reply_to_message_id=item.reply_msg_id or None,
                        parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
                        reply_markup=saved_markup,
                    )
                except Exception:
                    await client.send_message(
                        item.reply_chat_id, saved_text,
                        reply_to_message_id=item.reply_msg_id or None,
                        parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
                        reply_markup=_strip_url_buttons(saved_markup),
                    )
        except Exception:
            pass
    if item.on_ready_edit is not None:
        orig_msg, rt_hint = item.on_ready_edit
        await _c.safe_edit_markup(
            orig_msg,
            build_single_dl_markup(
                item.chat_id, item.msg_id, saved=True, active_route=rt_hint,
                token=item.token, encoded=item.encoded, name=item.name,
            ),
        )


def _cleanup_cancelled_keys(keys: set[str]) -> None:
    if not keys:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    for k in keys:
        try:
            loop.create_task(ls.delete_local_file(k))
        except Exception:
            pass


def cancel_local_downloads(key: Optional[str] = None) -> int:
    """Cancel a specific download by key, or all active/queued downloads when key is None."""
    if key is None:
        dropped = len(_queue)
        cancelled_jids = {getattr(it, "job_id", "") for it in _queue if getattr(it, "job_id", "")}
        cancelled_keys = {it.key for it in _queue}
        _queue.clear()
        _queued_keys.clear()
        if _current is not None:
            _cancel_keys.add(_current["key"])
            dropped += 1
        if _active_task is not None and not _active_task.done():
            _active_task.cancel()
        else:
            _save_tracker.mark_cancelled(cancelled_jids, to_state="cancelled")
        _cleanup_cancelled_keys(cancelled_keys)
        return dropped
    count = 0
    cancelled_jids: set[str] = set()
    cancelled_keys: set[str] = set()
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
            cancelled_keys.add(it.key)
            if getattr(it, "job_id", ""):
                cancelled_jids.add(it.job_id)
            count += 1
        else:
            kept.append(it)
    _queue.extend(kept)
    _save_tracker.mark_cancelled(cancelled_jids, to_state="cancelled")
    _cleanup_cancelled_keys(cancelled_keys)
    return count


async def clear_local_downloads(*, include_pinned: bool = False) -> dict:
    """Cancel active downloads and remove stored files from disk + Mongo."""
    _save_tracker.clear()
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


#----- /download subcommand handlers
async def _cmd_download_status(message: Message, _args: List[str]) -> None:
    snap = await local_storage_snapshot()
    act = snap["active"]
    act_line = f"\n• Downloading: <code>{escape(act['name'])}</code> ({act['pct']}%)" if act else ""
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


async def _cmd_download_list(message: Message, _args: List[str]) -> None:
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
    lines = [f"💾 <b>Local Files</b> ({snap['used_gb']} / {snap['max_gb']} GB)\n"]
    for idx, f in enumerate(files[:15], 1):
        badge = "📌 " if f["pinned"] else ""
        ttl = "pinned" if f["pinned"] else (
            f"{int(f['expires_in_hours'] // 24)}d {int(f['expires_in_hours'] % 24)}h left"
            if f["expires_in_hours"] is not None else "no expiry"
        )
        lines.append(
            f"{idx}. {badge}<code>{escape(f['name'])}</code> · "
            f"<b>{_c.human_size(f['size'])}</b> ({ttl})"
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


async def _cmd_download_cancel(message: Message, _args: List[str]) -> None:
    dropped = cancel_local_downloads(None)
    await message.reply_text(
        f"🛑 Cancelled local downloads ({dropped} active/queued cleared).",
        quote=True,
    )


async def _cmd_download_pin(message: Message, args: List[str], *, want_pin: bool) -> None:
    sub = "pin" if want_pin else "unpin"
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
        await message.reply_text(
            "Entry not found — run <code>/downloads</code> first.",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    await ls.set_pinned(target_doc["_id"], want_pin)
    state = "📌 Pinned" if want_pin else "Unpinned"
    await message.reply_text(
        f"{state}: <code>{escape(target_doc.get('name') or 'file')}</code>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )


async def _cmd_download_clear(message: Message, args: List[str]) -> None:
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


_DOWNLOAD_SUBCMDS = {
    "status": _cmd_download_status,
    "list": _cmd_download_list,
    "cancel": _cmd_download_cancel,
    "pin": lambda m, a: _cmd_download_pin(m, a, want_pin=True),
    "unpin": lambda m, a: _cmd_download_pin(m, a, want_pin=False),
    "clear": _cmd_download_clear,
}


def _build_download_item(
    target: Message,
    resolved: Dict[str, Any],
    token: str,
    reply_msg: Message,
    *,
    status_message: Optional[Message] = None,
) -> DownloadItem:
    t_obj = getattr(target, "document", None) or getattr(target, "video", None)
    mime = getattr(t_obj, "mime_type", None) or "application/octet-stream"
    fwd = _c.forward_channel(target)
    source_key = ls.make_key(fwd[0], fwd[1]) if (fwd is not None and fwd[1]) else None
    return DownloadItem(
        key=ls.make_key(resolved["chat_id"], resolved["msg_id"]),
        chat_id=resolved["chat_id"],
        msg_id=resolved["msg_id"],
        size=int(resolved["size"] or 0),
        name=resolved["name"],
        mime_type=mime,
        file_unique_id=resolved["unique_id"],
        use_userbot=resolved["use_userbot"],
        token=token,
        encoded=resolved["encoded"],
        reply_chat_id=reply_msg.chat.id,
        reply_msg_id=reply_msg.id,
        dl_id=resolved["dl_id"],
        source_key=source_key,
        status_message=status_message,
    )


async def _enqueue_album_downloads(
    client: Client,
    message: Message,
    targets: List[Message],
    token: str,
    policy: ls.LocalPolicy,
    dl_id: Optional[int],
) -> None:
    queued_n = 0
    for t in targets:
        t_media = _c.media_of(t)
        if t_media is None:
            continue
        t_name, t_size = t_media
        if t_size and t_size > policy.max_bytes:
            continue
        uid = _c.media_unique_id(t)
        if await ls.find_ready_any(unique_id=uid, name=t_name, size=t_size) is not None:
            continue
        try:
            resolved = await _c.resolve_media_target(client, t, dl_id=dl_id, encode_payload=True)
        except Exception:
            continue
        if resolved is None:
            continue
        t_key = ls.make_key(resolved["chat_id"], resolved["msg_id"])
        if t_key in _queued_keys or (_current and _current.get("key") == t_key):
            continue
        _queued_keys.add(t_key)
        _queue.append(_build_download_item(t, resolved, token, message))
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


async def _enqueue_single_download(
    client: Client,
    message: Message,
    target: Message,
    media: tuple[str, int],
    token: str,
    policy: ls.LocalPolicy,
    dl_id: Optional[int],
) -> None:
    name, size = media
    if size and size > policy.max_bytes:
        await message.reply_text(
            f"⚠️ File is <b>{_c.human_size(size)}</b>, which exceeds your <b>{policy.max_gb} GB</b> storage budget.",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    unique_id = _c.media_unique_id(target)
    existing = await ls.find_ready_any(unique_id=unique_id, name=name, size=size)
    if existing is not None:
        enc = existing.get("encoded") or ""
        ex_chat = int(existing.get("chat_id") or 0)
        ex_msg = int(existing.get("msg_id") or 0)
        if not enc:
            payload = (
                _c.pool_payload(ex_chat, ex_msg)
                if str(ex_chat).startswith("-100")
                else _c.link_payload(ex_chat, ex_msg)
            )
            enc = await encode_string(payload)
        links = _c.links_for_route(token, enc, name)
        await message.reply_text(
            _c.render_saved_card_text(name, size, links, heading="Already saved locally"),
            quote=True,
            parse_mode=enums.ParseMode.HTML,
            disable_web_page_preview=True,
            reply_markup=build_saved_dl_markup(
                ex_chat, ex_msg, pinned=bool(existing.get("pinned")),
                token=token, encoded=enc, name=name,
            ),
        )
        return

    try:
        resolved = await _c.resolve_media_target(client, target, dl_id=dl_id, encode_payload=True)
    except _c.UserbotUnavailableError:
        await message.reply_text(
            "⚠️ Configure a DL Channel or Userbot to use /download.",
            quote=True,
        )
        return
    except Exception as exc:
        await message.reply_text(
            f"⚠️ <b>Couldn't pool file</b>\n\n{escape(_c.copy_error_hint(exc))}",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    if resolved is None:
        return

    key = ls.make_key(resolved["chat_id"], resolved["msg_id"])
    if key in _queued_keys or (_current and _current.get("key") == key):
        await message.reply_text(
            f"⏳ Already downloading <code>{escape(name)}</code>.",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    pos = len(_queue) + (1 if _current is not None else 0) + 1
    links = _c.links_for_route(token, resolved["encoded"], name)
    status_msg = await message.reply_text(
        f"📥 <b>Download queued</b> (#{pos}) · <code>{escape(name)}</code> · <b>{_c.human_size(size)}</b>\n\n"
        f"{_c.format_links_html(links)}\n\n"
        "<i>Playable now; switches to phone storage automatically once saved.</i>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )
    _queued_keys.add(key)
    _queue.append(_build_download_item(target, resolved, token, message, status_message=status_msg))
    _ensure_worker()


@Client.on_message(filters.command(["download", "downloads"]) & filters.private, group=11)
async def local_download_command(client: Client, message: Message):
    token = await _c.require_token(message)
    if token is None:
        return

    cmd_parts = list(getattr(message, "command", None) or [])
    invoked = (cmd_parts[0] or "download").lower()
    args = [a for a in cmd_parts[1:] if a]
    sub = args[0].lower() if args else ("list" if invoked == "downloads" else "")

    handler = _DOWNLOAD_SUBCMDS.get(sub)
    if handler is not None:
        await handler(message, args)
        return

    policy = _policy()
    if not policy.enabled:
        await message.reply_text(
            "Local Downloads are turned off. Enable them in Settings → Local Downloads.",
            quote=True,
        )
        return

    target = message.reply_to_message
    media = _c.media_of(target) if target is not None else None
    if media is None:
        await message.reply_text(
            "Reply to a file with <code>/download</code> to save it to phone storage.\n"
            "<code>/downloads</code> · <code>/download status</code> · <code>/download cancel</code> · <code>/download clear</code>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    dl_id = _c.dl_channel_id()
    targets = await _c.get_album_targets(client, target, with_caption=False)
    if len(targets) > 1:
        await _enqueue_album_downloads(client, message, targets, token, policy, dl_id)
        return
    await _enqueue_single_download(client, message, target, media, token, policy, dl_id)


@Client.on_message(filters.command("lan") & filters.private, group=11)
async def lan_mode_command(client: Client, message: Message):
    if await _c.require_token(message) is None:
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
    elif low in ("on", "lan", "both"):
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
        updates["lan_mode"] = "both" if low == "both" else "lan"
    elif low in ("off", "tailnet"):
        updates["lan_mode"] = "tailnet"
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


async def _resolve_callback_media(
    cq: CallbackQuery, chat_id: int, msg_id: int
) -> tuple[str, int, str, Optional[str], str]:
    """Return (name, size, mime, unique_id, encoded) for a dlact callback target."""
    msg = cq.message
    orig = getattr(msg, "reply_to_message", None) if msg is not None else None
    name, size, mime, uid = "", 0, "application/octet-stream", None
    if orig is not None:
        m = _c.media_of(orig)
        if m is not None:
            name, size = m
            uid = _c.media_unique_id(orig)
            m_obj = getattr(orig, "document", None) or getattr(orig, "video", None)
            mime = getattr(m_obj, "mime_type", None) or mime
    if (not name or not uid) and int(chat_id or 0) and int(msg_id or 0):
        src_client = (
            getattr(botmod, "Userbot", None)
            if not str(chat_id).startswith("-100")
            else (getattr(cq, "_client", None) or getattr(botmod, "StreamBot", None))
        )
        if src_client is not None and hasattr(src_client, "get_messages"):
            try:
                src_msg = await src_client.get_messages(int(chat_id), int(msg_id))
                if src_msg is not None:
                    sm = _c.media_of(src_msg)
                    if sm is not None:
                        name = name or sm[0]
                        size = size or sm[1]
                    uid = uid or _c.media_unique_id(src_msg)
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
        coll = _c.dl_override("_dedupe_coll", _c.dedupe_coll)()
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
        _c.pool_payload(chat_id, msg_id)
        if str(chat_id).startswith("-100")
        else _c.link_payload(chat_id, msg_id)
    )
    encoded = await encode_string(payload)
    return name, int(size or 0), mime, uid, encoded


#----- Inline callback per-op handlers (dlact:<op>:...)
async def _on_op_sv(client: Client, cq: CallbackQuery, parts: List[str], token: str) -> None:
    msg = cq.message
    uid = cq.from_user.id
    chat_id, msg_id = int(parts[2]), int(parts[3])
    job_id = f"s:{chat_id}:{msg_id}"
    existing_toast = get_save_job_toast(job_id)
    cur_job = _save_tracker.get(job_id)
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
    if (cur_job and cur_job.get("state") in ("saving", "paused")) or key in _queued_keys or (_current and _current.get("key") == key):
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
        elif st == "paused":
            lbl = f"⏸ {job.get('pct', 0)}%"
            _remember_msg_live(msg, save_label=lbl)
        else:
            lbl = f"↓ {job.get('pct', 0)}%"
            _remember_msg_live(msg, save_label=lbl)
        await _c.safe_edit_markup(
            msg,
            build_single_dl_markup(
                chat_id, msg_id, save_label=lbl, warm_label=(live_w or cur_warm_label),
                active_route=(live_rt or cur_rt), token=token, encoded=encoded, name=name,
            ),
        )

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
    await _c.safe_edit_markup(
        msg,
        build_single_dl_markup(
            chat_id, msg_id, save_label="↓ 0%", warm_label=cur_warm_label, active_route=cur_rt,
            token=token, encoded=encoded, name=name,
        ),
    )
    await cq.answer(f"💾 Saving {name}…")


async def _on_op_wm(client: Client, cq: CallbackQuery, parts: List[str], token: str) -> None:
    from Backend.pyrofork.plugins import prewarm_hooks

    msg = cq.message
    uid = cq.from_user.id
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
        await _c.safe_edit_markup(
            msg,
            build_single_dl_markup(
                chat_id, msg_id, saved=cur_saved, save_label=cur_save_lbl,
                warm_label="⚡ On", active_route=cur_rt,
                token=token, encoded=encoded, name=name,
            ),
        )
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
        await _c.safe_edit_markup(
            msg,
            build_single_dl_markup(
                chat_id, msg_id, saved=(live_s or cur_saved), save_label=(live_sv or cur_save_lbl),
                warm_label=lbl, active_route=(live_rt or cur_rt), token=token, encoded=encoded, name=name,
            ),
        )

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
    if ok:
        await _c.safe_edit_markup(
            msg,
            build_single_dl_markup(
                chat_id, msg_id, saved=cur_saved, save_label=cur_save_lbl, warm_label="⚡ …",
                active_route=cur_rt, token=token, encoded=encoded, name=name,
            ),
        )
    else:
        _remember_msg_live(msg, warm_label="⚡Pre")
    await cq.answer(note, show_alert=not ok)


async def _on_op_rt(client: Client, cq: CallbackQuery, parts: List[str], token: str) -> None:
    msg = cq.message
    chat_id, msg_id, target_rt = int(parts[2]), int(parts[3]), parts[4]
    _remember_msg_live(msg, route=target_rt)
    cur_s, cur_warm_label, cur_save_lbl = _live_msg_states(msg)
    name, size, _m, uniq, encoded = await _resolve_callback_media(cq, chat_id, msg_id)
    links = _c.links_for_route(token, encoded, name, route=target_rt)
    cur_text = getattr(msg, "text", "") or ""
    doc = await ls.get_doc(ls.make_key(chat_id, msg_id))
    is_saved_msg = bool(cur_s or "Saved to storage" in cur_text or "Already saved locally" in cur_text)
    if is_saved_msg and doc is not None and doc.get("status") == "ready":
        new_text = _c.render_saved_card_text(name, size, links)
        markup = build_saved_dl_markup(
            chat_id, msg_id, pinned=bool(doc.get("pinned")), active_route=target_rt,
            token=token, encoded=encoded, name=name,
        )
    else:
        if str(chat_id).startswith("-100"):
            new_text = _c.format_pool_reply(name, size, links, already_pooled=True)
        else:
            new_text = _c.format_single_reply(name, size, links, "Userbot stream · keep link private")
        is_ready = (await ls.find_ready_any(chat_id=chat_id, msg_id=msg_id, unique_id=uniq, name=name, size=size)) is not None
        markup = build_single_dl_markup(
            chat_id, msg_id, saved=is_ready, save_label=cur_save_lbl, warm_label=cur_warm_label, active_route=target_rt,
            token=token, encoded=encoded, name=name,
        )
    await _safe_edit_text(
        lambda mk: msg.edit_text(
            new_text, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True, reply_markup=mk,
        ),
        markup,
        log_label="route toggle",
    )
    await cq.answer(f"Route: {target_rt.upper()}")


async def _on_op_pn(client: Client, cq: CallbackQuery, parts: List[str], token: str) -> None:
    msg = cq.message
    chat_id, msg_id = int(parts[2]), int(parts[3])
    cur_rt = _live_msg_route(msg)
    key = ls.make_key(chat_id, msg_id)
    doc = await ls.get_doc(key)
    if doc is None:
        await cq.answer("File not in local storage", show_alert=True)
        return
    want = not bool(doc.get("pinned"))
    await ls.set_pinned(key, want)
    name, _sz, _m, _u, encoded = await _resolve_callback_media(cq, chat_id, msg_id)
    await _c.safe_edit_markup(
        msg,
        build_saved_dl_markup(
            chat_id, msg_id, pinned=want, active_route=cur_rt,
            token=token, encoded=encoded, name=doc.get("name") or name,
        ),
    )
    await cq.answer("📌 Pinned" if want else "Unpinned")


async def _on_op_sb(client: Client, cq: CallbackQuery, parts: List[str], token: str) -> None:
    msg = cq.message
    uid = cq.from_user.id
    batch_id = parts[2]
    job_id = f"b:{batch_id}"
    existing_toast = get_save_job_toast(job_id)
    cur_job = _save_tracker.get(job_id)
    if existing_toast and cur_job and cur_job.get("state") in ("saving", "paused"):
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
        elif st == "paused":
            lbl = f"⏸ {job['done']}/{job['total']}"
        else:
            lbl = f"↓ {job['done']}/{job['total']}"
        _remember_msg_live(msg, saved=is_done, save_label=lbl)
        await _c.safe_edit_markup(
            msg,
            build_batch_dl_markup(
                batch_id, saved=is_done, save_label=lbl, warm_label=(live_w or cur_warm_label),
                active_route=(live_rt or cur_rt), token=token,
            ),
        )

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
    await _c.safe_edit_markup(
        msg,
        build_batch_dl_markup(
            batch_id, saved=all_done, save_label=lbl, warm_label=cur_warm_label, active_route=cur_rt, token=token,
        ),
    )
    if queued_n:
        sb_toast = f"💾 Saving {queued_n} file(s)…"
    elif skipped_size_n and already_n + skipped_size_n == len(valid_entries):
        sb_toast = f"⚠️ {skipped_size_n} file(s) exceed {policy.max_gb} GB limit"
    else:
        sb_toast = "💾 All files already saved/queued"
    await cq.answer(sb_toast, show_alert=bool(skipped_size_n and not queued_n))


async def _on_op_wb(client: Client, cq: CallbackQuery, parts: List[str], token: str) -> None:
    from Backend.pyrofork.plugins import prewarm_hooks

    msg = cq.message
    uid = cq.from_user.id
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
        await _c.safe_edit_markup(
            msg,
            build_batch_dl_markup(
                batch_id, saved=(live_s or cur_saved), save_label=(live_sv or cur_save_lbl),
                warm_label=lbl, active_route=(live_rt or cur_rt), token=token,
            ),
        )

    valid_entries = [e for e in doc["entries"] if int(e.get("chat_id") or 0) and int(e.get("msg_id") or 0)]
    reg_fn = getattr(prewarm_hooks, "register_warm_job", None)
    if reg_fn is not None and valid_entries:
        reg_fn(job_id, len(valid_entries), on_progress=_on_batch_warm)

    is_warmed_fn = getattr(prewarm_hooks, "is_already_warmed", None)
    fin_fn = getattr(prewarm_hooks, "finalize_warm_job_total", None)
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
            if fin_fn is not None:
                fin_fn(job_id, 0)
            await cq.answer(note, show_alert=True)
            return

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
    if valid_entries:
        await _c.safe_edit_markup(
            msg,
            build_batch_dl_markup(
                batch_id, saved=(cur_saved or all_saved),
                save_label=("✓Done" if all_saved else cur_save_lbl),
                warm_label=lbl, active_route=cur_rt, token=token,
            ),
        )
    if queued_n:
        toast_txt = f"🔥 Warming {queued_n} file(s)…"
    elif saved_skip == len(valid_entries) and valid_entries:
        toast_txt = "💾 All files already saved on storage"
    elif cached_skip:
        toast_txt = "🔥 All files already warmed in cache"
    else:
        toast_txt = "All files already queued/warming"
    await cq.answer(toast_txt)


async def _on_op_rb(client: Client, cq: CallbackQuery, parts: List[str], token: str) -> None:
    msg = cq.message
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
        elinks = _c.links_for_route(token, eenc, ename, route=target_rt)
        blocks.append(f"📄 <b>{escape(ename)}</b> ({_c.human_size(esz)})\n{_c.format_links_html(elinks)}")
    mode_note = f"{'LAN' if target_rt == 'lan' else 'Tailnet'} · keep links private"
    msgs = _c.chunk_blocks(f"🔗 <b>Batch · {len(blocks)} links</b>", blocks, f"\n\n<i>{mode_note}</i>", max_chars=3500)
    b_markup = build_batch_dl_markup(
        batch_id, saved=cur_saved, save_label=cur_save_lbl, warm_label=cur_warm_label, active_route=target_rt, token=token,
    )

    target_chat = int(doc.get("msg_chat_id") or msg.chat.id)
    stored_ids = [int(x) for x in (doc.get("msg_ids") or []) if int(x or 0) > 0]

    async def _edit_chunk(target_mid: int, chunk_text: str, chunk_mk: Any) -> int:
        is_trigger = int(target_mid or 0) == int(getattr(msg, "id", 0) or -1)
        if is_trigger:
            await _safe_edit_text(
                lambda mk: msg.edit_text(
                    chunk_text, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True, reply_markup=mk,
                ),
                chunk_mk,
                log_label=f"edit trigger chunk {target_mid}",
            )
            return int(target_mid or 0)
        await _safe_edit_text(
            lambda mk: client.edit_message_text(
                chat_id=target_chat, message_id=int(target_mid), text=chunk_text,
                parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True, reply_markup=mk,
            ),
            chunk_mk,
            log_label=f"edit chunk {target_mid}",
        )
        return int(target_mid)

    if not stored_ids:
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


_DLACT_OPS = {
    "sv": (4, _on_op_sv, False),
    "wm": (4, _on_op_wm, False),
    "rt": (5, _on_op_rt, True),
    "pn": (4, _on_op_pn, True),
    "sb": (3, _on_op_sb, False),
    "wb": (3, _on_op_wb, False),
    "rb": (4, _on_op_rb, True),
}


@Client.on_callback_query(filters.regex(r"^dlact:"))
async def dlact_callback(client: Client, cq: CallbackQuery):
    user = getattr(cq, "from_user", None)
    if user is None:
        await cq.answer()
        return
    uname = user.first_name or user.username or f"User {user.id}"
    token = await _c.dl_override("resolve_token", _c.resolve_token)(user.id, uname)
    if token is None:
        await cq.answer("Not authorized", show_alert=False)
        return

    parts = (cq.data or "").split(":")
    op = parts[1] if len(parts) > 1 else ""
    spec = _DLACT_OPS.get(op)
    if spec is None or len(parts) < spec[0] or (spec[2] and cq.message is None):
        await cq.answer()
        return

    try:
        await spec[1](client, cq, parts, token)
    except Exception as exc:
        LOGGER.warning(f"[DLACT] callback error: {exc}")
        try:
            await cq.answer("Action failed", show_alert=False)
        except Exception:
            pass
