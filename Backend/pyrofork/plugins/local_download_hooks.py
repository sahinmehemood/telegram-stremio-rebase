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
from urllib.parse import urlparse

import aiofiles
from pyrogram import Client, enums, filters
from pyrogram.types import Message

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


_queue: deque[DownloadItem] = deque()
_queued_keys: set[str] = set()
_worker_task: Optional[asyncio.Task] = None
_active_task: Optional[asyncio.Task] = None
_current: Optional[Dict] = None
_cancel_keys: set[str] = set()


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
        except Exception as exc:
            LOGGER.warning(f"[LOCAL] download failed for {item.key}: {exc}")
            await ls.delete_local_file(item.key)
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

    existing = await ls.get_ready_file(item.chat_id, item.msg_id)
    if existing is None and item.file_unique_id:
        existing = await ls.find_ready_by_unique_id(item.file_unique_id)
    if existing is not None:
        links = _build_links_for_item(item.token, item.encoded, item.name)
        await _notify_dm(
            item.reply_chat_id,
            item.reply_msg_id,
            f"💾 <b>Already on disk</b> · <code>{escape(item.name)}</code>\n\n{_format_links_html(links)}",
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
        await _notify_dm(
            item.reply_chat_id,
            item.reply_msg_id,
            f"🛑 <b>Download cancelled</b> — <code>{escape(item.name)}</code>",
        )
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

    links = _build_links_for_item(item.token, item.encoded, item.name)
    await _notify_dm(
        item.reply_chat_id,
        item.reply_msg_id,
        f"💾 <b>Saved to storage</b> · <code>{escape(item.name)}</code> · <b>{human_size(written)}</b>\n\n"
        f"{_format_links_html(links)}\n\n"
        "<i>Streaming from disk · zero Telegram fetch</i>",
    )


def cancel_local_downloads(key: Optional[str] = None) -> int:
    """Cancel a specific download by key, or all active/queued downloads when key is None."""
    if key is None:
        dropped = len(_queue)
        _queue.clear()
        _queued_keys.clear()
        if _current is not None:
            _cancel_keys.add(_current["key"])
            dropped += 1
        if _active_task is not None and not _active_task.done():
            _active_task.cancel()
        return dropped
    count = 0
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
            count += 1
        else:
            kept.append(it)
    _queue.extend(kept)
    return count


async def clear_local_downloads(*, include_pinned: bool = False) -> dict:
    """Cancel active downloads and remove stored files from disk + Mongo."""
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

    name, size = media
    if size and size > policy.max_bytes:
        await message.reply_text(
            f"⚠️ File is <b>{dl_link.human_size(size)}</b>, which exceeds your <b>{policy.max_gb} GB</b> storage budget.",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    unique_id = dl_link.media_unique_id(target)
    if unique_id:
        existing = await ls.find_ready_by_unique_id(unique_id)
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
                f"💾 <b>Already saved locally</b> · <code>{escape(name)}</code> · <b>{dl_link.human_size(size)}</b>\n\n"
                f"{_format_links_html(links)}",
                quote=True,
                parse_mode=enums.ParseMode.HTML,
                disable_web_page_preview=True,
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
    )
    _queued_keys.add(key)
    _queue.append(item)
    _ensure_worker()

    pos = len(_queue) + (1 if _current is not None else 0)
    links = _build_links_for_item(token, encoded, name)
    await message.reply_text(
        f"📥 <b>Download queued</b> (#{pos}) · <code>{escape(name)}</code> · <b>{dl_link.human_size(size)}</b>\n\n"
        f"{_format_links_html(links)}\n\n"
        "<i>Playable now; switches automatically to phone storage once saved.</i>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )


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
