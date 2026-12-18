"""DM file-to-link: get a personal /dl streaming link for any file in DM.

Send (or forward) a document/video to the bot in a private chat and it
replies with a ready-to-use /dl link; reply to any older file with /dl
to get its link; reply with /check to run a staged pre-flight of the
whole link path (access, link path, file properties, and a live probe
fetch through the buffer engine).

Two link modes, chosen by the ``dl_channel_id`` setting:

* Pool mode (a DL Channel is configured) — the bot copies the file
  into that channel (server-side copy: no download, no re-upload) and
  the link points at the channel post, so the bot pool streams it like a
  library file without using the Userbot session.
* Userbot mode (no DL Channel) — the link points at the DM message
  through the global stream route via the Userbot session.
"""

import asyncio
import heapq
import importlib.util
import sys
import time
from datetime import datetime
from html import escape
from pathlib import Path

from pyrogram import Client, enums, filters
from pyrogram.types import Message

import Backend.pyrofork.bot as botmod
from Backend.helper.encrypt import encode_string
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER


if "Backend.pyrofork.plugins._dl_common" in sys.modules:
    _c = sys.modules["Backend.pyrofork.plugins._dl_common"]
elif hasattr(sys.modules.get("Backend.pyrofork.plugins"), "__path__"):
    from Backend.pyrofork.plugins import _dl_common as _c
else:
    _c = sys.modules.get("_dl_common_standalone")
    if _c is None:
        _spec = importlib.util.spec_from_file_location(
            "_dl_common_standalone", Path(__file__).resolve().with_name("_dl_common.py")
        )
        _c = importlib.util.module_from_spec(_spec)
        sys.modules["_dl_common_standalone"] = _c
        _spec.loader.exec_module(_c)
_c.register_dl_link_module(sys.modules[__name__])

#----- Re-exported pure helpers, token/dedupe/pool seams (preserved for tests & callers)
media_of = _c.media_of
media_unique_id = _c.media_unique_id
link_payload = _c.link_payload
pool_payload = _c.pool_payload
build_link = _c.build_link
human_size = _c.human_size
resolve_token = _c.resolve_token

_dl_channel_id = _c.dl_channel_id
_forward_channel = _c.forward_channel
_require_token = _c.require_token
_format_links_block = _c.format_links_html
_format_single_reply = _c.format_single_reply
_format_pool_reply = _c.format_pool_reply
_chunk_blocks = _c.chunk_blocks
_copy_error_hint = _c.copy_error_hint
_pool_copy_error_reply = _c.pool_copy_error_reply
_warm_userbot_peer = _c.warm_userbot_peer
_scan_userbot_view = _c.scan_userbot_view
_resolve_userbot_msg_id = _c.resolve_userbot_msg_id
_dedupe_coll = _c.dedupe_coll
_dedupe_get = _c.dedupe_get
_dedupe_put = _c.dedupe_put
_pool_copy = _c.pool_copy

_peer_warmed = False


async def _single_markup_async(
    chat_id: int,
    msg_id: int,
    route: str = "",
    *,
    token: str = "",
    encoded: str = "",
    name: str = "",
    size: int = 0,
    unique_id=None,
):
    is_saved = False
    is_warmed = False
    try:
        from Backend.helper import local_storage as ls
        if await ls.find_ready_any(
            chat_id=chat_id, msg_id=msg_id, unique_id=unique_id, name=name, size=size
        ) is not None:
            is_saved = True
    except Exception:
        pass
    if not is_saved:
        try:
            from Backend.pyrofork.plugins import prewarm_hooks
            use_ub = not str(chat_id).startswith("-100")
            if await prewarm_hooks.is_already_warmed(chat_id, msg_id, size, use_userbot=use_ub):
                is_warmed = True
        except Exception:
            pass
    return _c.build_single_dl_markup(
        chat_id, msg_id, saved=is_saved, warmed=is_warmed, active_route=route,
        token=token, encoded=encoded, name=name,
    )


async def _send_batch_summary(
    anchor: Message,
    token: str,
    entries: list[dict],
    mode_note: str,
    *,
    force_lan: bool = False,
) -> None:
    """Render and send chunked batch links + hosted Episodes launcher button."""
    entries_sorted = sorted(
        entries,
        key=lambda e: _c.natural_sort_key(e.get("name", ""), e.get("src_msg_id", 0), e.get("caption", "")),
    )
    blocks = []
    playlist_items = []
    for e in entries_sorted:
        if e.get("error"):
            blocks.append(f"⚠️ <b>{escape(e['name'])}</b> — {escape(e['error'])}")
            continue
        blocks.append(
            f"📄 <b>{escape(e['name'])}</b> ({human_size(e['size'])})"
            f"{' · already pooled' if e.get('pooled') else ''}\n{_c.format_links_html(e['links'])}"
        )
        playlist_items.append({
            "name": e["name"],
            "caption": e.get("caption", ""),
            "encoded": e["encoded"],
            "chat_id": e.get("chat_id", 0),
            "msg_id": e.get("msg_id", 0),
            "size": e.get("size", 0),
            "file_unique_id": e.get("file_unique_id"),
        })

    if not blocks:
        return

    batch_id = ""
    if len(playlist_items) >= 2:
        try:
            from Backend.helper.local_storage import save_playlist
            batch_id = await save_playlist(playlist_items)
        except Exception:
            batch_id = ""

    header = f"🔗 <b>Batch · {len(playlist_items)} links</b>"
    footer = f"\n\n<i>{mode_note}</i>"
    messages = _c.chunk_blocks(header, blocks, footer)
    active_route = "lan" if force_lan else ""
    all_saved = False
    if batch_id and playlist_items:
        try:
            from Backend.helper import local_storage as ls
            all_saved = all([
                (await ls.find_ready_any(
                    chat_id=int(p.get("chat_id") or 0),
                    msg_id=int(p.get("msg_id") or 0),
                    unique_id=p.get("file_unique_id"),
                    name=str(p.get("name") or ""),
                    size=int(p.get("size") or 0),
                )) is not None
                for p in playlist_items
            ])
        except Exception:
            all_saved = False
    markup = _c.build_batch_dl_markup(
        batch_id, saved=all_saved, active_route=active_route, token=token
    ) if batch_id else None
    sent_ids = []
    for idx, text in enumerate(messages):
        try:
            sent = await _c.reply_with_safe_markup(
                anchor, text, markup=(markup if idx == len(messages) - 1 else None)
            )
            mid = getattr(sent, "id", None)
            if mid:
                sent_ids.append(int(mid))
        except Exception as exc:
            LOGGER.warning(f"[DL] batch chunk reply failed: {exc}")
    if batch_id and sent_ids:
        try:
            from Backend.helper.local_storage import update_playlist_messages
            await update_playlist_messages(batch_id, getattr(getattr(anchor, "chat", None), "id", 0), sent_ids)
        except Exception:
            pass


async def _resolve_auto_entry(
    client: Client,
    target: Message,
    token: str,
    dl_id,
    *,
    force_lan: bool = False,
    check_dl_forward: bool = True,
    on_wait=None,
):
    """Build normalized batch entry for Pool copy, DL-Channel forward, or Userbot mode."""
    info = await _c.resolve_media_target(
        client, target, dl_id=dl_id, check_dl_forward=check_dl_forward,
        encode_payload=True, on_wait=on_wait,
    )
    if info is None:
        return None
    links = _c.links_for_route(token, info["encoded"], info["name"], force_lan=force_lan)
    return {
        "name": info["name"],
        "caption": info["caption"],
        "size": info["size"],
        "encoded": info["encoded"],
        "chat_id": info["chat_id"],
        "msg_id": info["msg_id"],
        "src_msg_id": info["src_msg_id"],
        "file_unique_id": info["unique_id"],
        "link": links[0][1],
        "links": links,
        "pooled": info["pooled"],
    }


async def _pool_and_link(client: Client, target: Message, token: str, dl_id: int, *, force_lan: bool = False):
    return await _resolve_auto_entry(
        client, target, token, dl_id, force_lan=force_lan, check_dl_forward=False
    )


async def _send_pool_link(
    client: Client, message: Message, target: Message,
    token: str, dl_id: int, *, force_lan: bool = False,
) -> None:
    """Pool-mode link: copy into the DL channel, link the channel post."""
    if media_of(target) is None:
        return
    try:
        info = await _pool_and_link(client, target, token, dl_id, force_lan=force_lan)
    except Exception as e:
        await message.reply_text(
            _c.pool_copy_error_reply(e),
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    markup = await _single_markup_async(
        info["chat_id"], info["msg_id"],
        route=("lan" if force_lan else ""),
        token=token, encoded=info["encoded"], name=info["name"],
        size=info["size"], unique_id=info.get("file_unique_id"),
    )
    sent_msg = await _c.reply_with_safe_markup(
        message,
        _c.format_pool_reply(info["name"], info["size"], info["links"], info["pooled"]),
        markup=markup,
    )
    if sent_msg is not None and getattr(target, "chat", None) is not None and getattr(target, "id", None):
        await _c.delete_dm_messages(client, target.chat.id, [target.id])


#----- Batch pooling (pool mode auto-link)
BATCH_DETECT_S = 1.2
BATCH_QUIET_S = 4.5
_batch_windows: dict = {}


def build_m3u(entries) -> str:
    """An .m3u playlist document for [(name, link), ...]."""
    lines = ["#EXTM3U"]
    for name, link in entries:
        safe = " ".join(str(name).splitlines()).strip() or "file"
        lines.append(f"#EXTINF:-1,{safe}")
        lines.append(link)
    return "\n".join(lines) + "\n"


def _batch_mode_note(dl_id) -> str:
    if dl_id is not None:
        return "DL Channel · bot pool, userbot not used · keep links private"
    return "Userbot stream · keep links private"


async def _resolve_batch_entries(
    client: Client,
    targets: list[Message],
    token: str,
    dl_id,
    *,
    force_lan: bool = False,
    on_step=None,
    on_wait=None,
) -> list[dict]:
    entries = []
    pace_copies = dl_id is not None and len(targets) >= 18
    for idx, target in enumerate(targets, 1):
        media = media_of(target)
        if media is None:
            continue
        name, size = media
        try:
            wait_cb = (lambda sec, i=idx: on_wait(sec, len(entries), len(targets))) if on_wait is not None else None
            info = await _resolve_auto_entry(
                client, target, token, dl_id, force_lan=force_lan, on_wait=wait_cb
            )
            if info:
                entries.append(info)
                if pace_copies and not info.get("pooled") and idx < len(targets):
                    await asyncio.sleep(0.2)
        except Exception as e:
            entries.append({
                "name": name,
                "caption": _c.caption_of(target),
                "size": size,
                "src_msg_id": getattr(target, "id", 0),
                "error": _c.copy_error_hint(e) if dl_id is not None else str(e),
            })
        if on_step is not None:
            await on_step(idx, len(entries))
    return entries


async def _safe_delete_msg(msg) -> None:
    if msg is not None and hasattr(msg, "delete"):
        try:
            await msg.delete()
        except Exception:
            pass


async def _pool_auto(client: Client, message: Message, dl_id) -> None:
    """Auto-link entry: clean single reply, or suppressed single + debounced batch for bursts."""
    token = await _require_token(message)
    if token is None:
        return

    user_id, _user_name = _c.user_identity(message)
    window = _batch_windows.get(user_id)
    if window is not None:
        window["held"].append(message)
        task = window.get("task")
        if task is not None and not task.done():
            task.cancel()
        window["task"] = asyncio.create_task(_batch_timer(user_id))
        if not window.get("status_started") and window.get("first_reply") is None:
            window["status_started"] = True
            try:
                anchor = window.get("first_msg") or message
                smsg = await anchor.reply_text(
                    "⏳ <b>Collecting files…</b>",
                    quote=True,
                    parse_mode=enums.ParseMode.HTML,
                )
                if window.get("flushed"):
                    await _safe_delete_msg(smsg)
                else:
                    window["status_msg"] = smsg
            except Exception:
                pass
        return

    if media_of(message) is None:
        return

    first_done = asyncio.Event()
    window = {
        "sent": [],
        "held": [],
        "first_msg": message,
        "first_reply": None,
        "first_done": first_done,
        "status_msg": None,
        "status_started": False,
        "flushed": False,
        "client": client,
        "token": token,
        "dl_id": dl_id,
        "task": None,
    }
    _batch_windows[user_id] = window
    try:
        info = await _resolve_auto_entry(client, message, token, dl_id)
    except Exception as e:
        first_done.set()
        if not window["held"]:
            _batch_windows.pop(user_id, None)
        else:
            task = window.get("task")
            if task is None or task.done():
                window["task"] = asyncio.create_task(_batch_timer(user_id))
        await message.reply_text(
            _c.pool_copy_error_reply(e) if dl_id is not None else f"⚠️ {escape(str(e))}",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    window["sent"].append(info)
    first_done.set()
    task = window.get("task")
    if task is None or task.done():
        window["task"] = asyncio.create_task(_batch_timer(user_id))

    if window["held"] or window.get("flushed") or _batch_windows.get(user_id) is not window:
        return
    detect_s = min(BATCH_DETECT_S, max(0.0, float(BATCH_QUIET_S) * 0.5))
    if detect_s > 0:
        await asyncio.sleep(detect_s)
    if window["held"] or window.get("flushed") or _batch_windows.get(user_id) is not window:
        return

    markup = await _single_markup_async(
        info["chat_id"], info["msg_id"],
        token=token, encoded=info["encoded"], name=info["name"],
        size=info["size"], unique_id=info.get("file_unique_id"),
    )
    if dl_id is not None:
        reply_body = _c.format_pool_reply(info["name"], info["size"], info["links"], info["pooled"])
    else:
        reply_body = _c.format_single_reply(
            info["name"], info["size"], info["links"], "Userbot stream · keep link private",
        )
    sent_msg = await _c.reply_with_safe_markup(message, reply_body, markup=markup)
    if window.get("held") or window.get("flushed"):
        await _safe_delete_msg(sent_msg)
    else:
        window["first_reply"] = sent_msg
        if dl_id is not None and sent_msg is not None and getattr(message, "chat", None) is not None:
            await _c.delete_dm_messages(client, message.chat.id, [message.id])


async def _batch_timer(user_id: int) -> None:
    try:
        await asyncio.sleep(BATCH_QUIET_S)
    except asyncio.CancelledError:
        return
    await _flush_batch(user_id)


async def _flush_batch(user_id: int) -> None:
    window = _batch_windows.pop(user_id, None)
    if not window:
        return
    first_done = window.get("first_done")
    if first_done is not None and not first_done.is_set():
        try:
            await asyncio.wait_for(first_done.wait(), timeout=90.0)
        except asyncio.TimeoutError:
            pass
    window["flushed"] = True
    if not window["held"]:
        return
    client, token, dl_id = window["client"], window["token"], window["dl_id"]
    sent_entries = list(window["sent"])
    held = list(window["held"])
    status_msg = window.get("status_msg")
    total_all = len(sent_entries) + len(held)
    step = max(3, len(held) // 4) if held else 1

    async def _on_step(idx: int, resolved_count: int) -> None:
        if (
            status_msg is not None
            and hasattr(status_msg, "edit_text")
            and len(held) >= 4
            and (idx % step == 0 or idx == len(held))
        ):
            try:
                await status_msg.edit_text(
                    f"⏳ <b>Pooling batch…</b> {len(sent_entries) + resolved_count}/{total_all}",
                    parse_mode=enums.ParseMode.HTML,
                )
            except Exception:
                pass

    async def _on_wait(wait_s: float, done_held: int, _held_total: int) -> None:
        if status_msg is not None and hasattr(status_msg, "edit_text"):
            try:
                await status_msg.edit_text(
                    f"⏳ <b>Telegram rate limit</b> (waiting {wait_s:.0f}s)… "
                    f"{len(sent_entries) + done_held}/{total_all}",
                    parse_mode=enums.ParseMode.HTML,
                )
            except Exception:
                pass

    held_entries = await _resolve_batch_entries(
        client, held, token, dl_id, on_step=_on_step, on_wait=_on_wait,
    )
    entries = sent_entries + held_entries
    if not entries:
        await _safe_delete_msg(status_msg)
        return
    anchor = window.get("first_msg") or held[0]
    await _send_batch_summary(anchor, token, entries, _batch_mode_note(dl_id))
    await _safe_delete_msg(status_msg)
    await _safe_delete_msg(window.get("first_reply"))
    if dl_id is not None and getattr(anchor, "chat", None) is not None:
        clean_src_ids = [
            int(e["src_msg_id"]) for e in entries
            if not e.get("error") and int(e.get("src_msg_id") or 0) > 0
        ]
        await _c.delete_dm_messages(client, anchor.chat.id, clean_src_ids)


async def send_link(
    client: Client,
    message: Message,
    target: Message,
    *,
    force_lan: bool = False,
) -> None:
    """Reply to ``message`` with the /dl link(s) for ``target`` (single or whole media group)."""
    token = await _require_token(message)
    if token is None:
        return

    targets = await _c.get_album_targets(client, target)
    dl_id = _dl_channel_id()

    if len(targets) > 1:
        entries = await _resolve_batch_entries(
            client, targets, token, dl_id, force_lan=force_lan
        )
        await _send_batch_summary(
            message, token, entries, _batch_mode_note(dl_id), force_lan=force_lan
        )
        if dl_id is not None and getattr(target, "chat", None) is not None:
            clean_ids = [
                int(e["src_msg_id"]) for e in entries
                if not e.get("error") and int(e.get("src_msg_id") or 0) > 0
            ]
            await _c.delete_dm_messages(client, target.chat.id, clean_ids)
        return

    if dl_id is not None:
        await _send_pool_link(client, message, target, token, dl_id, force_lan=force_lan)
        return

    try:
        info = await _resolve_auto_entry(
            client, target, token, None, force_lan=force_lan, check_dl_forward=False
        )
    except _c.UserbotUnavailableError:
        await message.reply_text(
            "⚠️ Link streaming is unavailable: no Userbot is configured on this server.",
            quote=True,
        )
        return
    if info is None:
        return

    markup = await _single_markup_async(
        info["chat_id"], info["msg_id"],
        route=("lan" if force_lan else ""),
        token=token, encoded=info["encoded"], name=info["name"],
        size=info["size"], unique_id=info.get("file_unique_id"),
    )
    await _c.reply_with_safe_markup(
        message,
        _c.format_single_reply(info["name"], info["size"], info["links"], "Userbot stream · keep link private"),
        markup=markup,
    )


async def _reply_channel_id(client: Client, message: Message, fwd) -> None:
    """Setup helper: a forwarded channel post reveals that channel's id."""
    if await _require_token(message) is None:
        return
    chat_id, _origin_msg_id, title = fwd
    dl_id = _dl_channel_id()
    if dl_id is not None and int(dl_id) == int(chat_id):
        note = "This is your configured DL Channel."
    else:
        note = "Paste into Settings → DL Channel."
    await message.reply_text(
        "📣 <b>Channel ID</b>\n"
        f"{('<b>' + escape(title) + '</b> · ') if title else ''}"
        f"<code>{chat_id}</code>\n"
        f"<i>{note} Reply /dl for a link.</i>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )


async def _send_dl_post_link(
    client: Client, message: Message, dl_id: int, origin_msg_id: int
) -> None:
    """Link a file forwarded FROM the DL Channel: already pooled, no copy."""
    token = await _require_token(message)
    if token is None:
        return
    media = media_of(message)
    if media is None:
        return
    name, size = media
    uid = media_unique_id(message)
    await _c.dl_override("_dedupe_put", _dedupe_put)(uid, origin_msg_id, name, size)
    encoded = await encode_string(pool_payload(dl_id, origin_msg_id))
    links = _c.links_for_route(token, encoded, name)
    markup = await _single_markup_async(
        int(dl_id), int(origin_msg_id), token=token, encoded=encoded, name=name,
        size=size, unique_id=uid,
    )
    await _c.reply_with_safe_markup(
        message,
        _c.format_pool_reply(name, size, links, already_pooled=True),
        markup=markup,
    )


@Client.on_message(filters.private & (filters.document | filters.video), group=11)
async def dl_auto_link(client: Client, message: Message):
    _ensure_sweep()
    try:
        fwd = _forward_channel(message)
        if fwd is not None:
            chat_id, origin_msg_id, _title = fwd
            dl_id = _dl_channel_id()
            if dl_id is None:
                await _reply_channel_id(client, message, fwd)
                return
            if int(chat_id) == int(dl_id):
                if origin_msg_id:
                    if getattr(message, "media_group_id", None):
                        await _pool_auto(client, message, dl_id)
                    else:
                        await _send_dl_post_link(client, message, dl_id, int(origin_msg_id))
                else:
                    await _reply_channel_id(client, message, fwd)
                return
        dl_id = _dl_channel_id()
        if dl_id is not None or getattr(message, "media_group_id", None):
            await _pool_auto(client, message, dl_id)
            return
        await send_link(client, message, message)
    except Exception as e:
        LOGGER.warning(f"[DL] auto-link failed for message {message.id}: {e}")


_INDEX_PROJECTION = {
    "_id": 1, "msg_id": 1, "name": 1, "size": 1,
    "pooled_at": 1, "ts": 1, "pinned": 1,
}


#----- DL Index: what's pooled, searchable and pinnable
async def _index_docs(query=None, limit: int = 10):
    """Recent DL Index entries, newest first, optionally name-filtered."""
    coll = _c.dl_override("_dedupe_coll", _dedupe_coll)()
    if coll is None or limit <= 0:
        return []
    q = str(query).lower() if query else None
    heap: list[tuple[float, int, dict]] = []
    seq = 0
    try:
        try:
            cursor = coll.find({}, _INDEX_PROJECTION)
        except TypeError:
            cursor = coll.find({})
        async for doc in cursor:
            if q and q not in str(doc.get("name") or "").lower():
                continue
            ts_val = float(doc.get("pooled_at") or doc.get("ts") or 0)
            entry = {
                "unique_id": doc.get("_id"),
                "msg_id": doc.get("msg_id"),
                "name": doc.get("name") or f"DL post {doc.get('msg_id')}",
                "size": int(doc.get("size") or 0),
                "pooled_at": doc.get("pooled_at") or doc.get("ts") or 0,
                "pinned": bool(doc.get("pinned")),
            }
            item = (ts_val, -seq, entry)
            seq += 1
            if len(heap) < limit:
                heapq.heappush(heap, item)
            else:
                heapq.heappushpop(heap, item)
    except Exception:
        return []

    heap.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return [x[2] for x in heap]


async def _dl_list(client: Client, message: Message, query: str) -> None:
    token = await _require_token(message)
    if token is None:
        return
    dl_id = _dl_channel_id()
    if dl_id is None:
        await message.reply_text(
            "The DL Index needs pool mode — set a DL Channel in Settings first.",
            quote=True,
        )
        return
    docs = await _index_docs(query or None, limit=10)
    if not docs:
        await message.reply_text(
            "No pooled files found" + (f" matching “{escape(query)}”." if query else " yet — send me a file and it will be pooled."),
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    lines = []
    for d in docs:
        encoded = await encode_string(pool_payload(dl_id, int(d["msg_id"])))
        links = _c.links_for_route(token, encoded, d["name"])
        when = datetime.fromtimestamp(d["pooled_at"]).strftime("%d %b") if d["pooled_at"] else "?"
        lines.append(
            f"{'📌 ' if d['pinned'] else ''}📄 <b>{escape(d['name'])}</b> · "
            f"{human_size(d['size'])} · {when}\n{_c.format_links_html(links)}"
        )
    header = "🗂 <b>DL Index</b>" + (f" · “{escape(query)}”" if query else "")
    await message.reply_text(
        header + "\n\n" + "\n\n".join(lines),
        quote=True,
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )


async def _dl_pin(client: Client, message: Message, pin: bool) -> None:
    if await _require_token(message) is None:
        return
    target = message.reply_to_message
    unique = media_unique_id(target) if target is not None else None
    doc = await _c.dl_override("_dedupe_get", _dedupe_get)(unique) if unique else None
    if doc is None:
        await message.reply_text(
            "Reply to a pooled file with /dl pin and I'll protect it from "
            "expiry. That file isn't in the DL Index yet — send it to me "
            "first so it gets pooled.",
            quote=True,
        )
        return
    coll = _c.dl_override("_dedupe_coll", _dedupe_coll)()
    if coll is not None:
        try:
            await coll.update_one({"_id": unique}, {"$set": {"pinned": bool(pin)}})
        except Exception:
            pass
    name = doc.get("name") or "That file"
    await message.reply_text(
        f"{'📌 <b>Pinned</b>' if pin else '<b>Unpinned</b>'}: "
        f"<code>{escape(str(name))}</code>"
        + (" — it will never expire." if pin else " — it can expire again."),
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )


#----- Pooled lifecycle: expiry sweep + orphan pruning
def expired_msg_ids(docs, expire_days, now) -> list:
    """Channel post ids whose index entries are expired: older than ``expire_days`` and not pinned."""
    if not expire_days or expire_days <= 0:
        return []
    cutoff = now - expire_days * 86400
    out = []
    for d in docs:
        if d.get("pinned"):
            continue
        stamp = d.get("pooled_at") or d.get("ts") or 0
        if stamp and stamp < cutoff and d.get("msg_id"):
            out.append(int(d["msg_id"]))
    return out


_sweep_task = None
_sweep_lock_pair = None
_SWEEP_BATCH_SIZE = 500
_ORPHAN_SCAN_CAP = 500


def _get_sweep_lock() -> asyncio.Lock:
    global _sweep_lock_pair
    loop = asyncio.get_running_loop()
    if _sweep_lock_pair is None or _sweep_lock_pair[0] is not loop:
        _sweep_lock_pair = (loop, asyncio.Lock())
    return _sweep_lock_pair[1]


def _ensure_sweep() -> None:
    """Start the daily index sweep lazily (first DL activity)."""
    global _sweep_task
    if _sweep_task is None or _sweep_task.done():
        try:
            _sweep_task = asyncio.create_task(_sweep_loop())
        except RuntimeError:
            pass


async def _sweep_loop() -> None:
    await asyncio.sleep(300)
    while True:
        try:
            if not _get_sweep_lock().locked():
                await _run_sweep()
        except Exception as e:
            LOGGER.warning(f"[DL] index sweep failed: {e}")
        await asyncio.sleep(86400)


def _slim_sweep_doc(doc: dict) -> dict:
    return {
        "_id": doc.get("_id"),
        "msg_id": doc.get("msg_id"),
        "pinned": bool(doc.get("pinned")),
        "pooled_at": doc.get("pooled_at"),
        "ts": doc.get("ts"),
    }


async def _sweep_delete_expired(
    coll, client, dl_id: int, batch_docs: list, days: int, now: float
) -> tuple[int, set[int]]:
    ids = expired_msg_ids(batch_docs, days, now)
    gone_ids: set[int] = set()
    deleted = 0
    for i in range(0, len(ids), 100):
        chunk = ids[i:i + 100]
        try:
            await client.delete_messages(dl_id, chunk)
            gone_ids.update(chunk)
        except Exception as e:
            LOGGER.warning(f"[DL] sweep could not delete expired posts: {e}")
    if gone_ids:
        for d in batch_docs:
            if d.get("msg_id") and int(d["msg_id"]) in gone_ids:
                try:
                    await coll.delete_one({"_id": d["_id"]})
                    deleted += 1
                except Exception:
                    pass
    return deleted, gone_ids


async def _sweep_prune_orphans(coll, client, dl_id: int, check_docs: list) -> int:
    pruned = 0
    for i in range(0, len(check_docs), 100):
        chunk = check_docs[i:i + 100]
        chunk_ids = [int(d["msg_id"]) for d in chunk]
        try:
            msgs = await client.get_messages(dl_id, chunk_ids)
        except Exception:
            continue
        if not isinstance(msgs, (list, tuple)):
            msgs = [msgs]
        by_id = {getattr(m, "id", None): m for m in msgs if m is not None}
        for d, mid in zip(chunk, chunk_ids):
            msg = by_id.get(mid)
            gone = (
                msg is None
                or getattr(msg, "empty", False)
                or (getattr(msg, "document", None) is None and getattr(msg, "video", None) is None)
            )
            if gone:
                try:
                    await coll.delete_one({"_id": d["_id"]})
                    pruned += 1
                except Exception:
                    pass
    return pruned


async def _sweep_batch(
    coll, client, dl_id: int, batch_docs: list,
    days: int, now: float, orphan_budget: int,
) -> tuple[int, int, int]:
    deleted, gone_ids = await _sweep_delete_expired(coll, client, dl_id, batch_docs, days, now)
    if orphan_budget <= 0:
        return deleted, 0, 0
    check_docs = [
        d for d in batch_docs
        if d.get("msg_id") and int(d["msg_id"]) not in gone_ids
    ][:orphan_budget]
    if not check_docs:
        return deleted, 0, 0
    pruned = await _sweep_prune_orphans(coll, client, dl_id, check_docs)
    return deleted, pruned, len(check_docs)


async def _run_sweep() -> tuple[int, int]:
    async with _get_sweep_lock():
        coll = _c.dl_override("_dedupe_coll", _dedupe_coll)()
        dl_id = _dl_channel_id()
        client = getattr(botmod, "StreamBot", None)
        if coll is None or dl_id is None or client is None:
            return 0, 0
        try:
            days = int(getattr(SettingsManager.current(), "dl_expire_days", 0) or 0)
        except (TypeError, ValueError):
            days = 0

        now = time.time()
        deleted = 0
        pruned = 0
        orphan_budget = _ORPHAN_SCAN_CAP
        batch: list[dict] = []
        try:
            async for doc in coll.find({}):
                batch.append(_slim_sweep_doc(doc))
                if len(batch) >= _SWEEP_BATCH_SIZE:
                    d_cnt, p_cnt, checked = await _sweep_batch(
                        coll, client, dl_id, batch, days, now, orphan_budget,
                    )
                    deleted += d_cnt
                    pruned += p_cnt
                    orphan_budget = max(0, orphan_budget - checked)
                    batch.clear()
        except Exception:
            return 0, 0

        if batch:
            d_cnt, p_cnt, _ = await _sweep_batch(
                coll, client, dl_id, batch, days, now, orphan_budget,
            )
            deleted += d_cnt
            pruned += p_cnt

        if deleted or pruned:
            LOGGER.info(
                f"[DL] index sweep: deleted {deleted} expired post(s), "
                f"pruned {pruned} orphan entr{'y' if pruned == 1 else 'ies'}"
            )
        return deleted, pruned


async def dl_pooled_count() -> int | None:
    coll = _c.dl_override("_dedupe_coll", _dedupe_coll)()
    if coll is None:
        return None
    try:
        if hasattr(coll, "count_documents"):
            return int(await coll.count_documents({}))
        n = 0
        async for _ in coll.find({}):
            n += 1
        return n
    except Exception:
        return None


async def clear_all_dl_links() -> dict:
    """Delete all pooled DL posts in dl_channel_id and clear the dedupe index."""
    async with _get_sweep_lock():
        coll = _c.dl_override("_dedupe_coll", _dedupe_coll)()
        dl_id = _dl_channel_id()
        client = getattr(botmod, "StreamBot", None) or (
            next(iter(botmod.multi_clients.values()), None)
            if getattr(botmod, "multi_clients", None) else None
        )
        if coll is None:
            return {"deleted_posts": 0, "cleared_docs": 0, "errors": 0}

        msg_ids: list[int] = []
        doc_ids: list = []
        try:
            async for doc in coll.find({}):
                if doc.get("_id") is not None:
                    doc_ids.append(doc["_id"])
                if doc.get("msg_id"):
                    msg_ids.append(int(doc["msg_id"]))
        except Exception as e:
            LOGGER.warning(f"[DL] clear_all scan failed: {e}")
            return {"deleted_posts": 0, "cleared_docs": 0, "errors": 1}

        deleted_posts = 0
        errors = 0
        if dl_id is not None and client is not None and msg_ids:
            for i in range(0, len(msg_ids), 100):
                chunk = msg_ids[i:i + 100]
                try:
                    await client.delete_messages(dl_id, chunk)
                    deleted_posts += len(chunk)
                except Exception as e:
                    errors += 1
                    LOGGER.warning(f"[DL] clear_all could not delete posts: {e}")

        cleared_docs = 0
        if hasattr(coll, "delete_many"):
            try:
                res = await coll.delete_many({})
                cleared_docs = int(getattr(res, "deleted_count", len(doc_ids)))
            except Exception:
                cleared_docs = 0
        else:
            for did in doc_ids:
                try:
                    await coll.delete_one({"_id": did})
                    cleared_docs += 1
                except Exception:
                    errors += 1

        LOGGER.info(f"[DL] cleared {cleared_docs} index record(s), deleted {deleted_posts} channel post(s)")
        try:
            from Backend.helper.local_storage import clear_playlists
            await clear_playlists()
        except Exception:
            pass
        return {"deleted_posts": deleted_posts, "cleared_docs": cleared_docs, "errors": errors}


async def _dl_clear(client: Client, message: Message) -> None:
    if await _require_token(message) is None:
        return
    res = await clear_all_dl_links()
    await message.reply_text(
        f"🧹 <b>DL links cleared</b>\n"
        f"• Channel posts deleted: <b>{res['deleted_posts']}</b>\n"
        f"• Index entries cleared: <b>{res['cleared_docs']}</b>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )


async def _dl_sweep(client: Client, message: Message) -> None:
    if await _require_token(message) is None:
        return
    if _dl_channel_id() is None:
        await message.reply_text(
            "DL sweep needs pool mode — set a DL Channel in Settings first.",
            quote=True,
        )
        return
    deleted, pruned = await _run_sweep()
    await message.reply_text(
        f"🧹 <b>DL Index sweep done</b>\n"
        f"• Expired deleted: <b>{deleted}</b>\n"
        f"• Orphans pruned: <b>{pruned}</b>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )


#----- /dl: reply to any file in this chat to get (or re-get) its link
@Client.on_message(filters.command("dl") & filters.private, group=11)
async def dl_command(client: Client, message: Message):
    _ensure_sweep()
    args = [a for a in (getattr(message, "command", None) or [])[1:] if a]
    sub = args[0].lower() if args else ""
    if sub == "list":
        await _dl_list(client, message, " ".join(args[1:]).strip())
        return
    if sub == "sweep":
        await _dl_sweep(client, message)
        return
    if sub == "clear":
        await _dl_clear(client, message)
        return
    if sub in ("pin", "unpin"):
        await _dl_pin(client, message, sub == "pin")
        return
    force_lan = sub == "lan"
    target = message.reply_to_message
    if target is None or media_of(target) is None:
        await message.reply_text(
            "Reply to a file with <code>/dl</code> for its link.\n"
            "<code>/dl list [q]</code> · <code>/dl lan</code> · <code>/dl pin</code> · <code>/dl sweep</code> · <code>/dl clear</code>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    if force_lan and not getattr(SettingsManager.current(), "lan_base_url", ""):
        await message.reply_text(
            "⚠️ No LAN URL configured yet — run <code>/lan detect</code> or set it in Settings.",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return
    try:
        await send_link(client, message, target, force_lan=force_lan)
    except Exception as e:
        LOGGER.warning(f"[DL] /dl failed for message {target.id}: {e}")


@Client.on_message(filters.command("dllist") & filters.private, group=11)
async def dl_list_command(client: Client, message: Message):
    _ensure_sweep()
    args = [a for a in (getattr(message, "command", None) or [])[1:] if a]
    await _dl_list(client, message, " ".join(args).strip())


@Client.on_message(filters.command("cleardl") & filters.private, group=11)
async def dl_clear_command(client: Client, message: Message):
    await _dl_clear(client, message)


#----- /check: Link Doctor — pre-flight diagnostics for a DM file
PROBE_TIMEOUT_S = 20.0


async def _peer_check(client: Client) -> bool:
    """Can the userbot resolve this bot as a peer right now?"""
    userbot = getattr(botmod, "Userbot", None)
    username = getattr(getattr(client, "me", None), "username", None)
    if userbot is None or not username:
        return False
    for method in ("get_chat", "get_users"):
        try:
            await getattr(userbot, method)(username)
            return True
        except Exception:
            continue
    return False


async def _probe_first_chunk(
    file_id, chat_id: int, msg_id: int, client=None, client_index: int = 0
):
    """Time-to-first-chunk through the real buffer engine -> (ms, mbps)."""
    from Backend.helper.buffered_streamer import BufferedByteStreamer
    from Backend.pyrofork.bot import USERBOT_CLIENT_INDEX

    if client is None:
        client = botmod.Userbot
        client_index = USERBOT_CLIENT_INDEX
    streamer = _c.get_cached_streamer(client, client_index)
    if streamer is None:
        streamer = BufferedByteStreamer(client, client_index)
    chunk_size = 1024 * 1024
    gen = await streamer.prefetch_stream(
        file_id=file_id, client_index=client_index,
        offset=0, first_part_cut=0, last_part_cut=chunk_size,
        part_count=1, chunk_size=chunk_size, prefetch=1, parallelism=1,
        stream_id=None, meta={"title": "link-doctor probe", "doctor": True},
        request=None, chat_id=chat_id, message_id=msg_id,
    )
    start = time.monotonic()
    try:
        chunk = await asyncio.wait_for(gen.__anext__(), timeout=PROBE_TIMEOUT_S)
        ms = (time.monotonic() - start) * 1000.0
        mbps = (len(chunk) * 8) / max(ms / 1000.0, 1e-9) / 1_000_000
        return ms, mbps
    finally:
        try:
            await gen.aclose()
        except Exception:
            pass


async def _probe_and_inspect_file(
    lookup_client, probe_client, chat_id: int, msg_id: int, client_index: int,
    lines: list, failures: list, timeout_note: str,
):
    """Shared file-properties lookup + first-chunk probe for /check."""
    file_id = None
    try:
        from Backend.helper.pyro import get_file_ids
        file_id = await get_file_ids(lookup_client, chat_id, msg_id)
        lines.append(
            f"✓ File: {human_size(file_id.file_size)} · DC{file_id.dc_id}"
            f" · {escape(str(getattr(file_id, 'mime_type', '') or 'unknown type'))}"
        )
    except Exception as e:
        lines.append(f"✗ File properties: {escape(type(e).__name__)}: {escape(str(e))}")
        failures.append("file lookup")
        return None

    try:
        probe_ms, probe_mbps = await _probe_first_chunk(
            file_id, chat_id, msg_id, client=probe_client, client_index=client_index
        )
        lines.append(f"✓ Probe: first chunk in {probe_ms:.0f} ms (~{probe_mbps:.0f} Mbps)")
        return probe_ms
    except asyncio.TimeoutError:
        lines.append(timeout_note)
        failures.append("probe timeout")
    except Exception as e:
        lines.append(f"✗ Probe: {escape(type(e).__name__)}: {escape(str(e))}")
        failures.append("probe fetch")
    return None


async def _check_pool_stages(client: Client, target: Message, dl_id: int, lines):
    """DL-channel stages for /check -> (failures, degraded, probe_ms)."""
    failures, degraded, probe_ms = [], [], None
    lines.append(f"✓ DL Channel: configured (<code>{dl_id}</code>) — pool mode, userbot not used")

    bot_id = client.me.id if getattr(client, "me", None) else (await client.get_me()).id
    try:
        member = await client.get_chat_member(dl_id, bot_id)
        status = str(getattr(getattr(member, "status", ""), "value", getattr(member, "status", "")))
        if status in ("administrator", "creator", "owner"):
            lines.append("✓ Bot: admin in the DL Channel (can post copies)")
        elif status in ("member", "restricted"):
            lines.append(
                "⚠ Bot: in the DL Channel but not an admin — copies will fail. "
                "Fix: Tools → Bot Admin Manager → Apply"
            )
            degraded.append("bot not admin in DL channel")
        else:
            lines.append(f"✗ Bot: status in the DL Channel is '{escape(str(status or 'unknown'))}'")
            failures.append("bot not in DL channel")
    except Exception as e:
        lines.append(
            f"✗ Bot: cannot access the DL Channel ({escape(type(e).__name__)}: {escape(str(e))}) — "
            "check the ID in Settings and that the bot was added"
        )
        failures.append("DL channel access")

    doc = await _c.dl_override("_dedupe_get", _dedupe_get)(media_unique_id(target))
    pooled_msg = int(doc["msg_id"]) if doc else None
    if pooled_msg is not None:
        lines.append(f"✓ Copy: already pooled as post {pooled_msg}")
        probe_ms = await _probe_and_inspect_file(
            client, client, dl_id, pooled_msg, 0, lines, failures,
            f"✗ Probe: no data within {PROBE_TIMEOUT_S:.0f}s — a pool session is likely flood-penalised or the DC is unreachable",
        )
    else:
        lines.append("• Copy: not pooled yet — the first /dl copies it into the channel")

    bots = _c.pool_bot_count()
    lines.append(f"Pool: {bots} bot{'s' if bots != 1 else ''} serve pooled links")
    return failures, degraded, probe_ms


def _finish_check(lines, failures, degraded, probe_ms) -> str:
    """Append the buffer line + verdict to a /check report; return the text."""
    try:
        from Backend.helper import stream_buffer as sb
        pol = sb.get_policy()
        snap = sb.METRICS.snapshot()
        lines.append(
            f"Buffer: {pol.profile} · workers {pol.workers} · "
            f"per-client cap {pol.per_client_cap} · cache {pol.cache_mb} MB · "
            f"floods {snap['floods_seen']} · stalls {snap['stall_timeouts']}"
        )
    except Exception:
        pass

    if failures:
        verdict = f"<b>Verdict: broken</b> — failing stage: {', '.join(failures)}."
    elif degraded:
        verdict = f"<b>Verdict: degraded</b> — {', '.join(degraded)}."
    elif probe_ms is not None and probe_ms < 500:
        verdict = "<b>Verdict: healthy</b> — should start instantly."
    elif probe_ms is not None and probe_ms < 2000:
        verdict = "<b>Verdict: healthy</b> — normal start expected."
    elif probe_ms is not None:
        verdict = "<b>Verdict: slow</b> — link works, but expect a slow start."
    else:
        verdict = "<b>Verdict: unknown</b> — probe did not run."
    lines.append(f"\n{verdict}")
    return "\n".join(lines)


async def run_check(client: Client, message: Message, target: Message) -> None:
    """Reply to ``message`` with a staged health report for ``target``'s file."""
    if await _require_token(message) is None:
        return

    media = media_of(target)
    if media is None:
        return
    name, _size = media
    lines = [f"🩺 <b>Link check</b> — <code>{escape(name)}</code>", "✓ Access: token valid"]
    failures, degraded = [], []

    dl_id = _dl_channel_id()
    if dl_id is not None:
        failures, degraded, probe_ms = await _check_pool_stages(client, target, dl_id, lines)
        await message.reply_text(
            _finish_check(lines, failures, degraded, probe_ms),
            quote=True, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
        )
        return

    if botmod.Userbot is None:
        lines.append("✗ Userbot: not configured — DM links cannot stream")
        lines.append("\n<b>Verdict: broken</b> — no userbot on this server.")
        await message.reply_text("\n".join(lines), quote=True, parse_mode=enums.ParseMode.HTML)
        return
    ub_name = getattr(getattr(botmod.Userbot, "me", None), "username", None)
    lines.append(f"✓ Userbot: configured{f' (@{escape(ub_name)})' if ub_name else ''}")

    if await _peer_check(client):
        lines.append("✓ Peer: userbot can reach this bot")
    else:
        lines.append("✗ Peer: userbot cannot resolve this bot")
        failures.append("peer resolution")

    bot_id = client.me.id if getattr(client, "me", None) else (await client.get_me()).id
    found = await _scan_userbot_view(bot_id, target)
    if found is not None:
        lines.append(f"✓ Message: found in the userbot's view (id {found})")
        msg_id = found
    else:
        lines.append(
            "⚠ Message: not matched in the userbot's recent view — "
            "the link would carry the bot-side id, which is unreliable"
        )
        degraded.append("message not matched in userbot view")
        msg_id = target.id

    probe_ms = await _probe_and_inspect_file(
        botmod.Userbot, None, bot_id, msg_id, botmod.USERBOT_CLIENT_INDEX, lines, failures,
        f"✗ Probe: no data within {PROBE_TIMEOUT_S:.0f}s — the session is likely flood-penalised or the DC is unreachable",
    )
    await message.reply_text(
        _finish_check(lines, failures, degraded, probe_ms),
        quote=True, parse_mode=enums.ParseMode.HTML, disable_web_page_preview=True,
    )


@Client.on_message(filters.command("check") & filters.private, group=11)
async def dl_check_command(client: Client, message: Message):
    target = message.reply_to_message
    if target is None or media_of(target) is None:
        await message.reply_text(
            "Reply to a file in this chat with /check and I'll pre-flight it: "
            "access, the link path (DL Channel pool or userbot), file "
            "properties, and a live probe fetch through the buffer engine.",
            quote=True,
        )
        return
    try:
        await run_check(client, message, target)
    except Exception as e:
        LOGGER.warning(f"[DL] /check failed for message {target.id}: {e}")
