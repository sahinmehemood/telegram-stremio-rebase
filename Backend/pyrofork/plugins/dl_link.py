"""DM file-to-link: get a personal /dl streaming link for any file in DM.

Send (or forward) a document/video to the bot in a private chat and it
replies with a ready-to-use /dl link; reply to any older file with /dl
to get its link; reply with /check to run a staged pre-flight of the
whole link path (access, link path, file properties, and a live probe
fetch through the buffer engine).

Two link modes, chosen by the `dl_channel_id` setting:

* Pool mode (a DL Channel is configured) — the bot copies the file
  into that channel (a server-side copy: no download, no re-upload)
  and the link points at the channel post, so the whole bot pool
  streams it exactly like a library file and the Userbot session is
  never used. Copies are deduplicated by file_unique_id (the mapping
  lives in the tracking DB, collection `dl_link_map`). Pool mode is
  strict: a failed copy reports why and NEVER falls back to the
  userbot.
* Userbot mode (no DL Channel) — the link points at the DM message
  through the existing "global" stream route, which serves it via the
  Userbot session — the userbot account is a party to the DM, so it
  can read the file — and through the streaming buffer engine.
  Nothing is indexed and nothing is posted to any channel.

Access mirrors /start: in owner-only mode only the owner gets links;
in subscription mode any user holding a valid API token does. The link
itself is protected by that same personal token.

Setup helper: while no DL Channel is configured, forwarding a channel
post to the bot in DM replies with that channel's id (for Settings →
DL Channel) instead of a link. Once a DL Channel IS configured,
forwards go back to being link requests — except a forward from the
DL Channel itself, which links the original channel post directly
(it is already pooled; no copy needed). Replying /dl to any forwarded
file always issues its link.

This file is a pyrofork plugin (auto-loaded from this package by the
primary bot client). It adds no edits to any upstream file. The
`dl_channel_id` setting field and the DL Channel's row in the Tools →
Bot Admin Manager channel list are small seams in the integration
patch (settings_manager.py, settings.html, api_routes.py) — plugins
cannot register settings fields or tool rows.

Two pieces of glue live here because they cannot be upstream edits:

* Peer warm-up — the global streamer reads the DM through the userbot
  session, and pyrogram raises PEER_ID_INVALID for a peer that session
  has never cached. Before the first link is issued, the userbot
  resolves this bot by username once, which stores the peer (with its
  access hash) in the userbot session; the streamer's numeric-id
  lookups then work, including after restarts.
* Message-id resolution — bot-side and user-side message ids in a DM
  can differ, so the payload's msg_id is resolved in the userbot's own
  view by matching the file in its chat history (file_unique_id, then
  name+size), never assumed equal to the bot-side id. Pool mode needs
  neither: channel posts have one id, seen identically by every bot.

The /dl menu entry is NOT registered here: upstream's
setup_bot_commands() wipes and rewrites the bot command list at every
startup, so the entry lives in that list (Backend/helper/pyro.py, a
one-line seam in the integration patch). The handler is the plugin;
the menu is upstream's to own.
"""

import asyncio
import heapq
import time
from datetime import datetime
from html import escape
from io import BytesIO
from urllib.parse import quote

from pyrogram import Client, enums, filters
from pyrogram.types import Message

import Backend.pyrofork.bot as botmod
from Backend import db
from Backend.config import Telegram
from Backend.helper.encrypt import encode_string
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER


#----- Media helpers (pure, unit-tested)
def media_of(message):
    """(file_name, file_size) for a document/video message, else None."""
    media = getattr(message, "document", None) or getattr(message, "video", None)
    if media is None:
        return None
    name = getattr(media, "file_name", None) or f"file_{message.id}"
    return name, int(getattr(media, "file_size", 0) or 0)


def link_payload(bot_id: int, msg_id: int) -> dict:
    """Encoded /dl payload: the DM message, via the global (userbot) route.

    chat_id is the bot's own user id: from the userbot account's point of
    view, its private chat with this bot is addressed by the bot's id.
    msg_id must be the id in the USERBOT's view of the chat — in bot DMs
    the two sides' message numbering can differ, so send_link resolves
    it by matching the file (see _resolve_userbot_msg_id).
    """
    return {"chat_id": int(bot_id), "msg_id": int(msg_id), "global": True}


def media_unique_id(message):
    """The file_unique_id of a document/video message, else None."""
    media = getattr(message, "document", None) or getattr(message, "video", None)
    return getattr(media, "file_unique_id", None) if media is not None else None


def pool_payload(channel_id: int, msg_id: int) -> dict:
    """Encoded /dl payload for a file pooled in the DL channel.

    The /dl route's non-global branch rebuilds the full channel id as
    -100<chat_id>, so the payload carries the id without that prefix —
    the same convention library (database) links use.
    """
    raw = str(int(channel_id))
    if raw.startswith("-100"):
        raw = raw[4:]
    return {"chat_id": int(raw), "msg_id": int(msg_id)}


def _dl_channel_id():
    """The configured DL channel id (settings key dl_channel_id), or None.

    The Settings property already returns int|None; stay defensive so
    older snapshots or raw strings also parse.
    """
    raw = getattr(SettingsManager.current(), "dl_channel_id", None)
    if raw is None:
        return None
    if isinstance(raw, int):
        return raw or None
    text = str(raw).strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def _forward_channel(message):
    """(chat_id, origin_msg_id, title) when `message` was forwarded from
    a channel, else None. Handles both the pyrofork forward_origin
    object and the legacy forward_from_chat fields."""
    origin = getattr(message, "forward_origin", None)
    chat = getattr(origin, "chat", None) or getattr(message, "forward_from_chat", None)
    if chat is None or getattr(chat, "id", None) is None:
        return None
    ctype = getattr(chat, "type", None)
    channel_type = getattr(getattr(enums, "ChatType", None), "CHANNEL", None)
    if channel_type is not None:
        is_channel = ctype == channel_type
    else:
        is_channel = str(getattr(ctype, "value", ctype)) == "channel"
    if not is_channel:
        return None
    origin_msg_id = getattr(origin, "message_id", None) or getattr(
        message, "forward_from_message_id", None)
    return int(chat.id), origin_msg_id, getattr(chat, "title", None)


def build_link(base_url: str, token: str, encoded: str, name: str) -> str:
    return f"{base_url}/dl/{token}/{encoded}/{quote(str(name), safe='')}"


def _stream_bases(*, force_lan: bool = False):
    settings = SettingsManager.current()
    try:
        from Backend.helper.local_storage import resolve_stream_bases
        return resolve_stream_bases(settings, force_lan=force_lan)
    except Exception:
        tail = str(getattr(settings, "base_url", "") or "").rstrip("/")
        lan = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
        mode = str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
        if (force_lan or mode == "lan") and lan:
            return [("LAN", lan)]
        if mode == "both" and lan and lan != tail:
            return [("LAN", lan), ("Tailnet", tail)] if tail else [("LAN", lan)]
        return [("", tail)]


def _links_for(token: str, encoded: str, name: str, *, force_lan: bool = False) -> list[tuple[str, str]]:
    bases = _stream_bases(force_lan=force_lan)
    non_empty = [(lbl, base) for lbl, base in bases if base]
    chosen = non_empty or bases
    return [(lbl, build_link(base, token, encoded, name)) for lbl, base in chosen]


def _format_links_block(links: list[tuple[str, str]]) -> str:
    if len(links) == 1 and not links[0][0]:
        return f"<code>{links[0][1]}</code>"
    return "\n".join(
        f"{('<b>' + escape(lbl) + '</b>: ') if lbl else ''}<code>{url}</code>"
        for lbl, url in links
    )


def human_size(num: int) -> str:
    size = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.1f} TB"


def _user_identity(message: Message) -> tuple[int, str]:
    user = getattr(message, "from_user", None)
    user_id = user.id if user else message.chat.id
    user_name = (
        (user.first_name or user.username or f"User {user_id}")
        if user else f"User {user_id}"
    )
    return user_id, user_name


async def _require_token(message: Message):
    user_id, user_name = _user_identity(message)
    return await resolve_token(user_id, user_name)


def _pool_bot_count() -> int:
    return max(1, len(getattr(botmod, "multi_clients", None) or {}))


def _format_single_reply(name: str, size: int, link, footer_note: str) -> str:
    links_html = _format_links_block(link) if isinstance(link, list) else f"<code>{link}</code>"
    return (
        f"<blockquote expandable>📄 <b>{escape(name)}</b> · <b>{human_size(size)}</b>\n\n"
        f"{links_html}</blockquote>\n\n"
        f"<i>{footer_note}</i>"
    )


def _format_pool_reply(name: str, size: int, link, already_pooled: bool) -> str:
    bots = _pool_bot_count()
    verb = "Already in" if already_pooled else "Copied to"
    note = f"{verb} DL Channel · bot pool ({bots} bot{'s' if bots != 1 else ''}, userbot not used)"
    return _format_single_reply(name, size, link, note)


def _pool_copy_error_reply(exc: Exception) -> str:
    return (
        "⚠️ <b>Couldn't pool this file</b>\n\n"
        f"{escape(_copy_error_hint(exc))}\n\n"
        "Your Userbot was <b>not</b> used — pool mode never falls back to it."
    )


#----- Token resolution: the same gate /start uses
async def resolve_token(user_id: int, user_name: str):
    """The user's personal API token, or None when they may not have one."""
    settings = SettingsManager.current()
    if not settings.subscription:
        # Owner-only mode: a personal token for the owner and for
        # configured approvers (the owner's other accounts, 2026-11-30).
        if user_id != Telegram.OWNER_ID and user_id not in (settings.approver_ids or []):
            return None
        doc = await db.add_api_token(name=user_name, user_id=user_id)
        return doc["token"] if doc else None
    doc = await db.get_api_token_by_user(user_id)
    if doc:
        return doc["token"]
    if user_id == Telegram.OWNER_ID:
        doc = await db.add_api_token(name=user_name, user_id=user_id)
        return doc["token"] if doc else None
    return None


#----- Runtime glue: userbot peer warm-up
_peer_warmed = False


async def _warm_userbot_peer(client: Client) -> None:
    """Let the userbot 'meet' this bot so the global streamer can read DMs.

    Once per process; best-effort — link issuing proceeds either way.
    """
    global _peer_warmed
    if _peer_warmed:
        return
    _peer_warmed = True
    userbot = getattr(botmod, "Userbot", None)
    username = getattr(getattr(client, "me", None), "username", None)
    if userbot is None or not username:
        return
    for method in ("get_chat", "get_users"):
        try:
            await getattr(userbot, method)(username)
            return
        except Exception:
            continue


async def _scan_userbot_view(bot_id: int, target: Message):
    """The id of `target`'s file in the userbot's view of the DM, or None.

    Bot-side and user-side message ids in a DM can differ (observed live:
    the bot's msg 11 was the userbot's msg 21832). So scan the userbot's
    recent history of this chat and match the file itself —
    file_unique_id first, then name+size.
    """
    userbot = getattr(botmod, "Userbot", None)
    if userbot is None:
        return None
    unique = media_unique_id(target)
    media = media_of(target)
    fallback = None
    try:
        async for m in userbot.get_chat_history(bot_id, limit=100):
            if unique is not None and media_unique_id(m) == unique:
                return m.id
            if fallback is None and media is not None and media_of(m) == media:
                fallback = m.id
    except Exception:
        return None
    return fallback


async def _resolve_userbot_msg_id(bot_id: int, target: Message) -> int:
    """_scan_userbot_view with the bot-side id as the last-resort fallback
    (e.g. a file older than the scan window)."""
    found = await _scan_userbot_view(bot_id, target)
    return found if found is not None else target.id


#----- Pool mode: dedupe store (tracking DB, best-effort)
def _dedupe_coll():
    try:
        tracking = (getattr(db, "dbs", None) or {}).get("tracking")
        return tracking["dl_link_map"] if tracking is not None else None
    except Exception:
        return None


async def _dedupe_get(unique_id):
    """The stored DL-channel post for this file_unique_id, or None."""
    coll = _dedupe_coll()
    if coll is None or not unique_id:
        return None
    try:
        return await coll.find_one({"_id": unique_id})
    except Exception:
        return None


async def _dedupe_put(unique_id, msg_id, name=None, size=None) -> None:
    """Record a pooled file in the DL Index (dl_link_map).

    Documents carry the index metadata (name, size, pooled_at,
    pinned); pooled_at/pinned are set on insert only, so re-linking
    or backfilling a file never resets its age or pin.
    """
    coll = _dedupe_coll()
    if coll is None or not unique_id:
        return
    try:
        fields = {"msg_id": int(msg_id), "ts": time.time()}
        if name is not None:
            fields["name"] = name
        if size is not None:
            fields["size"] = int(size)
        await coll.update_one(
            {"_id": unique_id},
            {"$set": fields,
             "$setOnInsert": {"pooled_at": time.time(), "pinned": False}},
            upsert=True,
        )
    except Exception:
        pass  # dedupe is an optimisation; a miss just copies again


async def _pool_copy(client: Client, target: Message, dl_id: int):
    """(channel_msg_id, already_pooled) — copy `target` into the DL channel.

    The primary bot performs the copy: it received the DM and is an
    admin in the DL channel. Telegram duplicates the media server-side —
    no download, no re-upload, no userbot involvement.
    """
    unique = media_unique_id(target)
    doc = await _dedupe_get(unique)
    media = media_of(target)
    if doc is not None:
        # Lazy backfill: entries pooled before the index metadata
        # existed gain their name/size the next time they are touched.
        if media and (not doc.get("name") or not doc.get("size")):
            await _dedupe_put(unique, int(doc["msg_id"]), media[0], media[1])
        return int(doc["msg_id"]), True
    copied = await client.copy_message(
        chat_id=dl_id, from_chat_id=target.chat.id, message_id=target.id
    )
    if media:
        await _dedupe_put(unique, copied.id, media[0], media[1])
    else:
        await _dedupe_put(unique, copied.id)
    return int(copied.id), False


def _copy_error_hint(exc: Exception) -> str:
    up = str(exc).upper()
    if "ADMIN" in up or "RIGHTS" in up or "CHAT_WRITE_FORBIDDEN" in up:
        return ("the bot is not an admin in the DL Channel. Open Tools → "
                "Bot Admin Manager in the web UI, apply, then try again.")
    if "CHANNEL_PRIVATE" in up or "CHANNEL_INVALID" in up or "PEER_ID_INVALID" in up:
        return ("the bot cannot access the DL Channel. Check the channel ID in "
                "Settings and that the bot was added to the channel.")
    return f"{type(exc).__name__}: {exc}"


def _caption_of(msg: Message | None) -> str:
    """Extract collapsed single-line caption text from a Telegram media message."""
    raw = str(getattr(msg, "caption", None) or "")
    return " ".join(raw.split())[:240]


def _natural_sort_key(name: str, msg_id: int = 0, caption: str = ""):
    try:
        from Backend.helper.local_storage import natural_sort_key
        return natural_sort_key(name, msg_id, caption)
    except Exception:
        return (1, 0, int(msg_id or 0), 0, str(name or "").lower())


def _chunk_blocks(header: str, blocks: list[str], footer: str = "", max_chars: int = 3500) -> list[str]:
    """Split link blocks into <=3500-char messages so large batches never hit Telegram's 4096 limit."""
    out = []
    cur = []
    cur_len = len(header) + len(footer) + 32
    for blk in blocks:
        add_len = len(blk) + 2
        if cur and cur_len + add_len > max_chars:
            out.append("\n\n".join(cur))
            cur = [blk]
            cur_len = len(blk) + 32
        else:
            cur.append(blk)
            cur_len += add_len
    if cur:
        out.append("\n\n".join(cur))
    if not out:
        return [header + footer]
    if len(out) == 1:
        body = f"<blockquote expandable>{out[0]}</blockquote>" if len(blocks) >= 2 else out[0]
        return [f"{header}\n\n{body}{footer}"]
    res = []
    for idx, chunk in enumerate(out):
        head = f"{header} ({idx + 1}/{len(out)})\n\n" if idx == 0 else f"🔗 <b>Batch cont. ({idx + 1}/{len(out)})</b>\n\n"
        tail = footer if idx == len(out) - 1 else ""
        body = f"<blockquote expandable>{chunk}</blockquote>" if len(blocks) >= 2 else chunk
        res.append(f"{head}{body}{tail}")
    return res


def _single_markup(chat_id: int, msg_id: int, route: str = "", *, saved: bool = False, warmed: bool = False, token: str = "", encoded: str = "", name: str = ""):
    try:
        from Backend.pyrofork.plugins.local_download_hooks import build_single_dl_markup
        return build_single_dl_markup(
            chat_id, msg_id, saved=saved, warmed=warmed, active_route=route,
            token=token, encoded=encoded, name=name,
        )
    except Exception:
        return None


async def _single_markup_async(
    chat_id: int, msg_id: int, route: str = "", *,
    token: str = "", encoded: str = "", name: str = "",
    size: int = 0, unique_id=None,
):
    is_saved = False
    is_warmed = False
    try:
        from Backend.helper import local_storage as ls
        if await ls.find_ready_any(chat_id=chat_id, msg_id=msg_id, unique_id=unique_id, name=name, size=size) is not None:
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
    return _single_markup(
        chat_id, msg_id, route=route, saved=is_saved, warmed=is_warmed,
        token=token, encoded=encoded, name=name,
    )


def _batch_markup(batch_id: str, route: str = "", *, saved: bool = False, token: str = ""):
    try:
        from Backend.pyrofork.plugins.local_download_hooks import build_batch_dl_markup
        return build_batch_dl_markup(batch_id, saved=saved, active_route=route, token=token)
    except Exception:
        return None


async def _reply_with_safe_markup(msg: Message, text: str, markup=None):
    kw = {"quote": True, "parse_mode": enums.ParseMode.HTML, "disable_web_page_preview": True}
    if markup is not None:
        kw["reply_markup"] = markup
    try:
        return await msg.reply_text(text, **kw)
    except Exception as exc:
        if markup is not None and "BUTTON_URL_INVALID" in str(exc):
            try:
                from Backend.pyrofork.plugins.local_download_hooks import _strip_url_buttons
                stripped = _strip_url_buttons(markup)
                if stripped is not None:
                    kw["reply_markup"] = stripped
                else:
                    kw.pop("reply_markup", None)
                return await msg.reply_text(text, **kw)
            except Exception:
                pass
        raise


async def _get_album_targets(client: Client, target: Message) -> list[Message]:
    """Expand a grouped album bubble via get_media_group, falling back cleanly to [target]."""
    if getattr(target, "media_group_id", None) and hasattr(client, "get_media_group"):
        try:
            grp = await client.get_media_group(target.chat.id, target.id)
            media_msgs = [m for m in (grp or []) if media_of(m) is not None]
            if media_msgs:
                media_msgs.sort(key=lambda m: _natural_sort_key((media_of(m) or ("",))[0], getattr(m, "id", 0), _caption_of(m)))
                return media_msgs
        except Exception:
            pass
    return [target]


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
        key=lambda e: _natural_sort_key(e.get("name", ""), e.get("src_msg_id", 0), e.get("caption", "")),
    )
    blocks = []
    playlist_items = []
    for e in entries_sorted:
        if e.get("error"):
            blocks.append(f"⚠️ <b>{escape(e['name'])}</b> — {escape(e['error'])}")
            continue
        links = e["links"]
        blocks.append(
            f"📄 <b>{escape(e['name'])}</b> ({human_size(e['size'])})"
            f"{' · already pooled' if e.get('pooled') else ''}\n{_format_links_block(links)}"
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
    messages = _chunk_blocks(header, blocks, footer)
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
    markup = _batch_markup(batch_id, route=active_route, saved=all_saved, token=token) if batch_id else None
    sent_ids = []
    for idx, text in enumerate(messages):
        try:
            sent = await _reply_with_safe_markup(anchor, text, markup=(markup if idx == len(messages) - 1 else None))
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


async def _pool_and_link(client: Client, target: Message, token: str,
                         dl_id: int, *, force_lan: bool = False):
    """Pool `target` and build its link(s) -> {name, caption, size, encoded, chat_id, msg_id, file_unique_id, link, links, pooled}.

    Raises whatever the copy raised (callers format the failure);
    returns None when the target carries no media.
    """
    media = media_of(target)
    if media is None:
        return None
    name, size = media
    msg_id, pooled = await _pool_copy(client, target, dl_id)
    encoded = await encode_string(pool_payload(dl_id, msg_id))
    links = _links_for(token, encoded, name, force_lan=force_lan)
    return {
        "name": name,
        "caption": _caption_of(target),
        "size": size,
        "encoded": encoded,
        "chat_id": int(dl_id),
        "msg_id": int(msg_id),
        "src_msg_id": getattr(target, "id", 0),
        "file_unique_id": media_unique_id(target),
        "link": links[0][1],
        "links": links,
        "pooled": pooled,
    }


async def _send_pool_link(client: Client, message: Message, target: Message,
                          token: str, dl_id: int, *, force_lan: bool = False) -> None:
    """Pool-mode link: copy into the DL channel, link the channel post."""
    if media_of(target) is None:
        return
    try:
        info = await _pool_and_link(client, target, token, dl_id, force_lan=force_lan)
    except Exception as e:
        await message.reply_text(
            _pool_copy_error_reply(e),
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
    await _reply_with_safe_markup(
        message,
        _format_pool_reply(info["name"], info["size"], info["links"], info["pooled"]),
        markup=markup,
    )


#----- Batch pooling (pool mode auto-link)
# Wait briefly (BATCH_DETECT_S) before sending a standalone single-file reply so
# multi-file drops/forwards never emit a redundant single-file link before the
# combined batch summary. If another file arrives later inside BATCH_QUIET_S,
# any temporary single reply is automatically deleted when the batch flushes.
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


async def _resolve_auto_entry(
    client: Client, target: Message, token: str, dl_id, *, force_lan: bool = False,
):
    """Build normalized batch entry for Pool copy, DL-Channel forward, or Userbot mode."""
    media = media_of(target)
    if media is None:
        return None
    name, size = media
    caption = _caption_of(target)
    fwd = _forward_channel(target)
    if dl_id is not None and fwd is not None and int(fwd[0]) == int(dl_id) and fwd[1]:
        origin_msg_id = int(fwd[1])
        await _dedupe_put(media_unique_id(target), origin_msg_id, name, size)
        encoded = await encode_string(pool_payload(dl_id, origin_msg_id))
        links = _links_for(token, encoded, name, force_lan=force_lan)
        return {
            "name": name, "caption": caption, "size": size, "encoded": encoded,
            "chat_id": int(dl_id), "msg_id": origin_msg_id,
            "src_msg_id": getattr(target, "id", 0),
            "file_unique_id": media_unique_id(target),
            "link": links[0][1], "links": links, "pooled": True,
        }
    if dl_id is not None:
        return await _pool_and_link(client, target, token, dl_id, force_lan=force_lan)
    if botmod.Userbot is None:
        raise RuntimeError("No Userbot or DL Channel configured")
    await _warm_userbot_peer(client)
    bot_id = client.me.id if getattr(client, "me", None) else (await client.get_me()).id
    msg_id = await _resolve_userbot_msg_id(bot_id, target)
    encoded = await encode_string(link_payload(bot_id, msg_id))
    links = _links_for(token, encoded, name, force_lan=force_lan)
    return {
        "name": name, "caption": caption, "size": size, "encoded": encoded,
        "chat_id": int(bot_id), "msg_id": int(msg_id),
        "src_msg_id": getattr(target, "id", 0),
        "file_unique_id": media_unique_id(target),
        "link": links[0][1], "links": links, "pooled": False,
    }


async def _safe_delete_msg(msg) -> None:
    if msg is not None and hasattr(msg, "delete"):
        try:
            await msg.delete()
        except Exception:
            pass


async def _pool_auto(client: Client, message: Message, dl_id) -> None:
    """Auto-link entry: clean single reply, or suppressed single + debounced batch for bursts."""
    user_id, user_name = _user_identity(message)
    token = await resolve_token(user_id, user_name)
    if token is None:
        return  # not authorised: stay silent, exactly like /start does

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
        "client": client, "token": token, "dl_id": dl_id,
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
            _pool_copy_error_reply(e) if dl_id is not None else f"⚠️ {escape(str(e))}",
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
        reply_body = _format_pool_reply(info["name"], info["size"], info["links"], info["pooled"])
    else:
        reply_body = _format_single_reply(
            info["name"], info["size"], info["links"], "Userbot stream · keep link private",
        )
    sent_msg = await _reply_with_safe_markup(message, reply_body, markup=markup)
    if window.get("held") or window.get("flushed"):
        await _safe_delete_msg(sent_msg)
    else:
        window["first_reply"] = sent_msg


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
            await asyncio.wait_for(first_done.wait(), timeout=15.0)
        except asyncio.TimeoutError:
            pass
    window["flushed"] = True
    if not window["held"]:
        return
    client, token, dl_id = window["client"], window["token"], window["dl_id"]
    entries = list(window["sent"])
    held = list(window["held"])
    status_msg = window.get("status_msg")
    total_all = len(entries) + len(held)
    step = max(3, len(held) // 4) if held else 1
    for idx, target in enumerate(held, 1):
        media = media_of(target)
        if media is None:
            continue
        name, size = media
        try:
            info = await _resolve_auto_entry(client, target, token, dl_id)
            if info:
                entries.append(info)
        except Exception as e:
            entries.append({
                "name": name, "caption": _caption_of(target), "size": size,
                "src_msg_id": getattr(target, "id", 0),
                "error": _copy_error_hint(e) if dl_id is not None else str(e),
            })
        if status_msg is not None and hasattr(status_msg, "edit_text") and len(held) >= 4 and (idx % step == 0 or idx == len(held)):
            try:
                await status_msg.edit_text(
                    f"⏳ <b>Pooling batch…</b> {len(entries)}/{total_all}",
                    parse_mode=enums.ParseMode.HTML,
                )
            except Exception:
                pass
    if not entries:
        await _safe_delete_msg(status_msg)
        return
    anchor = window.get("first_msg") or held[0]
    mode_note = (
        "DL Channel · bot pool, userbot not used · keep links private"
        if dl_id is not None else "Userbot stream · keep links private"
    )
    await _send_batch_summary(anchor, token, entries, mode_note)
    await _safe_delete_msg(status_msg)
    await _safe_delete_msg(window.get("first_reply"))


async def send_link(client: Client, message: Message, target: Message,
                    *, force_lan: bool = False) -> None:
    """Reply to `message` with the /dl link(s) for `target` (single or whole media group)."""
    token = await _require_token(message)
    if token is None:
        return  # not authorised: stay silent, exactly like /start does

    targets = await _get_album_targets(client, target)
    dl_id = _dl_channel_id()

    if len(targets) > 1:
        entries = []
        for t in targets:
            media = media_of(t)
            if media is None:
                continue
            name, size = media
            try:
                info = await _resolve_auto_entry(client, t, token, dl_id, force_lan=force_lan)
                if info:
                    entries.append(info)
            except Exception as e:
                entries.append({
                    "name": name, "caption": _caption_of(t), "size": size, "src_msg_id": getattr(t, "id", 0),
                    "error": _copy_error_hint(e) if dl_id is not None else str(e),
                })
        mode_note = (
            "DL Channel · bot pool, userbot not used · keep links private"
            if dl_id is not None else "Userbot stream · keep links private"
        )
        await _send_batch_summary(message, token, entries, mode_note, force_lan=force_lan)
        return

    if dl_id is not None:
        await _send_pool_link(client, message, target, token, dl_id, force_lan=force_lan)
        return

    if botmod.Userbot is None:
        await message.reply_text(
            "⚠️ Link streaming is unavailable: no Userbot is configured on this server.",
            quote=True,
        )
        return

    await _warm_userbot_peer(client)

    media = media_of(target)
    if media is None:
        return
    name, size = media

    bot_id = client.me.id if getattr(client, "me", None) else None
    if not bot_id:
        me = await client.get_me()
        bot_id = me.id

    msg_id = await _resolve_userbot_msg_id(bot_id, target)
    encoded = await encode_string(link_payload(bot_id, msg_id))
    links = _links_for(token, encoded, name, force_lan=force_lan)
    markup = await _single_markup_async(
        int(bot_id), int(msg_id),
        route=("lan" if force_lan else ""),
        token=token, encoded=encoded, name=name,
        size=size, unique_id=media_unique_id(target),
    )
    await _reply_with_safe_markup(
        message,
        _format_single_reply(name, size, links, "Userbot stream · keep link private"),
        markup=markup,
    )


async def _reply_channel_id(client: Client, message: Message, fwd) -> None:
    """Setup helper: a forwarded channel post reveals that channel's id."""
    if await _require_token(message) is None:
        return  # not authorised: stay silent, exactly like /dl does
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


async def _send_dl_post_link(client: Client, message: Message, dl_id: int,
                             origin_msg_id: int) -> None:
    """Link a file forwarded FROM the DL Channel: already pooled, no copy."""
    token = await _require_token(message)
    if token is None:
        return  # not authorised: stay silent, exactly like /dl does
    media = media_of(message)
    if media is None:
        return
    name, size = media
    await _dedupe_put(media_unique_id(message), origin_msg_id, name, size)
    encoded = await encode_string(pool_payload(dl_id, origin_msg_id))
    links = _links_for(token, encoded, name)
    markup = await _single_markup_async(
        int(dl_id), int(origin_msg_id), token=token, encoded=encoded, name=name,
        size=size, unique_id=media_unique_id(message),
    )
    await _reply_with_safe_markup(
        message,
        _format_pool_reply(name, size, links, already_pooled=True),
        markup=markup,
    )


#----- Auto-link: any document/video sent to the bot in DM gets its link.
#----- Channel forwards are special only while they carry setup meaning:
#----- no DL Channel yet -> the channel-id helper (id discovery); a forward
#----- from the DL Channel itself -> a direct link to the pooled original.
#----- Forwards from any other channel are ordinary link requests.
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
    """Recent DL Index entries, newest first, optionally name-filtered.

    Returns shaped dicts; entries pooled before the index metadata
    existed simply show their post id as the name.
    """
    coll = _dedupe_coll()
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
        return  # not authorised: stay silent, exactly like /start does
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
        links = _links_for(token, encoded, d["name"])
        when = (datetime.fromtimestamp(d["pooled_at"]).strftime("%d %b")
                if d["pooled_at"] else "?")
        lines.append(
            f"{'📌 ' if d['pinned'] else ''}📄 <b>{escape(d['name'])}</b> · "
            f"{human_size(d['size'])} · {when}\n{_format_links_block(links)}")
    header = "🗂 <b>DL Index</b>" + (f" · “{escape(query)}”" if query else "")
    await message.reply_text(
        header + "\n\n" + "\n\n".join(lines),
        quote=True,
        parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True,
    )


async def _dl_pin(client: Client, message: Message, pin: bool) -> None:
    if await _require_token(message) is None:
        return  # not authorised: stay silent, exactly like /start does
    target = message.reply_to_message
    unique = media_unique_id(target) if target is not None else None
    doc = await _dedupe_get(unique) if unique else None
    if doc is None:
        await message.reply_text(
            "Reply to a pooled file with /dl pin and I'll protect it from "
            "expiry. That file isn't in the DL Index yet — send it to me "
            "first so it gets pooled.",
            quote=True,
        )
        return
    coll = _dedupe_coll()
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
    """Channel post ids whose index entries are expired: older than
    `expire_days` and not pinned. 0 days = never expires."""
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
    await asyncio.sleep(300)  # first pass 5 min after first activity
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


async def _sweep_prune_orphans(
    coll, client, dl_id: int, check_docs: list
) -> int:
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
            gone = (msg is None or getattr(msg, "empty", False)
                    or (getattr(msg, "document", None) is None
                        and getattr(msg, "video", None) is None))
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
    deleted, gone_ids = await _sweep_delete_expired(
        coll, client, dl_id, batch_docs, days, now,
    )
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
        coll = _dedupe_coll()
        dl_id = _dl_channel_id()
        client = getattr(botmod, "StreamBot", None)
        if coll is None or dl_id is None or client is None:
            return 0, 0
        days = 0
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
                f"pruned {pruned} orphan entr{'y' if pruned == 1 else 'ies'}")
        return deleted, pruned


async def dl_pooled_count() -> int | None:
    coll = _dedupe_coll()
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
        coll = _dedupe_coll()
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
    if args and args[0].lower() == "list":
        await _dl_list(client, message, " ".join(args[1:]).strip())
        return
    if args and args[0].lower() == "sweep":
        await _dl_sweep(client, message)
        return
    if args and args[0].lower() == "clear":
        await _dl_clear(client, message)
        return
    if args and args[0].lower() in ("pin", "unpin"):
        await _dl_pin(client, message, args[0].lower() == "pin")
        return
    force_lan = bool(args and args[0].lower() == "lan")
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


async def _probe_first_chunk(file_id, chat_id: int, msg_id: int,
                             client=None, client_index: int = 0):
    """Time-to-first-chunk through the real buffer engine -> (ms, mbps).

    Reuses the cached streamer from stream_routes when available so
    /check never leaks background _clean_cache tasks or extra DC
    sessions.
    """
    from Backend.helper.buffered_streamer import BufferedByteStreamer
    from Backend.pyrofork.bot import USERBOT_CLIENT_INDEX

    if client is None:
        client = botmod.Userbot
        client_index = USERBOT_CLIENT_INDEX
    streamer = None
    try:
        from Backend.fastapi.routes import stream_routes as sr
        if client_index == USERBOT_CLIENT_INDEX:
            streamer = sr._get_userbot_streamer()
        else:
            streamer = sr._get_streamer(client, client_index)
    except Exception:
        streamer = None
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


async def _check_pool_stages(client: Client, target: Message, dl_id: int, lines):
    """DL-channel stages for /check -> (failures, degraded, probe_ms)."""
    failures, degraded, probe_ms = [], [], None
    lines.append(f"✓ DL Channel: configured (<code>{dl_id}</code>) — "
                 "pool mode, userbot not used")

    bot_id = client.me.id if getattr(client, "me", None) else None
    if not bot_id:
        bot_id = (await client.get_me()).id

    # The bot must be an admin in the channel: only admins can post copies.
    try:
        member = await client.get_chat_member(dl_id, bot_id)
        status = str(getattr(getattr(member, "status", ""), "value",
                             getattr(member, "status", "")))
        if status in ("administrator", "creator", "owner"):
            lines.append("✓ Bot: admin in the DL Channel (can post copies)")
        elif status in ("member", "restricted"):
            lines.append("⚠ Bot: in the DL Channel but not an admin — copies will "
                         "fail. Fix: Tools → Bot Admin Manager → Apply")
            degraded.append("bot not admin in DL channel")
        else:
            lines.append(f"✗ Bot: status in the DL Channel is '{escape(str(status or 'unknown'))}'")
            failures.append("bot not in DL channel")
    except Exception as e:
        lines.append(f"✗ Bot: cannot access the DL Channel ({escape(type(e).__name__)}: {escape(str(e))}) — "
                     "check the ID in Settings and that the bot was added")
        failures.append("DL channel access")

    doc = await _dedupe_get(media_unique_id(target))
    pooled_msg = int(doc["msg_id"]) if doc else None
    if pooled_msg is not None:
        lines.append(f"✓ Copy: already pooled as post {pooled_msg}")
    else:
        lines.append("• Copy: not pooled yet — the first /dl copies it into the channel")

    file_id = None
    if pooled_msg is not None:
        try:
            from Backend.helper.pyro import get_file_ids

            file_id = await get_file_ids(client, dl_id, pooled_msg)
            lines.append(f"✓ File: {human_size(file_id.file_size)} · DC{file_id.dc_id}"
                         f" · {escape(str(getattr(file_id, 'mime_type', '') or 'unknown type'))}")
        except Exception as e:
            lines.append(f"✗ File properties: {escape(type(e).__name__)}: {escape(str(e))}")
            failures.append("file lookup")

    if file_id is not None:
        try:
            probe_ms, probe_mbps = await _probe_first_chunk(
                file_id, dl_id, pooled_msg, client=client, client_index=0)
            lines.append(f"✓ Probe: first chunk in {probe_ms:.0f} ms (~{probe_mbps:.0f} Mbps)")
        except asyncio.TimeoutError:
            lines.append(f"✗ Probe: no data within {PROBE_TIMEOUT_S:.0f}s — a pool "
                         "session is likely flood-penalised or the DC is unreachable")
            failures.append("probe timeout")
        except Exception as e:
            lines.append(f"✗ Probe: {escape(type(e).__name__)}: {escape(str(e))}")
            failures.append("probe fetch")

    bots = _pool_bot_count()
    lines.append(f"Pool: {bots} bot{'s' if bots != 1 else ''} serve pooled links")
    return failures, degraded, probe_ms


def _finish_check(lines, failures, degraded, probe_ms) -> str:
    """Append the buffer line + verdict to a /check report; return the text."""
    try:
        from Backend.helper import stream_buffer as sb

        pol = sb.get_policy()
        snap = sb.METRICS.snapshot()
        lines.append(f"Buffer: {pol.profile} · workers {pol.workers} · "
                     f"per-client cap {pol.per_client_cap} · cache {pol.cache_mb} MB · "
                     f"floods {snap['floods_seen']} · stalls {snap['stall_timeouts']}")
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
    """Reply to `message` with a staged health report for `target`'s file."""
    token = await _require_token(message)
    if token is None:
        return  # not authorised: stay silent, exactly like /dl does

    media = media_of(target)
    if media is None:
        return
    name, _size = media
    lines = [f"🩺 <b>Link check</b> — <code>{escape(name)}</code>", "✓ Access: token valid"]
    failures = []
    degraded = []

    dl_id = _dl_channel_id()
    if dl_id is not None:
        failures, degraded, probe_ms = await _check_pool_stages(
            client, target, dl_id, lines)
        await message.reply_text(
            _finish_check(lines, failures, degraded, probe_ms),
            quote=True, parse_mode=enums.ParseMode.HTML,
            disable_web_page_preview=True)
        return

    if botmod.Userbot is None:
        lines.append("✗ Userbot: not configured — DM links cannot stream")
        lines.append("\n<b>Verdict: broken</b> — no userbot on this server.")
        await message.reply_text("\n".join(lines), quote=True,
                                 parse_mode=enums.ParseMode.HTML)
        return
    ub_name = getattr(getattr(botmod.Userbot, "me", None), "username", None)
    lines.append(f"✓ Userbot: configured{f' (@{escape(ub_name)})' if ub_name else ''}")

    if await _peer_check(client):
        lines.append("✓ Peer: userbot can reach this bot")
    else:
        lines.append("✗ Peer: userbot cannot resolve this bot")
        failures.append("peer resolution")

    bot_id = client.me.id if getattr(client, "me", None) else None
    if not bot_id:
        bot_id = (await client.get_me()).id

    found = await _scan_userbot_view(bot_id, target)
    if found is not None:
        lines.append(f"✓ Message: found in the userbot's view (id {found})")
        msg_id = found
    else:
        lines.append("⚠ Message: not matched in the userbot's recent view — "
                     "the link would carry the bot-side id, which is unreliable")
        degraded.append("message not matched in userbot view")
        msg_id = target.id

    file_id = None
    try:
        from Backend.helper.pyro import get_file_ids

        file_id = await get_file_ids(botmod.Userbot, bot_id, msg_id)
        lines.append(f"✓ File: {human_size(file_id.file_size)} · DC{file_id.dc_id}"
                     f" · {escape(str(getattr(file_id, 'mime_type', '') or 'unknown type'))}")
    except Exception as e:
        lines.append(f"✗ File properties: {escape(type(e).__name__)}: {escape(str(e))}")
        failures.append("file lookup")

    probe_ms = None
    if file_id is not None:
        try:
            probe_ms, probe_mbps = await _probe_first_chunk(file_id, bot_id, msg_id)
            lines.append(f"✓ Probe: first chunk in {probe_ms:.0f} ms (~{probe_mbps:.0f} Mbps)")
        except asyncio.TimeoutError:
            lines.append(f"✗ Probe: no data within {PROBE_TIMEOUT_S:.0f}s — the session "
                         "is likely flood-penalised or the DC is unreachable")
            failures.append("probe timeout")
        except Exception as e:
            lines.append(f"✗ Probe: {escape(type(e).__name__)}: {escape(str(e))}")
            failures.append("probe fetch")

    await message.reply_text(
        _finish_check(lines, failures, degraded, probe_ms),
        quote=True, parse_mode=enums.ParseMode.HTML,
        disable_web_page_preview=True)


#----- /check: reply to any file in this chat to pre-flight its link path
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
