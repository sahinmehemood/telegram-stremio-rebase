"""Shared helpers for DL links, Local Downloads, and Pre-Warm plugins.

Centralizes pure media/payload/URL formatting, Telegram inline markup
builders, live message-state tracking, Pool-copy vs Userbot target
resolution, grouped album expansion, and streamer pool lookup (via
``Backend.helper.stream_pool`` with fallback to ``stream_routes``) so
``dl_link``, ``local_download_hooks``, and ``prewarm_hooks`` have zero
circular imports and no duplicated resolution logic.
"""

from __future__ import annotations

import asyncio
import re
import sys
import time
from html import escape
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import quote, urlparse

from pyrogram import Client, enums
from pyrogram.types import Message

import Backend.pyrofork.bot as botmod
from Backend import db
from Backend.config import Telegram
from Backend.helper.encrypt import encode_string
from Backend.helper.settings_manager import SettingsManager

_dl_link_mod: Any = None
_peer_warmed: bool = False
_MSG_LIVE: Dict[tuple[int, int], Dict[str, Any]] = {}
_MAX_MSG_LIVE = 256


class UserbotUnavailableError(RuntimeError):
    """Raised when Userbot mode is required but no Userbot is configured."""


def register_dl_link_module(mod: Any) -> None:
    """Register the loaded ``dl_link`` module so test monkeypatches flow through."""
    global _dl_link_mod
    _dl_link_mod = mod


def _dl_mod() -> Any:
    return _dl_link_mod or sys.modules.get("Backend.pyrofork.plugins.dl_link")


def dl_override(attr: str, default: Any) -> Any:
    """Return an attribute from ``dl_link`` when monkeypatched, else ``default``."""
    mod = _dl_mod()
    if mod is not None:
        val = getattr(mod, attr, None)
        if val is not None and val is not default:
            return val
    return default


def _local_storage():
    try:
        from Backend.helper import local_storage as ls
        return ls
    except Exception:
        return None


#----- Pure media, payload, and formatting helpers
def media_of(message: Any) -> Optional[Tuple[str, int]]:
    """(file_name, file_size) for a document/video message, else None."""
    media = getattr(message, "document", None) or getattr(message, "video", None)
    if media is None:
        return None
    name = getattr(media, "file_name", None) or f"file_{message.id}"
    return name, int(getattr(media, "file_size", 0) or 0)


def media_unique_id(message: Any) -> Optional[str]:
    """The file_unique_id of a document/video message, else None."""
    media = getattr(message, "document", None) or getattr(message, "video", None)
    return getattr(media, "file_unique_id", None) if media is not None else None


def caption_of(msg: Optional[Message]) -> str:
    """Extract collapsed single-line caption text from a Telegram media message."""
    raw = str(getattr(msg, "caption", None) or "")
    return " ".join(raw.split())[:240]


def natural_sort_key(name: str, msg_id: int = 0, caption: str = ""):
    ls = _local_storage()
    if ls is not None and hasattr(ls, "natural_sort_key"):
        try:
            return ls.natural_sort_key(name, msg_id, caption)
        except Exception:
            pass
    return (1, 0, int(msg_id or 0), 0, str(name or "").lower())


def link_payload(bot_id: int, msg_id: int) -> dict:
    """Encoded /dl payload for a DM message served via the global (userbot) route."""
    return {"chat_id": int(bot_id), "msg_id": int(msg_id), "global": True}


def pool_payload(channel_id: int, msg_id: int) -> dict:
    """Encoded /dl payload for a file pooled in the DL channel."""
    raw = str(int(channel_id))
    if raw.startswith("-100"):
        raw = raw[4:]
    return {"chat_id": int(raw), "msg_id": int(msg_id)}


def dl_channel_id() -> Optional[int]:
    """The configured DL channel id (settings key ``dl_channel_id``), or None."""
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


def forward_channel(message: Any) -> Optional[Tuple[int, Optional[int], Optional[str]]]:
    """(chat_id, origin_msg_id, title) when ``message`` was forwarded from a channel."""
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
        message, "forward_from_message_id", None
    )
    return int(chat.id), origin_msg_id, getattr(chat, "title", None)


def build_link(base_url: str, token: str, encoded: str, name: str) -> str:
    return f"{base_url}/dl/{token}/{encoded}/{quote(str(name), safe='')}"


def human_size(num: int) -> str:
    size = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.1f} TB"


def user_identity(message: Message) -> Tuple[int, str]:
    user = getattr(message, "from_user", None)
    user_id = user.id if user else message.chat.id
    user_name = (
        (user.first_name or user.username or f"User {user_id}")
        if user else f"User {user_id}"
    )
    return user_id, user_name


async def resolve_token(user_id: int, user_name: str):
    """The user's personal API token, or None when they may not have one."""
    settings = SettingsManager.current()
    if not settings.subscription:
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


async def require_token(message: Message):
    user_id, user_name = user_identity(message)
    fn = dl_override("resolve_token", resolve_token)
    return await fn(user_id, user_name)


def pool_bot_count() -> int:
    return max(1, len(getattr(botmod, "multi_clients", None) or {}))


#----- Stream base URLs & HTML reply builders
def stream_bases(*, force_lan: bool = False) -> List[Tuple[str, str]]:
    settings = SettingsManager.current()
    ls = _local_storage()
    if ls is not None and hasattr(ls, "resolve_stream_bases"):
        try:
            return ls.resolve_stream_bases(settings, force_lan=force_lan)
        except Exception:
            pass
    tail = str(getattr(settings, "base_url", "") or "").rstrip("/")
    lan = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    mode = str(getattr(settings, "lan_mode", "tailnet") or "tailnet").lower()
    if (force_lan or mode == "lan") and lan:
        return [("LAN", lan)]
    if mode == "both" and lan and lan != tail:
        return [("LAN", lan), ("Tailnet", tail)] if tail else [("LAN", lan)]
    return [("", tail)]


def links_for_route(
    token: str,
    encoded: str,
    name: str,
    *,
    route: str = "",
    force_lan: bool = False,
) -> List[Tuple[str, str]]:
    settings = SettingsManager.current()
    if route == "lan" and getattr(settings, "lan_base_url", ""):
        bases = [("LAN", settings.lan_base_url)]
    elif route == "tailnet" and getattr(settings, "base_url", ""):
        bases = [("", settings.base_url)]
    else:
        bases = stream_bases(force_lan=force_lan)
    non_empty = [(lbl, base) for lbl, base in bases if base]
    chosen = non_empty or bases
    return [(lbl, build_link(base, token, encoded, name)) for lbl, base in chosen]


def format_links_html(links: List[Tuple[str, str]]) -> str:
    if not links:
        return ""
    if len(links) == 1 and not links[0][0]:
        return f"<code>{escape(links[0][1])}</code>"
    return "\n".join(
        f"{('<b>' + escape(lbl) + '</b>: ') if lbl else ''}<code>{escape(url)}</code>"
        for lbl, url in links
    )


def format_single_reply(name: str, size: int, link: Any, footer_note: str) -> str:
    links_html = format_links_html(link) if isinstance(link, list) else f"<code>{escape(str(link))}</code>"
    return (
        f"<blockquote expandable>📄 <b>{escape(name)}</b> · <b>{human_size(size)}</b>\n\n"
        f"{links_html}</blockquote>\n\n"
        f"<i>{footer_note}</i>"
    )


def format_pool_reply(name: str, size: int, link: Any, already_pooled: bool) -> str:
    bots = pool_bot_count()
    verb = "Already in" if already_pooled else "Copied to"
    note = f"{verb} DL Channel · bot pool ({bots} bot{'s' if bots != 1 else ''}, userbot not used)"
    return format_single_reply(name, size, link, note)


def render_saved_card_text(
    name: str,
    size: int,
    links: List[Tuple[str, str]],
    *,
    heading: str = "Saved to storage",
) -> str:
    """Shared HTML card body for files saved on local storage."""
    return (
        f"<blockquote expandable>💾 <b>{escape(heading)}</b> · <b>{escape(name)}</b> · <b>{human_size(size)}</b>\n\n"
        f"{format_links_html(links)}</blockquote>\n\n"
        "<i>Streaming from disk · zero Telegram fetch</i>"
    )


def chunk_blocks(header: str, blocks: List[str], footer: str = "", max_chars: int = 3500) -> List[str]:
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


def copy_error_hint(exc: Exception) -> str:
    up = str(exc).upper()
    if "ADMIN" in up or "RIGHTS" in up or "CHAT_WRITE_FORBIDDEN" in up:
        return (
            "the bot is not an admin in the DL Channel. Open Tools → "
            "Bot Admin Manager in the web UI, apply, then try again."
        )
    if "CHANNEL_PRIVATE" in up or "CHANNEL_INVALID" in up or "PEER_ID_INVALID" in up:
        return (
            "the bot cannot access the DL Channel. Check the channel ID in "
            "Settings and that the bot was added to the channel."
        )
    return f"{type(exc).__name__}: {exc}"


def pool_copy_error_reply(exc: Exception) -> str:
    return (
        "⚠️ <b>Couldn't pool this file</b>\n\n"
        f"{escape(copy_error_hint(exc))}\n\n"
        "Your Userbot was <b>not</b> used — pool mode never falls back to it."
    )


#----- Inline markup, URL helpers, and live message state
def valid_tg_button_url(url: str) -> bool:
    if not url or not url.startswith(("http://", "https://")):
        return False
    host = (urlparse(url).hostname or "").strip().lower()
    if not host or host in ("localhost", "127.0.0.1", "0.0.0.0", "::1"):
        return False
    return True


def pick_route_base(active_route: str = "") -> Tuple[str, str]:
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


def launcher_url(
    token: str,
    target_id: str,
    kind: str,
    *,
    name: Optional[str] = None,
    active_route: str = "",
) -> Optional[str]:
    """Build a single-file or batch-playlist launcher URL when valid for Telegram buttons."""
    if not token or not target_id:
        return None
    base, qs_rt = pick_route_base(active_route)
    if not base:
        return None
    qs = f"?route={qs_rt}" if qs_rt else ""
    if name is not None:
        url = f"{base}/dl/{token}/{kind}/{target_id}/{quote(str(name or 'video.mkv'), safe='')}{qs}"
    else:
        url = f"{base}/dl/{token}/{kind}/{target_id}{qs}"
    return url if valid_tg_button_url(url) else None


def route_toggle_meta(active_route: str = "", *, compact: bool = False) -> Optional[Tuple[str, str]]:
    """Return (button_label, next_route) when LAN URL is configured, else None."""
    settings = SettingsManager.current()
    lan_url = getattr(settings, "lan_base_url", "")
    if not lan_url:
        return None
    cur = active_route or getattr(settings, "lan_mode", "tailnet")
    if cur == "lan":
        return ("⇄ TS" if compact else "⇄ Tailnet"), "tailnet"
    return "⇄ LAN", "lan"


def _markup_classes():
    import pyrogram.types as pyro_types
    btn = getattr(pyro_types, "InlineKeyboardButton", None)
    mk = getattr(pyro_types, "InlineKeyboardMarkup", None)
    return btn, mk


def strip_url_buttons(markup: Any) -> Any:
    _btn, mk_cls = _markup_classes()
    if markup is None or mk_cls is None:
        return None
    rows = []
    for row in markup.inline_keyboard:
        clean = [b for b in row if not getattr(b, "url", None)]
        if clean:
            rows.append(clean)
    return mk_cls(rows) if rows else None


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
) -> Any:
    btn_cls, mk_cls = _markup_classes()
    if btn_cls is None or mk_cls is None:
        return None
    settings = SettingsManager.current()
    row = []
    for label, kind in (("▶VLC", "vlc"), ("▶ MX", "mx")):
        url = launcher_url(token, encoded, kind, name=name, active_route=active_route)
        if url:
            row.append(btn_cls(label, url=url))
    if getattr(settings, "local_dl_enabled", True):
        s_lbl = save_label or ("✓Done" if saved else "↓Save")
        row.append(btn_cls(s_lbl, callback_data=f"dlact:sv:{int(chat_id)}:{int(msg_id)}"))
    if getattr(settings, "prewarm_enabled", False):
        lbl = warm_label or ("⚡ On" if warmed else "⚡Pre")
        row.append(btn_cls(lbl, callback_data=f"dlact:wm:{int(chat_id)}:{int(msg_id)}"))
    rt = route_toggle_meta(active_route, compact=True)
    if rt is not None:
        lbl, next_rt = rt
        row.append(btn_cls(lbl, callback_data=f"dlact:rt:{int(chat_id)}:{int(msg_id)}:{next_rt}"))
    return mk_cls([row]) if row else None


def build_batch_dl_markup(
    batch_id: str,
    *,
    saved: bool = False,
    save_label: str = "",
    warmed: bool = False,
    warm_label: str = "",
    active_route: str = "",
    token: str = "",
) -> Any:
    btn_cls, mk_cls = _markup_classes()
    if btn_cls is None or mk_cls is None:
        return None
    settings = SettingsManager.current()
    row = []
    for label, kind in (("▶VLC", "vlc-playlist"), ("☰ Eps", "mx-playlist")):
        url = launcher_url(token, batch_id, kind, active_route=active_route)
        if url:
            row.append(btn_cls(label, url=url))
    if getattr(settings, "local_dl_enabled", True) and batch_id:
        s_lbl = save_label or ("✓Done" if saved else "↓Save")
        row.append(btn_cls(s_lbl, callback_data=f"dlact:sb:{batch_id}"))
    if getattr(settings, "prewarm_enabled", False) and batch_id:
        lbl = warm_label or ("⚡ On" if warmed else "⚡Pre")
        row.append(btn_cls(lbl, callback_data=f"dlact:wb:{batch_id}"))
    rt = route_toggle_meta(active_route, compact=True)
    if rt is not None and batch_id:
        lbl, next_rt = rt
        row.append(btn_cls(lbl, callback_data=f"dlact:rb:{batch_id}:{next_rt}"))
    return mk_cls([row]) if row else None


def build_saved_dl_markup(
    chat_id: int,
    msg_id: int,
    *,
    pinned: bool = False,
    active_route: str = "",
    token: str = "",
    encoded: str = "",
    name: str = "",
) -> Any:
    btn_cls, mk_cls = _markup_classes()
    if btn_cls is None or mk_cls is None:
        return None
    row = []
    for label, kind in (("▶VLC", "vlc"), ("▶ MX", "mx")):
        url = launcher_url(token, encoded, kind, name=name, active_route=active_route)
        if url:
            row.append(btn_cls(label, url=url))
    row.append(
        btn_cls(
            "📌 Pinned ✓" if pinned else "📌 Pin",
            callback_data=f"dlact:pn:{int(chat_id)}:{int(msg_id)}",
        )
    )
    rt = route_toggle_meta(active_route, compact=True)
    if rt is not None:
        lbl, next_rt = rt
        row.append(btn_cls(lbl, callback_data=f"dlact:rt:{int(chat_id)}:{int(msg_id)}:{next_rt}"))
    return mk_cls([row])


def msg_live_key(msg: Optional[Message]) -> Optional[tuple[int, int]]:
    if msg is None:
        return None
    chat = getattr(msg, "chat", None)
    cid = getattr(chat, "id", None) if chat is not None else None
    mid = getattr(msg, "id", None)
    if cid is None or mid is None:
        return None
    return (int(cid), int(mid))


def remember_msg_live(msg: Optional[Message], **updates: Any) -> None:
    k = msg_live_key(msg)
    if k is None:
        return
    entry = _MSG_LIVE.setdefault(k, {})
    for uk, uv in updates.items():
        if uv is not None:
            entry[uk] = uv
    while len(_MSG_LIVE) > _MAX_MSG_LIVE:
        _MSG_LIVE.pop(next(iter(_MSG_LIVE)), None)


def current_msg_states(msg: Optional[Message]) -> tuple[bool, str, str]:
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


def current_msg_route(msg: Optional[Message]) -> str:
    rm = getattr(msg, "reply_markup", None) if msg is not None else None
    rows = getattr(rm, "inline_keyboard", None) or []
    for row in rows:
        for btn in row:
            cd = str(getattr(btn, "callback_data", "") or "")
            if cd.startswith(("dlact:rt:", "dlact:rb:")):
                next_rt = cd.rsplit(":", 1)[-1]
                return "lan" if next_rt == "tailnet" else "tailnet"
    return ""


def live_msg_route(msg: Optional[Message]) -> str:
    k = msg_live_key(msg)
    live = _MSG_LIVE.get(k, {}).get("route", "") if k is not None else ""
    return live or current_msg_route(msg)


def live_msg_states(msg: Optional[Message]) -> tuple[bool, str, str]:
    saved, warm_label, save_label = current_msg_states(msg)
    k = msg_live_key(msg)
    ov = _MSG_LIVE.get(k) if k is not None else None
    if ov:
        if "saved" in ov:
            saved = bool(ov["saved"])
        if "warm_label" in ov:
            warm_label = str(ov["warm_label"] or "")
        if "save_label" in ov:
            save_label = str(ov["save_label"] or "")
    return saved, warm_label, save_label


def is_not_modified_error(exc: Exception) -> bool:
    return "MESSAGE_NOT_MODIFIED" in str(exc).upper()


def is_button_url_error(exc: Exception) -> bool:
    msg = str(exc).upper()
    return any(tok in msg for tok in ("BUTTON_URL_INVALID", "URL_INVALID", "REPLY_MARKUP_INVALID", "WEBMARKUP"))


_FLOOD_WAIT_RE = re.compile(r"(?:FLOOD_WAIT_|wait of )(\d+)", re.IGNORECASE)


def _extract_flood_seconds(exc: Exception) -> Optional[float]:
    val = getattr(exc, "value", None)
    if val is not None:
        try:
            return float(val)
        except (TypeError, ValueError):
            pass
    m = _FLOOD_WAIT_RE.search(str(exc))
    return float(m.group(1)) if m else None


async def call_with_flood_wait(
    fn,
    *args,
    max_retries: int = 4,
    on_wait=None,
    **kwargs,
):
    """Run an async Telegram call, sleeping cleanly through FloodWait before retrying."""
    for attempt in range(max_retries + 1):
        try:
            return await fn(*args, **kwargs)
        except Exception as exc:
            wait_s = _extract_flood_seconds(exc)
            if wait_s is None or attempt >= max_retries:
                raise
            sleep_s = min(max(1.0, wait_s + 1.0), 300.0)
            if on_wait is not None:
                try:
                    await on_wait(sleep_s)
                except Exception:
                    pass
            await asyncio.sleep(sleep_s)


async def delete_dm_messages(client: Any, chat_id: int, msg_ids: Sequence[int]) -> int:
    """Best-effort cleanup of redundant source file messages in Bot DM (chunks of 100)."""
    if client is None or not chat_id:
        return 0
    unique_ids = list(dict.fromkeys(int(m) for m in msg_ids if int(m or 0) > 0))
    if not unique_ids:
        return 0
    deleted = 0
    if hasattr(client, "delete_messages"):
        for idx in range(0, len(unique_ids), 100):
            batch = unique_ids[idx:idx + 100]
            try:
                await call_with_flood_wait(client.delete_messages, int(chat_id), batch, max_retries=1)
                deleted += len(batch)
            except Exception:
                pass
    return deleted


async def reply_with_safe_markup(msg: Message, text: str, markup: Any = None):
    kw: Dict[str, Any] = {
        "quote": True,
        "parse_mode": enums.ParseMode.HTML,
        "disable_web_page_preview": True,
    }
    if markup is not None:
        kw["reply_markup"] = markup
    try:
        return await call_with_flood_wait(msg.reply_text, text, max_retries=2, **kw)
    except Exception as exc:
        msg_up = str(exc).upper()
        if any(tok in msg_up for tok in ("MESSAGE_ID_INVALID", "REPLY_MESSAGE_NOT_FOUND")):
            kw["quote"] = False
            try:
                return await call_with_flood_wait(msg.reply_text, text, max_retries=2, **kw)
            except Exception:
                pass
        if markup is not None and is_button_url_error(exc):
            stripped = strip_url_buttons(markup)
            if stripped is not None:
                kw["reply_markup"] = stripped
            else:
                kw.pop("reply_markup", None)
            return await call_with_flood_wait(msg.reply_text, text, max_retries=2, **kw)
        raise


async def safe_edit_markup(msg: Optional[Message], markup: Any) -> None:
    if msg is None:
        return
    try:
        await call_with_flood_wait(msg.edit_reply_markup, markup, max_retries=2)
    except Exception:
        pass


#----- Dedupe store, pool copy, and userbot DM resolution
def dedupe_coll():
    try:
        tracking = (getattr(db, "dbs", None) or {}).get("tracking")
        return tracking["dl_link_map"] if tracking is not None else None
    except Exception:
        return None


async def dedupe_get(unique_id: Optional[str]):
    """The stored DL-channel post for this file_unique_id, or None."""
    coll = dl_override("_dedupe_coll", dedupe_coll)()
    if coll is None or not unique_id:
        return None
    try:
        return await coll.find_one({"_id": unique_id})
    except Exception:
        return None


async def dedupe_put(unique_id: Optional[str], msg_id: int, name=None, size=None) -> None:
    """Record a pooled file in the DL Index (``dl_link_map``)."""
    coll = dl_override("_dedupe_coll", dedupe_coll)()
    if coll is None or not unique_id:
        return
    try:
        fields: Dict[str, Any] = {"msg_id": int(msg_id), "ts": time.time()}
        if name is not None:
            fields["name"] = name
        if size is not None:
            fields["size"] = int(size)
        await coll.update_one(
            {"_id": unique_id},
            {
                "$set": fields,
                "$setOnInsert": {"pooled_at": time.time(), "pinned": False},
            },
            upsert=True,
        )
    except Exception:
        pass


async def pool_copy(client: Client, target: Message, dl_id: int) -> Tuple[int, bool]:
    """(channel_msg_id, already_pooled) — copy ``target`` into the DL channel."""
    unique = media_unique_id(target)
    get_fn = dl_override("_dedupe_get", dedupe_get)
    put_fn = dl_override("_dedupe_put", dedupe_put)
    doc = await get_fn(unique)
    media = media_of(target)
    if doc is not None:
        if media and (not doc.get("name") or not doc.get("size")):
            await put_fn(unique, int(doc["msg_id"]), media[0], media[1])
        return int(doc["msg_id"]), True
    copied = await client.copy_message(
        chat_id=dl_id, from_chat_id=target.chat.id, message_id=target.id
    )
    if media:
        await put_fn(unique, copied.id, media[0], media[1])
    else:
        await put_fn(unique, copied.id)
    return int(copied.id), False


async def warm_userbot_peer(client: Client) -> None:
    """Let the userbot 'meet' this bot once per process so global streamer can read DMs."""
    global _peer_warmed
    mod = _dl_mod()
    if mod is not None:
        if getattr(mod, "_peer_warmed", False):
            return
        mod._peer_warmed = True
    else:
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


async def scan_userbot_view(bot_id: int, target: Message) -> Optional[int]:
    """Resolve ``target``'s message id in the userbot's view of the DM, or None."""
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


async def resolve_userbot_msg_id(bot_id: int, target: Message) -> int:
    found = await scan_userbot_view(bot_id, target)
    return found if found is not None else target.id


async def get_album_targets(
    client: Client,
    target: Message,
    *,
    sort_results: bool = True,
    with_caption: bool = True,
) -> List[Message]:
    """Expand a grouped album bubble via ``get_media_group``, falling back to ``[target]``."""
    if getattr(target, "media_group_id", None) and hasattr(client, "get_media_group"):
        try:
            grp = await client.get_media_group(target.chat.id, target.id)
            media_msgs = [m for m in (grp or []) if media_of(m) is not None]
            if media_msgs:
                if sort_results:
                    media_msgs.sort(
                        key=lambda m: natural_sort_key(
                            (media_of(m) or ("",))[0],
                            getattr(m, "id", 0),
                            caption_of(m) if with_caption else "",
                        )
                    )
                return media_msgs
        except Exception:
            pass
    return [target]


async def resolve_media_target(
    client: Client,
    target: Message,
    *,
    dl_id: Optional[int] = None,
    check_dl_forward: bool = False,
    encode_payload: bool = False,
    on_wait=None,
) -> Optional[Dict[str, Any]]:
    """Resolve Pool-copy vs Userbot DM target into normalized chat/msg/payload metadata."""
    media = media_of(target)
    if media is None:
        return None
    name, size = media
    uid = media_unique_id(target)
    caption = caption_of(target)

    if dl_id is not None:
        fwd = forward_channel(target) if check_dl_forward else None
        if fwd is not None and int(fwd[0]) == int(dl_id) and fwd[1]:
            msg_id = int(fwd[1])
            put_fn = dl_override("_dedupe_put", dedupe_put)
            await put_fn(uid, msg_id, name, size)
            pooled = True
        else:
            copy_fn = dl_override("_pool_copy", pool_copy)
            msg_id, pooled = await call_with_flood_wait(copy_fn, client, target, dl_id, on_wait=on_wait)
        chat_id = int(dl_id)
        use_userbot = False
        payload = pool_payload(dl_id, msg_id)
    else:
        if getattr(botmod, "Userbot", None) is None:
            raise UserbotUnavailableError("No Userbot or DL Channel configured")
        await warm_userbot_peer(client)
        bot_id = client.me.id if getattr(client, "me", None) else (await client.get_me()).id
        chat_id = int(bot_id)
        msg_id = await resolve_userbot_msg_id(bot_id, target)
        use_userbot = True
        pooled = False
        payload = link_payload(bot_id, msg_id)

    encoded = await encode_string(payload) if encode_payload else ""
    return {
        "name": name,
        "size": size,
        "unique_id": uid,
        "caption": caption,
        "chat_id": chat_id,
        "msg_id": int(msg_id),
        "src_msg_id": getattr(target, "id", 0),
        "use_userbot": use_userbot,
        "pooled": pooled,
        "dl_id": dl_id,
        "encoded": encoded,
    }


#----- Streamer resolution (Backend.helper.stream_pool -> stream_routes fallback)
def _stream_pool_api():
    try:
        from Backend.helper import stream_pool as sp
        if sp is None:
            raise ImportError("stream_pool disabled")
        return (
            sp.get_streamer,
            sp.get_userbot_streamer,
            sp.select_best_client,
            sp.get_parallel_prefetch,
            sp.gather_extra_clients,
        )
    except ImportError:
        from Backend.fastapi.routes import stream_routes as sr
        return (
            sr._get_streamer,
            sr._get_userbot_streamer,
            sr.select_best_client,
            sr.get_parallel_prefetch,
            sr.gather_extra_clients,
        )


def get_cached_streamer(client: Any, client_index: int):
    """Return cached ByteStreamer for ``(client, client_index)``, or None if unavailable."""
    try:
        get_streamer, get_ub_streamer, _sel, _pp, _gather = _stream_pool_api()
        if client_index == botmod.USERBOT_CLIENT_INDEX:
            return get_ub_streamer()
        return get_streamer(client, client_index)
    except Exception:
        return None


async def resolve_streamer(
    *,
    use_userbot: bool,
    chat_id: int = 0,
    msg_id: int = 0,
    with_extras: bool = True,
):
    """Resolve ``(streamer, client_index, extras, parallelism, prefetch)`` for pool or userbot."""
    get_streamer, get_ub_streamer, select_best, get_pp, gather_extras = _stream_pool_api()
    if use_userbot:
        streamer = get_ub_streamer()
        if streamer is None:
            raise RuntimeError("Userbot streamer unavailable.")
        return streamer, botmod.USERBOT_CLIENT_INDEX, [], 1, 1
    multi = getattr(botmod, "multi_clients", None) or {}
    if not multi:
        raise RuntimeError("No pool bot clients active.")
    index = select_best(0)
    streamer = get_streamer(multi[index], index)
    if not with_extras:
        return streamer, index, [], 1, 1
    parallelism, prefetch = get_pp(len(multi))
    extras = await gather_extras(multi, index, chat_id, msg_id, parallelism=parallelism)
    return streamer, index, extras, parallelism, prefetch
