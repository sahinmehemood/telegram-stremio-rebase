"""Streaming Buffer FloodWait alert sender (DM owner on >=10s waits).

Aggregated by ``stream_buffer.FloodAlerter`` and delivered through
``StreamBot`` only when ``SettingsManager.current().flood_alert_enabled``
is true at send time (hot-reloaded from Settings, no restart needed).
"""

from html import escape

from pyrogram import Client, enums, filters
from pyrogram.types import Message

import Backend.pyrofork.bot as botmod
from Backend.config import Telegram
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER


def _client_label(idx: int) -> str:
    return f"Bot {idx + 1}" if idx >= 0 else "Userbot"


def format_flood_alert(event: dict) -> str:
    """Render an aggregated flood event dict as an HTML DM message."""
    if event.get("kind") == "flood_summary":
        clients = ", ".join(_client_label(c) for c in event.get("clients", [])) or "the pool"
        return (
            "⚠️ <b>FloodWait summary</b>\n"
            f"{event.get('count')} more waits in the last 10 min "
            f"(max {event.get('max_wait_s')}s) — {escape(clients)}. "
            "The engine is routing around them."
        )
    title = str(event.get("title") or "a stream")[:60]
    return (
        f"⚠️ <b>FloodWait</b> — {_client_label(event.get('client_index', 0))} must wait "
        f"{event.get('wait_s')}s (while streaming {escape(title)}). "
        "The engine shed the load to the other bots; no action needed."
    )


async def send_flood_alert(event: dict) -> None:
    """Deliver one flood alert event to the owner if enabled."""
    try:
        if not SettingsManager.current().flood_alert_enabled:
            return
        owner = getattr(Telegram, "OWNER_ID", 0) or 0
        if not owner or getattr(botmod, "StreamBot", None) is None:
            return
        await botmod.StreamBot.send_message(
            owner,
            format_flood_alert(event),
            parse_mode=enums.ParseMode.HTML,
        )
    except Exception as exc:
        LOGGER.warning(f"[BUFFER] flood alert send failed: {exc}")


try:
    from Backend.helper import stream_buffer as _stream_buffer

    _stream_buffer.set_flood_sender(send_flood_alert)
except Exception as _exc:  # pragma: no cover - registration must never break plugin load
    LOGGER.warning(f"[BUFFER] flood alert sender registration failed: {_exc}")


@Client.on_message(filters.command("clearcache") & filters.private, group=11)
async def clear_cache_command(client: Client, message: Message):
    from Backend.pyrofork.plugins import dl_link
    from Backend.helper import stream_buffer as sb

    user = message.from_user
    user_id = user.id if user else message.chat.id
    user_name = (user.first_name or user.username or f"User {user_id}") if user else f"User {user_id}"
    if await dl_link.resolve_token(user_id, user_name) is None:
        return

    before = sb.get_cache().stats()
    before_bytes = int(before.get("size_bytes") or 0) + int((before.get("disk") or {}).get("size_bytes") or 0)
    sb.clear_cache()

    file_id_cleared = 0
    try:
        from Backend.fastapi.routes import stream_routes as sr
        for st in list(getattr(sr, "_streamer_by_client", {}).values()):
            cache = getattr(st, "_file_id_cache", None)
            if cache is not None:
                file_id_cleared += len(cache)
                cache.clear()
    except Exception:
        pass

    freed_mb = round(before_bytes / (1024 * 1024), 1)
    await message.reply_text(
        f"🧹 <b>Streaming cache cleared</b>\n"
        f"• Freed: <b>{freed_mb} MiB</b> (RAM + Disk)\n"
        f"• FileId cache cleared: <b>{file_id_cleared}</b>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )
