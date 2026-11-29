"""Caption-edit writer for library_core.

Mechanics LIFTED from the live tree's writer
(Backend/helper/library_writer.py, lift hash in
ledgers/library-seams.md): 30-second timeout, exactly ONE retry on a
transport failure only (a parsed Telegram answer — success, "not
modified", flood, config error — is never retried), flood waits
surfaced as seconds and never slept on, config-error classification
table, and the result contract below.

Adaptation (ledgered): the live writer's token source
(`hermes_bot_token`, a Bot-API HTTP transport) does not exist in the
re-based upstream tree — there is no such settings key. The edit
therefore goes through the app's own bot client (design §4: "one
editMessageCaption call through the existing writer" / §3: the bot
client is the write client), with the same mechanics wrapped around
the client call: wait_for(30s), one transport retry, flood/config
classification from the exception text.

Retry semantics mirror the LIVE writer exactly (Gate 5 fix round 1,
M1): the live transport retries ONLY a transport failure, once; a
parsed Telegram answer is NEVER retried. Through the bot client a
parsed answer surfaces as a pyrofork RPCError-shaped exception
(RPCError in the class hierarchy, an error_id, or an integer
Telegram error code in ``value``) — those return after exactly ONE
attempt. Anything else (timeouts, connection/OS errors, and any
non-RPC exception, which is how a dropped connection surfaces) is
the transport class and gets the single retry.

Result contract (same shapes as the lifted writer):
  success        {"ok": True, "via": "bot_client", "error": None, "flood_wait": None}
  not modified   success + {"not_modified": True}
  flood          {"ok": False, "via": None, "error": "flood wait <N>s", "flood_wait": <N>}
  config error   {"ok": False, ..., "error_code": <CODE>, "retryable": False, "config_error": True}
  anything else  {"ok": False, "via": None, "error": "edit failed: ...", "flood_wait": None}
"""
from __future__ import annotations

import asyncio
import logging

logger = logging.getLogger(__name__)

EDIT_TIMEOUT_SECONDS = 30

CONFIG_ERROR_PATTERNS = (
    ("CHAT_ADMIN_REQUIRED", (
        "chat_admin_required", "chat administrator rights",
        "administrator rights are required", "not enough rights")),
    ("MESSAGE_AUTHOR_REQUIRED", ("message_author_required", "message author")),
    ("CHAT_WRITE_FORBIDDEN", ("chat_write_forbidden", "chat write forbidden",
                               "bot can't write", "bot cannot write")),
    ("BOT_WAS_KICKED", ("bot_was_kicked", "bot was kicked")),
)


def classify_config_error(description):
    low = str(description or "").lower()
    if not low:
        return None
    for code, patterns in CONFIG_ERROR_PATTERNS:
        if any(p in low for p in patterns):
            return code
    return None


def _is_parsed_rpc_error(exc):
    """True when the exception IS a parsed Telegram answer (the live
    writer's never-retry class): a pyrofork RPCError subclass, or an
    exception carrying an error_id / integer Telegram error code.
    FloodWait also carries an integer ``value`` but is classified
    before this check is reached."""
    for klass in type(exc).__mro__:
        if klass.__name__ == "RPCError":
            return True
    if getattr(exc, "error_id", None):
        return True
    value = getattr(exc, "value", None)
    return isinstance(value, int) and not isinstance(value, bool)


def _flood_seconds(exc):
    """Flood seconds from a pyrofork FloodWait-shaped exception or
    an error text carrying retry_after, else None."""
    value = getattr(exc, "value", None)
    if isinstance(value, (int, float)) and value:
        return float(value)
    name = type(exc).__name__.lower()
    if "flood" in name:
        return 30.0
    return None


class CaptionWriter:
    """One caption edit through an injected edit callable.

    edit_fn: async (chat_id, msg_id, caption) -> anything; raises on
    failure. Tests inject fakes shaped like the real client call;
    production resolves the app's bot client lazily.
    """

    def __init__(self, edit_fn=None):
        self._edit_fn = edit_fn

    def _resolve_edit_fn(self):
        if self._edit_fn is not None:
            return self._edit_fn
        from pyrogram import enums

        from Backend.pyrofork.bot import StreamBot

        async def _edit(chat_id, msg_id, caption):
            # Parse mode MUST be the enum, never the string "html":
            # this tree's pyrofork raises `Invalid parse mode "html"`
            # for a string before any Telegram call (Phase 8 Proof
            # 4a, live). The tree's own proven pattern passes the
            # enum — helper/task_manager.py:49
            # `parse_mode=ParseMode.HTML`, pyrofork/plugins/
            # dl_link.py:382 `parse_mode=enums.ParseMode.HTML`.
            return await StreamBot.edit_message_caption(
                chat_id, msg_id, caption=caption,
                parse_mode=enums.ParseMode.HTML)

        return _edit

    async def edit_caption(self, chat_id, msg_id, caption):
        edit = self._resolve_edit_fn()
        last_exc = None
        for attempt in (0, 1):
            try:
                await asyncio.wait_for(
                    edit(chat_id, msg_id, caption),
                    timeout=EDIT_TIMEOUT_SECONDS)
                return {"ok": True, "via": "bot_client", "error": None,
                        "flood_wait": None}
            except Exception as exc:  # noqa: BLE001 - classified below
                desc = str(exc or "")
                low = desc.lower()
                if "not modified" in low:
                    return {"ok": True, "via": "bot_client", "error": None,
                            "flood_wait": None, "not_modified": True}
                flood = _flood_seconds(exc)
                if flood is not None:
                    return {"ok": False, "via": None,
                            "error": f"flood wait {flood:g}s",
                            "flood_wait": flood}
                code = classify_config_error(desc)
                if code is not None:
                    return {"ok": False, "via": None, "error": desc,
                            "flood_wait": None, "error_code": code,
                            "retryable": False, "config_error": True}
                if _is_parsed_rpc_error(exc):
                    # A parsed Telegram answer — NEVER retried
                    # (live writer rule, Gate 5 M1).
                    return {"ok": False, "via": None,
                            "error": f"edit failed: {desc}",
                            "flood_wait": None}
                last_exc = exc
                if attempt == 0:
                    continue  # the single transport retry (lifted rule)
        return {"ok": False, "via": None,
                "error": f"edit failed: {last_exc}",
                "flood_wait": None}
