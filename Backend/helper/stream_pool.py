"""Shared Telegram client pool selection and ByteStreamer registry.

Lives in ``Backend.helper`` so both FastAPI routes (``stream_routes``) and
Pyrofork plugins can share pool selection, ``_pool`` override ContextVar, and
cached ``BufferedByteStreamer`` instances without circular or layer-inverted
imports.
"""

from __future__ import annotations

import asyncio
import math
from contextvars import ContextVar
from typing import Dict, Optional

try:
    from fastapi import HTTPException
except ImportError:
    HTTPException = None

import Backend.pyrofork.bot as botmod
from Backend.helper import stream_buffer as sb
from Backend.helper.buffered_streamer import BufferedByteStreamer
from Backend.helper.custom_dl import ByteStreamer
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER
from Backend.pyrofork.bot import USERBOT_CLIENT_INDEX

_streamer_by_client: Dict = {}
_rr_counter: int = 0
_pool: ContextVar = ContextVar("pool", default=None)
_userbot_streamer: Optional[ByteStreamer] = None


def _clients() -> dict:
    """Return the active own-bot pool override or the shared bot pool."""
    return _pool.get() or botmod.multi_clients


def select_best_client(target_dc: int = 0) -> int:
    """Pick the least-loaded client, preferring ``target_dc``, round-robin on ties."""
    global _rr_counter
    clients = _clients()
    cooldowns = sb.get_cooldowns()

    def _score(idx: int) -> int:
        cooldown_pen = 1000 if cooldowns.is_cooling(idx) else 0
        return botmod.work_loads.get(idx, 0) + 3 * botmod.client_failures.get(idx, 0) + cooldown_pen

    if target_dc > 0:
        matching = [idx for idx, dc in botmod.client_dc_map.items() if dc == target_dc and idx in clients]
    else:
        matching = []
    if not matching:
        matching = list(clients.keys())
    if not matching:
        return 0
    min_score = min(_score(i) for i in matching)
    tied = sorted(i for i in matching if _score(i) == min_score)
    selected = tied[_rr_counter % len(tied)]
    _rr_counter = (_rr_counter + 1) % max(len(clients), 1)
    return selected


def get_parallel_prefetch(client_count: int) -> tuple[int, int]:
    """Scale parallelism/prefetch factor by the number of pool clients."""
    value = min(max(math.ceil(client_count / 5), 1), 5)
    return value, value


def get_streamer(tg_client, index: int) -> ByteStreamer:
    """Reuse or lazily construct the cached ``BufferedByteStreamer`` for ``tg_client``."""
    if tg_client not in _streamer_by_client:
        _streamer_by_client[tg_client] = BufferedByteStreamer(tg_client, index)
    return _streamer_by_client[tg_client]


def get_userbot_streamer() -> Optional[ByteStreamer]:
    """Lazily build and cache the ``BufferedByteStreamer`` for the Userbot (None if unset)."""
    global _userbot_streamer
    if botmod.Userbot is None:
        return None
    if _userbot_streamer is None or _userbot_streamer.client is not botmod.Userbot:
        _userbot_streamer = BufferedByteStreamer(botmod.Userbot, USERBOT_CLIENT_INDEX)
    return _userbot_streamer


def warm_streamers() -> None:
    """Pre-populate cached streamers for every active multi-client bot."""
    for index, client in list(botmod.multi_clients.items()):
        get_streamer(client, index)


def prefetch_for(index: int) -> tuple[int, int]:
    """Return ``(parallelism, prefetch_count)`` for a client index."""
    return (1, 1) if index == USERBOT_CLIENT_INDEX else get_parallel_prefetch(len(_clients()) - 1)


async def gather_extra_clients(
    clients: dict,
    primary_index: int,
    chat_id: int,
    msg_id: int,
    parallelism: int = 1,
    *,
    force_pool: bool = True,
) -> list:
    """Gather healthy, non-cooling pool clients for buffered multi-bot streaming & failover."""
    if not clients or len(clients) <= 1 or primary_index == USERBOT_CLIENT_INDEX:
        return []
    policy = sb.get_policy()
    if policy.enabled and force_pool:
        max_extras = len(clients) - 1
    elif parallelism > 1:
        max_extras = min(len(clients) - 1, parallelism - 1)
    else:
        return []

    cooldowns = sb.get_cooldowns()
    other_indices = sorted(
        (i for i in clients if i != primary_index),
        key=lambda i: (1 if cooldowns.is_cooling(i) else 0, botmod.work_loads.get(i, 0)),
    )

    async def _get_extra_file_id(ec_idx: int):
        ec_streamer = get_streamer(clients[ec_idx], ec_idx)
        try:
            ec_fid = await ec_streamer.get_file_properties(chat_id=chat_id, message_id=msg_id)
            return (ec_idx, ec_streamer, ec_fid)
        except Exception as e:
            LOGGER.warning("Extra client %s file_id fetch failed: %s", ec_idx, e)
            return None

    results = await asyncio.gather(*[_get_extra_file_id(i) for i in other_indices[:max_extras]])
    return [r for r in results if r is not None]


async def db_client(fetch):
    """Run ``fetch(streamer)`` on Userbot when configured as default, else on the bot pool."""
    if not _pool.get() and SettingsManager.current().default_streaming == "userbot" and (ub := get_userbot_streamer()):
        try:
            return USERBOT_CLIENT_INDEX, ub, await fetch(ub)
        except Exception as e:
            LOGGER.warning(f"[USERBOT] Falling back to bots: {e}")
    clients = _clients()
    if not clients:
        if HTTPException is not None:
            raise HTTPException(status_code=503, detail="No Telegram client available")
        raise RuntimeError("No Telegram client available")
    index = select_best_client(0)
    streamer = get_streamer(clients[index], index)
    return index, streamer, await fetch(streamer)


# Internal-name aliases matching stream_routes.py for seamless migration
_get_streamer = get_streamer
_get_userbot_streamer = get_userbot_streamer
_prefetch_for = prefetch_for
_db_client = db_client
