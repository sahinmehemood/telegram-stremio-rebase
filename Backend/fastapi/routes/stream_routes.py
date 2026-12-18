import asyncio
import math
import mimetypes
import os
import secrets
import time
from collections import deque
from contextvars import ContextVar
from typing import Dict, Optional
from urllib.parse import quote, unquote

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.responses import Response as PlainResponse
from fastapi.responses import StreamingResponse

from Backend import db
from Backend.fastapi.security.tokens import verify_token
from Backend.helper.bounded import BoundedDict
try:
    from Backend.helper import local_storage as ls
except ImportError:
    ls = None
from Backend.helper.analytics import client_ip_from, record_stream_start
from Backend.helper.buffered_streamer import BufferedByteStreamer
from Backend.helper import own_bots
from Backend.helper import stream_buffer as sb
from Backend.helper.cf_stream import cf_stream_url
from Backend.helper.custom_dl import ACTIVE_STREAMS, RECENT_STREAMS, ByteStreamer
from Backend.helper.encrypt import decode_string, encode_string
from Backend.helper.pyro import get_thumb_download_target
from Backend.helper.settings_manager import SettingsManager
from Backend.helper.utils import track_usage
from Backend.helper.virtual_dl import resolve_virtual_parts, virtual_stream_generator
from Backend.helper.zip_stream import resolve_zip_entry
from Backend.logger import LOGGER
import Backend.pyrofork.bot as botmod
from Backend.pyrofork.bot import (
    USERBOT_CLIENT_INDEX,
    client_dc_map,
    client_failures,
    multi_clients,
    work_loads,
)

router = APIRouter(tags=["Streaming"])

_streamer_by_client: Dict = {}
_rr_counter: int = 0
_pool: ContextVar = ContextVar("pool", default=None)

_title_cache = BoundedDict(2000)
_TITLE_CACHE_TTL = 300


#----- Recursively convert non-JSON-native containers to serializable forms
def make_json_safe(obj):
    if isinstance(obj, deque):
        return list(obj)
    if isinstance(obj, (set, tuple)):
        return list(obj)
    if isinstance(obj, bytes):
        return obj.decode("utf-8", errors="ignore")
    if isinstance(obj, dict):
        return {k: make_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [make_json_safe(v) for v in obj]
    return obj


#----- Parse an HTTP Range header into (start, end) bounds
def parse_range_header(range_header: str, file_size: int):
    if file_size <= 0:
        if range_header:
            raise HTTPException(status_code=416, detail="Requested Range Not Satisfiable", headers={"Content-Range": "bytes */0"})
        return 0, -1
    if not range_header:
        return 0, file_size - 1
    try:
        raw = range_header.strip()
        if raw[:6].lower() != "bytes=":
            raise ValueError("Unsupported range unit")
        value = raw[6:].strip()
        start_str, end_str = value.split("-", 1)
        if start_str == "":
            length = int(end_str)
            if length <= 0:
                raise ValueError("Empty suffix length")
            start = max(0, file_size - length)
            end = file_size - 1
        elif end_str == "":
            start = int(start_str)
            end = file_size - 1
        else:
            start = int(start_str)
            end = int(end_str)
    except Exception:
        raise HTTPException(status_code=416, detail="Invalid Range header", headers={"Content-Range": f"bytes */{file_size}"})
    if start < 0:
        start = 0
    if end >= file_size:
        end = file_size - 1
    if end < start:
        raise HTTPException(status_code=416, detail="Requested Range Not Satisfiable", headers={"Content-Range": f"bytes */{file_size}"})
    return start, end


def _clients() -> dict:
    return _pool.get() or multi_clients


#----- Pick the least-loaded client, preferring the target DC, round-robin on ties
def select_best_client(target_dc: int) -> int:
    global _rr_counter
    clients = _clients()
    cooldowns = sb.get_cooldowns()

    def _score(idx: int) -> int:
        cooldown_pen = 1000 if cooldowns.is_cooling(idx) else 0
        return work_loads.get(idx, 0) + 3 * client_failures.get(idx, 0) + cooldown_pen

    if target_dc > 0:
        matching = [idx for idx, dc in client_dc_map.items() if dc == target_dc and idx in clients]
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


#----- Periodically decay recorded client failure counters
async def decay_client_failures() -> None:
    while True:
        await asyncio.sleep(300)
        for k in list(client_failures):
            if client_failures.get(k, 0) > 0:
                client_failures[k] = max(0, client_failures[k] - 1)


#----- Parallelism/prefetch factor scaled by the number of clients
def get_parallel_prefetch(client_count: int) -> tuple[int, int]:
    value = min(max(math.ceil(client_count / 5), 1), 5)
    return value, value


#----- Reuse (or lazily create) the cached ByteStreamer for a client index
def _get_streamer(tg_client, index: int) -> ByteStreamer:
    if tg_client not in _streamer_by_client:
        _streamer_by_client[tg_client] = BufferedByteStreamer(tg_client, index)
    return _streamer_by_client[tg_client]


def warm_streamers() -> None:
    for index, client in list(multi_clients.items()):
        _get_streamer(client, index)


def _prefetch_for(index: int) -> tuple[int, int]:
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
        # Attach every configured pool bot so FloodWait handoff & rotation scale automatically
        # as more bots are added; concurrency remains bounded by policy.workers / AdaptiveWindow.
        max_extras = len(clients) - 1
    elif parallelism > 1:
        max_extras = min(len(clients) - 1, parallelism - 1)
    else:
        return []

    cooldowns = sb.get_cooldowns()
    other_indices = sorted(
        (i for i in clients if i != primary_index),
        key=lambda i: (1 if cooldowns.is_cooling(i) else 0, work_loads.get(i, 0)),
    )

    async def _get_extra_file_id(ec_idx: int):
        ec_streamer = _get_streamer(clients[ec_idx], ec_idx)
        try:
            ec_fid = await ec_streamer.get_file_properties(chat_id=chat_id, message_id=msg_id)
            return (ec_idx, ec_streamer, ec_fid)
        except Exception as e:
            LOGGER.warning("Extra client %s file_id fetch failed: %s", ec_idx, e)
            return None

    results = await asyncio.gather(*[_get_extra_file_id(i) for i in other_indices[:max_extras]])
    return [r for r in results if r is not None]


#----- Run fetch(streamer) on the Userbot when it is the default streamer, else (or on failure) on the bot pool
async def _db_client(fetch):
    if not _pool.get() and SettingsManager.current().default_streaming == "userbot" and (ub := _get_userbot_streamer()):
        try:
            return USERBOT_CLIENT_INDEX, ub, await fetch(ub)
        except Exception as e:
            LOGGER.warning(f"[USERBOT] Falling back to bots: {e}")
    clients = _clients()
    if not clients:
        raise HTTPException(status_code=503, detail="No Telegram client available")
    index = select_best_client(0)
    streamer = _get_streamer(clients[index], index)
    return index, streamer, await fetch(streamer)


#----- Resolve a stream title from the TTL cache, DB, or the decoded URL name
async def _lookup_title(stream_id_hash: str, decoded_name: str):
    if not stream_id_hash:
        return decoded_name
    now = time.time()
    cached = _title_cache.get(stream_id_hash)
    if cached and now < cached[1]:
        return cached[0] or decoded_name
    db_title = await db.get_title_by_stream_id(stream_id_hash)
    _title_cache[stream_id_hash] = (db_title, now + _TITLE_CACHE_TTL)
    return db_title or decoded_name


#----- Derive a display file name and mime type from file properties
def _resolve_filename_mime(file_id):
    file_name = file_id.file_name or f"{secrets.token_hex(4)}.bin"
    mime_type = file_id.mime_type or mimetypes.guess_type(file_name)[0] or "application/octet-stream"
    if "." not in file_name and "/" in mime_type:
        file_name = f"{file_name}.{mime_type.split('/')[1]}"
    return file_name, mime_type


def _content_disposition(file_name, disposition="inline"):
    ascii_fallback = file_name.encode("ascii", "ignore").decode("ascii").replace('"', "").strip() or "file"
    return f"{disposition}; filename=\"{ascii_fallback}\"; filename*=UTF-8''{quote(file_name, safe='')}"


#----- Build the shared streaming response headers and status code
def _build_stream_headers(mime_type, file_name, req_length, range_header, start, end, file_size):
    headers = {
        "Content-Type": mime_type,
        "Content-Disposition": _content_disposition(file_name),
        "Accept-Ranges": "bytes",
        "Content-Length": str(req_length),
        "Cache-Control": "public, max-age=3600",
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
    }
    status = 200
    if range_header:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
        status = 206
    return headers, status


_thumb_cache = BoundedDict(200)
_THUMB_CACHE_TTL = 3600


#----- Serve a Telegram video/document thumbnail (public, used as artwork)
@router.get("/thumb/{id}")
async def thumb_handler(id: str):
    now = time.time()
    cached = _thumb_cache.get(id)
    if cached and now < cached[1]:
        data = cached[0]
    else:
        try:
            decoded = await decode_string(id)
            chat_id = int(f"-100{decoded['chat_id']}")
            msg_id = int(decoded["msg_id"])
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid thumbnail id")
        if not multi_clients:
            raise HTTPException(status_code=503, detail="No client available")
        client = multi_clients[select_best_client(0)]
        try:
            message = await client.get_messages(chat_id, msg_id)
            target = get_thumb_download_target(message)
            if not target:
                raise HTTPException(status_code=404, detail="No thumbnail")
            file_id = getattr(target, "file_id", None) or target
            buf = await client.download_media(file_id, in_memory=True)
            data = buf.getvalue()
        except HTTPException:
            raise
        except Exception as e:
            LOGGER.warning(f"[THUMB] fetch failed for {id}: {e}")
            raise HTTPException(status_code=404, detail="Thumbnail unavailable")
        _thumb_cache[id] = (data, now + _THUMB_CACHE_TTL)

    return PlainResponse(
        content=data,
        media_type="image/jpeg",
        headers={"Cache-Control": "public, max-age=86400", "Access-Control-Allow-Origin": "*"},
    )


_SUBTITLE_MIME = {
    ".srt": "application/x-subrip",
    ".vtt": "text/vtt",
    ".ass": "text/x-ssa",
    ".ssa": "text/x-ssa",
    ".sub": "text/plain",
}


#----- Serve a subtitle file fully in-memory (files are small)
@router.get("/sub/{token}/{id}/{name}")
async def subtitle_handler(token: str, id: str, name: str, token_data: dict = Depends(verify_token)):
    if token_data and (token_data.get("subscription_expired") or token_data.get("limit_exceeded")):
        raise HTTPException(status_code=403, detail="Access expired or bandwidth limit reached")
    try:
        decoded = await decode_string(id)
        chat_id = int(f"-100{decoded['chat_id']}")
        msg_id = int(decoded["msg_id"])
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid subtitle id")

    if not multi_clients:
        raise HTTPException(status_code=503, detail="No client available")

    client = multi_clients[select_best_client(0)]
    try:
        message = await client.get_messages(chat_id, msg_id)
        buf = await client.download_media(message, in_memory=True)
        data = buf.getvalue()
    except Exception as e:
        LOGGER.warning(f"[SUBTITLE] fetch failed for {id}: {e}")
        raise HTTPException(status_code=404, detail="Subtitle unavailable")

    ext = "." + name.rsplit(".", 1)[-1].lower() if "." in name else ".srt"
    return PlainResponse(
        content=data,
        media_type=_SUBTITLE_MIME.get(ext, "application/octet-stream"),
        headers={"Cache-Control": "public, max-age=86400", "Access-Control-Allow-Origin": "*"},
    )


#----- Hosted M3U playlist for batch /dl links (MX Player Network Stream compatible)
@router.get("/dl/{token}/playlist/{batch_id}.m3u")
@router.head("/dl/{token}/playlist/{batch_id}.m3u")
async def playlist_handler(
    request: Request,
    token: str,
    batch_id: str,
    route: str = "",
    token_data: dict = Depends(verify_token),
):
    if token_data and (token_data.get("subscription_expired") or token_data.get("limit_exceeded")):
        raise HTTPException(status_code=403, detail="Access expired or bandwidth limit reached")
    if ls is None:
        raise HTTPException(status_code=404, detail="Playlist support unavailable")
    doc = await ls.get_playlist(batch_id)
    if not doc or not doc.get("entries"):
        raise HTTPException(status_code=404, detail="Playlist not found or expired")
    base_url = ls.resolve_request_base_url(request, SettingsManager.current(), route_override=route)
    entries = []
    for item in doc["entries"]:
        item_name = str(item.get("name") or "video.mkv")
        enc = str(item.get("encoded") or "")
        if not enc:
            continue
        url = f"{base_url}/dl/{token}/{enc}/{quote(item_name, safe='')}" if base_url else f"/dl/{token}/{enc}/{quote(item_name, safe='')}"
        entries.append((item_name, url))
    if not entries:
        raise HTTPException(status_code=404, detail="Playlist empty")
    body = ls.render_m3u(entries)
    headers = {
        "Cache-Control": "no-store",
        "Access-Control-Allow-Origin": "*",
        "Content-Length": str(len(body.encode("utf-8"))),
    }
    if request.method == "HEAD":
        return PlainResponse(status_code=200, headers=headers, media_type="audio/x-mpegurl; charset=utf-8")
    return PlainResponse(content=body, media_type="audio/x-mpegurl; charset=utf-8", headers=headers)


#----- One-tap MX Player Pro & VLC launcher pages (Android intent:// bridge)
async def _single_player_launch_response(
    request: Request,
    token: str,
    id: str,
    name: str,
    route: str,
    token_data: dict,
    *,
    player: str,
) -> PlainResponse:
    if token_data and (token_data.get("subscription_expired") or token_data.get("limit_exceeded")):
        raise HTTPException(status_code=403, detail="Access expired or bandwidth limit reached")
    try:
        await decode_string(id)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid stream id")
    if ls is None:
        raise HTTPException(status_code=503, detail="Launcher unavailable")
    base_url = ls.resolve_request_base_url(request, SettingsManager.current(), route_override=route)
    if not base_url:
        base_url = str(request.base_url).rstrip("/")
    decoded_name = unquote(name) or "video.mkv"
    target_url = f"{base_url}/dl/{token}/{id}/{quote(decoded_name, safe='')}"
    html_body = (
        ls.render_vlc_launcher_html(target_url, title=decoded_name, mime_type="video/*")
        if player == "vlc"
        else ls.render_mx_launcher_html(target_url, title=decoded_name, mime_type="video/*")
    )
    return PlainResponse(
        content=html_body,
        media_type="text/html; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


@router.get("/dl/{token}/mx/{id}/{name}")
async def mx_launch_handler(
    request: Request,
    token: str,
    id: str,
    name: str,
    route: str = "",
    token_data: dict = Depends(verify_token),
):
    return await _single_player_launch_response(
        request, token, id, name, route, token_data, player="mx",
    )


@router.get("/dl/{token}/vlc/{id}/{name}")
async def vlc_launch_handler(
    request: Request,
    token: str,
    id: str,
    name: str,
    route: str = "",
    token_data: dict = Depends(verify_token),
):
    return await _single_player_launch_response(
        request, token, id, name, route, token_data, player="vlc",
    )


def _resolve_playlist_route_ctx(request: Request, route: str = ""):
    settings = SettingsManager.current()
    base_url = ls.resolve_request_base_url(request, settings, route_override=route)
    if not base_url:
        base_url = str(request.base_url).rstrip("/")
    lan_url = str(getattr(settings, "lan_base_url", "") or "").rstrip("/")
    tail_url = str(getattr(settings, "base_url", "") or "").rstrip("/")
    active_route = route if route in ("lan", "tailnet") else (
        "lan" if (lan_url and base_url == lan_url) else ("tailnet" if tail_url else "")
    )
    qs = f"?route={quote(active_route, safe='')}" if active_route in ("lan", "tailnet") else ""
    return base_url, lan_url, tail_url, active_route, qs


@router.get("/dl/{token}/mx-playlist/{batch_id}")
async def mx_playlist_launch_handler(
    request: Request,
    token: str,
    batch_id: str,
    route: str = "",
    token_data: dict = Depends(verify_token),
):
    if token_data and (token_data.get("subscription_expired") or token_data.get("limit_exceeded")):
        raise HTTPException(status_code=403, detail="Access expired or bandwidth limit reached")
    if ls is None:
        raise HTTPException(status_code=503, detail="Launcher unavailable")
    doc = await ls.get_playlist(batch_id)
    if not doc or not doc.get("entries"):
        raise HTTPException(status_code=404, detail="Playlist not found or expired")
    base_url, lan_url, tail_url, active_route, qs = _resolve_playlist_route_ctx(request, route)
    playlist_url = f"{base_url}/dl/{token}/playlist/{batch_id}.m3u{qs}"

    switch_route_url = ""
    switch_route_label = ""
    if active_route == "lan" and tail_url:
        switch_route_url = f"{tail_url}/dl/{token}/mx-playlist/{batch_id}?route=tailnet"
        switch_route_label = "⇄ Tailnet"
    elif lan_url and active_route != "lan":
        switch_route_url = f"{lan_url}/dl/{token}/mx-playlist/{batch_id}?route=lan"
        switch_route_label = "⇄ LAN"

    episodes = []
    for item in doc["entries"]:
        item_name = str(item.get("name") or "video.mkv")
        enc = str(item.get("encoded") or "")
        if not enc:
            continue
        episodes.append({
            "name": item_name,
            "caption": str(item.get("caption") or ""),
            "size": int(item.get("size") or 0),
            "stream_url": f"{base_url}/dl/{token}/{enc}/{quote(item_name, safe='')}",
        })
    if not episodes:
        raise HTTPException(status_code=404, detail="Playlist empty")
    return PlainResponse(
        content=ls.render_batch_episodes_html(
            batch_id,
            episodes,
            playlist_url=playlist_url,
            active_route=active_route,
            switch_route_url=switch_route_url,
            switch_route_label=switch_route_label,
        ),
        media_type="text/html; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


@router.get("/dl/{token}/vlc-playlist/{batch_id}")
async def vlc_playlist_launch_handler(
    request: Request,
    token: str,
    batch_id: str,
    route: str = "",
    token_data: dict = Depends(verify_token),
):
    if token_data and (token_data.get("subscription_expired") or token_data.get("limit_exceeded")):
        raise HTTPException(status_code=403, detail="Access expired or bandwidth limit reached")
    if ls is None:
        raise HTTPException(status_code=503, detail="Launcher unavailable")
    doc = await ls.get_playlist(batch_id)
    if not doc or not doc.get("entries"):
        raise HTTPException(status_code=404, detail="Playlist not found or expired")
    base_url, _lan_url, _tail_url, _active_route, qs = _resolve_playlist_route_ctx(request, route)
    playlist_url = f"{base_url}/dl/{token}/playlist/{batch_id}.m3u{qs}"
    episodes_url = f"{base_url}/dl/{token}/mx-playlist/{batch_id}{qs}"
    count = len(doc["entries"])
    return PlainResponse(
        content=ls.render_vlc_launcher_html(
            playlist_url,
            title=f"Playlist ({count} files)",
            mime_type="audio/x-mpegurl",
            episodes_url=episodes_url,
        ),
        media_type="text/html; charset=utf-8",
        headers={"Cache-Control": "no-store"},
    )


#----- Entry point: decode the id and dispatch to the matching streamer
@router.get("/dl/{token}/{id}/{name}")
@router.head("/dl/{token}/{id}/{name}")
async def stream_handler(request: Request, token: str, id: str, name: str, token_data: dict = Depends(verify_token)):
    if token_data and (token_data.get("subscription_expired") or token_data.get("limit_exceeded")):
        raise HTTPException(status_code=403, detail="Access expired or bandwidth limit reached")
    try:
        decoded = await decode_string(id)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid stream id")
    _pool_token = None

    if not decoded.get("global") and own_bots.active(token_data):
        try:
            moved = await own_bots.remap(token_data, decoded)
            cf = own_bots.worker(token_data)
            if cf and request.query_params.get("via") == "cf":
                return RedirectResponse(cf_stream_url(token, await encode_string(moved), quote(name), cf["url"], cf["secret"]), status_code=302)
            pool = await own_bots.pool_for(token_data)
            if pool:
                decoded = moved
                _pool_token = _pool.set(pool)
        except Exception as e:
            LOGGER.warning(f"[OWN BOTS] Falling back to owner bots: {e}")

    try:
        if request.method != "HEAD":
            asyncio.create_task(record_stream_start(
                token,
                token_data.get("name") if token_data else None,
                client_ip_from(request),
                request.headers.get("user-agent", ""),
            ))

        if decoded.get("global"):
            if decoded.get("zip"):
                return await global_zip_media_streamer(
                    request=request, parts_payload=decoded["parts"],
                    token=token, token_data=token_data, stream_id_hash=id,
                )
            if "parts" in decoded:
                return await global_virtual_media_streamer(
                    request=request, parts_payload=decoded["parts"],
                    token=token, token_data=token_data, stream_id_hash=id,
                )
            return await global_media_streamer(
                request=request, chat_id=int(decoded["chat_id"]), msg_id=int(decoded["msg_id"]),
                token=token, token_data=token_data, stream_id_hash=id,
            )

        if "parts" in decoded:
            if decoded.get("zip"):
                return await db_zip_media_streamer(
                    request=request, parts_payload=decoded["parts"],
                    token=token, token_data=token_data, stream_id_hash=id,
                )
            return await virtual_media_streamer(
                request=request, parts_payload=decoded["parts"],
                token=token, token_data=token_data, stream_id_hash=id,
            )

        msg_id = decoded.get("msg_id")
        if not msg_id:
            raise HTTPException(status_code=400, detail="Missing id")
        chat_id = int(f"-100{decoded['chat_id']}")
        return await media_streamer(
            request=request, chat_id=chat_id, msg_id=int(msg_id),
            token=token, token_data=token_data, stream_id_hash=id,
        )
    finally:
        if _pool_token is not None:
            _pool.reset(_pool_token)


async def _try_serve_local(
    request: Request,
    chat_id: int,
    msg_id: int,
    *,
    unique_id: Optional[str] = None,
    name: str = "",
    size: int = 0,
):
    """Serve an HTTP Range response straight from local storage when ready."""
    if ls is None:
        return None
    local_entry = await ls.get_ready_file(chat_id, msg_id)
    if local_entry is None and str(chat_id).startswith("-100"):
        try:
            from Backend import db as _db
            tracking = (getattr(_db, "dbs", None) or {}).get("tracking")
            if tracking is not None:
                dd = await tracking["dl_link_map"].find_one({"msg_id": int(msg_id)})
                if dd:
                    unique_id = unique_id or dd.get("_id")
                    name = name or str(dd.get("name") or "")
                    size = size or int(dd.get("size") or 0)
        except Exception:
            pass
    if local_entry is None and hasattr(ls, "find_ready_any") and (unique_id or (name and int(size or 0) > 0)):
        local_entry = await ls.find_ready_any(
            chat_id=chat_id, msg_id=msg_id, unique_id=unique_id, name=name, size=int(size or 0),
        )
    if local_entry is None:
        return None
    file_path = local_entry["file_path"]
    file_size = int(local_entry.get("size") or os.path.getsize(file_path))
    file_name = local_entry.get("name") or os.path.basename(file_path)
    mime_type = local_entry.get("mime_type") or "application/octet-stream"
    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1
    headers, status = _build_stream_headers(mime_type, file_name, req_length, range_header, start, end, file_size)
    headers["X-Stream-Source"] = "local"
    if request.method == "HEAD":
        return PlainResponse(status_code=status, headers=headers)
    asyncio.create_task(ls.touch_played(local_entry["_id"]))
    return StreamingResponse(
        ls.iter_local_file(file_path, start, end),
        headers=headers,
        status_code=status,
        media_type=mime_type,
    )


#----- Stream a single Telegram file, with optional multi-client parallelism
async def media_streamer(request: Request, chat_id: int, msg_id: int, token: str, token_data: dict = None, stream_id_hash: str = None):
    local_resp = await _try_serve_local(request, chat_id, msg_id)
    if local_resp is not None:
        return local_resp
    index, streamer, file_id = await _db_client(lambda s: s.get_file_properties(chat_id=chat_id, message_id=msg_id))
    file_size = file_id.file_size
    file_name, mime_type = _resolve_filename_mime(file_id)
    decoded_name = unquote(request.path_params.get("name", ""))
    local_resp = await _try_serve_local(
        request, chat_id, msg_id,
        unique_id=getattr(file_id, "file_unique_id", None),
        name=file_name or decoded_name,
        size=int(file_size or 0),
    )
    if local_resp is not None:
        return local_resp
    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1
    chunk_size = 1024 * 1024
    offset = start - (start % chunk_size)
    first_part_cut = start - offset
    last_part_cut = (end % chunk_size) + 1
    part_count = 0 if end < start else ((end // chunk_size) - (offset // chunk_size) + 1)
    stream_id = secrets.token_hex(8)
    final_title = await _lookup_title(stream_id_hash, decoded_name)
    meta = {
        "request_path": str(request.url.path),
        "client_host": request.client.host if request.client else None,
        "title": final_title or file_name,
        "file_name": file_name,
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        "token": token,
    }

    headers, status = _build_stream_headers(mime_type, file_name, req_length, range_header, start, end, file_size)
    if request.method == "HEAD":
        return PlainResponse(status_code=status, headers=headers)

    parallelism, prefetch_count = _prefetch_for(index)
    extra_clients_for_stream = await gather_extra_clients(
        _clients(), index, chat_id, msg_id, parallelism=parallelism,
    )

    body_gen = await streamer.prefetch_stream(
        file_id=file_id,
        client_index=index,
        offset=offset,
        first_part_cut=first_part_cut,
        last_part_cut=last_part_cut,
        part_count=part_count,
        chunk_size=chunk_size,
        prefetch=prefetch_count,
        stream_id=stream_id,
        meta=meta,
        parallelism=parallelism,
        request=request,
        chat_id=chat_id,
        message_id=msg_id,
        extra_clients=extra_clients_for_stream,
    )

    asyncio.create_task(track_usage(stream_id, token, token_data))
    return StreamingResponse(body_gen, headers=headers, status_code=status, media_type=mime_type)


#----- Stream media reconstructed from multiple split parts
async def virtual_media_streamer(request: Request, parts_payload: list, token: str, token_data: dict = None, stream_id_hash: str = None):
    index, streamer, (parts, file_size) = await _db_client(lambda s: resolve_virtual_parts(parts_payload, s))
    if not parts or file_size <= 0:
        raise HTTPException(status_code=404, detail="Split media parts not found")

    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1
    chunk_size = 1024 * 1024
    stream_id = secrets.token_hex(8)
    decoded_name = unquote(request.path_params.get("name", ""))
    final_title = await _lookup_title(stream_id_hash, decoded_name)
    file_name, mime_type = _resolve_filename_mime(parts[0]["file_id"])

    meta = {
        "request_path": str(request.url.path),
        "client_host": request.client.host if request.client else None,
        "title": final_title or file_name,
        "file_name": file_name,
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        "token": token,
        "split_parts": len(parts),
    }

    parallelism, prefetch_count = _prefetch_for(index)

    common_headers, status = _build_stream_headers(mime_type, file_name, req_length, range_header, start, end, file_size)

    if request.method == "HEAD":
        return PlainResponse(status_code=status, headers=common_headers)

    asyncio.create_task(track_usage(stream_id, token, token_data))

    body_gen = virtual_stream_generator(
        parts=parts, start=start, end=end, chunk_size=chunk_size,
        streamer=streamer, client_index=index, request=request, meta=meta,
        stream_id=stream_id, parallelism=parallelism, prefetch_count=prefetch_count,
    )
    return StreamingResponse(body_gen, headers=common_headers, status_code=status, media_type=mime_type)


_userbot_streamer: ByteStreamer = None


#----- Lazily build and cache the ByteStreamer for the Userbot (None if unconfigured)
def _get_userbot_streamer() -> ByteStreamer:
    global _userbot_streamer
    if botmod.Userbot is None:
        return None
    if _userbot_streamer is None or _userbot_streamer.client is not botmod.Userbot:
        _userbot_streamer = BufferedByteStreamer(botmod.Userbot, USERBOT_CLIENT_INDEX)
    return _userbot_streamer


#----- Stream a Global Search file through the Userbot session directly
async def global_media_streamer(request: Request, chat_id: int, msg_id: int, token: str, token_data: dict = None, stream_id_hash: str = None):
    local_resp = await _try_serve_local(request, chat_id, msg_id)
    if local_resp is not None:
        return local_resp
    streamer = _get_userbot_streamer()
    if streamer is None:
        raise HTTPException(status_code=503, detail="Global Search streaming is unavailable (no Userbot configured)")

    LOGGER.info(f"[USERBOT] Stream request: chat={chat_id} msg={msg_id}")
    try:
        file_id = await streamer.get_file_properties(chat_id=chat_id, message_id=msg_id)
    except Exception as e:
        LOGGER.error(f"[USERBOT] File not accessible: chat={chat_id} msg={msg_id}: {e}")
        raise HTTPException(status_code=404, detail="File not accessible via Global Search")

    file_size = file_id.file_size
    file_name, mime_type = _resolve_filename_mime(file_id)
    local_resp = await _try_serve_local(
        request, chat_id, msg_id,
        unique_id=getattr(file_id, "file_unique_id", None),
        name=file_name or unquote(request.path_params.get("name", "")),
        size=int(file_size or 0),
    )
    if local_resp is not None:
        return local_resp
    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1
    chunk_size = 1024 * 1024
    offset = start - (start % chunk_size)
    first_part_cut = start - offset
    last_part_cut = (end % chunk_size) + 1
    part_count = 0 if end < start else ((end // chunk_size) - (offset // chunk_size) + 1)
    stream_id = secrets.token_hex(8)
    meta = {
        "request_path": str(request.url.path),
        "client_host": request.client.host if request.client else None,
        "title": file_name or "global-stream",
        "file_name": file_name,
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        "token": token,
        "global_search": True,
    }

    headers, status = _build_stream_headers(mime_type, file_name, req_length, range_header, start, end, file_size)

    if request.method == "HEAD":
        return PlainResponse(status_code=status, headers=headers)

    asyncio.create_task(track_usage(stream_id, token, token_data))

    body_gen = await streamer.prefetch_stream(
        file_id=file_id,
        client_index=USERBOT_CLIENT_INDEX,
        offset=offset,
        first_part_cut=first_part_cut,
        last_part_cut=last_part_cut,
        part_count=part_count,
        chunk_size=chunk_size,
        prefetch=1,
        stream_id=stream_id,
        meta=meta,
        parallelism=1,
        request=request,
        chat_id=chat_id,
        message_id=msg_id,
    )
    return StreamingResponse(body_gen, headers=headers, status_code=status, media_type=mime_type)


#----- Stream a split Global Search file (multiple parts) through the Userbot session
async def global_virtual_media_streamer(request: Request, parts_payload: list, token: str, token_data: dict = None, stream_id_hash: str = None):
    streamer = _get_userbot_streamer()
    if streamer is None:
        raise HTTPException(status_code=503, detail="Global Search streaming is unavailable (no Userbot connected)")

    parts, file_size = await resolve_virtual_parts(parts_payload, streamer, prefix_100=False)
    if not parts or file_size <= 0:
        raise HTTPException(status_code=404, detail="Split media parts not accessible via Global Search")

    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, file_size)
    req_length = end - start + 1
    chunk_size = 1024 * 1024
    stream_id = secrets.token_hex(8)
    decoded_name = unquote(request.path_params.get("name", ""))
    final_title = await _lookup_title(stream_id_hash, decoded_name)
    file_name, mime_type = _resolve_filename_mime(parts[0]["file_id"])

    meta = {
        "request_path": str(request.url.path),
        "client_host": request.client.host if request.client else None,
        "title": final_title or file_name,
        "file_name": file_name,
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        "token": token,
        "global_search": True,
        "split_parts": len(parts),
    }

    headers, status = _build_stream_headers(mime_type, file_name, req_length, range_header, start, end, file_size)

    if request.method == "HEAD":
        return PlainResponse(status_code=status, headers=headers)

    asyncio.create_task(track_usage(stream_id, token, token_data))

    body_gen = virtual_stream_generator(
        parts=parts, start=start, end=end, chunk_size=chunk_size,
        streamer=streamer, client_index=USERBOT_CLIENT_INDEX, request=request, meta=meta,
        stream_id=stream_id, parallelism=1, prefetch_count=1,
    )
    return StreamingResponse(body_gen, headers=headers, status_code=status, media_type=mime_type)


#----- Read a byte range from the concatenated virtual parts into memory
async def _read_virtual_range(parts, start, length, streamer, request, client_index=USERBOT_CLIENT_INDEX, parallelism=1, prefetch_count=1):
    buf = bytearray()
    gen = virtual_stream_generator(
        parts=parts, start=start, end=start + length - 1, chunk_size=1024 * 1024,
        streamer=streamer, client_index=client_index, request=request,
        meta={"title": "zip-index", "user_name": "system", "token": ""},
        stream_id=secrets.token_hex(6), parallelism=parallelism, prefetch_count=prefetch_count,
    )
    try:
        async for chunk in gen:
            buf.extend(chunk)
            if len(buf) >= length:
                break
    finally:
        await gen.aclose()
    return bytes(buf[:length])


#----- Stream a split ZIP archive (.zip.001/.002 ...) as its inner video, with seeking.
#----- Only STORED (uncompressed) archives are seekable; the inner file bytes are served
#----- directly at their offset inside the concatenated zip (no stream-unzip needed).
async def _zip_media_streamer(request, parts_payload, token, token_data, stream_id_hash, streamer, client_index, prefix_100, parallelism, prefetch_count):
    if streamer is None:
        raise HTTPException(status_code=503, detail="ZIP streaming is unavailable (no client/session)")

    parts, zip_size = await resolve_virtual_parts(parts_payload, streamer, prefix_100=prefix_100)
    if not parts or zip_size <= 0:
        raise HTTPException(status_code=404, detail="Split archive parts not accessible")

    async def _read(off, length):
        return await _read_virtual_range(parts, off, length, streamer, request, client_index, parallelism, prefetch_count)

    entry = await resolve_zip_entry(_read, zip_size)
    if not entry:
        raise HTTPException(status_code=415, detail="Unreadable or incomplete split archive")
    if entry["method"] != 0:
        raise HTTPException(
            status_code=415,
            detail="This archive is compressed; only stored (uncompressed) ZIP archives can be seek-streamed.",
        )

    inner_size = entry["size"]
    data_offset = entry["data_offset"]
    if inner_size <= 0 or data_offset + inner_size > zip_size:
        raise HTTPException(status_code=415, detail="Split archive has an unexpected layout")

    range_header = request.headers.get("Range", "")
    start, end = parse_range_header(range_header, inner_size)
    req_length = end - start + 1
    stream_id = secrets.token_hex(8)
    inner_name = (entry.get("name") or "").split("/")[-1] or unquote(request.path_params.get("name", "")) or "video.mkv"
    mime_type = mimetypes.guess_type(inner_name)[0] or "video/x-matroska"

    meta = {
        "request_path": str(request.url.path),
        "client_host": request.client.host if request.client else None,
        "title": (await _lookup_title(stream_id_hash, inner_name)) or inner_name,
        "file_name": inner_name,
        "user_name": token_data.get("name", "Unknown") if token_data else "Unknown",
        "token": token,
        "zip_parts": len(parts),
    }
    headers, status = _build_stream_headers(mime_type, inner_name, req_length, range_header, start, end, inner_size)
    if request.method == "HEAD":
        return PlainResponse(status_code=status, headers=headers)

    asyncio.create_task(track_usage(stream_id, token, token_data))

    body_gen = virtual_stream_generator(
        parts=parts, start=data_offset + start, end=data_offset + end, chunk_size=1024 * 1024,
        streamer=streamer, client_index=client_index, request=request, meta=meta,
        stream_id=stream_id, parallelism=parallelism, prefetch_count=prefetch_count,
    )
    return StreamingResponse(body_gen, headers=headers, status_code=status, media_type=mime_type)


#----- ZIP split from Global Search (streamed via the Userbot session)
async def global_zip_media_streamer(request: Request, parts_payload: list, token: str, token_data: dict = None, stream_id_hash: str = None):
    return await _zip_media_streamer(
        request, parts_payload, token, token_data, stream_id_hash,
        _get_userbot_streamer(), USERBOT_CLIENT_INDEX, False, 1, 1,
    )


#----- ZIP split from the indexed library (streamed via the multi-bot pool)
async def db_zip_media_streamer(request: Request, parts_payload: list, token: str, token_data: dict = None, stream_id_hash: str = None):
    index, streamer, _ = await _db_client(lambda s: resolve_virtual_parts(parts_payload[:1], s))
    parallelism, prefetch_count = _prefetch_for(index)
    return await _zip_media_streamer(
        request, parts_payload, token, token_data, stream_id_hash,
        streamer, index, True, parallelism, prefetch_count,
    )


#----- Live and recent stream telemetry, pruning stale active entries
@router.get("/stream/stats")
async def get_stream_stats():
    now = time.time()
    PRUNE_SECONDS = 3
    INACTIVE_TIMEOUT = 15
    for sid, info in list(ACTIVE_STREAMS.items()):
        status = info.get("status", "active")
        current_bytes = info.get("total_bytes", 0)
        if "last_bytes" not in info:
            info["last_bytes"] = current_bytes
            info["last_activity_ts"] = now
        if current_bytes > info["last_bytes"]:
            info["last_bytes"] = current_bytes
            info["last_activity_ts"] = now
            info["status"] = "active"
        else:
            if now - info["last_activity_ts"] > INACTIVE_TIMEOUT:
                if status == "active":
                    info["status"] = "cancelled"
                    info["end_ts"] = now
        if info.get("status") in ("cancelled", "error", "finished", "inactive"):
            last_ts = info.get("end_ts", info.get("last_activity_ts", now))
            if now - last_ts > PRUNE_SECONDS:
                try:
                    RECENT_STREAMS.appendleft(ACTIVE_STREAMS.pop(sid))
                except KeyError:
                    pass

    active = [
        {
            "stream_id": sid,
            "msg_id": info.get("msg_id"),
            "chat_id": info.get("chat_id"),
            "title": info.get("meta", {}).get("title") or info.get("meta", {}).get("file_name"),
            "file_name": info.get("meta", {}).get("file_name"),
            "client_index": info.get("client_index"),
            "dc_id": info.get("dc_id"),
            "status": info.get("status"),
            "total_bytes": info.get("total_bytes"),
            "instant_mbps": round(info.get("instant_mbps", 0.0), 3),
            "avg_mbps": round(info.get("avg_mbps", 0.0), 3),
            "peak_mbps": round(info.get("peak_mbps", 0.0), 3),
            "start_ts": info.get("start_ts"),
        }
        for sid, info in ACTIVE_STREAMS.items()
    ]
    recent = [
        {
            "stream_id": info.get("stream_id"),
            "msg_id": info.get("msg_id"),
            "chat_id": info.get("chat_id"),
            "title": info.get("meta", {}).get("title") or info.get("meta", {}).get("file_name"),
            "file_name": info.get("meta", {}).get("file_name"),
            "client_index": info.get("client_index"),
            "dc_id": info.get("dc_id"),
            "status": info.get("status"),
            "total_bytes": info.get("total_bytes"),
            "duration": info.get("duration"),
            "avg_mbps": round(info.get("avg_mbps", 0.0), 3),
            "start_ts": info.get("start_ts"),
            "end_ts": info.get("end_ts"),
        }
        for info in RECENT_STREAMS
    ]
    return JSONResponse({
        "active_streams": active,
        "recent_streams": recent,
        "client_dc_map": client_dc_map,
        "work_loads": work_loads,
    })


#----- Detailed telemetry for a single stream id
@router.get("/stream/stats/{stream_id}")
async def get_stream_detail(stream_id: str):
    info = ACTIVE_STREAMS.get(stream_id)
    if info:
        return JSONResponse(make_json_safe(info))
    for rec in RECENT_STREAMS:
        if rec.get("stream_id") == stream_id:
            return JSONResponse(make_json_safe(rec))
    raise HTTPException(status_code=404, detail="Stream not found")
