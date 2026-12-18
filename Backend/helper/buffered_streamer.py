"""BufferedByteStreamer — the streaming buffer plugin's adapter.

Subclasses upstream's ``ByteStreamer`` and overrides only
``prefetch_stream`` with identical external contract, delegating to
upstream unchanged when ``policy.enabled`` is False.
"""

from __future__ import annotations

import asyncio
import random
import re
import secrets
import time
from collections import deque
from typing import Dict, List, NamedTuple, Optional, Tuple

from fastapi import Request
from pyrogram import raw
from pyrogram.file_id import FileId

from Backend import db
from Backend.helper import stream_buffer as sb
from Backend.helper.custom_dl import ACTIVE_STREAMS, RECENT_STREAMS, ByteStreamer
from Backend.helper.pyro import get_file_ids
from Backend.logger import LOGGER
from Backend.pyrofork.bot import client_avg_mbps, client_failures, work_loads

FETCH_TIMEOUT_S = 15.0  # per-attempt GetFile timeout (matches upstream)
MAX_CHUNK_TRIES = 3  # non-flood attempts per chunk (matches upstream)
MAX_FLOOD_TRIES = 5  # flood retries per chunk (matches upstream)

_FLOOD_RE = re.compile(r"wait of (\d+) second", re.IGNORECASE)


class PoolMember(NamedTuple):
    """One streamable client in a stream's session pool."""

    client_index: int
    session: object
    location_box: List[object]
    refresh: object


def _backoff_s(tries: int) -> float:
    return min(0.5 * (2 ** (tries - 1)), 10.0)


def _initial_window(policy: sb.BufferPolicy, offset: int) -> Tuple[int, int, bool]:
    """(initial, maximum, seek_burst) for a new stream's adaptive window."""
    if policy.adaptive:
        maximum = policy.workers * 2
        initial = max(1, int(round(policy.workers * sb.get_speed_tracker().multiplier())))
        initial = min(maximum, initial)
    else:
        maximum = initial = policy.workers
    seek_burst = offset > 0 and policy.seek_burst
    if seek_burst:
        initial = maximum
    return initial, maximum, seek_burst


def _make_refresh_fn(loc_b, streamer_ref, chat_id: Optional[int], message_id: Optional[int]):
    async def _refresh() -> bool:
        if not chat_id or not message_id:
            return False
        try:
            key = (int(chat_id), int(message_id))
            streamer_ref._file_id_cache.pop(key, None)
            fresh = await get_file_ids(streamer_ref.client, chat_id, message_id)
            if fresh:
                streamer_ref._file_id_cache[key] = fresh
                loc_b[0] = await ByteStreamer._get_location(fresh)
                return True
        except Exception as exc:
            LOGGER.warning("Location refresh failed for chat=%s msg_id=%s: %s", chat_id, message_id, exc)
        return False

    return _refresh


async def _build_session_pool(
    primary_streamer: ByteStreamer,
    client_index: int,
    file_id: FileId,
    extra_clients: Optional[List],
    chat_id: Optional[int],
    message_id: Optional[int],
) -> List[PoolMember]:
    media_session = await primary_streamer._get_media_session(file_id)
    location_box: List[object] = [await primary_streamer._get_location(file_id)]
    pool = [
        PoolMember(
            client_index,
            media_session,
            location_box,
            _make_refresh_fn(location_box, primary_streamer, chat_id, message_id),
        )
    ]
    for ec_idx, ec_streamer, ec_file_id in extra_clients or ():
        try:
            ec_session = await ec_streamer._get_media_session(ec_file_id)
            ec_loc_box = [await ByteStreamer._get_location(ec_file_id)]
            pool.append(
                PoolMember(
                    ec_idx,
                    ec_session,
                    ec_loc_box,
                    _make_refresh_fn(ec_loc_box, ec_streamer, chat_id, message_id),
                )
            )
        except Exception as exc:
            LOGGER.warning("Skipping extra client %s (session setup failed): %s", ec_idx, exc)
    return pool


def _pick_pool_pos(
    pool: List[PoolMember],
    in_flight: List[int],
    policy: sb.BufferPolicy,
    budget: sb.FloodBudget,
    cooldowns: sb.GlobalFloodCooldown,
    dc_speeds: sb.DcSpeedTable,
    file_dc: int,
    tried: set,
    seq: int,
    attempt: int,
) -> Optional[int]:
    """Least-penalised, non-cooling, least-loaded pool member under its cap."""
    candidates = [
        pos for pos, member in enumerate(pool)
        if not budget.is_shed(member.client_index) and in_flight[pos] < policy.per_client_cap
    ]
    if not candidates:
        return None
    fresh = [pos for pos in candidates if pos not in tried]
    if fresh:
        candidates = fresh
    ready = [pos for pos in candidates if not cooldowns.is_cooling(pool[pos].client_index)]
    if ready:
        candidates = ready
    start = (seq + attempt) % len(candidates)
    rotated = candidates[start:] + candidates[:start]
    return min(
        rotated,
        key=lambda pos: (
            cooldowns.remaining(pool[pos].client_index),
            budget.penalty(pool[pos].client_index),
            in_flight[pos],
            -dc_speeds.mbps(pool[pos].client_index, file_dc),
        ),
    )


class _ChunkFetcher:
    """Fetches chunks across a stream's session pool with cache & flood shielding."""

    def __init__(
        self,
        *,
        pool: List[PoolMember],
        policy: sb.BufferPolicy,
        cache: sb.ChunkCache,
        budget: sb.FloodBudget,
        cooldowns: sb.GlobalFloodCooldown,
        window: sb.AdaptiveWindow,
        dc_speeds: sb.DcSpeedTable,
        media_id,
        file_dc: int,
        chunk_size: int,
        meta: Optional[dict],
        stop_event: asyncio.Event,
    ) -> None:
        self.pool = pool
        self.in_flight = [0] * len(pool)
        self.policy = policy
        self.cache = cache
        self.budget = budget
        self.cooldowns = cooldowns
        self.window = window
        self.dc_speeds = dc_speeds
        self.media_id = media_id
        self.file_dc = file_dc
        self.chunk_size = chunk_size
        self.meta = meta
        self.stop_event = stop_event

    def _any_alive(self) -> bool:
        return any(not self.budget.is_shed(m.client_index) for m in self.pool)

    def _has_ready_client(self) -> bool:
        return any(
            not self.budget.is_shed(m.client_index)
            and not self.cooldowns.is_cooling(m.client_index)
            for m in self.pool
        )

    def _sleep_for_cooldown(self, flood_wait: float) -> float:
        """Sleep duration when all alive clients are cooling; 0 when another is ready."""
        if self._has_ready_client():
            return 0.0
        rem = min(
            (self.cooldowns.remaining(m.client_index)
             for m in self.pool if not self.budget.is_shed(m.client_index)),
            default=flood_wait,
        )
        return min(flood_wait, rem) if rem > 0 else flood_wait

    async def fetch_one(self, seq: int, abs_off: int) -> Tuple[int, Optional[bytes], str]:
        """Fetch one chunk -> (seq, bytes, status); status in ok/eof/failed."""
        position = (
            ("chunk", abs_off // self.chunk_size)
            if self.chunk_size > 0 and abs_off % self.chunk_size == 0
            else ("offset", abs_off)
        )
        key = sb.cache_key(self.media_id, self.chunk_size, position)
        if key is not None:
            cached = await self.cache.aget(key)
            if cached is not None:
                sb.METRICS.incr("cache_hits")
                return seq, cached, "ok"
            sb.METRICS.incr("cache_misses")

        tries = 0
        flood_tries = 0
        flood_limit = max(MAX_FLOOD_TRIES, len(self.pool))
        tried: set = set()
        refreshed_once: set = set()
        attempt = 0
        while tries < MAX_CHUNK_TRIES and flood_tries < flood_limit and not self.stop_event.is_set():
            pos = _pick_pool_pos(
                self.pool, self.in_flight, self.policy, self.budget,
                self.cooldowns, self.dc_speeds, self.file_dc, tried, seq, attempt,
            )
            attempt += 1
            if pos is None:
                if not self._any_alive():
                    break
                await asyncio.sleep(0.02)
                continue
            tried.add(pos)
            member = self.pool[pos]
            self.in_flight[pos] += 1
            flood_wait = 0.0
            send_started = time.monotonic()
            try:
                r = await asyncio.wait_for(
                    member.session.send(
                        raw.functions.upload.GetFile(
                            location=member.location_box[0], offset=abs_off, limit=self.chunk_size
                        )
                    ),
                    timeout=FETCH_TIMEOUT_S,
                )
                chunk_bytes = getattr(r, "bytes", None) if r else None
                if chunk_bytes == b"":
                    return seq, None, "eof"
                if chunk_bytes:
                    self.budget.record_success(member.client_index)
                    self.window.note_success()
                    sb.METRICS.incr("chunks_fetched")
                    elapsed = time.monotonic() - send_started
                    if elapsed > 0:
                        sb.note_dc_speed(
                            member.client_index, self.file_dc,
                            (len(chunk_bytes) * 8 / 1_000_000) / elapsed,
                        )
                    if key is not None:
                        await self.cache.aput(key, chunk_bytes)
                    return seq, chunk_bytes, "ok"
                tries += 1
            except asyncio.TimeoutError:
                tries += 1
                client_failures[member.client_index] = client_failures.get(member.client_index, 0) + 1
                await asyncio.sleep(_backoff_s(tries))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                flood_wait, extra_try = await self._handle_fetch_error(member, exc, tries)
                if flood_wait > 0:
                    flood_tries += 1
                elif extra_try == "flood_shed":
                    flood_tries += 1
                elif extra_try == "file_ref_refreshed" and pos not in refreshed_once:
                    refreshed_once.add(pos)
                    tried.discard(pos)
                else:
                    tries += 1
                    if not extra_try:
                        await asyncio.sleep(_backoff_s(tries))
            finally:
                self.in_flight[pos] -= 1
            if flood_wait and flood_tries < flood_limit and tries < MAX_CHUNK_TRIES:
                wait_s = self._sleep_for_cooldown(flood_wait)
                if wait_s > 0:
                    await asyncio.sleep(wait_s)
        sb.METRICS.incr("chunks_failed")
        return seq, None, "failed"

    async def _handle_fetch_error(
        self, member: PoolMember, exc: Exception, tries: int
    ) -> Tuple[float, str]:
        err_str = str(exc)
        if "FILE_REFERENCE" in err_str or "file_reference" in err_str.lower():
            if await member.refresh():
                return 0.0, "file_ref_refreshed"
        flood_m = _FLOOD_RE.search(err_str)
        if not flood_m:
            return 0.0, ""
        required = float(flood_m.group(1))
        wait = required + random.uniform(0.5, 2.0)
        self.cooldowns.note_flood(member.client_index, wait)
        sb.METRICS.incr("floods_seen")
        self.window.note_flood()
        if sb.get_flood_sender() is not None:
            title = (self.meta or {}).get("title") or (self.meta or {}).get("file_name") or ""
            for ev in sb.note_flood(member.client_index, wait, title):
                asyncio.create_task(sb.publish_flood_event(ev))
        if self.budget.register_flood(member.client_index, wait):
            return wait, "flood_wait"
        self.budget.shed(member.client_index)
        sb.METRICS.incr("workers_shed")
        return 0.0, "flood_shed"


async def _run_producer(
    fetcher: _ChunkFetcher,
    q: asyncio.Queue,
    offset: int,
    chunk_size: int,
    part_count: int,
    max_buffered: int,
    stop_event: asyncio.Event,
    stream_id: str,
) -> None:
    scheduled: Dict[int, asyncio.Task] = {}
    results: Dict[int, bytes] = {}
    next_to_schedule = 0
    next_to_put = 0
    end_seq: Optional[int] = None
    end_kind: Optional[str] = None
    try:
        if part_count <= 0:
            await q.put((None, None))
            return
        while not stop_event.is_set():
            while (
                end_seq is None
                and next_to_schedule < part_count
                and len(scheduled) < fetcher.window.window
                and (next_to_schedule - next_to_put) < max_buffered
            ):
                seq = next_to_schedule
                scheduled[seq] = asyncio.create_task(fetcher.fetch_one(seq, offset + seq * chunk_size))
                next_to_schedule += 1
            if not scheduled:
                break
            done, _ = await asyncio.wait(scheduled.values(), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                seq = next(s for s, t in scheduled.items() if t is task)
                del scheduled[seq]
                try:
                    _s, data, status = task.result()
                except Exception:
                    _s, data, status = seq, None, "failed"
                if status == "ok":
                    results[seq] = data
                elif end_seq is None or seq < end_seq:
                    end_seq = seq
                    end_kind = "eof" if status == "eof" else "error"
            while next_to_put in results and (end_seq is None or next_to_put < end_seq):
                await q.put((offset + next_to_put * chunk_size, results.pop(next_to_put)))
                next_to_put += 1
            if (end_seq is not None and next_to_put >= end_seq) or next_to_put >= part_count:
                break
        await q.put(("error", None) if end_kind == "error" else (None, None))
    except asyncio.CancelledError:
        try:
            q.put_nowait((None, None))
        except asyncio.QueueFull:
            pass
        raise
    except Exception as exc:
        LOGGER.exception("Buffered producer error for stream %s: %s", stream_id, exc)
        try:
            await q.put(("error", None))
        except Exception:
            pass
    finally:
        stop_event.set()
        results.clear()
        for t in scheduled.values():
            if not t.done():
                t.cancel()
        if scheduled:
            await asyncio.gather(*scheduled.values(), return_exceptions=True)
            scheduled.clear()


def _slice_chunk(chunk: bytes, idx: int, part_count: int, first_cut: int, last_cut: int) -> bytes:
    if part_count == 1:
        return chunk[first_cut:last_cut]
    if idx == 1:
        return chunk[first_cut:]
    if idx == part_count:
        return chunk[:last_cut]
    return chunk


def _update_stream_telemetry(stream_entry: dict, chunk_len: int) -> None:
    now_ts = time.time()
    last_ts = stream_entry.get("last_ts") or stream_entry.get("start_ts") or now_ts
    elapsed = max(now_ts - last_ts, 1e-6)
    recent = stream_entry.setdefault("recent_measurements", deque(maxlen=3))
    recent.append((chunk_len, elapsed))
    if len(recent) >= 2:
        total_b = sum(b for b, _ in recent)
        total_t = sum(t for _, t in recent)
        instant_mbps = min((total_b * 8 / 1_000_000) / max(total_t, 0.01), 2000.0)
    else:
        instant_mbps = 0.0
    stream_entry["total_bytes"] = stream_entry.get("total_bytes", 0) + chunk_len
    stream_entry["last_ts"] = now_ts
    total_time = max(now_ts - (stream_entry.get("start_ts") or now_ts), 1e-6)
    stream_entry["avg_mbps"] = (stream_entry["total_bytes"] * 8 / 1_000_000) / total_time
    stream_entry["instant_mbps"] = instant_mbps
    if instant_mbps > stream_entry.get("peak_mbps", 0.0):
        stream_entry["peak_mbps"] = instant_mbps


def _record_stream_finish(
    stream_entry: dict,
    stream_id: str,
    client_index: int,
    policy: sb.BufferPolicy,
    window: sb.AdaptiveWindow,
    budget: sb.FloodBudget,
    chunk_size: int,
    *,
    is_prewarm: bool,
    is_doctor: bool,
    is_probe: bool,
    aborted_early: bool,
) -> None:
    try:
        end_ts = time.time()
        total_bytes = stream_entry.get("total_bytes", 0)
        start_ts = stream_entry.get("start_ts") or end_ts
        duration = end_ts - start_ts if end_ts > start_ts else 0.0
        avg_mbps = (total_bytes * 8 / 1_000_000) / (duration if duration > 0 else 1e-6)
        if aborted_early and is_prewarm:
            final_status = "cancelled"
        elif stream_entry.get("status") == "active":
            final_status = "finished"
        else:
            final_status = stream_entry.get("status", "finished")
        stream_entry.update({
            "end_ts": end_ts,
            "duration": duration,
            "avg_mbps": avg_mbps,
            "status": final_status,
            "parallelism": policy.workers,
            "chunk_size": chunk_size,
            "buffer_window_end": window.window,
            "buffer_floods": budget.floods_seen,
            "buffer_shed": list(budget.shed_clients()),
            "buffer_flood_spent_s": round(budget.spent_s(), 1),
        })
        if not is_prewarm and not is_doctor:
            if final_status == "finished":
                sb.METRICS.incr("streams_completed")
                if not is_probe:
                    sb.note_stream_speed(avg_mbps)
            elif final_status == "error":
                sb.METRICS.incr("streams_failed")
            prev = client_avg_mbps.get(client_index, 0.0)
            client_avg_mbps[client_index] = avg_mbps if prev == 0.0 else 0.5 * prev + 0.5 * avg_mbps
            asyncio.create_task(db.log_stream_stats(stream_entry))

        sb.maybe_trim_cache_for_rss()

        async def delayed_pop():
            await asyncio.sleep(3)
            try:
                if stream_id in ACTIVE_STREAMS:
                    RECENT_STREAMS.appendleft(ACTIVE_STREAMS.pop(stream_id))
            except Exception:
                pass

        asyncio.create_task(delayed_pop())
    finally:
        if stream_entry.pop("load_held", False):
            work_loads[client_index] = max(0, work_loads.get(client_index, 0) - 1)


class BufferedByteStreamer(ByteStreamer):
    """ByteStreamer with the streaming buffer engine inside."""

    async def prefetch_stream(
        self,
        file_id: FileId,
        client_index: int,
        offset: int,
        first_part_cut: int,
        last_part_cut: int,
        part_count: int,
        chunk_size: int,
        prefetch: int,
        parallelism: int,
        stream_id: Optional[str] = None,
        meta: Optional[dict] = None,
        request: Optional[Request] = None,
        chat_id: Optional[int] = None,
        message_id: Optional[int] = None,
        extra_clients: Optional[List] = None,
    ):
        policy = sb.get_policy()
        if not policy.enabled:
            return await super().prefetch_stream(
                file_id, client_index, offset, first_part_cut, last_part_cut,
                part_count, chunk_size, prefetch, parallelism,
                stream_id=stream_id, meta=meta, request=request,
                chat_id=chat_id, message_id=message_id,
                extra_clients=extra_clients,
            )
        return await self._buffered_prefetch(
            policy, file_id, client_index, offset, first_part_cut,
            last_part_cut, part_count, chunk_size, stream_id, meta, request,
            chat_id, message_id, extra_clients,
        )

    async def _buffered_prefetch(
        self,
        policy: sb.BufferPolicy,
        file_id: FileId,
        client_index: int,
        offset: int,
        first_part_cut: int,
        last_part_cut: int,
        part_count: int,
        chunk_size: int,
        stream_id: Optional[str],
        meta: Optional[dict],
        request: Optional[Request],
        chat_id: Optional[int],
        message_id: Optional[int],
        extra_clients: Optional[List],
    ):
        if not stream_id:
            stream_id = secrets.token_hex(8)
        now = time.time()
        is_prewarm = bool((meta or {}).get("prewarm"))
        is_doctor = bool((meta or {}).get("doctor"))
        is_probe = offset > 0 and part_count <= 2
        max_buffered = max(1, part_count if is_probe else policy.readahead_chunks(chunk_size))

        if is_probe:
            initial, maximum, seek_burst = 1, 1, False
        else:
            initial, maximum, seek_burst = _initial_window(policy, offset)

        stream_entry = {
            "stream_id": stream_id,
            "msg_id": message_id or getattr(file_id, "local_id", None) or None,
            "chat_id": chat_id or getattr(file_id, "chat_id", None),
            "dc_id": file_id.dc_id,
            "client_index": client_index,
            "start_ts": now,
            "last_ts": now,
            "total_bytes": 0,
            "avg_mbps": 0.0,
            "instant_mbps": 0.0,
            "peak_mbps": 0.0,
            "recent_measurements": deque(maxlen=3),
            "status": "active",
            "part_count": part_count,
            "prefetch": max_buffered,
            "meta": meta or {},
            "load_held": True,
            "buffered": True,
            "buffer_profile": policy.profile,
            "buffer_seek_burst": seek_burst,
        }
        ACTIVE_STREAMS[stream_id] = stream_entry
        work_loads[client_index] = work_loads.get(client_index, 0) + 1

        sb.maybe_trim_cache_for_rss()
        budget = sb.FloodBudget(policy.max_flood_wait_s)
        window = sb.AdaptiveWindow(initial, maximum, adaptive=(policy.adaptive and not is_probe))
        q: asyncio.Queue = asyncio.Queue(maxsize=max_buffered)
        stop_event = asyncio.Event()
        try:
            pool = await _build_session_pool(self, client_index, file_id, extra_clients, chat_id, message_id)
        except Exception:
            ACTIVE_STREAMS.pop(stream_id, None)
            if stream_entry.pop("load_held", False):
                work_loads[client_index] = max(0, work_loads.get(client_index, 0) - 1)
            raise
        fetcher = _ChunkFetcher(
            pool=pool, policy=policy, cache=sb.get_cache(), budget=budget,
            cooldowns=sb.get_cooldowns(), window=window, dc_speeds=sb.get_dc_speed_table(),
            media_id=getattr(file_id, "media_id", None),
            file_dc=getattr(file_id, "dc_id", 0) or 0,
            chunk_size=chunk_size, meta=meta, stop_event=stop_event,
        )

        async def consumer_generator():
            producer_task = asyncio.create_task(
                _run_producer(fetcher, q, offset, chunk_size, part_count, max_buffered, stop_event, stream_id)
            )
            current_part_idx = 1
            disconnect_counter = 0
            real_size = getattr(file_id, "file_size", 0) or 0
            approx_total = real_size if real_size > 0 else (part_count * chunk_size if part_count > 0 and chunk_size > 0 else 0)
            progress_marks = (
                sb.PROGRESS_MARKS
                if (approx_total > 0 and offset == 0 and not is_prewarm and not is_doctor and not is_probe
                    and sb.get_progress_listener() is not None)
                else ()
            )
            fired_marks = set()
            completed_normally = False
            try:
                while True:
                    disconnect_counter += 1
                    if disconnect_counter % 8 == 0 and request:
                        try:
                            if await request.is_disconnected():
                                stop_event.set()
                                stream_entry["status"] = "cancelled"
                                break
                        except Exception:
                            pass
                    try:
                        off_chunk = await asyncio.wait_for(q.get(), timeout=float(policy.stall_timeout_s))
                    except asyncio.TimeoutError:
                        LOGGER.error("Buffered producer stall (%ss) for stream %s — aborting",
                                     policy.stall_timeout_s, stream_id)
                        sb.METRICS.incr("stall_timeouts")
                        window.note_stall()
                        stop_event.set()
                        stream_entry["status"] = "error"
                        break
                    if off_chunk is None:
                        completed_normally = True
                        break
                    off, chunk = off_chunk
                    if off == "error":
                        stream_entry["status"] = "error"
                        break
                    if off is None and chunk is None:
                        completed_normally = True
                        break

                    out_chunk = _slice_chunk(chunk, current_part_idx, part_count, first_part_cut, last_part_cut)
                    _update_stream_telemetry(stream_entry, len(out_chunk) if out_chunk else 0)
                    if progress_marks:
                        ratio = stream_entry["total_bytes"] / approx_total
                        for mark in progress_marks:
                            if ratio >= mark and mark not in fired_marks:
                                fired_marks.add(mark)
                                sb.notify_progress({
                                    "stream_id": stream_id, "chat_id": chat_id, "msg_id": message_id,
                                    "ratio": round(ratio, 3), "title": (meta or {}).get("title") or "",
                                    "meta": meta or {},
                                })
                    yield out_chunk
                    current_part_idx += 1
            except asyncio.CancelledError:
                stop_event.set()
                if not producer_task.done():
                    producer_task.cancel()
                stream_entry["status"] = "cancelled"
                raise
            except Exception as exc:
                LOGGER.exception("Buffered consumer error for stream %s: %s", stream_id, exc)
                stop_event.set()
                stream_entry["status"] = "error"
                if not producer_task.done():
                    producer_task.cancel()
            finally:
                aborted_early = (not completed_normally) and stream_entry.get("status") == "active"
                if aborted_early:
                    stream_entry["status"] = "cancelled"
                stop_event.set()
                if not producer_task.done():
                    try:
                        producer_task.cancel()
                        await asyncio.wait_for(producer_task, timeout=2.0)
                    except (Exception, asyncio.CancelledError):
                        pass
                _record_stream_finish(
                    stream_entry, stream_id, client_index, policy, window, budget, chunk_size,
                    is_prewarm=is_prewarm, is_doctor=is_doctor, is_probe=is_probe, aborted_early=aborted_early,
                )
                stop_event.set()

        return consumer_generator()
