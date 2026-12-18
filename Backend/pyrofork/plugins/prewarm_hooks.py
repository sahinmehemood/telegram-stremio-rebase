"""Manual /prewarm plugin — chunks-only head+tail warm into the shared cache.

Reply to any file in bot DM with ``/prewarm`` to warm its start and end
chunks so playback starts and seeks instantly:

* Pool mode (DL Channel configured): copies/dedupes into the DL Channel
  and warms using the multi-bot pool (userbot never streams).
* Userbot mode (no DL Channel): warms from the DM via the userbot.
* Yielding: pauses/aborts immediately if a real stream is active.
* ``/prewarm status|cancel|clear`` & ``/clearprewarm``.
"""

import asyncio
import time
from datetime import date
from html import escape

from pyrogram import Client, enums, filters
from pyrogram.types import Message

from Backend.helper import local_storage as ls
from Backend.helper import prewarm as pw
from Backend.helper import stream_buffer as sb
from Backend.helper.dl_jobs import (
    BackgroundJobTracker,
    load_dl_common,
    notify_dm,
    real_stream_active,
)
from Backend.helper.settings_manager import SettingsManager
from Backend.logger import LOGGER

_c = load_dl_common(__file__)

_planner = pw.WarmPlanner()
_worker_task = None
_cancel_current = False
_current_item = None
_warmed_keys: set = set()
_MAX_TRACKED_KEYS = 8192

_warm_tracker = BackgroundJobTracker(max_jobs=128, throttle_s=3.0)
_PREWARM_JOBS: dict[str, dict] = _warm_tracker.jobs
STATS = {"last_warm_ts": 0.0, "warms_completed": 0}


def clear_prewarm() -> dict:
    """Cancel active/queued warms, reset prewarm stats, and evict prewarmed chunks."""
    global _cancel_current
    _warm_tracker.clear()
    _cancel_current = True
    dropped = _planner.reset()
    STATS["last_warm_ts"] = 0.0
    STATS["warms_completed"] = 0
    keys = list(_warmed_keys)
    _warmed_keys.clear()
    freed_bytes = sb.get_cache().delete_many(keys) if keys else 0
    return {
        "dropped_queue": dropped,
        "evicted_chunks": len(keys),
        "freed_mb": round(freed_bytes / pw.MiB, 1),
    }


def _policy() -> pw.PrewarmPolicy:
    return pw.build_policy(SettingsManager.current().to_dict())


def prewarm_snapshot() -> dict:
    """Live state for the Settings page and /prewarm status."""
    policy = _policy()
    st = _planner.stats(date.today())
    return {
        "enabled": policy.enabled,
        "head_mb": policy.head_mb,
        "tail_mb": policy.tail_mb,
        "used_mb_today": st["used_mb_today"],
        "queued": st["queued"],
        "warmed_today": st["warmed_today"],
        "active": _current_item.name if _current_item is not None else None,
        "last_warm_ts": STATS["last_warm_ts"],
    }


def _ensure_worker() -> None:
    global _worker_task
    if _worker_task is None or _worker_task.done():
        _worker_task = asyncio.create_task(_worker())


async def _worker() -> None:
    global _current_item, _cancel_current
    while True:
        item = _planner.next()
        if item is None:
            _current_item = None
            await asyncio.sleep(1.5)
            continue
        _cancel_current = False
        _current_item = item
        try:
            await _run_warm(item)
        except Exception as e:
            _planner.complete(item, 0.0)
            await _advance_job(item, 0.0, failed=True)
            LOGGER.warning(f"[PREWARM] warm failed for {item.chat_id}/{item.msg_id}: {e}")
        finally:
            _current_item = None
        await asyncio.sleep(0.3)


def register_warm_job(job_id: str, total: int, on_progress=None) -> dict:
    """Create/reset a tracked inline prewarm job (Option 1: live button + toast, no DM spam)."""
    return _warm_tracker.register(
        job_id,
        total,
        "warming",
        on_progress=on_progress,
        failed=0,
        fetched_mb=0.0,
    )


def is_warm_job_active(job_id: str) -> bool:
    return _warm_tracker.is_active(job_id, active_states=("warming", "ready"))


def finalize_warm_job_total(job_id: str, queued_total: int) -> None:
    """Set exact queued count for a registered job, or drop it if nothing was queued."""
    _warm_tracker.finalize_total(job_id, queued_total)


def get_warm_job_toast(job_id: str) -> str | None:
    """Return a concise live toast if a job for this button is active or ready in this gen."""
    job = _warm_tracker.get(job_id)
    if not job:
        return None
    done, total, mb = job["done"], job["total"], job["fetched_mb"]
    state = job.get("state")
    if state == "warming":
        return f"⏳ Warming {done}/{total} ({mb:.0f} MiB)…" if total > 1 else "⏳ Warming in background…"
    if state == "ready":
        return f"🔥 Ready · {done}/{total} warmed ({mb:.0f} MiB)" if total > 1 else f"🔥 Pre-Warm ready ({mb:.1f} MiB)"
    if state == "failed":
        return "⚠️ Pre-Warm failed — tap Pre again to retry"
    if state == "stopped":
        return "⏸ Pre-Warm stopped — tap Pre again to resume"
    return None


async def is_already_warmed(
    chat_id: int,
    msg_id: int,
    size: int = 0,
    *,
    use_userbot: bool = False,
) -> bool:
    """Return True if every planned head+tail chunk is already present in RAM or Disk cache."""
    policy = _policy()
    if not policy.enabled or not sb.get_policy().enabled:
        return False
    try:
        streamer, _idx, _extras, _p, _pf = await _c.resolve_streamer(
            use_userbot=use_userbot, with_extras=False,
        )
        fid = None
        fcache = getattr(streamer, "_file_id_cache", None)
        if isinstance(fcache, dict):
            fid = fcache.get((int(chat_id), int(msg_id)))
        if fid is None and hasattr(streamer, "get_file_properties"):
            fid = await streamer.get_file_properties(chat_id=int(chat_id), message_id=int(msg_id))
        media_id = getattr(fid, "media_id", None) if fid is not None else None
        if media_id is None:
            return False
        fsize = int(size or getattr(fid, "file_size", 0) or 0)
        plan = pw.warm_plan(fsize, policy)
        if not plan:
            return False
        keys = [
            sb.cache_key(media_id, pw.CHUNK_SIZE, ("chunk", (off + i * pw.CHUNK_SIZE) // pw.CHUNK_SIZE))
            for off, count in plan
            for i in range(count)
        ]
        keys = [k for k in keys if k is not None]
        return bool(keys and sb.get_cache().has_all(keys))
    except Exception:
        return False


async def _advance_job(
    item: pw.WarmItem,
    fetched_mb: float,
    *,
    aborted: bool = False,
    failed: bool = False,
) -> None:
    jid = getattr(item, "job_id", "") or ""
    if not jid:
        return
    job = _warm_tracker.get(jid)
    if not job:
        return
    if aborted:
        job["state"] = "stopped"
    elif failed:
        job["failed"] = job.get("failed", 0) + 1
        if job["done"] + job["failed"] >= job["total"]:
            job["state"] = "ready" if job["done"] > 0 else "failed"
    else:
        job["done"] = min(job["total"], job["done"] + 1)
        job["fetched_mb"] += max(0.0, float(fetched_mb or 0.0))
        if job["done"] + job.get("failed", 0) >= job["total"]:
            job["state"] = "ready" if job["done"] > 0 else "failed"
    finished = job["state"] in ("ready", "stopped", "failed")
    await _warm_tracker.notify_progress(job, force=finished)


async def _run_warm(item: pw.WarmItem) -> None:
    start_gen = _warm_tracker.generation
    policy = _policy()
    if not policy.enabled or not sb.get_policy().enabled or _cancel_current:
        if start_gen == _warm_tracker.generation:
            _planner.complete(item, 0.0)
            await _advance_job(item, 0.0, aborted=True)
        return
    if real_stream_active():
        if start_gen == _warm_tracker.generation:
            _planner.requeue(item)
        await asyncio.sleep(10)
        return
    fetched_mb, aborted = await _fetch_into_cache(item, policy)
    if start_gen != _warm_tracker.generation:
        _planner.complete(item, 0.0)
        return
    _planner.complete(item, fetched_mb)
    if aborted:
        await _advance_job(item, fetched_mb, aborted=True)
        if not getattr(item, "silent", False):
            await notify_dm(
                item.reply_chat_id,
                item.reply_msg_id,
                f"⏸ <b>Pre-Warm stopped</b> — <code>{escape(item.name or 'file')}</code> "
                f"({fetched_mb:.1f} MiB)",
            )
        return
    STATS["last_warm_ts"] = time.time()
    STATS["warms_completed"] += 1
    LOGGER.info(f"[PREWARM] warmed {item.chat_id}/{item.msg_id} ({fetched_mb:.1f} MiB)")
    await _advance_job(item, fetched_mb, aborted=False)
    if not getattr(item, "silent", False):
        await notify_dm(
            item.reply_chat_id,
            item.reply_msg_id,
            f"🔥 <b>Pre-Warm ready</b> — <code>{escape(item.name or 'file')}</code> "
            f"({fetched_mb:.1f} MiB · {policy.head_mb}/{policy.tail_mb} MB)",
        )


async def _fetch_into_cache(item: pw.WarmItem, policy: pw.PrewarmPolicy) -> tuple[float, bool]:
    """Fetch head + tail chunks into the shared ChunkCache, discarding yielded bytes."""
    try:
        streamer, index, extras, parallelism, prefetch = await _c.resolve_streamer(
            use_userbot=item.use_userbot, chat_id=item.chat_id, msg_id=item.msg_id,
        )
    except RuntimeError:
        return 0.0, True

    file_id = await streamer.get_file_properties(chat_id=item.chat_id, message_id=item.msg_id)
    size = item.size or getattr(file_id, "file_size", 0) or 0
    plan = pw.warm_plan(size, policy)
    if not plan:
        return 0.0, False

    fetched = 0
    aborted = False
    media_id = getattr(file_id, "media_id", None)
    start_gen = _warm_tracker.generation
    for offset, part_count in plan:
        if _cancel_current or start_gen != _warm_tracker.generation or real_stream_active():
            aborted = True
            break
        item_keys = []
        if media_id is not None:
            for idx_part in range(part_count):
                abs_off = offset + idx_part * pw.CHUNK_SIZE
                pos = ("chunk", abs_off // pw.CHUNK_SIZE)
                ck = sb.cache_key(media_id, pw.CHUNK_SIZE, pos)
                if ck is not None:
                    item_keys.append(ck)
                    if len(_warmed_keys) < _MAX_TRACKED_KEYS:
                        _warmed_keys.add(ck)
        gen = await streamer.prefetch_stream(
            file_id=file_id, client_index=index, offset=offset,
            first_part_cut=0, last_part_cut=pw.CHUNK_SIZE,
            part_count=part_count, chunk_size=pw.CHUNK_SIZE,
            prefetch=prefetch, parallelism=parallelism,
            stream_id=f"prewarm-{item.chat_id}-{item.msg_id}-{offset}",
            meta={"prewarm": True, "title": item.name or "prewarm"},
            request=None, chat_id=item.chat_id, message_id=item.msg_id,
            extra_clients=extras,
        )
        try:
            async for chunk in gen:
                fetched += len(chunk)
                if _cancel_current or start_gen != _warm_tracker.generation or real_stream_active():
                    aborted = True
                    break
        finally:
            try:
                await gen.aclose()
            except Exception:
                pass
            if start_gen != _warm_tracker.generation and item_keys:
                sb.get_cache().delete_many(item_keys)
        if aborted:
            break
    return fetched / pw.MiB, aborted


#----- /prewarm subcommand handlers
async def _cmd_pw_status(message: Message) -> None:
    snap = prewarm_snapshot()
    active_line = f"\n• Active: <code>{escape(snap['active'])}</code>" if snap["active"] else ""
    await message.reply_text(
        "🔥 <b>Pre-Warm Status</b>\n\n"
        f"• State: <b>{'ON' if snap['enabled'] else 'OFF'}</b>\n"
        f"• Window: <b>{snap['head_mb']} MB</b> head + <b>{snap['tail_mb']} MB</b> tail\n"
        f"• Today: <b>{snap['warmed_today']}</b> files · <b>{snap['used_mb_today']} MiB</b>\n"
        f"• Queued: <b>{snap['queued']}</b>{active_line}",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )


async def _cmd_pw_cancel(message: Message) -> None:
    global _cancel_current
    _cancel_current = True
    active_key = _current_item.key if _current_item is not None else None
    dropped = _planner.cancel_all(active_key=active_key)
    for job in _warm_tracker.mark_cancelled(from_state="warming", to_state="stopped", dispatch_async=False):
        cb = job.get("on_progress")
        if cb is not None:
            try:
                await cb(dict(job))
            except Exception:
                pass
    await message.reply_text(
        f"🛑 Pre-Warm cancelled ({dropped} queued item{'s' if dropped != 1 else ''} cleared).",
        quote=True,
    )


async def _reply_cleared_prewarm(message: Message) -> None:
    res = clear_prewarm()
    await message.reply_text(
        f"🧹 <b>Pre-Warm cleared</b>\n"
        f"• Queue cleared: <b>{res['dropped_queue']}</b>\n"
        f"• Freed: <b>{res['freed_mb']} MiB</b>",
        quote=True,
        parse_mode=enums.ParseMode.HTML,
    )


_PREWARM_SUBCMDS = {
    "status": _cmd_pw_status,
    "cancel": _cmd_pw_cancel,
    "clear": _reply_cleared_prewarm,
}


async def _enqueue_prewarm_targets(
    client: Client, message: Message, targets: list[Message], policy: pw.PrewarmPolicy
) -> None:
    queued_names: list[str] = []
    skipped_names: list[str] = []
    saved_names: list[str] = []
    cached_names: list[str] = []
    dl_id = _c.dl_channel_id()

    for t in targets:
        t_media = _c.media_of(t)
        if t_media is None:
            continue
        name, size = t_media
        uniq = _c.media_unique_id(t)
        if await ls.find_ready_any(unique_id=uniq, name=name, size=size) is not None:
            saved_names.append(name)
            continue
        try:
            resolved = await _c.resolve_media_target(client, t, dl_id=dl_id, encode_payload=False)
        except _c.UserbotUnavailableError:
            await message.reply_text(
                "⚠️ Pre-Warm unavailable without a DL Channel or Userbot.",
                quote=True,
            )
            return
        except Exception as e:
            await message.reply_text(
                f"⚠️ <b>Couldn't pool file for Pre-Warm</b>\n\n{escape(_c.copy_error_hint(e))}",
                quote=True,
                parse_mode=enums.ParseMode.HTML,
            )
            return
        if resolved is None:
            continue

        chat_id, msg_id, use_userbot = resolved["chat_id"], resolved["msg_id"], resolved["use_userbot"]
        if await ls.find_ready_any(chat_id=chat_id, msg_id=msg_id, unique_id=uniq, name=name, size=size) is not None:
            saved_names.append(name)
            continue
        if await is_already_warmed(chat_id, msg_id, size, use_userbot=use_userbot):
            cached_names.append(name)
            continue

        plan = pw.warm_plan(size, policy)
        item = pw.WarmItem(
            chat_id=chat_id,
            msg_id=msg_id,
            size=size,
            est_mb=pw.plan_mb(plan),
            name=name,
            use_userbot=use_userbot,
            reply_chat_id=message.chat.id,
            reply_msg_id=message.id,
        )
        if _planner.offer(item, policy, date.today()):
            queued_names.append(name)
        else:
            skipped_names.append(name)

    if queued_names:
        _ensure_worker()
        if len(queued_names) == 1 and not skipped_names:
            text = (
                f"🔥 <b>Queued Pre-Warm</b> — <code>{escape(queued_names[0])}</code> "
                f"({policy.head_mb}/{policy.tail_mb} MB)"
            )
        else:
            text = (
                f"🔥 <b>Queued {len(queued_names)} Pre-Warm</b> "
                f"({policy.head_mb}/{policy.tail_mb} MB each)"
            )
    elif saved_names:
        text = f"💾 Already saved on storage ({len(saved_names)}) — streams straight from disk."
    elif cached_names:
        text = f"🔥 Already warmed in cache ({len(cached_names)})."
    elif skipped_names:
        text = f"Already queued or warming: <code>{escape(skipped_names[0])}</code>."
    else:
        return

    await message.reply_text(text, quote=True, parse_mode=enums.ParseMode.HTML)


@Client.on_message(filters.command("prewarm") & filters.private, group=11)
async def prewarm_command(client: Client, message: Message):
    if await _c.require_token(message) is None:
        return

    args = [a.lower() for a in (getattr(message, "command", None) or [])[1:] if a]
    if args:
        handler = _PREWARM_SUBCMDS.get(args[0])
        if handler is not None:
            await handler(message)
            return

    policy = _policy()
    if not policy.enabled:
        await message.reply_text(
            "Pre-Warm is disabled. Turn it on in Settings → Pre-Warm first.",
            quote=True,
        )
        return
    if not sb.get_policy().enabled:
        await message.reply_text(
            "Streaming Buffer is disabled — enable Streaming Buffer in Settings to use Pre-Warm.",
            quote=True,
        )
        return

    target = message.reply_to_message
    media = _c.media_of(target) if target is not None else None
    if media is None:
        await message.reply_text(
            "Reply to a file with <code>/prewarm</code> to cache head &amp; tail chunks.\n"
            "<code>/prewarm status</code> · <code>/prewarm cancel</code> · <code>/prewarm clear</code>",
            quote=True,
            parse_mode=enums.ParseMode.HTML,
        )
        return

    targets = await _c.get_album_targets(client, target, sort_results=False)
    await _enqueue_prewarm_targets(client, message, targets, policy)


def enqueue_prewarm_direct(
    chat_id: int,
    msg_id: int,
    name: str,
    size: int,
    *,
    use_userbot: bool = False,
    reply_chat_id: int = 0,
    reply_msg_id: int = 0,
    silent: bool = False,
    job_id: str = "",
) -> tuple[bool, str]:
    """Trigger head+tail prewarm by resolved (chat_id, msg_id) from inline callback."""
    policy = _policy()
    if not policy.enabled:
        return False, "Pre-Warm is disabled in Settings."
    if not sb.get_policy().enabled:
        return False, "Streaming Buffer is disabled in Settings."
    plan = pw.warm_plan(size, policy)
    item = pw.WarmItem(
        chat_id=int(chat_id),
        msg_id=int(msg_id),
        size=int(size or 0),
        est_mb=pw.plan_mb(plan),
        name=name,
        use_userbot=bool(use_userbot),
        reply_chat_id=int(reply_chat_id or 0),
        reply_msg_id=int(reply_msg_id or 0),
        silent=bool(silent),
        job_id=str(job_id or ""),
    )
    if _planner.offer(item, policy, date.today()):
        _ensure_worker()
        return True, f"Queued Pre-Warm ({policy.head_mb}/{policy.tail_mb} MB)"
    return False, "Already queued or warming"


@Client.on_message(filters.command("clearprewarm") & filters.private, group=11)
async def clear_prewarm_command(client: Client, message: Message):
    if await _c.require_token(message) is None:
        return
    await _reply_cleared_prewarm(message)
