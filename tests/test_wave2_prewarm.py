"""Pre-Warm core tests: chunks-only head+tail policy, plans, manual planner,
and adapter isolation (prewarm streams never fire progress or pollute SpeedTracker)."""

import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import (FakeClient, FakeFileId, collect, load_buffered_streamer,
                     load_module, load_stream_buffer, run, settle)

sb = load_stream_buffer()
pw = load_module("prewarm_under_test", "Backend/helper/prewarm.py")
bs, stubs = load_buffered_streamer(sb)

MiB = pw.MiB
CHUNK = 1024
DATA = bytes((i * 7) % 256 for i in range(10 * CHUNK))
TODAY = date(2026, 12, 17)


def enabled(**over):
    data = {"prewarm_enabled": True}
    data.update(over)
    return pw.build_policy(data)


def test_policy_defaults_and_clamps():
    p = pw.build_policy(None)
    assert p.enabled is False
    assert (p.head_mb, p.tail_mb) == (24, 8)
    clamped = enabled(prewarm_head_mb=9999, prewarm_tail_mb=-5)
    assert clamped.head_mb == 256
    assert clamped.tail_mb == 0
    zero_head = enabled(prewarm_head_mb=0)
    assert zero_head.head_mb == 1


def test_warm_plan_head_and_tail():
    p = enabled(prewarm_head_mb=24, prewarm_tail_mb=8)
    plan = pw.warm_plan(100 * MiB, p)
    assert plan == [(0, 24), (92 * MiB, 8)]
    assert pw.plan_mb(plan) == 32.0


def test_warm_plan_small_file_and_head_only():
    p = enabled(prewarm_head_mb=24, prewarm_tail_mb=8)
    assert pw.warm_plan(30 * MiB, p) == [(0, 24)]
    assert pw.warm_plan(4 * MiB, p) == [(0, 4)]
    head_only = enabled(prewarm_head_mb=12, prewarm_tail_mb=0)
    assert pw.warm_plan(100 * MiB, head_only) == [(0, 12)]
    assert pw.warm_plan(0, p) == []


def _item(c, m, est=32.0, name="video.mkv"):
    return pw.WarmItem(c, m, 100 * MiB, est, name=name)


def test_planner_refuses_when_disabled():
    pl = pw.WarmPlanner()
    assert pl.offer(_item(1, 1), pw.build_policy(None), TODAY) is False


def test_planner_dedupes_active_until_complete_and_rolls_day():
    pl = pw.WarmPlanner()
    p = enabled()
    assert pl.offer(_item(1, 1), p, TODAY) is True
    assert pl.offer(_item(1, 1), p, TODAY) is False  # already queued
    item = pl.next()
    assert item is not None
    pl.complete(item, 32.0)
    # Can re-warm manually again once completed:
    assert pl.offer(_item(1, 1), p, TODAY) is True
    st = pl.stats(TODAY)
    assert st["used_mb_today"] == 32.0 and st["warmed_today"] == 1
    assert pl.stats(TODAY + timedelta(days=1))["used_mb_today"] == 0.0
    assert pl.cancel_all() == 1


def test_progress_listener_roundtrip_and_safety():
    seen = []
    sb.set_progress_listener(seen.append)
    try:
        sb.notify_progress({"ratio": 0.5})
        assert seen == [{"ratio": 0.5}]
        sb.set_progress_listener(lambda e: 1 / 0)
        sb.notify_progress({"ratio": 0.9})
    finally:
        sb.set_progress_listener(None)
    assert sb.get_progress_listener() is None


def _fresh():
    sb.refresh_policy(None)
    sb.get_cache().clear()
    sb.get_cooldowns().clear()
    bs.db.logged.clear()


async def _stream(meta, stream_id, chunks=10, offset=0, part_count=None):
    client = FakeClient(DATA)
    streamer = bs.BufferedByteStreamer(client, 0)
    gen = await streamer.prefetch_stream(
        FakeFileId(), 0, offset, 0, CHUNK, part_count or chunks, CHUNK,
        prefetch=4, parallelism=1, stream_id=stream_id, meta=meta,
    )
    return await collect(gen)


def test_progress_events_fire_only_for_full_real_streams():
    async def main():
        _fresh()
        events = []
        sb.set_progress_listener(events.append)
        try:
            await _stream({"title": "Real"}, "real-1")
            await settle()
            assert len(events) >= 1 and events[-1]["ratio"] >= 0.9
            # Seek/probe (offset > 0, part_count <= 2) must NOT trigger prewarm progress
            events.clear()
            await _stream({"title": "Probe"}, "probe-1", offset=CHUNK, part_count=1)
            await settle()
            assert events == []
        finally:
            sb.set_progress_listener(None)
    run(main())


def test_prewarm_streams_skip_analytics_progress_and_speed_tracker():
    async def main():
        _fresh()
        before_samples = sb.get_speed_tracker().samples()
        events = []
        sb.set_progress_listener(events.append)
        try:
            out = await _stream({"prewarm": True, "title": "pw"}, "pw-1")
            await settle()
            assert out == DATA
            assert bs.db.logged == []
            assert events == []
            assert sb.get_speed_tracker().samples() == before_samples
        finally:
            sb.set_progress_listener(None)
    run(main())
