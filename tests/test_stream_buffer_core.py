"""Core engine tests: policy, AIMD window, speed tracker, cache, flood budget."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import load_stream_buffer

sb = load_stream_buffer()


def test_policy_defaults_are_balanced():
    p = sb.build_policy(None)
    assert p.enabled and p.adaptive and p.profile == "balanced"
    assert (p.workers, p.readahead_mb, p.cache_mb, p.per_client_cap) == (4, 16, 48, 4)
    assert p.stall_timeout_s == 90 and p.max_flood_wait_s == 300
    assert p.readahead_chunks(1024 * 1024) == 16


def test_policy_profiles():
    c = sb.build_policy({"buffer_profile": "conservative"})
    assert (c.workers, c.readahead_mb, c.cache_mb) == (2, 8, 16)
    a = sb.build_policy({"buffer_profile": "aggressive"})
    assert (a.workers, a.readahead_mb, a.cache_mb) == (8, 32, 128)


def test_policy_custom_values_and_clamps():
    p = sb.build_policy({
        "buffer_profile": "custom", "buffer_workers": 99,
        "buffer_readahead_mb": 1, "buffer_cache_mb": -5,
        "buffer_stall_timeout": 99999,
    })
    assert p.workers == 16  # clamped to range max
    assert p.readahead_mb == 2  # clamped to range min
    assert p.cache_mb == 0
    assert p.stall_timeout_s == 600


def test_policy_rejects_bool_and_junk_numbers():
    p = sb.build_policy({"buffer_profile": "custom", "buffer_workers": True})
    assert p.workers == 4  # bool is not a setting; default applies
    p = sb.build_policy({"buffer_profile": "custom", "buffer_workers": "6"})
    assert p.workers == 6  # integer strings accepted
    p = sb.build_policy({"buffer_profile": "custom", "buffer_workers": "fast"})
    assert p.workers == 4


def test_policy_unknown_profile_is_custom():
    p = sb.build_policy({"buffer_profile": "turbo", "buffer_workers": 3})
    assert p.profile == "custom" and p.workers == 3


def test_readahead_chunks_bounds():
    p = sb.build_policy({"buffer_profile": "custom", "buffer_readahead_mb": 256})
    assert p.readahead_chunks(1024) == sb.MAX_READAHEAD_CHUNKS  # hard ceiling
    assert p.readahead_chunks(0) == 1
    assert sb.build_policy(None).readahead_chunks(4 * 1024 * 1024) == 4


def test_adaptive_window_grows_and_halves():
    w = sb.AdaptiveWindow(1, 4)
    w.note_success()
    assert w.window == 2
    for _ in range(2):
        w.note_success()
    assert w.window == 3
    w.note_flood()
    assert w.window == 1
    w.note_stall()
    assert w.window == 1  # floor


def test_adaptive_window_fixed_when_not_adaptive():
    w = sb.AdaptiveWindow(3, 3, adaptive=False)
    for _ in range(10):
        w.note_success()
    w.note_flood()
    assert w.window == 3


def test_speed_tracker_gating_and_multiplier():
    s = sb.SpeedTracker()
    assert s.multiplier() == 1.0  # no samples yet
    assert not s.observe(0) and not s.observe(-3)
    assert not s.observe(float("inf")) and not s.observe(float("nan"))
    assert not s.observe(5000)  # absurd for Telegram
    assert not s.observe("fast")
    assert s.observe(8.0)
    assert abs(s.mbps() - 8.0) < 1e-9 and abs(s.multiplier() - 1.0) < 1e-9
    assert s.observe(16.0)
    assert s.mbps() > 8.0 and 1.0 < s.multiplier() <= 1.5


def test_cache_lru_eviction_and_budget():
    c = sb.ChunkCache(10)
    c.put(("m", 1, 0), b"123456")
    c.put(("m", 1, 1), b"123456")  # evicts key 0 (LRU, over budget)
    assert c.get(("m", 1, 0)) is None
    assert c.get(("m", 1, 1)) == b"123456"
    st = c.stats()
    assert st["entries"] == 1 and st["size_bytes"] == 6 and st["hits"] == 1


def test_cache_oversize_and_disabled():
    c = sb.ChunkCache(4)
    c.put(("m", 1, 0), b"12345")  # larger than budget: never stored
    assert c.stats()["entries"] == 0
    c0 = sb.ChunkCache(0)
    c0.put(("m", 1, 0), b"x")
    assert c0.stats()["entries"] == 0


def test_cache_resize_evicts():
    c = sb.ChunkCache(12)
    c.put(("m", 1, 0), b"123456")
    c.put(("m", 1, 1), b"123456")
    c.resize(6)
    assert c.stats()["entries"] == 1 and c.stats()["size_bytes"] == 6


def test_flood_budget_charge_and_exhaustion():
    f = sb.FloodBudget(300)
    assert f.register_flood(0, 120)
    assert f.register_flood(1, 120)
    assert not f.register_flood(0, 120)  # 360 > 300 budget
    assert f.spent_s() == 240
    assert f.penalty(0) == 2 and f.penalty(1) == 1


def test_flood_budget_zero_means_never_wait():
    f = sb.FloodBudget(0)
    assert not f.register_flood(0, 1)


def test_flood_budget_shed_and_penalty_decay():
    f = sb.FloodBudget(300)
    f.register_flood(2, 10)
    assert f.penalty(2) == 1
    for _ in range(16):
        f.record_success(2)
    assert f.penalty(2) == 0  # decayed after 16 successes
    f.shed(2)
    assert f.is_shed(2) and f.shed_clients() == (2,)


def test_cache_key_positions():
    aligned_a = sb.cache_key(7, 1024, ("chunk", 3))
    aligned_b = sb.cache_key(7, 1024, ("chunk", 3))
    unaligned = sb.cache_key(7, 1024, ("offset", 3072))
    assert aligned_a == aligned_b
    assert aligned_a != unaligned  # same byte range, different bytes — no collision
    assert sb.cache_key(None, 1024, ("chunk", 0)) is None


def test_speed_multiplier_caps_at_two():
    s = sb.SpeedTracker()
    assert s.observe(100.0)
    assert s.multiplier() == 2.0


def test_metrics_incr_rejects_unknown_names():
    m = sb.BufferMetrics()
    m.incr("chunks_fetched")
    assert m.chunks_fetched == 1
    try:
        m.incr("chunks_fetchd")  # typo
    except ValueError:
        pass
    else:
        raise AssertionError("incr must raise on an unknown counter")


def test_module_state_refresh_and_snapshot():
    sb.refresh_policy({"buffer_profile": "custom", "buffer_cache_mb": 1})
    snap = sb.snapshot()
    assert snap["policy"]["profile"] == "custom"
    assert snap["cache"]["budget_bytes"] == 1024 * 1024
    assert sb.note_stream_speed(12.0)
    assert sb.snapshot()["speed_samples"] >= 1
    assert "cooling_clients" in snap
    sb.refresh_policy(None)  # restore defaults for other tests


def test_global_flood_cooldown_and_cache_trim(tmp_path):
    cd = sb.GlobalFloodCooldown()
    cd.note_flood(1, 25.0, now=100.0)
    assert cd.is_cooling(1, now=110.0) is True
    assert cd.remaining(1, now=110.0) == 15.0
    assert cd.active(now=110.0) == {1: 15.0}
    assert cd.is_cooling(1, now=126.0) is False
    assert cd.active(now=126.0) == {}

    disk = sb.DiskTier(str(tmp_path), budget_bytes=100)
    cache = sb.ChunkCache(budget_bytes=20, disk=disk)
    cache.put(("m", 1, 0), b"0123456789")
    cache.put(("m", 1, 1), b"abcdefghij")
    freed = cache.trim_to_bytes(10, spill=False)
    assert freed == 10 and cache.stats()["size_bytes"] == 10
    disk.flush()
    assert (tmp_path / "manifest.json").exists() or disk.stats()["entries"] == 0


def test_disk_tier_concurrent_puts_gets_and_clear(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    disk = sb.DiskTier(str(tmp_path), budget_bytes=256)
    errors = []

    def worker(wid: int):
        try:
            for i in range(40):
                key = ("m", 1, (wid * 7 + i) % 24)
                disk.put(key, bytes([65 + (i % 26)]) * 16)
                got = disk.get(key)
                if got is not None:
                    assert len(got) == 16
                if i % 10 == 0:
                    disk.flush()
                if wid == 0 and i == 25:
                    disk.clear()
                _ = disk.stats()
        except Exception as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(worker, range(6)))

    assert not errors, errors
    st = disk.stats()
    assert st["size_bytes"] <= 256
    assert st["size_bytes"] == sum(meta[0] for meta in disk._index.values())
    disk.clear()
    assert disk.stats()["size_bytes"] == 0 and disk.stats()["entries"] == 0


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for fn in fns:
        fn()
        print(f"PASS {fn.__name__}")
    print(f"{len(fns)} core tests passed")
