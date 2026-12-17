"""Engine end-to-end tests: BufferedByteStreamer against fake sessions."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import (FakeClient, FakeFileId, collect, load_buffered_streamer,
                     load_stream_buffer, run, settle)

sb = load_stream_buffer()
bs, stubs = load_buffered_streamer(sb)

CHUNK = 1024
DATA = bytes((i * 7) % 256 for i in range(10 * CHUNK))


def fresh():
    """Isolate tests: default policy and an empty shared chunk cache."""
    sb.refresh_policy(None)
    sb.get_cache().clear()


def make_streamer(clients):
    """clients: list of FakeClient; first is primary, rest become the pool."""
    primary = clients[0]
    streamer = bs.BufferedByteStreamer(primary, 0)
    extras = []
    for idx, client in enumerate(clients[1:], start=1):
        s = bs.BufferedByteStreamer(client, idx)
        fid = FakeFileId()
        client.known_file_id = fid
        extras.append((idx, s, fid))
    return streamer, extras


async def stream(streamer, extras, data_len_chunks=10, file_id=None, **kw):
    file_id = file_id or FakeFileId()
    gen = await streamer.prefetch_stream(
        file_id, 0, 0, 0, CHUNK, data_len_chunks, CHUNK,
        prefetch=4, parallelism=2, stream_id=kw.pop("stream_id", "test-stream"),
        extra_clients=extras, **kw,
    )
    return await collect(gen)


def entry(stream_id="test-stream"):
    return stubs["custom_dl"].ACTIVE_STREAMS[stream_id]


def test_in_order_delivery_across_clients():
    async def main():
        fresh()
        clients = [FakeClient(DATA), FakeClient(DATA)]
        streamer, extras = make_streamer(clients)
        out = await stream(streamer, extras)
        await settle()
        assert out == DATA, "bytes must be exact and in order"
        assert entry()["status"] == "finished"
        assert entry()["total_bytes"] == len(DATA)
        assert entry()["buffered"] is True
        total_calls = sum(c.session.calls for c in clients)
        assert total_calls == 10, total_calls
    run(main())


def test_part_cuts_single_part():
    async def main():
        fresh()
        clients = [FakeClient(DATA)]
        streamer, extras = make_streamer(clients)
        file_id = FakeFileId()
        gen = await streamer.prefetch_stream(
            file_id, 0, 0, 100, 900, 1, CHUNK, prefetch=1, parallelism=1,
            stream_id="cuts",
        )
        out = await collect(gen)
        await settle()
        assert out == DATA[:CHUNK][100:900]
    run(main())


def test_cache_serves_second_stream_without_telegram():
    async def main():
        fresh()
        clients = [FakeClient(DATA), FakeClient(DATA)]
        streamer, extras = make_streamer(clients)
        out1 = await stream(streamer, extras, stream_id="first")
        calls_after_first = sum(c.session.calls for c in clients)
        out2 = await stream(streamer, extras, stream_id="second")
        calls_after_second = sum(c.session.calls for c in clients)
        await settle()
        assert out1 == out2 == DATA
        assert calls_after_first == 10
        assert calls_after_second == 10, "second stream must be all cache hits"
    run(main())


def test_eof_when_file_shorter_than_part_count():
    async def main():
        fresh()
        short = DATA[:3 * CHUNK]
        clients = [FakeClient(short)]
        streamer, extras = make_streamer(clients)
        out = await stream(streamer, extras, data_len_chunks=5, stream_id="eof")
        await settle()
        assert out == short
        assert entry("eof")["status"] == "finished"
    run(main())


def test_failed_chunk_is_error_never_fake_eof():
    async def main():
        fresh()
        clients = [FakeClient(DATA, {"fail_always": True})]
        streamer, extras = make_streamer(clients)
        out = await stream(streamer, extras, stream_id="fail")
        await settle()
        assert out == b""
        assert entry("fail")["status"] == "error", entry("fail")["status"]
        assert sb.snapshot()["metrics"]["streams_failed"] >= 1
    run(main())


def test_flooded_client_is_shed_and_stream_completes():
    async def main():
        fresh()
        clients = [FakeClient(DATA, {"flood_always": True}), FakeClient(DATA)]
        streamer, extras = make_streamer(clients)
        out = await stream(streamer, extras, stream_id="flood")
        await settle()
        assert out == DATA
        e = entry("flood")
        assert e["status"] == "finished"
        assert 0 in e["buffer_shed"], e["buffer_shed"]
        assert e["buffer_floods"] >= 1
    run(main())


def test_small_flood_wait_is_honoured_then_recovers():
    async def main():
        fresh()
        clients = [FakeClient(DATA, {"flood_once": True})]
        streamer, extras = make_streamer(clients)
        out = await stream(streamer, extras, data_len_chunks=3, stream_id="floodonce")
        await settle()
        assert out == DATA[:3 * CHUNK]
        assert entry("floodonce")["status"] == "finished"
    run(main())


def test_per_client_cap_is_strict():
    async def main():
        # custom policy: window of 8 but only 2 concurrent fetches allowed
        # on the single client — the cap must never be exceeded (I5)
        sb.refresh_policy({"buffer_profile": "custom", "buffer_workers": 8,
                           "per_client_cap": 2, "buffer_readahead_mb": 16,
                           "buffer_cache_mb": 48})
        sb.get_cache().clear()
        clients = [FakeClient(DATA, {"delay": 0.05})]
        streamer, extras = make_streamer(clients)
        out = await stream(streamer, extras, stream_id="cap")
        await settle()
        assert out == DATA
        assert clients[0].session.max_concurrent <= 2, clients[0].session.max_concurrent
        assert entry("cap")["status"] == "finished"
    run(main())


def test_flood_wait_releases_client_slot():
    async def main():
        # cap of 1 on a single client: chunk 0 floods and must sleep
        # WITHOUT holding the only slot — chunks 1 and 2 are served
        # before chunk 0's retry (Wave 2 flood-slot fix).
        sb.refresh_policy({"buffer_profile": "custom", "buffer_workers": 4,
                           "per_client_cap": 1, "buffer_readahead_mb": 16,
                           "buffer_cache_mb": 48, "buffer_disk_cache_mb": 0})
        sb.get_cache().clear()
        client = FakeClient(DATA, {"flood_once": True})
        ok_offsets = []
        orig_send = client.session.send

        async def recording_send(request):
            r = await orig_send(request)
            ok_offsets.append(request.offset)
            return r

        client.session.send = recording_send
        streamer, extras = make_streamer([client])
        out = await stream(streamer, extras, data_len_chunks=3, stream_id="slot")
        await settle()
        assert out == DATA[:3 * CHUNK]
        assert ok_offsets == [CHUNK, 2 * CHUNK, 0], ok_offsets
        assert entry("slot")["status"] == "finished"
    run(main())


def test_disabled_policy_delegates_to_upstream():
    async def main():
        sb.refresh_policy({"buffer_enabled": False})
        clients = [FakeClient(DATA)]
        streamer, extras = make_streamer(clients)
        gen = await streamer.prefetch_stream(
            FakeFileId(), 0, 0, 0, CHUNK, 10, CHUNK, prefetch=4, parallelism=2,
            stream_id="off", extra_clients=extras,
        )
        out = await collect(gen)
        await settle()
        assert out == b"upstream"  # the fake upstream generator ran
        assert len(streamer.upstream_calls) == 1
        fresh()
    run(main())


def test_slow_head_chunk_does_not_pile_up_beyond_readahead():
    import asyncio

    async def main():
        sb.refresh_policy({"buffer_profile": "custom", "buffer_workers": 4,
                           "buffer_readahead_mb": 2, "buffer_cache_mb": 0,
                           "buffer_disk_cache_mb": 0})
        sb.get_cache().clear()
        sb.get_cooldowns().clear()
        client = FakeClient(DATA)
        orig_send = client.session.send
        seen_offsets = []
        head_gate = asyncio.Event()

        async def gated_send(request):
            seen_offsets.append(request.offset)
            if request.offset == 0:
                await head_gate.wait()
            return await orig_send(request)

        client.session.send = gated_send
        streamer, extras = make_streamer([client])
        gen = await streamer.prefetch_stream(
            FakeFileId(), 0, 0, 0, CHUNK, 10, CHUNK,
            prefetch=2, parallelism=1, stream_id="bounded",
        )
        # Let producer schedule while head is blocked
        await asyncio.sleep(0.08)
        # With readahead_chunks=2 (2 * 1024 = 2048), at most 2 chunks may be scheduled/buffered
        assert len(seen_offsets) <= 2, seen_offsets
        head_gate.set()
        out = await collect(gen)
        await settle()
        assert out == DATA
        fresh()
    run(main())


def test_global_cooldown_skips_flooded_client_on_next_stream():
    async def main():
        fresh()
        sb.get_cooldowns().clear()
        c0 = FakeClient(DATA)
        c1 = FakeClient(DATA)
        # Simulate c0 having hit a global FloodWait
        sb.get_cooldowns().note_flood(0, 30.0)
        streamer, extras = make_streamer([c0, c1])
        out = await stream(streamer, extras, data_len_chunks=4, stream_id="cool")
        await settle()
        assert out == DATA[:4 * CHUNK]
        # c1 should have served all chunks while c0 was cooling down
        assert c1.session.calls == 4 and c0.session.calls == 0
        sb.get_cooldowns().clear()
    run(main())


def test_flood_wait_hands_off_to_ready_bot_without_sleeping():
    import time

    async def main():
        fresh()
        sb.get_cooldowns().clear()
        c0 = FakeClient(DATA)
        c1 = FakeClient(DATA)
        orig_send = c0.session.send
        flooded = {"done": False}

        async def flood_30_once(request):
            if not flooded["done"]:
                flooded["done"] = True
                raise RuntimeError("FLOOD_WAIT_30: wait of 30 seconds required")
            return await orig_send(request)

        c0.session.send = flood_30_once
        streamer, extras = make_streamer([c0, c1])
        fid = FakeFileId()
        fid.dc_id = 9  # fresh DC so prior test DcSpeedTable samples don't bias c1 over c0
        started = time.monotonic()
        out = await stream(streamer, extras, data_len_chunks=4, file_id=fid, stream_id="handoff")
        elapsed = time.monotonic() - started
        await settle()
        assert out == DATA[:4 * CHUNK]
        assert flooded["done"] is True
        assert elapsed < 1.0, f"should hand off immediately instead of sleeping 30s (took {elapsed:.2f}s)"
        assert sb.get_cooldowns().is_cooling(0) is True
        sb.get_cooldowns().clear()
    run(main())


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for fn in fns:
        fn()
        print(f"PASS {fn.__name__}")
    print(f"{len(fns)} streamer tests passed")
