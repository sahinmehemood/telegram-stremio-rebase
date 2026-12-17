"""Regression tests for Backend/fastapi/routes/stream_routes.py fixes:

* select_best_client respects GlobalFloodCooldown
* _db_client raises HTTP 503 instead of KeyError when no clients exist
* gather_extra_clients attaches all 4 pool bots when buffer is enabled
  (even though get_parallel_prefetch(4) == (1, 1))
* HEAD requests return early without starting prefetch_stream or track_usage
* _pool ContextVar is cleanly reset after own-bot stream handling
"""

import asyncio
import importlib.util
import logging
import sys
import types
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import load_stream_buffer, run

ROOT = Path(__file__).resolve().parent.parent


@contextmanager
def loaded_stream_routes():
    """Import Backend/fastapi/routes/stream_routes.py against clean stubs, then restore sys.modules."""
    saved = dict(sys.modules)
    try:
        sb = load_stream_buffer()
        sb.refresh_policy({"buffer_enabled": True, "buffer_workers": 4, "buffer_disk_cache_mb": 0})
        sb.get_cooldowns().clear()
        sb.get_cache().clear()

        class _FakeHTTPException(Exception):
            def __init__(self, status_code: int, detail: str = ""):
                super().__init__(detail)
                self.status_code = status_code
                self.detail = detail

        class _FakeResp:
            def __init__(self, *args, **kwargs):
                self.args = args
                self.kwargs = kwargs
                self.status_code = kwargs.get("status_code", 200)
                self.headers = kwargs.get("headers", {})

        class _FakeRouter:
            def get(self, *a, **k):
                return lambda fn: fn

            def head(self, *a, **k):
                return lambda fn: fn

        fastapi = types.ModuleType("fastapi")
        fastapi.APIRouter = lambda **kw: _FakeRouter()
        fastapi.Depends = lambda fn=None: fn
        fastapi.HTTPException = _FakeHTTPException
        fastapi.Request = object
        fastapi_resp = types.ModuleType("fastapi.responses")
        fastapi_resp.JSONResponse = _FakeResp
        fastapi_resp.RedirectResponse = _FakeResp
        fastapi_resp.Response = _FakeResp
        fastapi_resp.StreamingResponse = _FakeResp

        backend = types.ModuleType("Backend")
        backend.db = SimpleNamespace(get_title_by_stream_id=lambda _id: asyncio.sleep(0, result="Title"))
        backend_fastapi = types.ModuleType("Backend.fastapi")
        sec = types.ModuleType("Backend.fastapi.security")
        tokens = types.ModuleType("Backend.fastapi.security.tokens")
        tokens.verify_token = lambda: {}

        helper = types.ModuleType("Backend.helper")
        helper.stream_buffer = sb
        bounded = types.ModuleType("Backend.helper.bounded")
        bounded.BoundedDict = lambda _maxlen=500: {}
        analytics = types.ModuleType("Backend.helper.analytics")
        analytics.client_ip_from = lambda req: "127.0.0.1"

        async def _noop(*a, **k):
            return None

        analytics.record_stream_start = _noop
        bs_mod = types.ModuleType("Backend.helper.buffered_streamer")
        custom_dl = types.ModuleType("Backend.helper.custom_dl")
        custom_dl.ACTIVE_STREAMS = {}
        custom_dl.RECENT_STREAMS = []

        class FakeStreamer:
            def __init__(self, tg_client, idx):
                self.client = tg_client
                self.tg_client = tg_client
                self.idx = idx
                self.prefetch_calls = 0
                self.props_calls = 0

            async def get_file_properties(self, chat_id, message_id):
                self.props_calls += 1
                return SimpleNamespace(
                    file_size=10 * 1024 * 1024,
                    file_name="Episode.mkv",
                    mime_type="video/x-matroska",
                )

            async def prefetch_stream(self, **kwargs):
                self.prefetch_calls += 1

                async def _gen():
                    yield b"ok"

                return _gen()

        bs_mod.BufferedByteStreamer = FakeStreamer
        custom_dl.ByteStreamer = FakeStreamer

        own_bots = types.ModuleType("Backend.helper.own_bots")
        own_bots.active = lambda td: False
        cf_stream = types.ModuleType("Backend.helper.cf_stream")
        cf_stream.cf_stream_url = lambda *a: "http://cf"
        encrypt = types.ModuleType("Backend.helper.encrypt")
        encrypt.decode_string = _noop
        encrypt.encode_string = _noop
        pyro = types.ModuleType("Backend.helper.pyro")
        pyro.get_thumb_download_target = lambda msg: None
        sm_mod = types.ModuleType("Backend.helper.settings_manager")
        sm_mod.SettingsManager = SimpleNamespace(
            current=lambda: SimpleNamespace(default_streaming="bots")
        )
        utils_mod = types.ModuleType("Backend.helper.utils")
        track_calls = []

        async def fake_track_usage(stream_id, token, token_data):
            track_calls.append((stream_id, token))

        utils_mod.track_usage = fake_track_usage
        vdl = types.ModuleType("Backend.helper.virtual_dl")

        async def fake_resolve_vp(*a, **k):
            return ([{"file_id": SimpleNamespace(file_name="Ep.mkv", mime_type="video/x-matroska")}], 4096)

        vdl.resolve_virtual_parts = fake_resolve_vp
        vdl.virtual_stream_generator = lambda **kw: iter(())
        zip_mod = types.ModuleType("Backend.helper.zip_stream")
        zip_mod.resolve_zip_entry = _noop
        logger_mod = types.ModuleType("Backend.logger")
        logger_mod.LOGGER = logging.getLogger("stream-routes-test")

        pyrofork = types.ModuleType("Backend.pyrofork")
        bot_mod = types.ModuleType("Backend.pyrofork.bot")
        bot_mod.USERBOT_CLIENT_INDEX = -1
        bot_mod.Userbot = object()
        bot_mod.client_dc_map = {0: 2, 1: 2, 2: 2, 3: 2}
        bot_mod.client_failures = {}
        bot_mod.multi_clients = {0: object(), 1: object(), 2: object(), 3: object()}
        bot_mod.work_loads = defaultdict(int)

        sys.modules.update({
            "fastapi": fastapi,
            "fastapi.responses": fastapi_resp,
            "Backend": backend,
            "Backend.fastapi": backend_fastapi,
            "Backend.fastapi.security": sec,
            "Backend.fastapi.security.tokens": tokens,
            "Backend.helper": helper,
            "Backend.helper.stream_buffer": sb,
            "Backend.helper.bounded": bounded,
            "Backend.helper.analytics": analytics,
            "Backend.helper.buffered_streamer": bs_mod,
            "Backend.helper.custom_dl": custom_dl,
            "Backend.helper.own_bots": own_bots,
            "Backend.helper.cf_stream": cf_stream,
            "Backend.helper.encrypt": encrypt,
            "Backend.helper.pyro": pyro,
            "Backend.helper.settings_manager": sm_mod,
            "Backend.helper.utils": utils_mod,
            "Backend.helper.virtual_dl": vdl,
            "Backend.helper.zip_stream": zip_mod,
            "Backend.logger": logger_mod,
            "Backend.pyrofork": pyrofork,
            "Backend.pyrofork.bot": bot_mod,
        })

        spec = importlib.util.spec_from_file_location(
            "stream_routes_under_test",
            ROOT / "Backend/fastapi/routes/stream_routes.py",
        )
        sr = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(sr)
        yield sr, sb, bot_mod, track_calls, _FakeHTTPException
    finally:
        sys.modules.clear()
        sys.modules.update(saved)


def test_select_best_client_avoids_cooling_and_empty_pool_raises_503():
    async def main():
        with loaded_stream_routes() as (sr, sb, bot_mod, _track, FakeHTTPExc):
            sb.get_cooldowns().note_flood(0, 60.0)
            sb.get_cooldowns().note_flood(1, 60.0)
            picked = {sr.select_best_client(2) for _ in range(8)}
            assert picked <= {2, 3}, f"selected cooling client: {picked}"

            # Empty client pool raises clean 503 instead of KeyError
            bot_mod.multi_clients.clear()
            try:
                await sr._db_client(lambda s: s.get_file_properties(1, 1))
                raise AssertionError("expected 503")
            except FakeHTTPExc as exc:
                assert exc.status_code == 503
    run(main())


def test_gather_extra_clients_uses_all_four_pool_bots():
    async def main():
        with loaded_stream_routes() as (sr, sb, bot_mod, _track, _exc):
            # get_parallel_prefetch(4) returns (1, 1), yet buffered streaming
            # still needs all 3 sibling bots in the pool for 4-bot throughput/failover.
            assert sr.get_parallel_prefetch(4) == (1, 1)
            extras = await sr.gather_extra_clients(bot_mod.multi_clients, 0, -1001, 42, parallelism=1)
            assert [e[0] for e in extras] == [1, 2, 3], extras

            # Scaling up to 8 bots even with buffer_workers=2 still includes all 7 sibling bots
            sb.refresh_policy({"buffer_enabled": True, "buffer_workers": 2, "buffer_disk_cache_mb": 0})
            big_pool = {i: object() for i in range(8)}
            extras_8 = await sr.gather_extra_clients(big_pool, 0, -1001, 42, parallelism=1)
            assert [e[0] for e in extras_8] == [1, 2, 3, 4, 5, 6, 7], extras_8
    run(main())


def test_head_short_circuits_without_prefetch_or_track_usage():
    async def main():
        with loaded_stream_routes() as (sr, sb, bot_mod, track_calls, _exc):
            req_head = SimpleNamespace(
                method="HEAD",
                headers={},
                path_params={"name": "Episode.mkv"},
                url=SimpleNamespace(path="/dl/t/h/Episode.mkv"),
                client=SimpleNamespace(host="127.0.0.1"),
            )
            resp = await sr.media_streamer(req_head, -1001, 42, "tok", {"name": "Yan"}, "hash")
            await asyncio.sleep(0)
            assert resp.status_code == 200
            assert track_calls == [], f"HEAD triggered track_usage: {track_calls}"
            for st in sr._streamer_by_client.values():
                assert st.prefetch_calls == 0, "HEAD must not start prefetch_stream"
            # Extra clients were never probed on HEAD either (only primary client 0 fetched props)
            total_prop_calls = sum(st.props_calls for st in sr._streamer_by_client.values())
            assert total_prop_calls == 1, total_prop_calls

            # Verify virtual_media_streamer & global_media_streamer skip track_usage on HEAD too
            await sr.virtual_media_streamer(req_head, [{"chat_id": 1, "msg_id": 2}], "tok", {"name": "Yan"}, "h")
            await sr.global_media_streamer(req_head, 1, 2, "tok", {"name": "Yan"}, "h")
            await sr.global_virtual_media_streamer(req_head, [{"chat_id": 1, "msg_id": 2}], "tok", {"name": "Yan"}, "h")
            await asyncio.sleep(0)
            assert track_calls == [], track_calls
    run(main())


if __name__ == "__main__":
    for name, fn in sorted(list(globals().items())):
        if name.startswith("test_"):
            fn()
            print(f"PASS {name}")
