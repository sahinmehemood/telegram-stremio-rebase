"""Regression tests for TMDB client v1/v2 kwargs & Tailscale Base URL health check."""

import importlib.util
import sys
import types
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import run

ROOT = Path(__file__).resolve().parent.parent


@contextmanager
def loaded_tmdb_mod(tmdb_cls):
    saved = dict(sys.modules)
    try:
        tmdb_pkg = types.ModuleType("themoviedb")
        tmdb_pkg.aioTMDb = tmdb_cls
        backend = types.ModuleType("Backend")
        cfg = types.ModuleType("Backend.config")
        cfg.Telegram = SimpleNamespace(TMDB_API="KEY123")
        helper = types.ModuleType("Backend.helper")
        meta = types.ModuleType("Backend.helper.metadata")
        common = types.ModuleType("Backend.helper.metadata.common")
        for attr in (
            "ALT_TITLE_LOOKUPS", "ALT_TITLES_CACHE", "API_SEMAPHORE",
            "EPISODE_CACHE", "STRONG_MATCH", "TMDB_DETAILS_CACHE",
            "TMDB_SEARCH_CACHE", "TMDB_THRESHOLD", "cached_call",
            "ensure_media_ids", "format_runtime", "format_tmdb_image",
            "logo_from_imdb", "parse_year_range", "score_candidate",
            "score_candidate_aliases",
        ):
            setattr(common, attr, None)
        sm = types.ModuleType("Backend.helper.settings_manager")
        sm.SettingsManager = SimpleNamespace(current=lambda: SimpleNamespace(tmdb_api="KEY123"))
        logger = types.ModuleType("Backend.logger")
        logger.LOGGER = SimpleNamespace(warning=lambda *a, **k: None, info=lambda *a, **k: None, error=lambda *a, **k: None)

        sys.modules.update({
            "themoviedb": tmdb_pkg,
            "Backend": backend,
            "Backend.config": cfg,
            "Backend.helper": helper,
            "Backend.helper.metadata": meta,
            "Backend.helper.metadata.common": common,
            "Backend.helper.settings_manager": sm,
            "Backend.logger": logger,
        })
        spec = importlib.util.spec_from_file_location(
            "tmdb_under_test", ROOT / "Backend/helper/metadata/providers/tmdb.py"
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        yield mod
    finally:
        sys.modules.clear()
        sys.modules.update(saved)


def test_tmdb_client_supports_v2_and_v1_signatures():
    class V2Client:
        def __init__(self, *, api_key=None, language=None, region=None):
            self.api_key = api_key

    with loaded_tmdb_mod(V2Client) as mod:
        c = mod.get_tmdb_client()
        assert c.api_key == "KEY123"

    class V1Client:
        def __init__(self, *, key=None, language=None, region=None):
            self.key = key

    with loaded_tmdb_mod(V1Client) as mod:
        c = mod.get_tmdb_client()
        assert c.key == "KEY123"


def test_health_base_url_tailscale_dns_fallback():
    import asyncio
    saved = dict(sys.modules)
    try:
        calls = []

        class _FakeClient:
            def __init__(self, **kw):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False

            async def get(self, url):
                calls.append(url)
                if ".ts.net" in url:
                    raise OSError("[Errno 7] No address associated with hostname")
                return SimpleNamespace(status_code=200)

        httpx_mod = types.ModuleType("httpx")
        httpx_mod.AsyncClient = _FakeClient
        backend = types.ModuleType("Backend")
        backend.db = SimpleNamespace(dbs={})
        meta = types.ModuleType("Backend.helper.metadata")
        meta.get_tmdb_client = lambda: None
        meta.tmdb_api_key = lambda: ""
        sm = types.ModuleType("Backend.helper.settings_manager")
        sm.SettingsManager = SimpleNamespace(
            current=lambda: SimpleNamespace(base_url="http://telegram-stremio.ancon-pride.ts.net:8000")
        )
        pyrofork = types.ModuleType("Backend.pyrofork")
        bot = types.ModuleType("Backend.pyrofork.bot")
        bot.StreamBot = None
        bot.client_dc_map = {}
        bot.client_failures = {}
        bot.multi_clients = {}
        bot.work_loads = {}

        sys.modules.update({
            "httpx": httpx_mod,
            "Backend": backend,
            "Backend.helper": types.ModuleType("Backend.helper"),
            "Backend.helper.metadata": meta,
            "Backend.helper.settings_manager": sm,
            "Backend.pyrofork": pyrofork,
            "Backend.pyrofork.bot": bot,
        })
        spec = importlib.util.spec_from_file_location("health_under_test", ROOT / "Backend/helper/health.py")
        health = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(health)

        res = asyncio.run(health._check_base_url())
        assert res["status"] == "degraded", res
        assert "127.0.0.1:8000/status" in calls[1], calls
    finally:
        sys.modules.clear()
        sys.modules.update(saved)


if __name__ == "__main__":
    test_tmdb_client_supports_v2_and_v1_signatures()
    test_health_base_url_tailscale_dns_fallback()
    print("PASS health and tmdb")
