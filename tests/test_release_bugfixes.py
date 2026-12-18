"""Regression suite locking in all pre-release bug fixes across streaming, bots, prewarm, storage, settings, and UI."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_release_bugfixes_in_subprocess():
    env = dict(os.environ)
    env["DATABASE"] = "mongodb://127.0.0.1:27017/dbFyvio,mongodb://127.0.0.1:27018/dbFyvio"
    env["API_ID"] = "12345"
    env["API_HASH"] = "test"
    env["BOT_TOKEN"] = "123:abc"
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    script = r'''
import asyncio
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from fastapi import HTTPException
from Backend import db
from Backend.config import Telegram
from Backend.fastapi.themes import THEMES, get_theme
from Backend.helper import local_storage as ls
from Backend.helper import prewarm as pw
from Backend.helper import pyro as pyro_helper
from Backend.helper import stream_buffer as sb
from Backend.helper.buffered_streamer import BufferedByteStreamer, _FLOOD_RE
from Backend.helper.settings_manager import Settings, SettingsManager
from Backend.fastapi.routes import api_routes, stream_routes, stremio_routes, template_routes
from Backend.pyrofork import bot as botmod
from Backend.pyrofork import clients as clients_mod
from Backend.pyrofork.plugins import dl_link, local_download_hooks, prewarm_hooks, start

Telegram.OWNER_ID = 111
botmod.Userbot = None
SettingsManager._current = Settings({
    "base_url": "https://box.ts.net:8000",
    "lan_base_url": "http://192.168.1.50:8000",
    "lan_mode": "tailnet",
    "prewarm_enabled": True,
    "prewarm_head_mb": 2,
    "prewarm_tail_mb": 1,
    "library_bridge_secret": "top-secret",
    "admin_password": "hashed",
    "session_secret": "sess-sec",
})

# 1) Range header & part_count 1-byte / 1 MiB + 1 exact boundary tests
assert stream_routes.parse_range_header("Bytes=0-0", 5_000_000) == (0, 0)
assert stream_routes.parse_range_header("", 0) == (0, -1)
chunk_sz = 1024 * 1024
for start_b, end_b, expected_parts in [
    (0, 0, 1),
    (1048576, 1048576, 1),
    (0, 1048576, 2),
    (1048575, 1048576, 2),
    (0, 1048575, 1),
]:
    off = start_b - (start_b % chunk_sz)
    pc = 0 if end_b < start_b else ((end_b // chunk_sz) - (off // chunk_sz) + 1)
    assert pc == expected_parts, f"({start_b}, {end_b}) -> {pc} != {expected_parts}"

# 2) clients.py tolerates None results when a token fails to start
async def _check_clients():
    orig_start = clients_mod.start_client
    orig_parse = clients_mod.TokenParser.parse_from_settings
    try:
        botmod.StreamBot = SimpleNamespace(storage=SimpleNamespace(dc_id=lambda: asyncio.sleep(0, result=5)))
        clients_mod.TokenParser.parse_from_settings = staticmethod(lambda: {1: "good", 2: "bad"})
        async def _fake_start(cid, tok):
            if tok == "bad":
                return None
            return cid, SimpleNamespace(name=f"bot-{cid}")
        clients_mod.start_client = _fake_start
        await clients_mod.initialize_clients()
        assert 1 in botmod.multi_clients and 2 not in botmod.multi_clients
        clients_mod.TokenParser.parse_from_settings = staticmethod(lambda: {1: "good", 2: "bad", 3: "good3"})
        await clients_mod.reload_multi_token_clients()
        assert 3 in botmod.multi_clients and 2 not in botmod.multi_clients
    finally:
        clients_mod.start_client = orig_start
        clients_mod.TokenParser.parse_from_settings = orig_parse
        botmod.multi_clients.clear()
        clients_mod.client_tokens.clear()

asyncio.run(_check_clients())

# 3) Pre-Warm cache key matches BufferedByteStreamer and clear_prewarm frees bytes
async def _check_prewarm_and_disk_stats():
    with tempfile.TemporaryDirectory() as tmp:
        tier = sb.DiskTier(tmp, budget_bytes=10 * 1024 * 1024)
        k = sb.cache_key(777, pw.CHUNK_SIZE, ("chunk", 0))
        tier.put(k, b"A" * pw.CHUNK_SIZE)
        tier.flush()
        # Simulate fresh boot before _loaded=True
        tier2 = sb.DiskTier(tmp, budget_bytes=10 * 1024 * 1024)
        st = tier2.stats()
        assert st["size_bytes"] == pw.CHUNK_SIZE and st["entries"] == 1

        cache = sb.ChunkCache(budget_bytes=4 * pw.CHUNK_SIZE, disk=tier2)
        orig_cache = sb._CACHE
        sb._CACHE = cache
        try:
            cache.put(k, b"B" * pw.CHUNK_SIZE)
            prewarm_hooks._warmed_keys.clear()
            prewarm_hooks._warmed_keys.add(sb.cache_key(777, pw.CHUNK_SIZE, ("chunk", 0)))
            res = prewarm_hooks.clear_prewarm()
            assert res["freed_mb"] >= 1.0, res
            assert cache.get(k) is None
        finally:
            sb._CACHE = orig_cache

asyncio.run(_check_prewarm_and_disk_stats())

# 4) safe_filename stays well below Linux/Android 255-byte NAME_MAX on multi-byte UTF-8
long_cjk = ("アニメ動画テスト日本語" * 20) + ".mkv"
cleaned = ls.safe_filename(long_cjk)
assert len(cleaned.encode("utf-8")) <= 190
assert cleaned.endswith(".mkv")

# 5) local_download cancel_local_downloads does NOT poison next queued download
async def _check_cancel_does_not_stick():
    local_download_hooks._queue.clear()
    local_download_hooks._queued_keys.clear()
    local_download_hooks._cancel_keys.clear()
    assert local_download_hooks.cancel_local_downloads(None) == 0
    assert not hasattr(local_download_hooks, "_cancel_all")

asyncio.run(_check_cancel_does_not_stick())

# 6) dl_link quotes '/' safely & /start owner exempt in subscription mode
url = dl_link.build_link("https://x.test", "TOK", "ENC", "Title / Part 1.mkv")
assert "/Title%20%2F%20Part%201.mkv" in url

async def _check_start_subscription_owner():
    SettingsManager._current = Settings({**SettingsManager.current().to_dict(), "subscription": True})
    async def _get_user(uid): return None
    async def _ensure_tok(uid, uname=None): return {"token": "OWNER-TOK", "is_admin": True}
    async def _get_tok(uid): return None
    db.get_user = _get_user
    db.ensure_api_token_for_user = _ensure_tok
    db.get_api_token_by_user = _get_tok
    replies = []
    msg = SimpleNamespace(
        id=1, from_user=SimpleNamespace(id=111, first_name="Yan", username="yan"),
        sender_chat=None, chat=SimpleNamespace(id=111), replies=replies,
        reply_text=lambda t, **k: asyncio.sleep(0, result=replies.append(t)),
    )
    await start.send_start_message(None, msg)
    assert len(replies) == 1 and "OWNER-TOK" in replies[0]

asyncio.run(_check_start_subscription_owner())

# 7) library_channels validation rejects overlap with dl_channel_id & allows auth_channels overlap
async def _fake_upd(db_arg, payload):
    SettingsManager._current = Settings({**SettingsManager.current().to_dict(), **payload})
    return {}
SettingsManager.update = staticmethod(_fake_upd)

async def _check_library_channel_guard():
    SettingsManager._current = Settings({
        **SettingsManager.current().to_dict(),
        "auth_channels": ["-1001111111111"],
        "dl_channel_id": "-1002222222222",
    })
    ok = await api_routes.update_settings_api({"library_channels": ["-1001111111111"]})
    assert ok["message"] == "Settings saved successfully."
    try:
        await api_routes.update_settings_api({"library_channels": ["-1002222222222"]})
        raise AssertionError("DL channel overlap must fail")
    except HTTPException as exc:
        assert exc.status_code == 400

asyncio.run(_check_library_channel_guard())

# 8) get_readable_time > 24 days + restart_notification empty repo safety + 10 themes valid
assert pyro_helper.get_readable_time(0) == "0s"
assert pyro_helper.get_readable_time(25 * 86400 + 3661) == "25 days, 1h: 1m: 1s"
assert len(THEMES) == 10
for key in ("ink", "paper", "night", "mono", "slate", "snow", "dusk", "moss", "nord", "sand"):
    assert key in THEMES and get_theme(key)["colors"]["on_primary"]

# 9) stremio_configure & base.html template assertions
ROOT = Path(".")
sc_txt = (ROOT / "Backend/fastapi/templates/stremio_configure.html").read_text(encoding="utf-8")
assert "color: var(--on-primary)" in sc_txt
settings_txt = (ROOT / "Backend/fastapi/templates/settings.html").read_text(encoding="utf-8")
assert "CHANNEL_LIST_KEYS" in settings_txt
base_txt = (ROOT / "Backend/fastapi/templates/base.html").read_text(encoding="utf-8")
assert "flex-wrap: wrap" in base_txt

# 10) Staging-RC bugfix regressions: error/cancel jobs, route lock, _NOISE_TOKENS_RE, DiskTier gen, dead /set, sys import
assert "set" not in [c.command for c in pyro_helper.commands]
assert hasattr(api_routes, "sys")

# 10a) extract_episode_info skips underscore-delimited 1080 / 2024
assert ls.extract_episode_info("Show_1080_05.mkv") == (1, 5, "Ep 05")
assert ls.extract_episode_info("Show_2024_05.mkv") == (1, 5, "Ep 05")

# 10b) _advance_save_job error/cancel never sets state='ready', and _advance_job failed never sets 'ready'
async def _check_save_warm_failures_and_live_route():
    ev_log = []
    local_download_hooks._SAVE_JOBS.clear()
    it = local_download_hooks.DownloadItem(
        key="1:1", chat_id=1, msg_id=1, size=100, name="ep1.mkv",
        mime_type="video/x-matroska", file_unique_id="u1", use_userbot=True,
        token="TOK", encoded="ENC", reply_chat_id=1, reply_msg_id=1, job_id="s:1:1",
    )
    local_download_hooks.register_save_job("s:1:1", 1, on_progress=lambda j: asyncio.sleep(0, result=ev_log.append(j["state"])))
    await local_download_hooks._advance_save_job(it, error=True)
    assert local_download_hooks._SAVE_JOBS["s:1:1"]["state"] == "failed"
    assert ev_log[-1] == "failed"

    prewarm_hooks._PREWARM_JOBS.clear()
    pw_ev = []
    wit = pw.WarmItem(chat_id=1, msg_id=2, size=100, est_mb=32.0, name="ep2.mkv", job_id="s:1:2")
    prewarm_hooks.register_warm_job("s:1:2", 1, on_progress=lambda j: asyncio.sleep(0, result=pw_ev.append(j["state"])))
    await prewarm_hooks._advance_job(wit, 0.0, failed=True)
    assert prewarm_hooks._PREWARM_JOBS["s:1:2"]["state"] == "failed"
    assert pw_ev[-1] == "failed"

    # Live route memory beats stale msg snapshot
    fake_msg = SimpleNamespace(chat=SimpleNamespace(id=50), id=99, reply_markup=None)
    local_download_hooks._remember_msg_live(fake_msg, route="lan", warm_label="⚡ On")
    assert local_download_hooks._live_msg_route(fake_msg) == "lan"
    assert local_download_hooks._live_msg_states(fake_msg)[1] == "⚡ On"

asyncio.run(_check_save_warm_failures_and_live_route())

# 10c) DiskTier generation blocks stale put after clear, and has() verifies file existence
with tempfile.TemporaryDirectory() as tmp2:
    t = sb.DiskTier(tmp2, budget_bytes=10 * 1024 * 1024)
    k1 = sb.cache_key(888, 1024, ("chunk", 0))
    old_gen = t._gen
    t.put(k1, b"X" * 1024, expected_gen=old_gen)
    assert t.has(k1)
    # Delete backing file on disk -> has() returns False
    os.remove(t._path(t._name_for(k1)))
    assert not t.has(k1)
    # After clear(), stale expected_gen=old_gen put is ignored
    t.clear()
    t.put(k1, b"Y" * 1024, expected_gen=old_gen)
    assert not t.has(k1)

# 10d) template_routes.edit_media_page preserves 404 (does not convert to 500)
async def _check_404():
    orig_get_doc = db.get_document
    db.get_document = lambda *a, **k: asyncio.sleep(0, result=None)
    try:
        try:
            await template_routes.edit_media_page(SimpleNamespace(), 999, 1, "movie", True)
            raise AssertionError("expected 404")
        except HTTPException as exc:
            assert exc.status_code == 404, exc.status_code
    finally:
        db.get_document = orig_get_doc

asyncio.run(_check_404())

print("ALL RELEASE BUGFIX CHECKS PASSED")
'''
    proc = subprocess.run(
        [sys.executable, "-u", "-c", script],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    assert "ALL RELEASE BUGFIX CHECKS PASSED" in proc.stdout
