"""Tests for separate clear actions (cache/prewarm/dl), TG commands, live stats, and update-banner removal."""

import asyncio
import importlib.util
import sys
import tempfile
import types
from datetime import date
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import load_module, load_stream_buffer

ROOT = Path(__file__).resolve().parent.parent


def test_chunk_cache_and_disk_tier_delete_many():
    sb = load_stream_buffer()
    with tempfile.TemporaryDirectory() as tmp:
        disk = sb.DiskTier(tmp, 10 * 1024 * 1024)
        cache = sb.ChunkCache(budget_bytes=2048, disk=disk)
        k1 = (101, 1024, 0)
        k2 = (101, 1024, 1024)
        k3 = (202, 1024, 0)  # unrelated stream chunk — must stay intact
        cache.put(k1, b"A" * 1024)
        cache.put(k2, b"B" * 1024)
        cache.put(k3, b"C" * 1024)  # pushes k1 to disk!
        assert cache.get(k1) == b"A" * 1024
        freed = cache.delete_many([k1, k2])
        assert freed >= 2048, freed
        assert cache.get(k1) is None
        assert cache.get(k2) is None
        assert cache.get(k3) == b"C" * 1024


def test_warm_planner_reset_clears_stats_and_queue():
    pw = load_module("prewarm_reset_test", "Backend/helper/prewarm.py")
    pl = pw.WarmPlanner()
    pol = pw.build_policy({"prewarm_enabled": True})
    today = date(2026, 12, 17)
    pl.offer(pw.WarmItem(1, 10, 100 * pw.MiB, 32.0, "Ep1.mkv"), pol, today)
    pl.offer(pw.WarmItem(1, 11, 100 * pw.MiB, 32.0, "Ep2.mkv"), pol, today)
    it = pl.next()
    pl.complete(it, 32.0)
    assert pl.stats(today) == {"queued": 1, "used_mb_today": 32.0, "warmed_today": 1}

    dropped = pl.reset()
    assert dropped == 1
    assert pl.stats(today) == {"queued": 0, "used_mb_today": 0.0, "warmed_today": 0}


def test_upstream_banner_removed_and_new_bot_commands_present():
    base_html = (ROOT / "Backend/fastapi/templates/base.html").read_text(encoding="utf-8")
    main_py = (ROOT / "Backend/fastapi/main.py").read_text(encoding="utf-8")
    pyro_py = (ROOT / "Backend/helper/pyro.py").read_text(encoding="utf-8")
    settings_html = (ROOT / "Backend/fastapi/templates/settings.html").read_text(encoding="utf-8")

    assert "update-banner" not in base_html
    assert "versionBanner" not in base_html
    assert "version_check_loop" not in main_py
    for cmd in ('"clearcache"', '"clearprewarm"', '"cleardl"'):
        assert f"BotCommand({cmd}" in pyro_py, cmd
    for elem_id in (
        "clear-prewarm-btn",
        "clear-dl-links-btn",
        "library-secret-status",
        "buffer-speed-val",
        "prewarm-today-val",
        "dl-pooled-count",
    ):
        assert f'id="{elem_id}"' in settings_html, elem_id


def test_dl_clear_all_and_bot_commands_in_subprocess():
    import os
    import subprocess

    env = dict(os.environ)
    env["DATABASE"] = "mongodb://127.0.0.1:27017/dbFyvio,mongodb://127.0.0.1:27018/dbFyvio"
    env["API_ID"] = "12345"
    env["API_HASH"] = "test"
    env["BOT_TOKEN"] = "123:abc"
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    script = r'''
import asyncio
from types import SimpleNamespace
import Backend
from Backend import db
from Backend.config import Telegram
from Backend.helper import stream_buffer as sb
from Backend.helper.settings_manager import Settings, SettingsManager
from Backend.pyrofork import bot as botmod
from Backend.pyrofork.plugins import buffer_alerts, dl_link, prewarm_hooks

Telegram.OWNER_ID = 111
SettingsManager._current = Settings({"dl_channel_id": "-1009999999999", "prewarm_enabled": True})

deleted_batches = []
class _FakeBot:
    async def delete_messages(self, chat_id, msg_ids):
        deleted_batches.append((chat_id, list(msg_ids)))

botmod.StreamBot = _FakeBot()

docs = [
    {"_id": "U1", "msg_id": 10, "name": "A.mkv"},
    {"_id": "U2", "msg_id": 11, "name": "B.mkv"},
]
class _FakeColl:
    def __init__(self, rows):
        self.rows = {d["_id"]: dict(d) for d in rows}
    def find(self, q):
        async def _gen():
            for d in list(self.rows.values()):
                yield dict(d)
        return _gen()
    async def delete_one(self, q):
        self.rows.pop(q["_id"], None)

coll = _FakeColl(docs)
dl_link._dedupe_coll = lambda: coll

class _Msg:
    def __init__(self, uid, cmd):
        self.id = 1
        self.from_user = SimpleNamespace(id=uid, first_name="Yan", username="yan")
        self.chat = SimpleNamespace(id=uid)
        self.command = cmd
        self.reply_to_message = None
        self.replies = []
    async def reply_text(self, text, **kw):
        self.replies.append(text)

async def _tok(uid, name=None):
    return "TOK" if uid == 111 else None
dl_link.resolve_token = _tok

# /clearcache
sb.get_cache().put((99, 1024, 0), b"X" * 1024)
mc = _Msg(111, ["clearcache"])
asyncio.run(buffer_alerts.clear_cache_command(None, mc))
assert len(mc.replies) == 1 and "Streaming cache cleared" in mc.replies[0]
assert sb.get_cache().get((99, 1024, 0)) is None

# /clearprewarm
mp = _Msg(111, ["clearprewarm"])
asyncio.run(prewarm_hooks.clear_prewarm_command(None, mp))
assert len(mp.replies) == 1 and "Pre-Warm cleared" in mp.replies[0]

# /cleardl
md = _Msg(111, ["cleardl"])
asyncio.run(dl_link.dl_clear_command(None, md))
assert len(md.replies) == 1 and "DL links cleared" in md.replies[0]
assert coll.rows == {}
assert deleted_batches == [(-1009999999999, [10, 11])]

# Stranger stays silent on all 3
for fn, cmd in (
    (buffer_alerts.clear_cache_command, ["clearcache"]),
    (prewarm_hooks.clear_prewarm_command, ["clearprewarm"]),
    (dl_link.dl_clear_command, ["cleardl"]),
):
    ms = _Msg(999, cmd)
    asyncio.run(fn(None, ms))
    assert ms.replies == []
print("SUBPROCESS CLEAR TESTS OK")
'''
    proc = subprocess.run([sys.executable, "-u", "-c", script], cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    assert "SUBPROCESS CLEAR TESTS OK" in proc.stdout


if __name__ == "__main__":
    test_chunk_cache_and_disk_tier_delete_many()
    test_warm_planner_reset_clears_stats_and_queue()
    test_upstream_banner_removed_and_new_bot_commands_present()
    test_dl_clear_all_and_bot_commands_in_subprocess()
    print("ALL NEW CLEAR TESTS PASSED")
