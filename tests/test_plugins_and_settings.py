"""Tests for manual /prewarm hooks, buffer_alerts, /start approver_ids,
backup secret exclusion, and Settings API validation."""

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent.parent


def test_plugins_and_settings_in_clean_subprocess():
    env = dict(os.environ)
    env["DATABASE"] = (
        "mongodb://127.0.0.1:27017/dbFyvio,"
        "mongodb://127.0.0.1:27018/dbFyvio"
    )
    env["API_ID"] = "12345"
    env["API_HASH"] = "test"
    env["BOT_TOKEN"] = "123:abc"
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    script = r'''
import asyncio
from types import SimpleNamespace
from fastapi import HTTPException

import Backend
from Backend import db
from Backend.config import Telegram
from Backend.helper import backup, stream_buffer as sb
from Backend.helper.settings_manager import Settings, SettingsManager
from Backend.fastapi.routes import api_routes
from Backend.pyrofork import bot as botmod
from Backend.pyrofork.plugins import buffer_alerts, dl_link, prewarm_hooks, start

Telegram.OWNER_ID = 111

# 1) backup.export_config excludes all secrets (incl. library_bridge_secret)
class _FakeColl:
    def __init__(self, rows=None):
        self.rows = rows or []
    def find(self, q):
        rows = self.rows
        class _Cur:
            async def to_list(self, _):
                return list(rows)
        return _Cur()

db.dbs = {"tracking": {
    "custom_catalogs": _FakeColl([]),
    "sub_plans": _FakeColl([]),
    "api_tokens": _FakeColl([]),
}}
SettingsManager._current = Settings({
    "admin_password": "hashed-pw",
    "session_secret": "sess-sec",
    "library_bridge_secret": "bridge-sec",
    "approver_ids": [222],
    "prewarm_enabled": True,
    "prewarm_head_mb": 24,
    "prewarm_tail_mb": 8,
})

exported = asyncio.run(backup.export_config())
assert "admin_password" not in exported["settings"]
assert "session_secret" not in exported["settings"]
assert "library_bridge_secret" not in exported["settings"]

# 2) buffer_alerts formatting & toggle gating
sent = []
class _FakeBot:
    async def send_message(self, chat_id, text, parse_mode=None):
        sent.append((chat_id, text))
botmod.StreamBot = _FakeBot()

asyncio.run(buffer_alerts.send_flood_alert({"kind": "flood", "client_index": 0, "wait_s": 12, "title": "A<B>"}))
assert sent == []  # disabled by default

SettingsManager._current = Settings({**SettingsManager.current().to_dict(), "flood_alert_enabled": True})
asyncio.run(buffer_alerts.send_flood_alert({"kind": "flood", "client_index": 0, "wait_s": 12, "title": "A<B>"}))
assert len(sent) == 1 and "A&lt;B&gt;" in sent[0][1]
summary = buffer_alerts.format_flood_alert({"kind": "flood_summary", "count": 3, "max_wait_s": 40, "clients": [0, -1]})
assert "Bot 1, Userbot" in summary

# 3) /start allows OWNER_ID and approver_ids in owner-only mode, silences strangers
async def _add_api_token(name, user_id=None, **kw):
    return {"token": f"TOK-{user_id}"}
db.add_api_token = _add_api_token

class _FakeMsg:
    def __init__(self, uid, command=None, reply_to=None):
        self.id = 10
        self.from_user = SimpleNamespace(id=uid, first_name="U", username="u")
        self.sender_chat = None
        self.chat = SimpleNamespace(id=uid)
        self.command = command or []
        self.reply_to_message = reply_to
        self.replies = []
    async def reply_text(self, text, **kw):
        self.replies.append(text)

m_approver = _FakeMsg(222)
asyncio.run(start.send_start_message(None, m_approver))
assert len(m_approver.replies) == 1 and "TOK-222" in m_approver.replies[0]

m_stranger = _FakeMsg(999)
asyncio.run(start.send_start_message(None, m_stranger))
assert m_stranger.replies == []

# 4) /prewarm command: status, cancel, disabled buffer refusal, pool queue
m_status = _FakeMsg(222, command=["prewarm", "status"])
asyncio.run(prewarm_hooks.prewarm_command(None, m_status))
assert len(m_status.replies) == 1 and "Pre-Warm Status" in m_status.replies[0]

# Pool mode queueing (stub _pool_copy & _ensure_worker so no network runs)
SettingsManager._current = Settings({
    **SettingsManager.current().to_dict(),
    "dl_channel_id": "-1001234567890",
    "prewarm_enabled": True,
    "prewarm_head_mb": 16,
    "prewarm_tail_mb": 4,
})
async def _fake_pool_copy(client, target, dl_id):
    return 777, False
dl_link._pool_copy = _fake_pool_copy
prewarm_hooks._ensure_worker = lambda: None

media_msg = SimpleNamespace(
    id=42,
    document=SimpleNamespace(file_name="Ep01 <4K>.mkv", file_size=50 * 1024 * 1024, file_unique_id="UQ"),
    video=None,
)
m_pw = _FakeMsg(222, command=["prewarm"], reply_to=media_msg)
asyncio.run(prewarm_hooks.prewarm_command(None, m_pw))
assert len(m_pw.replies) == 1 and "Queued Pre-Warm" in m_pw.replies[0]
assert "Ep01 &lt;4K&gt;.mkv" in m_pw.replies[0]

m_cancel = _FakeMsg(222, command=["prewarm", "cancel"])
asyncio.run(prewarm_hooks.prewarm_command(None, m_cancel))
assert "1 queued item cleared" in m_cancel.replies[0]

# 5) update_settings_api validation + clear_buffer_cache_api
async def _fake_update(db_arg, payload):
    SettingsManager._current = Settings({**SettingsManager.current().to_dict(), **payload})
    return {}
SettingsManager.update = staticmethod(_fake_update)

ok_res = asyncio.run(api_routes.update_settings_api({
    "prewarm_enabled": True,
    "prewarm_head_mb": 999,   # clamps to 256
    "prewarm_tail_mb": -10,   # clamps to 0
    "approver_ids": ["222", 333],
    "library_channels": ["-1001234567891"],
}))
assert ok_res["message"] == "Settings saved successfully."
cur = SettingsManager.current()
assert cur.prewarm_head_mb == 256 and cur.prewarm_tail_mb == 0
assert cur.approver_ids == [222, 333]
assert cur.library_channels == [-1001234567891]

try:
    asyncio.run(api_routes.update_settings_api({"prewarm_head_mb": True}))
    raise AssertionError("bool must be rejected")
except HTTPException as exc:
    assert exc.status_code == 400

sb.get_cache().put(("m", 1024, ("chunk", 0)), b"abc")
cleared = asyncio.run(api_routes.clear_buffer_cache_api())
assert cleared["status"] == "success" and cleared["cache"]["size_bytes"] == 0

print("ALL PLUGIN AND SETTINGS CHECKS PASSED")
'''
    proc = subprocess.run(
        [sys.executable, "-u", "-c", script],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=60,
    )
    assert proc.returncode == 0, f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    assert "ALL PLUGIN AND SETTINGS CHECKS PASSED" in proc.stdout
