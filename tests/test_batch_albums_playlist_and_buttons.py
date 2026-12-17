"""Tests for multi-file album /dl, hosted MX Player .m3u playlist, expandable quotes, and inline buttons."""

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_album_playlist_hosted_m3u_and_inline_callbacks_in_subprocess():
    env = dict(os.environ)
    env["DATABASE"] = "mongodb://127.0.0.1:27017/dbFyvio,mongodb://127.0.0.1:27018/dbFyvio"
    env["API_ID"] = "12345"
    env["API_HASH"] = "test"
    env["BOT_TOKEN"] = "123:abc"
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    script = r'''
import asyncio
from types import SimpleNamespace

from pyrogram import enums
from pyrogram.parser.html import HTML as PyroHTML
from Backend import db
from Backend.config import Telegram
from Backend.helper import local_storage as ls
from Backend.helper.settings_manager import Settings, SettingsManager
from Backend.fastapi.routes import stream_routes
from Backend.pyrofork import bot as botmod
from Backend.pyrofork.plugins import dl_link, local_download_hooks, prewarm_hooks

Telegram.OWNER_ID = 111
botmod.Userbot = None
SettingsManager._current = Settings({
    "base_url": "https://box.ts.net:8000",
    "lan_base_url": "http://192.168.1.50:8000",
    "lan_mode": "both",
    "dl_channel_id": "-100999000111",
    "local_dl_enabled": True,
    "prewarm_enabled": True,
    "buffer_enabled": True,
})

# 1) Verify Pyrofork HTML parser in main() cleanly (HTML.parse is async!)

# 2) Verify natural_sort_key + extract_episode_info handle messy uploader names & captions cleanly
names = ["Show E10.mkv", "Show E2.mkv", "Show E1.mkv", "Show S01E05.mkv"]
ordered = sorted(names, key=lambda n: ls.natural_sort_key(n, 0))
assert ordered == ["Show E1.mkv", "Show E2.mkv", "Show S01E05.mkv", "Show E10.mkv"], ordered

uploader_items = [
    ("VID_99.mkv", 10, "Episode 10 Finale"),
    ("[SubsPlease] Donghua - 03v2 (2025) [1080p] [10bit x265] [A1B2C3D4].mkv", 20, ""),
    ("[01] Opening.mkv", 30, ""),
    ("2. Next Arc [HEVC 4K DDP5.1].mkv", 5, ""),
]
u_ordered = sorted(uploader_items, key=lambda x: ls.natural_sort_key(x[0], x[1], x[2]))
assert [x[0] for x in u_ordered] == [
    "[01] Opening.mkv",
    "2. Next Arc [HEVC 4K DDP5.1].mkv",
    "[SubsPlease] Donghua - 03v2 (2025) [1080p] [10bit x265] [A1B2C3D4].mkv",
    "VID_99.mkv",
], u_ordered
assert ls.extract_episode_info("Show (2026) [1080p] [10bit] [x265] [DDP5.1] [A1B2C3D4].mkv") == (None, None, "")

# 3) Fake DB + Client + Media Group (5 files arriving unsorted)
class _Coll:
    def __init__(self):
        self.docs = {}
    async def find_one(self, q):
        if "_id" in q:
            return dict(self.docs[q["_id"]]) if q["_id"] in self.docs else None
        for d in self.docs.values():
            if all(d.get(k) == v for k, v in q.items()):
                return dict(d)
        return None
    async def update_one(self, flt, upd, upsert=False):
        k = flt["_id"]
        d = self.docs.get(k)
        if d is None:
            if not upsert:
                return SimpleNamespace(modified_count=0)
            d = {"_id": k, **(upd.get("$setOnInsert") or {})}
        d.update(upd.get("$set") or {})
        self.docs[k] = d
        return SimpleNamespace(modified_count=1)
    async def delete_one(self, flt):
        self.docs.pop(flt.get("_id"), None)
        return SimpleNamespace(deleted_count=1)
    async def delete_many(self, flt):
        n = len(self.docs)
        self.docs.clear()
        return SimpleNamespace(deleted_count=n)
    def find(self, q=None):
        docs = [dict(d) for d in self.docs.values()]
        class _Cur:
            def __init__(self, items): self._it = iter(items)
            def __aiter__(self): return self
            async def __anext__(self):
                try: return next(self._it)
                except StopIteration: raise StopAsyncIteration
        return _Cur(docs)

db.dbs = {"tracking": {
    "dl_link_map": _Coll(),
    "local_media_map": _Coll(),
    "dl_playlists": _Coll(),
}}
async def _tok(uid, name=None):
    return "TOK111" if uid == 111 else None
dl_link.resolve_token = _tok

class _FakeClient:
    def __init__(self):
        self.me = SimpleNamespace(id=999, username="testbot")
        self.copy_seq = 500
        self.album = []
        self.msg_edits = []
        self.messages_by_id = {}
    async def copy_message(self, chat_id, from_chat_id, message_id):
        self.copy_seq += 1
        return SimpleNamespace(id=self.copy_seq)
    async def get_media_group(self, chat_id, msg_id):
        return list(self.album)
    async def edit_message_text(self, chat_id, message_id, text, **kw):
        self.msg_edits.append((int(chat_id), int(message_id), text, kw))
        m = self.messages_by_id.get(int(message_id))
        if m is not None:
            m.text = text
            if "reply_markup" in kw:
                m.reply_markup = kw["reply_markup"]
        return m

_SEQ = [1000]
class _Msg:
    def __init__(self, mid, doc=None, reply_to=None, media_group_id=None, caption=""):
        self.id = mid
        self.from_user = SimpleNamespace(id=111, first_name="Yan", username="yan")
        self.chat = SimpleNamespace(id=111)
        self.document = doc
        self.video = None
        self.caption = caption
        self.reply_to_message = reply_to
        self.media_group_id = media_group_id
        self.command = None
        self.replies = []
        self.reply_msgs = []
        self.docs = []
        self.edits = []
        self.text = ""
        self.reply_markup = None
    async def reply_text(self, text, **kw):
        self.replies.append((text, kw))
        _SEQ[0] += 1
        m = _Msg(_SEQ[0], reply_to=self.reply_to_message)
        m.text = text
        m.reply_markup = kw.get("reply_markup")
        self.reply_msgs.append(m)
        return m
    async def reply_document(self, data, **kw):
        self.docs.append((data.getvalue().decode("utf-8"), kw))
    async def edit_text(self, text, **kw):
        self.text = text
        if "reply_markup" in kw:
            self.reply_markup = kw["reply_markup"]
        self.edits.append((text, kw))
    async def edit_reply_markup(self, markup):
        self.reply_markup = markup
        self.edits.append(("MARKUP", markup))

async def main():
    parsed = await PyroHTML(None).parse("<b>Batch</b>\n<blockquote expandable>Line 1\nLine 2</blockquote>")
    assert "Batch" in parsed["message"] and parsed.get("entities")
    client = _FakeClient()
    album_msgs = [
        _Msg(10 + i, doc=SimpleNamespace(file_name=f"Anime Ep {5 - i}.mkv", file_size=1000 + i, file_unique_id=f"U{i}"), media_group_id="MG1")
        for i in range(5)
    ]
    client.album = album_msgs

    # Reply /dl to 1st file of the 5-file grouped album -> expects ALL 5 links sorted E1..E5 + 5-button 1-row bar!
    cmd_msg = _Msg(99, reply_to=album_msgs[0])
    cmd_msg.command = ["dl"]
    await dl_link.dl_command(client, cmd_msg)
    assert len(cmd_msg.replies) == 1
    assert cmd_msg.docs == []  # No noisy dl-batch.m3u file upload
    batch_text, batch_kw = cmd_msg.replies[0]
    for ep in range(1, 6):
        assert f"Anime Ep {ep}.mkv" in batch_text, batch_text
    assert batch_text.index("Anime Ep 1.mkv") < batch_text.index("Anime Ep 5.mkv")
    assert "<blockquote expandable>" in batch_text
    assert "MX Player Playlist URL" not in batch_text
    markup = batch_kw.get("reply_markup")
    assert markup is not None and len(markup.inline_keyboard) == 1
    btn_texts = [btn.text for btn in markup.inline_keyboard[0]]
    assert btn_texts == ["▶VLC", "☰ Eps", "↓Save", "⚡Pre", "⇄ LAN"], btn_texts
    assert all(len(btn.callback_data.encode("utf-8")) <= 64 for btn in markup.inline_keyboard[0] if btn.callback_data)

    # Extract batch_id from ☰ Eps URL and hit FastAPI hosted playlist & launcher routes
    import re
    ep_btn_url = next((b.url for b in markup.inline_keyboard[0] if b.text == "☰ Eps"), "")
    vlc_btn_url = next((b.url for b in markup.inline_keyboard[0] if b.text == "▶VLC"), "")
    m = re.search(r"/dl/TOK111/mx-playlist/([A-Za-z0-9]+)", ep_btn_url or "")
    assert m, ep_btn_url
    batch_id = m.group(1)
    assert f"/dl/TOK111/vlc-playlist/{batch_id}" in (vlc_btn_url or "")

    req_lan = SimpleNamespace(method="GET", headers={"host": "192.168.1.50:8000"})
    resp_lan = await stream_routes.playlist_handler(req_lan, "TOK111", batch_id, route="", token_data={"is_admin": True})
    assert resp_lan.status_code == 200
    assert resp_lan.media_type.startswith("audio/x-mpegurl")
    body_lan = resp_lan.body.decode("utf-8")
    assert body_lan.startswith("#EXTM3U\r\n") and body_lan.count("#EXTINF:-1,") == 5
    assert "http://192.168.1.50:8000/dl/TOK111/" in body_lan
    assert "Anime%20Ep%201.mkv" in body_lan

    req_tail = SimpleNamespace(method="GET", headers={"host": "box.ts.net:8000"})
    resp_tail = await stream_routes.playlist_handler(req_tail, "TOK111", batch_id, route="", token_data={"is_admin": True})
    body_tail = resp_tail.body.decode("utf-8")
    assert "https://box.ts.net:8000/dl/TOK111/" in body_tail

    # Verify _chunk_blocks safely splits 25-file batch below Telegram 4096 limit
    huge_blocks = [f"📄 <code>Show E{i:02d}.mkv</code>\n<code>https://box.ts.net:8000/dl/TOK111/VERYLONGENCODEDPAYLOADSTRING{i:02d}/Show%20E{i:02d}.mkv</code>" * 2 for i in range(1, 26)]
    chunks = dl_link._chunk_blocks("🔗 <b>Batch · 25 links</b>", huge_blocks, "\n\n<i>footer</i>", max_chars=3500)
    assert len(chunks) >= 2 and all(len(c) <= 3800 for c in chunks), [len(c) for c in chunks]

    # Verify inline callbacks: rt (route toggle), wm (prewarm), rb (batch route toggle), unauthorized ignored
    single_msg = _Msg(200, reply_to=album_msgs[0])
    single_msg.text = "initial"
    answers = []
    class _CQ:
        def __init__(self, uid, data, m):
            self.from_user = SimpleNamespace(id=uid, first_name="Yan", username="yan")
            self.data = data
            self.message = m
        async def answer(self, text="", show_alert=False):
            answers.append((text, show_alert))

    await local_download_hooks.dlact_callback(client, _CQ(999, "dlact:wm:-100999000111:501", single_msg))
    assert answers[-1][0] == "Not authorized"

    await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:rt:-100999000111:501:lan", single_msg))
    assert "http://192.168.1.50:8000/dl/TOK111/" in single_msg.text
    assert "<blockquote expandable>" in single_msg.text
    assert answers[-1][0] == "Route: LAN"

    batch_msg = _Msg(201)
    batch_msg.text = batch_text
    batch_msg.reply_markup = markup

    # Tap ⚡ Warm (dlact:wb) -> Option 1 live progress: button starts ⚡ 0/5, toast shows Warming, zero DM spam!
    prewarm_calls = []
    orig_enq = prewarm_hooks.enqueue_prewarm_direct
    def _fake_enq(cid, mid, nm, sz, **kw):
        prewarm_calls.append((cid, mid, nm, kw))
        return True, "Queued Pre-Warm"
    prewarm_hooks.enqueue_prewarm_direct = _fake_enq
    try:
        await local_download_hooks.dlact_callback(client, _CQ(111, f"dlact:wb:{batch_id}", batch_msg))
    finally:
        prewarm_hooks.enqueue_prewarm_direct = orig_enq
    assert len(prewarm_calls) == 5, prewarm_calls
    assert all(pc[3].get("silent") is True and pc[3].get("job_id") == f"b:{batch_id}" for pc in prewarm_calls)
    assert answers[-1][0] == "🔥 Warming 5 file(s)…"
    assert any(b.text == "⚡ 0/5" for b in batch_msg.reply_markup.inline_keyboard[0])

    # Re-tapping during warm shows live progress toast; completing updates button to ⚡ On!
    await local_download_hooks.dlact_callback(client, _CQ(111, f"dlact:wb:{batch_id}", batch_msg))
    assert "⏳ Warming 0/5" in answers[-1][0]
    for idx_w in range(5):
        w_item = prewarm_hooks.pw.WarmItem(chat_id=-100999000111, msg_id=501 + idx_w, size=1000, est_mb=32.0, silent=True, job_id=f"b:{batch_id}")
        await prewarm_hooks._advance_job(w_item, 32.0, aborted=False)
    assert any(b.text == "⚡ On" for b in batch_msg.reply_markup.inline_keyboard[0])
    await local_download_hooks.dlact_callback(client, _CQ(111, f"dlact:wb:{batch_id}", batch_msg))
    assert "🔥 Ready · 5/5 warmed" in answers[-1][0]

    # Tap ⇄ Tailnet/LAN (dlact:rb) -> updates links, compact route button (⇄ TS), & preserves ⚡ On state!
    await local_download_hooks.dlact_callback(client, _CQ(111, f"dlact:rb:{batch_id}:tailnet", batch_msg))
    assert "https://box.ts.net:8000/dl/TOK111/" in batch_msg.text
    assert "<blockquote expandable>" in batch_msg.text
    assert answers[-1][0] == "Route: TAILNET"
    assert any(b.text == "⚡ On" for b in batch_msg.reply_markup.inline_keyboard[0])

    # Verify ☰ Eps + ▶VLC URL button presence & single-file 5-button row (▶VLC | ▶ MX | ↓Save | ⚡Pre | ⇄ TS)
    assert any(b.text == "☰ Eps" and "/dl/TOK111/mx-playlist/" in (b.url or "") for b in markup.inline_keyboard[0])
    assert any(b.text == "▶VLC" and "/dl/TOK111/vlc-playlist/" in (b.url or "") for b in markup.inline_keyboard[0])
    single_mk = local_download_hooks.build_single_dl_markup(
        -100999000111, 501, active_route="lan", token="TOK111", encoded="ENC_SINGLE", name="Ep1.mkv"
    )
    assert [b.text for b in single_mk.inline_keyboard[0]] == ["▶VLC", "▶ MX", "↓Save", "⚡Pre", "⇄ TS"]
    assert any(b.text == "▶VLC" and "/dl/TOK111/vlc/" in (b.url or "") for b in single_mk.inline_keyboard[0])
    assert any(b.text == "▶ MX" and "/dl/TOK111/mx/" in (b.url or "") for b in single_mk.inline_keyboard[0])
    # Verify single-file Option 1 ⚡ Warm -> ⚡ … -> ⚡ On + silent completion + live toast
    s_warm_msg = _Msg(299)
    s_warm_msg.reply_markup = single_mk
    orig_enq2 = prewarm_hooks.enqueue_prewarm_direct
    s_calls = []
    def _fake_s_enq(cid, mid, nm, sz, **kw):
        s_calls.append(kw)
        return True, "Queued Pre-Warm (24/8 MB)"
    prewarm_hooks.enqueue_prewarm_direct = _fake_s_enq
    try:
        await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:wm:-100999000111:501", s_warm_msg))
    finally:
        prewarm_hooks.enqueue_prewarm_direct = orig_enq2
    assert s_calls and s_calls[0].get("silent") is True and s_calls[0].get("job_id") == "s:-100999000111:501"
    assert any(b.text == "⚡ …" for b in s_warm_msg.reply_markup.inline_keyboard[0])
    await prewarm_hooks._advance_job(
        prewarm_hooks.pw.WarmItem(-100999000111, 501, 1000, 32.0, silent=True, job_id="s:-100999000111:501"), 32.0
    )
    assert any(b.text == "⚡ On" for b in s_warm_msg.reply_markup.inline_keyboard[0])
    await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:wm:-100999000111:501", s_warm_msg))
    assert "Pre-Warm ready" in answers[-1][0]
    prewarm_hooks.clear_prewarm()
    assert prewarm_hooks.get_warm_job_toast("s:-100999000111:501") is None

    # Verify live ↓Save progress (single sv + batch sb) + skipping already-saved/cached files in both Save & Prewarm!
    import os, tempfile
    with tempfile.TemporaryDirectory() as tmpd:
        orig_cur = SettingsManager._current
        SettingsManager._current = Settings({**orig_cur.to_dict(), "local_dl_dir": tmpd})
        try:
            ready_file = os.path.join(tmpd, "AlreadySaved.mkv")
            with open(ready_file, "wb") as fh:
                fh.write(b"x" * 2048)
            await ls.upsert_doc("999:777", {
                "chat_id": 999, "msg_id": 777, "name": "AlreadySaved.mkv", "size": 2048,
                "file_unique_id": "UNIQ_READY", "file_path": ready_file, "status": "ready", "pinned": False,
            })
            await dl_link._dedupe_put("UNIQ_READY", 888, "AlreadySaved.mkv", 2048)
            # /dl text reply message has NO media on reply_to_message, yet sv recovers UNIQ_READY from dl_link_map & skips!
            cmd_reply_msg = _Msg(701, reply_to=_Msg(700))  # text "/dl" without doc
            cmd_reply_msg.reply_markup = local_download_hooks.build_single_dl_markup(
                -100999000111, 888, active_route="lan", token="TOK111", encoded="ENC_ALR", name="AlreadySaved.mkv"
            )
            local_download_hooks._ensure_worker = lambda: None
            await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:sv:-100999000111:888", cmd_reply_msg))
            assert answers[-1][0] == "💾 Already saved on storage"
            assert any(b.text == "📌 Pin" for b in cmd_reply_msg.reply_markup.inline_keyboard[0])

            # And wm on that already-saved single file skips Pre-Warm completely!
            await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:wm:-100999000111:888", cmd_reply_msg))
            assert "Already saved on storage" in answers[-1][0]

            # Fresh single file Save shows live ↓ 0% -> ↓ 50% -> top toast -> in-place Saved card!
            sv_msg = _Msg(702)
            sv_msg.reply_markup = local_download_hooks.build_single_dl_markup(
                -100999000111, 502, active_route="lan", token="TOK111", encoded="ENC_SV", name="FreshEp.mkv"
            )
            local_download_hooks._queue.clear()
            local_download_hooks._queued_keys.clear()
            await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:sv:-100999000111:502", sv_msg))
            assert any(b.text == "↓ 0%" for b in sv_msg.reply_markup.inline_keyboard[0])
            assert local_download_hooks._queue[-1].silent is True
            await local_download_hooks._advance_save_job(
                local_download_hooks._queue[-1], written=500, total_size=1000, speed_mbs=9.5, done=False
            )
            assert any(b.text == "↓ 50%" for b in sv_msg.reply_markup.inline_keyboard[0])
            await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:sv:-100999000111:502", sv_msg))
            assert "💾 Saving 50%" in answers[-1][0]

            # Batch sb skips already-saved entry & tracks live ↓ 0/2 -> ↓ 1/2 -> ✓Done!
            mix_bid = await ls.save_playlist([
                {"chat_id": -100999000111, "msg_id": 888, "name": "AlreadySaved.mkv", "size": 2048, "file_unique_id": "UNIQ_READY", "encoded": "ENC_MIX"},
                {"chat_id": -100999000111, "msg_id": 901, "name": "New1.mkv", "size": 1000, "file_unique_id": "UNIQ_N1", "encoded": "ENC_MIX"},
                {"chat_id": -100999000111, "msg_id": 902, "name": "New2.mkv", "size": 1000, "file_unique_id": "UNIQ_N2", "encoded": "ENC_MIX"},
            ])
            local_download_hooks._queue.clear()
            local_download_hooks._queued_keys.clear()
            sb_msg = _Msg(703)
            sb_msg.reply_markup = local_download_hooks.build_batch_dl_markup(mix_bid, active_route="lan", token="TOK111")
            await local_download_hooks.dlact_callback(client, _CQ(111, f"dlact:sb:{mix_bid}", sb_msg))
            assert len(local_download_hooks._queue) == 2
            assert any(b.text == "↓ 0/2" for b in sb_msg.reply_markup.inline_keyboard[0])
            await local_download_hooks._advance_save_job(local_download_hooks._queue[0], written=1000, total_size=1000, done=True)
            assert any(b.text == "↓ 1/2" for b in sb_msg.reply_markup.inline_keyboard[0])
            await local_download_hooks._advance_save_job(local_download_hooks._queue[1], written=1000, total_size=1000, done=True)
            assert any(b.text == "✓Done" for b in sb_msg.reply_markup.inline_keyboard[0])

            # Upfront ChunkCache hit check: DiskTier.has + ChunkCache.has_all
            from Backend.helper import stream_buffer as sb
            sb.refresh_policy({"buffer_enabled": True, "buffer_cache_mb": 16, "buffer_disk_cache_mb": 32, "buffer_disk_dir": tmpd})
            c_key = sb.cache_key(12345, prewarm_hooks.pw.CHUNK_SIZE, ("chunk", 0))
            sb.get_cache().put(c_key, b"z" * 16)
            assert sb.get_cache().has_all([c_key]) is True
            sb.clear_cache()
            local_download_hooks._queue.clear()
            local_download_hooks._queued_keys.clear()
        finally:
            SettingsManager._current = orig_cur

    assert local_download_hooks._valid_tg_button_url("http://192.168.1.50:8000/dl/a") is True
    assert local_download_hooks._valid_tg_button_url("http://localhost:8000/dl/a") is False

    # Verify MX Player Pro launcher routes & XSS escaping on malicious filename
    from fastapi import HTTPException
    from Backend.helper.encrypt import encode_string
    enc_ok = await encode_string({"chat_id": 999000111, "msg_id": 501})
    evil_name = "Ep01 \"><script>alert(1)</script>.mkv"
    mx_resp = await stream_routes.mx_launch_handler(
        req_lan, "TOK111", enc_ok, evil_name, route="lan", token_data={"is_admin": True}
    )
    mx_html = mx_resp.body.decode("utf-8")
    assert mx_resp.status_code == 200
    assert "package=com.mxtech.videoplayer.pro" in mx_html
    assert "192.168.1.50:8000/dl/TOK111/" in mx_html
    assert "<script>alert(1)</script>" not in mx_html

    # Single-file VLC launcher route (/dl/{token}/vlc/{id}/{name})
    vlc_single_resp = await stream_routes.vlc_launch_handler(
        req_lan, "TOK111", enc_ok, "Ep01.mkv", route="lan", token_data={"is_admin": True}
    )
    vlc_single_html = vlc_single_resp.body.decode("utf-8")
    assert vlc_single_resp.status_code == 200
    assert "package=org.videolan.vlc" in vlc_single_html
    assert "Copy Direct Link" in vlc_single_html

    mxp_resp = await stream_routes.mx_playlist_launch_handler(
        req_tail, "TOK111", batch_id, route="tailnet", token_data={"is_admin": True}
    )
    mxp_html = mxp_resp.body.decode("utf-8")
    assert mxp_resp.status_code == 200
    assert "Episodes · 5" in mxp_html
    assert mxp_html.count("▶ MX Pro") == 6  # subtitle + 5 episode buttons
    assert "▶ Play All in VLC" in mxp_html
    assert mxp_html.count(">▶ VLC</a>") == 5
    assert "package=com.mxtech.videoplayer.pro" in mxp_html
    assert "package=org.videolan.vlc" in mxp_html
    assert f"box.ts.net:8000/dl/TOK111/playlist/{batch_id}.m3u" in mxp_html
    assert "ts_ep_last_" in mxp_html

    # Verify /dl/{token}/vlc-playlist/{batch_id} route targets org.videolan.vlc with .m3u & Episodes fallback
    vlc_resp = await stream_routes.vlc_playlist_launch_handler(
        req_lan, "TOK111", batch_id, route="lan", token_data={"is_admin": True}
    )
    vlc_html = vlc_resp.body.decode("utf-8")
    assert vlc_resp.status_code == 200
    assert "package=org.videolan.vlc" in vlc_html
    assert "type=audio/x-mpegurl" in vlc_html
    assert f"192.168.1.50:8000/dl/TOK111/playlist/{batch_id}.m3u" in vlc_html
    assert "Open Episodes Page" in vlc_html

    # Verify duplicate-caption hiding & XSS escaping on Episodes batch launcher
    assert ls._is_duplicate_caption(
        "The First Order - S1 E01 [E-Sub] [4K 10bit] @Donghua_Sig.mkv",
        "The First Order - S1 E01 [E-Sub] [4K 10bit] @Donghua_Sigmas.mkv",
    ) is True
    assert ls._is_duplicate_caption("VID_991.mkv", "Episode 01 Finale") is False
    xss_bid = await ls.save_playlist([
        {"name": 'Ep1 "><script>alert(1)</script>.mkv', "caption": '<img src=x onerror=alert(2)>', "encoded": enc_ok, "size": 2048},
        {"name": "Ep2.mkv", "caption": "Episode 02", "encoded": enc_ok, "size": 4096},
    ])
    xss_resp = await stream_routes.mx_playlist_launch_handler(
        req_lan, "TOK111", xss_bid, route="lan", token_data={"is_admin": True}
    )
    xss_html = xss_resp.body.decode("utf-8")
    assert "<script>alert(1)</script>" not in xss_html
    assert "<img src=x onerror=alert(2)>" not in xss_html
    assert "⇄ Tailnet" in xss_html

    try:
        await stream_routes.mx_launch_handler(req_lan, "TOK111", "BAD_ENC", "a.mkv", token_data={"is_admin": True})
        raise AssertionError("Bad ID must return 400")
    except HTTPException as exc:
        assert exc.status_code == 400

    # Verify route preservation across Pin callback when currently toggled to LAN
    await ls.upsert_doc("-100999000111:501", {
        "chat_id": -100999000111, "msg_id": 501, "name": "Ep1.mkv", "size": 1000, "status": "ready", "pinned": False
    })
    saved_msg = _Msg(301)
    saved_msg.reply_markup = local_download_hooks.build_saved_dl_markup(
        -100999000111, 501, pinned=False, active_route="lan", token="TOK111", encoded=enc_ok, name="Ep1.mkv"
    )
    await local_download_hooks.dlact_callback(client, _CQ(111, "dlact:pn:-100999000111:501", saved_msg))
    _lbl, edited_mk = saved_msg.edits[-1]
    assert any(getattr(b, "text", "") == "⇄ TS" for b in edited_mk.inline_keyboard[0])
    assert any(getattr(b, "text", "") == "📌 Pinned ✓" for b in edited_mk.inline_keyboard[0])
    assert any(getattr(b, "text", "") == "▶ MX" and "route=lan" in (b.url or "") for b in edited_mk.inline_keyboard[0])
    assert any(getattr(b, "text", "") == "▶VLC" and "route=lan" in (b.url or "") for b in edited_mk.inline_keyboard[0])

    # Verify multi-chunk (1/2 + 2/2) batch route switch edits EVERY chunk cleanly!
    big_anchor = _Msg(400)
    big_entries = [
        {
            "name": f"Long Series Name Title For Multi Chunk Verification - S01E{ep:02d} [1080p x265 10bit].mkv",
            "caption": "",
            "size": 1500000000,
            "encoded": enc_ok,
            "chat_id": -100999000111,
            "msg_id": 600 + ep,
            "src_msg_id": ep,
            "file_unique_id": f"BIG{ep}",
            "links": [("", f"https://box.ts.net:8000/dl/TOK111/{enc_ok}/Long%20Series%20S01E{ep:02d}.mkv")],
            "pooled": True,
        }
        for ep in range(1, 22)
    ]
    await dl_link._send_batch_summary(big_anchor, "TOK111", big_entries, "DL Channel")
    assert len(big_anchor.reply_msgs) >= 2, len(big_anchor.reply_msgs)
    for rm in big_anchor.reply_msgs:
        client.messages_by_id[rm.id] = rm
    last_chunk_msg = big_anchor.reply_msgs[-1]
    big_ep_url = next(b.url for b in last_chunk_msg.reply_markup.inline_keyboard[0] if b.text == "☰ Eps")
    big_bid = re.search(r"/dl/TOK111/mx-playlist/([A-Za-z0-9]+)", big_ep_url).group(1)
    big_doc = await ls.get_playlist(big_bid)
    assert len(big_doc.get("msg_ids") or []) == len(big_anchor.reply_msgs)

    # Toggle last chunk from Tailnet -> LAN: ALL earlier chunks + last chunk must become LAN!
    await local_download_hooks.dlact_callback(client, _CQ(111, f"dlact:rb:{big_bid}:lan", last_chunk_msg))
    assert "http://192.168.1.50:8000/dl/TOK111/" in big_anchor.reply_msgs[0].text
    assert "http://192.168.1.50:8000/dl/TOK111/" in last_chunk_msg.text
    assert "Batch cont." in last_chunk_msg.text or len(big_anchor.reply_msgs) == 1
    assert "https://box.ts.net:8000" not in big_anchor.reply_msgs[0].text

asyncio.run(main())
print("BATCH ALBUMS + M3U + INLINE CALLBACKS OK")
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
    assert "BATCH ALBUMS + M3U + INLINE CALLBACKS OK" in proc.stdout
