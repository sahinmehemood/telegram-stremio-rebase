"""Comprehensive tests for /download local phone storage and Home LAN streaming."""

import os
import subprocess
import sys
import tempfile
import time
import types
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import load_module, run

ROOT = Path(__file__).resolve().parent.parent


class _FakeCollection:
    def __init__(self):
        self.docs = {}

    async def find_one(self, query):
        if "_id" in query:
            return dict(self.docs[query["_id"]]) if query["_id"] in self.docs else None
        for d in self.docs.values():
            if all(d.get(k) == v for k, v in query.items()):
                return dict(d)
        return None

    async def update_one(self, flt, update, upsert=False):
        key = flt["_id"]
        doc = self.docs.get(key)
        if doc is None:
            if not upsert:
                return SimpleNamespace(modified_count=0)
            doc = {"_id": key}
            for k, v in (update.get("$setOnInsert") or {}).items():
                doc[k] = v
        for k, v in (update.get("$set") or {}).items():
            doc[k] = v
        self.docs[key] = doc
        return SimpleNamespace(modified_count=1)

    async def delete_one(self, flt):
        existed = flt["_id"] in self.docs
        self.docs.pop(flt["_id"], None)
        return SimpleNamespace(deleted_count=1 if existed else 0)

    def find(self, query=None):
        docs = [dict(d) for d in self.docs.values()]

        class _Cursor:
            def __init__(self, items):
                self._items = iter(items)

            def __aiter__(self):
                return self

            async def __anext__(self):
                try:
                    return next(self._items)
                except StopIteration:
                    raise StopAsyncIteration

        return _Cursor(docs)


@contextmanager
def _isolated_backend():
    saved = {k: sys.modules.get(k) for k in ("Backend", "Backend.db", "Backend.logger")}
    backend = types.ModuleType("Backend")
    db_mod = types.ModuleType("Backend.db")
    coll = _FakeCollection()
    db_mod.dbs = {"tracking": {"local_media_map": coll}}
    db_mod.get_settings = None
    db_mod.save_settings = None
    backend.db = db_mod
    logger_mod = types.ModuleType("Backend.logger")
    logger_mod.LOGGER = SimpleNamespace(
        info=lambda *a, **k: None,
        warning=lambda *a, **k: None,
        error=lambda *a, **k: None,
        debug=lambda *a, **k: None,
    )
    sys.modules["Backend"] = backend
    sys.modules["Backend.db"] = db_mod
    sys.modules["Backend.logger"] = logger_mod
    try:
        yield db_mod, coll
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v


def test_lan_ipv4_and_base_resolution():
    with _isolated_backend():
        ls = load_module("ls_under_test", ROOT / "Backend/helper/local_storage.py")

        assert ls._is_lan_ipv4("127.0.0.1") is False
        assert ls._is_lan_ipv4("169.254.1.5") is False
        assert ls._is_lan_ipv4("100.64.0.1") is False
        assert ls._is_lan_ipv4("100.100.100.100") is False
        assert ls._is_lan_ipv4("8.8.8.8") is False
        assert ls._is_lan_ipv4("not-an-ip") is False

        assert ls._is_lan_ipv4("192.168.1.42") is True
        assert ls._is_lan_ipv4("10.0.0.15") is True
        assert ls._is_lan_ipv4("172.16.4.8") is True

        s_tail = SimpleNamespace(
            base_url="https://box.ts.net:8000/",
            lan_base_url="http://192.168.1.42:8000/",
            lan_mode="tailnet",
        )
        assert ls.resolve_stream_bases(s_tail) == [("", "https://box.ts.net:8000")]
        assert ls.resolve_stream_bases(s_tail, force_lan=True) == [("LAN", "http://192.168.1.42:8000")]
        assert ls.primary_stream_base_url(s_tail) == "https://box.ts.net:8000"

        s_lan = SimpleNamespace(
            base_url="https://box.ts.net:8000",
            lan_base_url="http://192.168.1.42:8000",
            lan_mode="lan",
        )
        assert ls.resolve_stream_bases(s_lan) == [("LAN", "http://192.168.1.42:8000")]
        assert ls.primary_stream_base_url(s_lan) == "http://192.168.1.42:8000"

        s_both = SimpleNamespace(
            base_url="https://box.ts.net:8000",
            lan_base_url="http://192.168.1.42:8000",
            lan_mode="both",
        )
        assert ls.resolve_stream_bases(s_both) == [
            ("LAN", "http://192.168.1.42:8000"),
            ("Tailnet", "https://box.ts.net:8000"),
        ]
        assert ls.primary_stream_base_url(s_both) == "https://box.ts.net:8000"


def test_local_policy_and_pruning():
    with _isolated_backend() as (_db_mod, coll):
        ls = load_module("ls_prune_test", ROOT / "Backend/helper/local_storage.py")

        p_default = ls.build_local_policy({})
        assert p_default.enabled is True
        assert p_default.directory == "/sdcard/Download/dl-links"
        assert p_default.max_gb == 20
        assert p_default.expire_days == 3

        async def main():
            with tempfile.TemporaryDirectory() as tmp:
                files = []
                for name, sz, age_days, last_played_offset, pinned in [
                    ("expired.mkv", 1024, 5, 100, False),
                    ("pinned_old.mkv", 2048, 10, 50, True),
                    ("lru_oldest.mkv", 1024 * 1024, 1, 10, False),
                    ("newer.mkv", 1024 * 1024, 0, 500, False),
                ]:
                    fpath = os.path.join(tmp, name)
                    with open(fpath, "wb") as f:
                        f.write(b"x" * sz)
                    key = f"-100123:{len(files) + 1}"
                    now = time.time()
                    await ls.upsert_doc(
                        key,
                        {
                            "chat_id": -100123,
                            "msg_id": len(files) + 1,
                            "file_path": fpath,
                            "name": name,
                            "size": sz,
                            "status": "ready",
                            "pinned": pinned,
                            "downloaded_at": now - age_days * 86400,
                            "last_played_at": now - (1000 - last_played_offset),
                            "source_key": f"-100999:{len(files) + 1}",
                        },
                    )
                    files.append((key, fpath))

                # source_key lookup resolves ready file too
                found_src = await ls.get_ready_file(-100999, 1)
                assert found_src is not None and found_src["name"] == "expired.mkv"

                # Prune with expire_days=3
                p_exp = ls.LocalPolicy(enabled=True, directory=tmp, max_gb=20, expire_days=3)
                exp_del, bud_del = await ls.prune_expired_and_over_budget(p_exp)
                assert exp_del == 1 and bud_del == 0
                assert not os.path.exists(files[0][1])
                assert os.path.exists(files[1][1])  # pinned_old preserved

                # Tight budget eviction respects reserve_bytes and LRU order
                p_tight = ls.LocalPolicy(enabled=True, directory=tmp, max_gb=1, expire_days=0)
                exp_del2, bud_del2 = await ls.prune_expired_and_over_budget(
                    p_tight, reserve_bytes=(1024 ** 3 - 512 * 1024)
                )
                assert bud_del2 >= 1
                assert os.path.exists(files[1][1])  # pinned preserved even over budget
                assert not os.path.exists(files[2][1])  # LRU unpinned evicted first

                # Missing disk file auto-drops stale mapping
                os.remove(files[1][1])
                assert await ls.get_ready_file(-100123, 2) is None
                assert files[1][0] not in coll.docs

        run(main())


def test_iter_local_file_exact_range():
    with _isolated_backend():
        ls = load_module("ls_range_test", ROOT / "Backend/helper/local_storage.py")

        async def main():
            with tempfile.TemporaryDirectory() as tmp:
                fpath = os.path.join(tmp, "sample.bin")
                payload = bytes(range(100))
                with open(fpath, "wb") as fh:
                    fh.write(payload)
                out = bytearray()
                async for chunk in ls.iter_local_file(fpath, 10, 29, chunk_size=7):
                    out.extend(chunk)
                assert bytes(out) == payload[10:30]

        run(main())


def test_local_streaming_lan_commands_and_stremio_in_subprocess():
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
from types import SimpleNamespace

from fastapi import HTTPException
from Backend import db
from Backend.config import Telegram
from Backend.helper import local_storage as ls
from Backend.helper.settings_manager import Settings, SettingsManager
from Backend.fastapi.routes import api_routes, stream_routes, stremio_routes
from Backend.pyrofork import bot as botmod
from Backend.pyrofork.plugins import dl_link, local_download_hooks

Telegram.OWNER_ID = 111
botmod.Userbot = None
SettingsManager._current = Settings({
    "base_url": "https://box.ts.net:8000",
    "lan_base_url": "http://192.168.1.50:8000",
    "lan_mode": "both",
    "local_dl_enabled": True,
    "local_dl_max_gb": 20,
    "local_dl_expire_days": 3,
})

async def _fake_update(db_arg, payload):
    SettingsManager._current = Settings({**SettingsManager.current().to_dict(), **payload})
    return {}
SettingsManager.update = staticmethod(_fake_update)

class _MemColl:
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
        doc = self.docs.get(k)
        if doc is None:
            if not upsert:
                return SimpleNamespace(modified_count=0)
            doc = {"_id": k, **(upd.get("$setOnInsert") or {})}
        doc.update(upd.get("$set") or {})
        self.docs[k] = doc
        return SimpleNamespace(modified_count=1)
    async def delete_one(self, flt):
        self.docs.pop(flt["_id"], None)
        return SimpleNamespace(deleted_count=1)
    def find(self, q=None):
        docs = [dict(d) for d in self.docs.values()]
        class _Cur:
            def __init__(self, items): self._it = iter(items)
            def __aiter__(self): return self
            async def __anext__(self):
                try: return next(self._it)
                except StopIteration: raise StopAsyncIteration
        return _Cur(docs)

coll = _MemColl()
db.dbs = {"tracking": {"local_media_map": coll}}

async def _tok(uid, name=None):
    return "TOK" if uid == 111 else None
dl_link.resolve_token = _tok

class _Msg:
    def __init__(self, uid, cmd, reply_to=None):
        self.id = 55
        self.from_user = SimpleNamespace(id=uid, first_name="Yan", username="yan")
        self.chat = SimpleNamespace(id=uid)
        self.command = cmd
        self.reply_to_message = reply_to
        self.replies = []
    async def reply_text(self, text, **kw):
        self.replies.append(text)

async def main():
    # 1) /lan command switching
    m = _Msg(111, ["lan", "on"])
    await local_download_hooks.lan_mode_command(None, m)
    assert SettingsManager.current().lan_mode == "lan"
    assert "Mode: <b>LAN</b>" in m.replies[0]

    m_url = _Msg(111, ["lan", "http://192.168.1.99:8000/"])
    await local_download_hooks.lan_mode_command(None, m_url)
    assert SettingsManager.current().lan_base_url == "http://192.168.1.99:8000"

    m_both = _Msg(111, ["lan", "both"])
    await local_download_hooks.lan_mode_command(None, m_both)
    assert SettingsManager.current().lan_mode == "both"

    # 2) Stremio _streams_from_global_results emits [LAN] + [Tailnet] in 'both' mode
    streams = stremio_routes._streams_from_global_results("TOK", [{
        "title": "Test.Episode.mkv",
        "quality": "1080p",
        "size": "1.0 GB",
        "source_chat": "Chan",
        "token": "ENC",
    }])
    urls = [s["url"] for s in streams]
    assert len(urls) == 2
    assert urls[0].startswith("http://192.168.1.99:8000/dl/TOK/ENC/")
    assert urls[1].startswith("https://box.ts.net:8000/dl/TOK/ENC/")
    assert "[LAN]" in streams[0]["name"] and "[Tailnet]" in streams[1]["name"]

    # 3) _try_serve_local serves exact HTTP 206 range and HEAD without hitting Telegram
    with tempfile.TemporaryDirectory() as tmp:
        fpath = os.path.join(tmp, "Ep01.mkv")
        raw = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ" * 4  # 104 bytes
        with open(fpath, "wb") as fh:
            fh.write(raw)
        await ls.upsert_doc("-100555:10", {
            "chat_id": -100555,
            "msg_id": 10,
            "file_path": fpath,
            "name": "Ep01.mkv",
            "size": len(raw),
            "mime_type": "video/x-matroska",
            "status": "ready",
            "pinned": False,
            "downloaded_at": 1000.0,
        })

        # Fail if Telegram _db_client is ever called!
        orig_db_client = stream_routes._db_client
        async def _boom(*a, **kw):
            raise AssertionError("Telegram _db_client must not be called for ready local file!")
        stream_routes._db_client = _boom
        try:
            req_head = SimpleNamespace(method="HEAD", headers={})
            resp_h = await stream_routes.media_streamer(req_head, -100555, 10, "TOK", {"name": "Yan"})
            assert resp_h.status_code == 200
            assert resp_h.headers.get("X-Stream-Source") == "local"

            req_rng = SimpleNamespace(method="GET", headers={"Range": "bytes=5-14"})
            resp_r = await stream_routes.media_streamer(req_rng, -100555, 10, "TOK", {"name": "Yan"})
            assert resp_r.status_code == 206
            assert resp_r.headers.get("X-Stream-Source") == "local"
            assert resp_r.headers.get("Content-Range") == f"bytes 5-14/{len(raw)}"
            chunks = [c async for c in resp_r.body_iterator]
            assert b"".join(chunks) == raw[5:15]

            # /downloads + /download pin 1 + /download clear
            ml = _Msg(111, ["downloads"])
            await local_download_hooks.local_download_command(None, ml)
            assert "Ep01.mkv" in ml.replies[0]

            mp = _Msg(111, ["download", "pin", "1"])
            await local_download_hooks.local_download_command(None, mp)
            assert "Pinned" in mp.replies[0]

            mc = _Msg(111, ["download", "clear"])
            await local_download_hooks.local_download_command(None, mc)
            assert "Kept pinned: <b>1</b>" in mc.replies[0]
            assert os.path.exists(fpath)

            mca = _Msg(111, ["download", "clear", "all"])
            await local_download_hooks.local_download_command(None, mca)
            assert not os.path.exists(fpath)
        finally:
            stream_routes._db_client = orig_db_client

    # 4) update_settings_api validates new keys
    res = await api_routes.update_settings_api({
        "lan_base_url": "http://192.168.1.77:8000/",
        "lan_mode": "LAN",
        "local_dl_enabled": True,
        "local_dl_dir": "/sdcard/Download/dl-links",
        "local_dl_max_gb": 999,
        "local_dl_expire_days": 0,
    })
    assert res["message"] == "Settings saved successfully."
    cur = SettingsManager.current()
    assert cur.lan_base_url == "http://192.168.1.77:8000"
    assert cur.lan_mode == "lan"
    assert cur.local_dl_max_gb == 500
    assert cur.local_dl_expire_days == 0

    try:
        await api_routes.update_settings_api({"local_dl_max_gb": True})
        raise AssertionError("bool must be rejected")
    except HTTPException as exc:
        assert exc.status_code == 400

asyncio.run(main())
print("SUBPROCESS LOCAL_DL + LAN OK")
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
    assert "SUBPROCESS LOCAL_DL + LAN OK" in proc.stdout
