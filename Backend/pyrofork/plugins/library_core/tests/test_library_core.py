"""library_core tests (core plan Phase 6, production-shaped).

Fresh handles per test, the REAL module layout (the package imports
its real upstream dependencies: metadata entry/parse/common,
split_files), fake Telegram clients + a fake tracking DB shaped like
the real motor handles. The lifted live render is loaded side-by-side
from lift-reference for the byte-equivalence test.

Run: python -m pytest Backend/pyrofork/plugins/library_core/tests/ -q
(with the app's runtime deps importable: rapidfuzz, PTN, guessit,
fastapi — the same deps the real tree needs).
"""
import asyncio
import sys
import types
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[5]  # tree root
LIFT = ROOT.parent / "lift-reference"


def _pkg(name, path):
    mod = types.ModuleType(name)
    mod.__path__ = [str(path)]
    sys.modules[name] = mod
    return mod


def _bootstrap():
    if "Backend" in sys.modules:
        return
    _pkg("Backend", ROOT / "Backend")
    _pkg("Backend.helper", ROOT / "Backend" / "helper")
    _pkg("Backend.helper.metadata", ROOT / "Backend" / "helper" / "metadata")
    # Provider modules are network clients; the render path never
    # calls them (caption_with_id / build_id_link are pure). Stubbed
    # here only so entry.py's import line resolves — in production
    # the real provider modules are present.
    prov = _pkg("Backend.helper.metadata.providers",
                ROOT / "Backend" / "helper" / "metadata" / "providers")
    for _name in ("cinemeta", "tmdb", "kitsu", "tvdb"):
        stub = types.ModuleType(f"Backend.helper.metadata.providers.{_name}")
        sys.modules[stub.__name__] = stub
        setattr(prov, _name, stub)
    _pkg("Backend.pyrofork", ROOT / "Backend" / "pyrofork")
    _pkg("Backend.pyrofork.plugins", ROOT / "Backend" / "pyrofork" / "plugins")
    _pkg("Backend.pyrofork.plugins.library_core",
         ROOT / "Backend" / "pyrofork" / "plugins" / "library_core")
    # settings_manager pulls in the pyrofork bot stack at import;
    # entry.py only reads channel lists from it inside functions the
    # render path never calls. Minimal stand-in for import only.
    sm = types.ModuleType("Backend.helper.settings_manager")

    class _SM:
        @staticmethod
        def current():
            return types.SimpleNamespace(
                anime_channels=[], donghua_channels=[], to_dict=lambda: {})

    sm.SettingsManager = _SM
    sys.modules["Backend.helper.settings_manager"] = sm
    logger_mod = types.ModuleType("Backend.logger")
    import logging
    logger_mod.LOGGER = logging.getLogger("test")
    sys.modules["Backend.logger"] = logger_mod


_bootstrap()

import importlib  # noqa: E402

render = importlib.import_module("Backend.pyrofork.plugins.library_core.render")
act_mod = importlib.import_module("Backend.pyrofork.plugins.library_core.act")
reads_mod = importlib.import_module("Backend.pyrofork.plugins.library_core.reads")
writer_mod = importlib.import_module("Backend.pyrofork.plugins.library_core.writer")
queue_mod = importlib.import_module("Backend.pyrofork.plugins.library_core.queue_engine")
intake_mod = importlib.import_module("Backend.pyrofork.plugins.library_core.intake")


def _load_lift_render():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "lift_render", LIFT / "library_render.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["lift_render"] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------- fakes (shaped like production) ----------------
class FakeMedia:
    def __init__(self, file_name=None, file_size=123456, mime_type="video/x-matroska",
                 duration=1420, width=1920, height=1080):
        self.file_name = file_name
        self.file_size = file_size
        self.mime_type = mime_type
        self.duration = duration
        self.width = width
        self.height = height


class FakeChat:
    def __init__(self, cid, title="Chan", members=42):
        self.id = cid
        self.title = title
        self.type = "channel"
        self.members_count = members


class FakeMessage:
    def __init__(self, mid, caption="", file_name=None, chat_id=-1001,
                 media_kind="video"):
        self.id = mid
        self.caption = caption
        self.text = None
        self.empty = False
        self.chat = FakeChat(chat_id)
        self.date = datetime(2026, 11, 29, tzinfo=timezone.utc)
        self.video = FakeMedia(file_name) if media_kind == "video" else None
        self.document = FakeMedia(file_name, mime_type="application/x-matroska") \
            if media_kind == "document" else None
        self.audio = None
        self.photo = None
        self.animation = None
        self.voice = None


class FakeUserbot:
    """Userbot-shaped: get_messages (single/list), get_chat_history,
    search_messages, get_chat. Records every call."""

    def __init__(self, messages):
        self.messages = {m.id: m for m in messages}  # id -> FakeMessage
        self.calls = []

    async def get_messages(self, chat_id, ids):
        self.calls.append(("get_messages", chat_id, ids))
        if isinstance(ids, (list, tuple)):
            return [self.messages.get(i) for i in ids]
        return self.messages.get(ids)

    async def get_chat_history(self, chat_id, limit=0, offset_id=0, offset=0):
        ids = sorted(self.messages, reverse=True)
        if offset_id:
            ids = [i for i in ids if i < offset_id]
        ids = ids[offset:offset + limit] if limit else ids[offset:]
        for i in ids:
            yield self.messages[i]

    async def search_messages(self, chat_id, query="", limit=0, offset_id=0):
        ids = sorted(self.messages, reverse=True)
        if offset_id:
            ids = [i for i in ids if i < offset_id]
        hits = [self.messages[i] for i in ids
                if query.lower() in (self.messages[i].caption or "").lower()
                or query.lower() in (self.messages[i].video.file_name or "").lower()
                if self.messages[i].video]
        for m in hits[:limit]:
            yield m

    async def get_chat(self, chat_id):
        return FakeChat(chat_id)


class FakeCollection:
    """Motor-shaped subset used by the queue engine."""

    def __init__(self, name, log):
        self.name = name
        self.docs = {}
        self.log = log

    def _match(self, doc, query):
        for key, value in (query or {}).items():
            if isinstance(value, dict) and "$in" in value:
                if doc.get(key) not in value["$in"]:
                    return False
            elif doc.get(key) != value:
                return False
        return True

    async def insert_one(self, doc):
        self.log.append((self.name, "insert_one", doc.get("_id")))
        self.docs[doc["_id"]] = dict(doc)

    async def find_one(self, query):
        for doc in self.docs.values():
            if self._match(doc, query):
                return dict(doc)
        return None

    async def find_one_and_update(self, query, update, sort=None,
                                  return_document=False):
        keys = sorted(self.docs, key=lambda k: str(self.docs[k].get("submitted_at", "")))
        for key in keys:
            doc = self.docs[key]
            if self._match(doc, query):
                doc.update(update.get("$set", {}))
                self.log.append((self.name, "find_one_and_update", key))
                return dict(doc)
        return None

    async def update_one(self, query, update, upsert=False):
        for doc in self.docs.values():
            if self._match(doc, query):
                doc.update(update.get("$set", {}))
                self.log.append((self.name, "update_one", doc.get("_id")))
                return
        if upsert:
            doc = dict(query)
            doc.update(update.get("$set", {}))
            self.docs[doc["_id"]] = doc
            self.log.append((self.name, "upsert", doc.get("_id")))

    async def update_many(self, query, update):
        for doc in self.docs.values():
            if self._match(doc, query):
                doc.update(update.get("$set", {}))
        self.log.append((self.name, "update_many", None))

    async def count_documents(self, query):
        return sum(1 for d in self.docs.values() if self._match(d, query))

    async def replace_one(self, query, doc, upsert=False):
        self.docs[doc["_id"]] = dict(doc)
        self.log.append((self.name, "replace_one", doc.get("_id")))

    async def delete_one(self, query):
        for key in list(self.docs):
            if self._match(self.docs[key], query):
                del self.docs[key]
                self.log.append((self.name, "delete_one", key))

    def find(self, query=None):
        outer = self

        class _Cursor:
            def __init__(self):
                self._docs = [dict(d) for d in outer.docs.values()
                              if outer._match(d, query or {})]

            def sort(self, key, direction):
                self._docs.sort(key=lambda d: str(d.get(key, "")))
                return self

            def limit(self, n):
                self._docs = self._docs[:n]
                return self

            def __aiter__(self):
                self._iter = iter(self._docs)
                return self

            async def __anext__(self):
                try:
                    return next(self._iter)
                except StopIteration:
                    raise StopAsyncIteration

        return _Cursor()


class FakeDB:
    def __init__(self):
        self.log = []
        self.colls = {}

    def __getitem__(self, name):
        if name not in self.colls:
            self.colls[name] = FakeCollection(name, self.log)
        return self.colls[name]


def run(coro):
    return asyncio.get_event_loop().run_until_complete(coro) \
        if False else asyncio.run(coro)


TOHG = {"channel_id": -1001, "message_id": 4421, "name": "Tales of Herding Gods",
        "media_type": "donghua", "season": 1, "episode": 111,
        "ids": {"tmdb": 236534, "imdb": "tt33501934"}, "stamp": "imdb"}


def _reads(messages):
    bot = FakeUserbot(messages)
    return reads_mod.ReadSurface(lambda: bot), bot


def _writer(fail=None, flood=None):
    calls = []

    async def edit(chat_id, msg_id, caption):
        calls.append((chat_id, msg_id, caption))
        if flood is not None:
            class FloodWait(Exception):
                pass
            exc = FloodWait(f"FloodWait {flood}")
            exc.value = flood
            raise exc
        if fail:
            raise RuntimeError(fail)

    return writer_mod.CaptionWriter(edit_fn=edit), calls


# ---------------- (1) caption equivalence ----------------
def test_caption_equivalence_with_lifted_render():
    lift = _load_lift_render()
    fixtures = [
        dict(name="Tales of Herding Gods", media_type="donghua",
             slot={"kind": "se", "season": 1, "episode": 111},
             ids={"tmdb": 236534, "imdb": "tt33501934"}, quality="1080p"),
        dict(name="Some Movie", media_type="movie", slot={"kind": "movie"},
             ids={"tmdb": 12345}, quality="2160p", year=2024),
        dict(name="Special Show", media_type="anime",
             slot={"kind": "special", "season": 0, "episode": 3},
             ids={"tmdb": 999}, quality="720p"),
        dict(name="Absolute Show", media_type="anime",
             slot={"kind": "absolute", "absolute": 57},
             ids={"imdb": "tt1234567"}, quality="1080p"),
    ]
    for fx in fixtures:
        fx = dict(fx)
        fx["quality"] = render.normalize_quality(fx["quality"])
        assert render.render_caption(**fx) == lift.render_caption(**fx)


# ---------------- (2) special/absolute: no validate_slot, no provider fetch ----------------
def test_special_and_absolute_never_call_validate_slot_or_provider():
    import Backend.helper.metadata.entry as entry_module
    import Backend.pyrofork.plugins.library_core.act as act_module

    # B1 (Gate 5 fix round 1): prove_slot — the provider-backed
    # placement proof — must be ABSENT from the package's render
    # module, not merely uncalled. These assertions fail if it is
    # reintroduced (verified against a scratch copy carrying the
    # lifted function; see the fix-round report).
    assert not hasattr(render, "prove_slot")
    assert "prove_slot" not in render.__all__
    for banned in ("prove_slot", "validate_slot", "get_provider_entry",
                   "fetch_provider_entry", "metadata"):
        assert not hasattr(render, banned), banned
        assert not hasattr(act_module, banned), banned

    # Wired instrumentation (the pre-fix version of this test kept
    # counters nothing incremented): entry.metadata is the ONLY
    # provider-touching entry point the render path could reach —
    # prove_slot called it. Count it, and count the act's parser
    # proof so the test proves the acts really ran through it.
    calls = {"metadata": 0, "validate_rendering": 0}
    original_metadata = entry_module.metadata

    async def counting_metadata(*args, **kwargs):
        calls["metadata"] += 1
        raise AssertionError("entry.metadata called on the fix path")

    original_validate = act_module.validate_rendering

    def counting_validate(caption, **kw):
        calls["validate_rendering"] += 1
        return original_validate(caption, **kw)

    entry_module.metadata = counting_metadata
    act_module.validate_rendering = counting_validate
    try:
        for decision in (
            {"channel_id": -1001, "message_id": 7, "name": "Special Show",
             "media_type": "anime", "season": 0, "episode": 3, "ids": {"tmdb": 999}},
            {"channel_id": -1001, "message_id": 8, "name": "Absolute Show",
             "media_type": "anime", "numbering": "absolute", "episode": 57,
             "ids": {"imdb": "tt1234567"}},
        ):
            msg = FakeMessage(decision["message_id"], caption="old caption",
                              file_name="old.name.1080p.mkv")
            reads, _bot = _reads([msg])
            writer, edit_calls = _writer()
            result = run(act_mod.run_act(decision, reads=reads, writer=writer))
            assert result["outcome"] == "edited", result
            assert len(edit_calls) == 1
    finally:
        entry_module.metadata = original_metadata
        act_module.validate_rendering = original_validate
    assert calls["metadata"] == 0
    assert calls["validate_rendering"] == 2


# ---------------- (3) Telegram-only write path ----------------
def test_telegram_only_post_fixes_from_harvest():
    msg = FakeMessage(4421, caption="messy caption",
                      file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
    reads, _bot = _reads([msg])  # no DB anywhere in this test
    writer, calls = _writer()
    result = run(act_mod.run_act(dict(TOHG), reads=reads, writer=writer))
    assert result["outcome"] == "edited"
    assert "1080p" in result["caption"]
    assert calls[0][2] == result["caption"]


# ---------------- (4) failure writes nothing ----------------
def test_failed_edit_writes_nothing_but_queue_failure_note():
    db = FakeDB()
    msg = FakeMessage(4421, caption="messy",
                      file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
    reads, _bot = _reads([msg])
    writer, _calls = _writer(fail="transport boom")

    async def act_runner(decision):
        return await act_mod.run_act(decision, reads=reads, writer=writer)

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner,
                                   cap_getter=lambda: 5000, pace=0.0)

    async def scenario():
        await engine.submit([intake_mod.validate_decision(dict(TOHG))[0]])
        for _ in range(100):
            await asyncio.sleep(0.02)
            rows = await engine.list_items()
            if rows and rows[0]["status"] in ("failed", "done"):
                return rows
        return await engine.list_items()

    rows = run(scenario())
    assert rows and rows[0]["outcome"] == "failed"
    written_colls = {entry[0] for entry in db.log}
    assert written_colls <= {"library_queue", "library_queue_history",
                             "library_meta"}, written_colls


# ---------------- (5) one act, both modes ----------------
def test_one_act_both_modes_identical():
    def fresh():
        msg = FakeMessage(4421, caption="messy",
                          file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
        reads, _b = _reads([msg])
        writer, _c = _writer()
        return reads, writer

    reads, writer = fresh()
    immediate = run(act_mod.run_act(dict(TOHG), reads=reads, writer=writer))

    db = FakeDB()
    reads2, writer2 = fresh()

    async def act_runner(decision):
        return await act_mod.run_act(decision, reads=reads2, writer=writer2)

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner,
                                   cap_getter=lambda: 5000, pace=0.0)

    async def scenario():
        await engine.submit([intake_mod.validate_decision(dict(TOHG))[0]])
        for _ in range(100):
            await asyncio.sleep(0.02)
            rows = await engine.list_items()
            if rows and rows[0]["status"] == "done":
                return rows[0]
        raise AssertionError("queue item never finished")

    queued = run(scenario())
    assert queued["outcome"] == immediate["outcome"] == "edited"
    assert queued["caption"] == immediate["caption"]


# ---------------- (6) read field completeness, every row ----------------
FULL_FIELDS = {"channel_id", "message_id", "kind", "caption", "file_name",
               "file_size", "mime_type", "duration_seconds", "width",
               "height", "sent_at", "source"}


def _assert_full(row):
    assert row is not None
    assert FULL_FIELDS <= set(row), FULL_FIELDS - set(row)
    assert row["file_name"] and row["caption"] is not None
    assert row["duration_seconds"] == 1420 and row["width"] == 1920


def test_read_field_completeness_every_row():
    msgs = [FakeMessage(i, caption=f"Tales of Herding Gods ep {i}",
                        file_name=f"TOHG.S01E{i:03d}.1080p.mkv")
            for i in range(1, 31)]
    reads, _bot = _reads(msgs)

    _assert_full(run(reads.fetch_post(-1001, 5)))                       # row 1
    page = run(reads.browse_posts(-1001, mode="latest", limit=3))       # row 2
    _assert_full(page["posts"][0])
    assert page["next_cursor"]
    page2 = run(reads.browse_posts(-1001, mode="latest", limit=3,
                                   cursor=page["next_cursor"]))         # row 8
    assert page2["posts"][0]["message_id"] < page["posts"][-1]["message_id"]
    begin = run(reads.browse_posts(-1001, mode="beginning", limit=3))   # row 3
    _assert_full(begin["posts"][0])
    assert begin["posts"][0]["message_id"] == 1
    rng_page = run(reads.browse_posts(-1001, mode="range", from_id=2,
                                      to_id=6))                        # row 4
    assert [p["message_id"] for p in rng_page["posts"]] == [2, 3, 4, 5, 6]
    explicit = run(reads.fetch_posts(-1001, [3, 1]))
    assert [p["message_id"] for p in explicit] == [3, 1]
    _assert_full(explicit[0])
    import random as _random
    sampled = run(reads.browse_posts(-1001, mode="random", count=2,
                                     rng=_random.Random(7)))            # row 5
    assert sampled["posts"] and sampled["sampling"] is True
    found = run(reads.search_posts(-1001, "Herding", limit=5))          # rows 6/7
    _assert_full(found["posts"][0])
    channels = run(reads.list_channels([-1001]))                        # row 10
    assert channels[0]["title"] == "Chan"


# ---------------- queue extras: cap + flood pause ----------------
def test_daily_cap_fails_remaining_items():
    db = FakeDB()
    msg = FakeMessage(4421, caption="messy",
                      file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
    reads, _b = _reads([msg])
    writer, _c = _writer()

    async def act_runner(decision):
        return await act_mod.run_act(decision, reads=reads, writer=writer)

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner,
                                   cap_getter=lambda: 0, pace=0.0)

    async def scenario():
        await engine.submit([intake_mod.validate_decision(dict(TOHG))[0]])
        for _ in range(100):
            await asyncio.sleep(0.02)
            rows = await engine.list_items()
            if rows and rows[0]["status"] == "failed":
                return rows[0]
        raise AssertionError("cap never failed the item")

    row = run(scenario())
    assert row["error"] == "daily_cap_reached"


def test_flood_pause_is_persisted():
    db = FakeDB()
    msg = FakeMessage(4421, caption="messy",
                      file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
    reads, _b = _reads([msg])
    writer, _c = _writer(flood=1)

    async def act_runner(decision):
        return await act_mod.run_act(decision, reads=reads, writer=writer)

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner,
                                   cap_getter=lambda: 5000, pace=0.0)

    async def scenario():
        await engine.submit([intake_mod.validate_decision(dict(TOHG))[0]])
        for _ in range(200):
            await asyncio.sleep(0.02)
            meta = await db["library_meta"].find_one({"_id": "queue_flood_state"})
            if meta and meta.get("by_channel"):
                return meta
        raise AssertionError("flood state never persisted")

    meta = run(scenario())
    assert "-1001" in meta["by_channel"]


# ---------------- M1: writer retry mirrors the live writer ----------------
class RPCError(Exception):
    """Pyrofork-shaped parsed Telegram answer (production shape:
    RPCError subclass carrying the integer Telegram error code)."""


class _MessageIdInvalid(RPCError):
    def __init__(self):
        super().__init__("[400 MESSAGE_ID_INVALID] - The message id is invalid")
        self.value = 400


def test_writer_parsed_failure_is_never_retried():
    calls = []

    async def edit(chat_id, msg_id, caption):
        calls.append(1)
        raise _MessageIdInvalid()

    writer = writer_mod.CaptionWriter(edit_fn=edit)
    result = run(writer.edit_caption(-1001, 5, "cap"))
    assert result["ok"] is False
    assert len(calls) == 1  # a parsed answer: exactly ONE attempt


def test_writer_transport_failure_is_retried_exactly_once():
    calls = []

    async def edit(chat_id, msg_id, caption):
        calls.append(1)
        raise ConnectionError("connection dropped")

    writer = writer_mod.CaptionWriter(edit_fn=edit)
    result = run(writer.edit_caption(-1001, 5, "cap"))
    assert result["ok"] is False
    assert len(calls) == 2  # transport: initial + the single retry


def test_writer_transport_retry_can_succeed():
    calls = []

    async def edit(chat_id, msg_id, caption):
        calls.append(1)
        if len(calls) == 1:
            raise asyncio.TimeoutError()

    writer = writer_mod.CaptionWriter(edit_fn=edit)
    result = run(writer.edit_caption(-1001, 5, "cap"))
    assert result["ok"] is True
    assert len(calls) == 2


# ---------------- B2: switch re-check + boot recovery ----------------
def _counting_engine(db, flag):
    act_calls = []

    async def act_runner(decision):
        act_calls.append(decision["message_id"])
        return {"outcome": "edited", "caption": "c", "timings": {}}

    engine = queue_mod.QueueEngine(
        tracking_db=db, act_runner=act_runner, cap_getter=lambda: 5000,
        pace=0.0, enabled_getter=lambda: flag["on"])
    return engine, act_calls


def test_engine_halts_when_library_disabled_mid_run():
    db = FakeDB()
    flag = {"on": True}
    engine, act_calls = _counting_engine(db, flag)
    item = intake_mod.validate_decision(dict(TOHG))[0]

    async def scenario():
        await engine.submit([item])
        for _ in range(100):
            await asyncio.sleep(0.02)
            if act_calls:
                break
        assert act_calls == [4421]
        flag["on"] = False  # switch flipped off while engine runs
        await engine.submit([item])
        await asyncio.sleep(0.4)
        assert act_calls == [4421]  # nothing further was processed
        rows = await engine.list_items(status="pending")
        assert len(rows) == 1  # the item stayed queued
        flag["on"] = True
        for _ in range(100):
            await asyncio.sleep(0.02)
            if len(act_calls) == 2:
                break
        assert act_calls == [4421, 4421]  # resumes when re-enabled
        await engine.control("stop")

    run(scenario())


def test_start_recovers_mid_flight_row_to_pending():
    db = FakeDB()
    flag = {"on": False}  # disabled: recovery must not process it
    engine, act_calls = _counting_engine(db, flag)

    async def scenario():
        queue = db["library_queue"]
        queue.docs["stale1"] = {
            "_id": "stale1", "status": "running",
            "decision": intake_mod.validate_decision(dict(TOHG))[0],
            "channel_id": -1001, "message_id": 4421,
            "submitted_at": datetime(2026, 11, 29, tzinfo=timezone.utc),
            "outcome": "edited", "timings": None,
            "cap_counted": False, "cap_day": "2026-11-29"}
        await engine.start()
        await asyncio.sleep(0.3)
        doc = await queue.find_one({"_id": "stale1"})
        assert doc["status"] == "pending" and doc["outcome"] is None
        assert act_calls == []
        await engine.control("stop")

    run(scenario())


# ---------------- M2: episode title from local sources ----------------
epmeta_mod = importlib.import_module(
    "Backend.pyrofork.plugins.library_core.episode_meta")


def _stored_db_with_title(title="The Stored Title"):
    db = FakeDB()
    db["tv"].docs["show1"] = {
        "_id": "show1", "tmdb_id": 236534, "title": "Tales of Herding Gods",
        "seasons": [{"season_number": 1, "episodes": [
            {"episode_number": 111, "title": title,
             "overview": "stored overview", "released": "2026-01-01"}]}]}
    return db


def _cache_db_with_title(title="The Cached Title", expired=False):
    from datetime import timedelta
    db = FakeDB()
    now = datetime.now(timezone.utc)
    db["library_provider_cache"].docs["cache1"] = {
        "_id": "cache1", "provider": "tmdb", "provider_id": 236534,
        "kind": "episodes",
        "expires_at": now - timedelta(days=1) if expired
        else now + timedelta(days=1),
        "data": {"episodes": [
            {"season": 1, "episode": 111, "title": title,
             "overview": "cached overview", "released": "2026-01-02"}]}}
    return db


def _act_with_meta(item, getter):
    msg = FakeMessage(4421, caption="messy",
                      file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
    reads, _b = _reads([msg])
    writer, _c = _writer()
    return run(act_mod.run_act(item, reads=reads, writer=writer,
                               episode_meta_getter=getter))


def test_episode_title_from_stored_series_doc():
    storage = _stored_db_with_title()
    tracking = FakeDB()

    async def getter(item):
        return await epmeta_mod.local_episode_meta(
            item, all_dbs={"storage_1": storage}, tracking_db=tracking)

    result = _act_with_meta(dict(TOHG), getter)
    assert result["outcome"] == "edited"
    assert "The Stored Title" in result["caption"]
    # read-only: neither DB saw a single write call
    assert storage.log == [] and tracking.log == []


def test_episode_title_from_provider_cache_when_no_stored_doc():
    storage = FakeDB()
    tracking = _cache_db_with_title()
    decision = {"channel_id": -1001, "message_id": 4421,
                "name": "Tales of Herding Gods", "media_type": "donghua",
                "season": 1, "episode": 111,
                "ids": {"tmdb": 236534}, "stamp": "tmdb"}

    async def getter(item):
        return await epmeta_mod.local_episode_meta(
            item, all_dbs={"storage_1": storage}, tracking_db=tracking)

    result = _act_with_meta(decision, getter)
    assert result["outcome"] == "edited"
    assert "The Cached Title" in result["caption"]
    assert tracking.log == []


def test_cache_wins_over_stored_doc_when_both_differ():
    # Design §5 order: provider cache BEFORE stored doc. Semantics
    # mirror the live _local_episode_meta: WHOLE-RECORD-wins — the
    # first source holding the episode returns its whole record;
    # fields are never merged across sources.
    decision = {"channel_id": -1001, "message_id": 4421,
                "name": "Tales of Herding Gods", "media_type": "donghua",
                "season": 1, "episode": 111,
                "ids": {"tmdb": 236534}, "stamp": "tmdb"}
    item = intake_mod.validate_decision(dict(decision))[0]

    async def getter(it):
        return await epmeta_mod.local_episode_meta(
            it, all_dbs={"storage_1": _stored_db_with_title()},
            tracking_db=_cache_db_with_title())

    # Both sources hold the episode with DIFFERENT titles: the
    # rendered caption uses the CACHE title, not the stored one.
    result = _act_with_meta(decision, getter)
    assert result["outcome"] == "edited"
    assert "The Cached Title" in result["caption"]
    assert "The Stored Title" not in result["caption"]

    # Whole-record: a cache entry carrying ONLY an overview still
    # wins whole — the stored doc's title is NOT merged in.
    tracking = _cache_db_with_title()
    tracking["library_provider_cache"].docs["cache1"]["data"] = {
        "episodes": [{"season": 1, "episode": 111,
                      "overview": "cache overview only"}]}
    meta = run(epmeta_mod.local_episode_meta(
        item, all_dbs={"storage_1": _stored_db_with_title()},
        tracking_db=tracking))
    assert meta == {"title": "", "overview": "cache overview only",
                    "released": ""}

    # Cache present but not holding THIS episode: a miss, so the
    # stored doc fills in.
    tracking = _cache_db_with_title()
    tracking["library_provider_cache"].docs["cache1"]["data"] = {
        "episodes": [{"season": 1, "episode": 112,
                      "title": "Other Episode"}]}
    meta = run(epmeta_mod.local_episode_meta(
        item, all_dbs={"storage_1": _stored_db_with_title()},
        tracking_db=tracking))
    assert meta["title"] == "The Stored Title"


def test_expired_provider_cache_is_a_miss_and_inline_title_wins():
    tracking = _cache_db_with_title(expired=True)
    item = intake_mod.validate_decision(dict(TOHG))[0]

    async def getter_from(storage_db):
        return await epmeta_mod.local_episode_meta(
            item, all_dbs={"storage_1": storage_db}, tracking_db=tracking)

    # Expired cache + no stored doc: a miss, never a fetch (§5).
    assert run(getter_from(FakeDB())) == {}
    # Stored doc present: it answers; the expired cache is irrelevant.
    meta = run(getter_from(_stored_db_with_title()))
    assert meta["title"] == "The Stored Title"

    async def getter(it):
        return await epmeta_mod.local_episode_meta(
            it, all_dbs={"storage_1": _stored_db_with_title()},
            tracking_db=tracking)

    calls = []

    async def counting_getter(item):
        calls.append(1)
        return await getter(item)

    inline = dict(TOHG)
    inline["episode_title"] = "Inline Title"
    result = _act_with_meta(inline, counting_getter)
    assert "Inline Title" in result["caption"]
    assert calls == []  # decision-inline fact: lookup never consulted


# ---------------- M3 + minors: registration, 401, 400 ----------------
routes_mod = importlib.import_module(
    "Backend.pyrofork.plugins.library_core.routes")


class _FakeRequest:
    def __init__(self, payload):
        self._payload = payload

    async def json(self):
        return self._payload


def _routes_with_settings():
    import types as _types
    routes_mod.configure(settings_getter=lambda: _types.SimpleNamespace(
        library_bridge_secret="test-secret", library_enabled=True,
        library_channels=[], library_fix_cap_per_day=5000))
    return routes_mod


def test_loader_shim_imports_the_real_wiring_idempotently():
    import sys as _sys
    shim = importlib.import_module(
        "Backend.pyrofork.plugins.library_core_loader")
    # The shim imported the REAL routes + engine modules (not a no-op):
    assert shim.routes is routes_mod
    assert shim.queue_engine is queue_mod
    assert _sys.modules["Backend.pyrofork.plugins.library_core.routes"] \
        is routes_mod
    # Importing again resolves to the same module objects (sys.modules
    # identity) — registration cannot double up.
    shim2 = importlib.import_module(
        "Backend.pyrofork.plugins.library_core_loader")
    assert shim2 is shim
    # The shim itself builds nothing: the engine is still lazily unbuilt.
    assert routes_mod._state["engine"] is None


def test_unauthorised_bridge_call_returns_http_401():
    routes = _routes_with_settings()

    async def handler(payload):
        return {"ok": True}

    resp = run(routes._dispatch(
        _FakeRequest({"secret": "wrong"}), handler))
    assert resp.status_code == 401


def test_non_dict_json_body_returns_http_400():
    routes = _routes_with_settings()

    async def handler(payload):
        return {"ok": True}

    resp = run(routes._dispatch(_FakeRequest(["not", "a", "dict"]), handler))
    assert resp.status_code == 400


def test_intake_refusals_are_readable():
    item, reasons = intake_mod.validate_decision({"channel_id": -1001})
    assert item is None and any("message_id is required" in r for r in reasons)
    item, reasons = intake_mod.validate_decision(
        {"channel_id": -1001, "message_id": 5, "media_type": "donghua",
         "season": 1, "episode": 2, "ids": {"tmdb": 1}})
    assert item is None and any("name is required" in r for r in reasons)
