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


class DocumentAttributeVideo:
    """Raw pyrofork DocumentAttributeVideo shape
    (pyrogram/raw/types/document_attribute_video.py:34,78-81): the
    dimension fields are named w/h, NOT width/height."""

    def __init__(self, duration=754.0, w=854, h=480):
        self.duration = duration
        self.w = w
        self.h = h


class DocumentAttributeFilename:
    """Raw pyrofork DocumentAttributeFilename shape
    (pyrogram/raw/types/document_attribute_filename.py:34,54):
    file_name only. This is the ONLY attribute TOHG msg 4421's raw
    document carries (Phase 6 attempt 4, verified live)."""

    def __init__(self, file_name="file.mkv"):
        self.file_name = file_name


class FakeRawDocument:
    """Raw TL Document shape (pyrogram/raw/types/document.py:34):
    carries the attributes list the parsed Document drops."""

    def __init__(self, attributes=None):
        self.attributes = list(attributes) if attributes else []


class FakeRawMediaDocument:
    """Raw TL MessageMediaDocument shape
    (pyrogram/raw/types/message_media_document.py:34): .document."""

    def __init__(self, document=None):
        self.document = document


class FakeRawMessage:
    """Raw TL Message shape (pyrogram/raw/types/message.py:34,186):
    .media holds the raw media object."""

    def __init__(self, media=None):
        self.media = media


def raw_document_message(attributes):
    """Build the fake .raw chain shaped like the real TL objects:
    message.raw.media.document.attributes."""
    return FakeRawMessage(media=FakeRawMediaDocument(
        document=FakeRawDocument(attributes=attributes)))


class FakeDocument:
    """Parsed pyrofork Document shape
    (pyrogram/types/messages_and_media/document.py:30,57-68):
    file_id/file_name/mime_type/file_size/date/thumbs ONLY — NO
    duration/width/height AND NO attributes attribute at all
    (Phase 6 attempt 4 verified live: hasattr(document,
    'attributes') == False). A video sent as a file exposes its
    duration/dimensions only via message.raw.media.document.
    attributes (DocumentAttributeVideo)."""

    def __init__(self, file_name=None, file_size=113799020,
                 mime_type="video/x-matroska"):
        self.file_name = file_name
        self.file_size = file_size
        self.mime_type = mime_type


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
        self.raw = None  # parsed Message.raw (message.py:564,679)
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

    async def search_messages(self, chat_id, query="", offset=0, filter=None,
                              limit=0, from_user=None, thread_id=None):
        # Signature mirrors the REAL pyrofork 2.3.61
        # SearchMessages.search_messages (pyrogram/methods/messages/
        # search_messages.py:65): (chat_id, query="", offset=0,
        # filter=EMPTY, limit=0, from_user=None, thread_id=None).
        # There is NO offset_id parameter — a caller passing one gets
        # a TypeError here exactly as it does live. `offset` is a
        # sequential position in the result set, not a message id.
        self.calls.append(("search_messages", chat_id,
                           {"query": query, "offset": offset, "limit": limit}))
        hits = []
        for i in sorted(self.messages, reverse=True):
            msg = self.messages[i]
            name = ""
            for media in (msg.video, msg.document):
                if media is not None and media.file_name:
                    name = media.file_name
                    break
            if query.lower() in (msg.caption or "").lower() \
                    or query.lower() in name.lower():
                hits.append(msg)
        hits = hits[offset:offset + limit] if limit else hits[offset:]
        for m in hits:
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

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner , pace=0.0)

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

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner , pace=0.0)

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


# ---------------- queue extras: no-cap drain + flood pause ----------------
def test_batch_beyond_old_cap_drains_completely():
    # Yan's ruling 2026-11-30: the daily fix cap is GONE. A batch
    # sized beyond the old 5,000 cap is accepted and drains
    # completely, with zero cap failures.
    db = FakeDB()
    acted = []

    async def act_runner(decision):
        acted.append(decision["message_id"])
        return {"outcome": "edited", "caption": "c", "timings": {}}

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner,
                                   pace=0.0)
    item = intake_mod.validate_decision(dict(TOHG))[0]
    items = [dict(item, message_id=100000 + i) for i in range(5001)]

    async def scenario():
        ids = await engine.submit(items)
        assert len(ids) == 5001
        for _ in range(2000):
            done = await db["library_queue_history"].count_documents({})
            if done == 5001:
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError(f"queue did not drain: {done}/5001")
        rows = await engine.list_items(limit=5001)
        await engine.control("stop")
        return rows

    rows = run(scenario())
    assert len(acted) == 5001
    assert all(r["status"] == "done" and r["outcome"] == "edited"
               for r in rows), rows[:3]
    assert not any(r["error"] for r in rows)


def test_flood_pause_is_persisted():
    db = FakeDB()
    msg = FakeMessage(4421, caption="messy",
                      file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
    reads, _b = _reads([msg])
    writer, _c = _writer(flood=1)

    async def act_runner(decision):
        return await act_mod.run_act(decision, reads=reads, writer=writer)

    engine = queue_mod.QueueEngine(tracking_db=db, act_runner=act_runner , pace=0.0)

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
        tracking_db=db, act_runner=act_runner,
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
            "timings": None,
            "outcome": None}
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
        library_channels=[]))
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


# ---------------- Phase 6 reads fix: search signature + document fields ----
def test_search_posts_matches_real_pyrofork_signature():
    # Regression for the Phase 6 staging hard failure:
    # reads.search_posts passed offset_id= to pyrofork's
    # search_messages, whose real signature has no such parameter
    # (TypeError live). Two proofs, both production-shaped:
    # (a) the kwargs in the real signature are inspected directly —
    #     pyrofork is a runtime dep of this tree (uv.lock pins
    #     2.3.61; its SearchMessages.search_messages parameters are
    #     chat_id/query/offset/filter/limit/from_user/thread_id);
    # (b) the call is exercised through FakeUserbot, whose
    #     search_messages now carries that exact real signature, so
    #     a wrong kwarg raises TypeError here as it did live.
    import inspect

    from pyrogram.methods.messages.search_messages import SearchMessages

    real_params = set(inspect.signature(
        SearchMessages.search_messages).parameters) - {"self"}
    assert "offset_id" not in real_params
    fake_params = set(inspect.signature(
        FakeUserbot.search_messages).parameters) - {"self"}
    assert fake_params == real_params, (fake_params, real_params)

    msgs = [FakeMessage(i, caption=f"Tales of Herding Gods ep {i}",
                        file_name=f"TOHG.S01E{i:03d}.1080p.mkv")
            for i in range(1, 8)]
    reads, bot = _reads(msgs)
    page1 = run(reads.search_posts(-1001, "Herding", limit=3))
    assert [p["message_id"] for p in page1["posts"]] == [7, 6, 5]
    assert page1["next_cursor"] == "3"  # result offset, not a message id
    page2 = run(reads.search_posts(-1001, "Herding", limit=3,
                                   cursor=page1["next_cursor"]))
    assert [p["message_id"] for p in page2["posts"]] == [4, 3, 2]
    search_calls = [c for c in bot.calls if c[0] == "search_messages"]
    assert search_calls[0][2] == {"query": "Herding", "offset": 0, "limit": 3}
    assert search_calls[1][2]["offset"] == 3


def test_document_video_attribute_yields_duration_width_height():
    # Regression for TOHG msg 4421 (Phase 6 attempts 3-4): a video
    # sent as a Telegram DOCUMENT returned duration/width/height =
    # None. Round 1's fix read document.attributes off the PARSED
    # Document — but attempt 4 proved live that the parsed Document
    # has NO attributes attribute at all, so that helper always saw
    # an empty list on real messages. Production shape (this fake):
    # the parsed Document has no attributes attribute; the video
    # data lives ONLY on the raw chain
    # message.raw.media.document.attributes ->
    # DocumentAttributeVideo(duration, w, h).
    msg = FakeMessage(4421, caption="Tales of Herding Gods S01E51",
                      file_name="Tales Of Herding Gods - S1 E51.mkv",
                      media_kind="document")
    msg.document = FakeDocument(
        file_name="Tales Of Herding Gods - S1 E51.mkv")
    assert not hasattr(msg.document, "attributes")
    msg.raw = raw_document_message(
        [DocumentAttributeFilename("Tales Of Herding Gods - S1 E51.mkv"),
         DocumentAttributeVideo(duration=754.0, w=854, h=480)])
    reads, _bot = _reads([msg])
    row = run(reads.fetch_post(-1004494510060, 4421))
    assert row["kind"] == "document"
    assert row["caption"] and row["file_name"]
    assert row["file_size"] == 113799020
    assert row["mime_type"] == "video/x-matroska"
    assert row["duration_seconds"] == 754.0
    assert row["width"] == 854 and row["height"] == 480


def test_document_without_video_attribute_yields_none_honestly():
    # TOHG 4421's exact raw shape (attempt 4, verified live): the
    # raw document carries ONLY DocumentAttributeFilename — there is
    # no DocumentAttributeVideo anywhere, so None is honest.
    msg = FakeMessage(4422, caption="plain file",
                      file_name="notes.mkv", media_kind="document")
    msg.document = FakeDocument(file_name="notes.mkv")
    msg.raw = raw_document_message(
        [DocumentAttributeFilename("notes.mkv")])
    reads, _bot = _reads([msg])
    row = run(reads.fetch_post(-1001, 4422))
    assert row["kind"] == "document"
    assert row["file_name"] == "notes.mkv" and row["file_size"]
    assert row["duration_seconds"] is None
    assert row["width"] is None and row["height"] is None


def test_document_without_raw_yields_none_honestly():
    # No .raw chain at all (or no media/document under it): the
    # fields stay None, never an exception.
    msg = FakeMessage(4423, caption="plain file",
                      file_name="notes.mkv", media_kind="document")
    msg.document = FakeDocument(file_name="notes.mkv")
    msg.raw = None
    reads, _bot = _reads([msg])
    row = run(reads.fetch_post(-1001, 4423))
    assert row["kind"] == "document"
    assert row["duration_seconds"] is None
    assert row["width"] is None and row["height"] is None


def test_intake_refusals_are_readable():
    item, reasons = intake_mod.validate_decision({"channel_id": -1001})
    assert item is None and any("message_id is required" in r for r in reasons)
    item, reasons = intake_mod.validate_decision(
        {"channel_id": -1001, "message_id": 5, "media_type": "donghua",
         "season": 1, "episode": 2, "ids": {"tmdb": 1}})
    assert item is None and any("name is required" in r for r in reasons)


# ---------------- Gate 6 fix round ----------------
index_mod = importlib.import_module(
    "Backend.pyrofork.plugins.library_core.index_check")


def test_flood_paused_channel_does_not_starve_other_channels():
    # Gate 6 critic M1 / design §4: a flood pause pauses THAT
    # channel only; other channels keep going. Pre-fix the run loop
    # claimed the oldest row, slept inside the loop on its pause,
    # and re-claimed it forever — channel B never ran.
    db = FakeDB()
    now = {"t": 1000.0}
    resume_at = 1100.0

    async def fake_sleep(seconds):
        now["t"] += 0.1  # time crawls; the pause is far away
        await asyncio.sleep(0.001)

    act_calls = []

    async def act_runner(decision):
        act_calls.append(decision["message_id"])
        return {"outcome": "edited", "caption": "c", "timings": {}}

    engine = queue_mod.QueueEngine(
        tracking_db=db, act_runner=act_runner,
        pace=0.0, sleep=fake_sleep, clock=lambda: now["t"])
    item_a = intake_mod.validate_decision(dict(TOHG))[0]  # channel -1001
    item_b = intake_mod.validate_decision(
        dict(TOHG, channel_id=-1002, message_id=77))[0]

    async def scenario():
        # Persisted flood pause for channel A, as a restart would
        # reload it (queue_flood_state in library_meta).
        await db["library_meta"].update_one(
            {"_id": "queue_flood_state"},
            {"$set": {"by_channel": {"-1001": resume_at}}}, upsert=True)
        await engine.submit([item_a])   # A is the OLDEST row
        await engine.submit([item_b])
        # B completes while A is still paused and un-acted.
        snapshot = None
        for _ in range(500):
            await asyncio.sleep(0.01)
            rows = await engine.list_items()
            by_msg = {r["message_id"]: r for r in rows}
            if by_msg.get(77, {}).get("status") == "done":
                snapshot = (by_msg[4421]["status"], list(act_calls))
                break
        assert snapshot is not None, "channel B never completed"
        assert snapshot[0] in ("pending", "flood_paused"), snapshot
        assert snapshot[1] == [77], snapshot  # A was never acted on
        # After the pause expires, A resumes and completes.
        now["t"] = resume_at + 1.0
        for _ in range(500):
            await asyncio.sleep(0.01)
            rows = await engine.list_items()
            by_msg = {r["message_id"]: r for r in rows}
            if by_msg.get(4421, {}).get("status") == "done":
                break
        else:
            raise AssertionError("channel A never resumed after pause")
        assert act_calls == [77, 4421]
        await engine.control("stop")

    run(scenario())


def test_control_stop_returns_in_flight_row_to_pending():
    # Gate 6 critic m6: stop must not strand the in-flight row in
    # `running` until the next boot's start() recovery.
    db = FakeDB()
    started = asyncio.Event()
    release = asyncio.Event()

    async def act_runner(decision):
        started.set()
        await release.wait()
        return {"outcome": "edited", "caption": "c", "timings": {}}

    engine = queue_mod.QueueEngine(
        tracking_db=db, act_runner=act_runner, pace=0.0)
    item = intake_mod.validate_decision(dict(TOHG))[0]

    async def scenario():
        await engine.submit([item])
        await asyncio.wait_for(started.wait(), timeout=5)
        result = await engine.control("stop")
        assert result["stopped"] is True
        doc = await db["library_queue"].find_one({"message_id": 4421})
        assert doc is not None and doc["status"] == "pending", doc
        release.set()

    run(scenario())


def test_beginning_paging_returns_every_post_exactly_once():
    # Gate 6 critic M2: the beginning-mode cursor used to advance
    # past fetched-but-unreturned rows, silently dropping posts.
    present = [1, 2, 4, 5, 6, 8, 9, 10, 11, 13]  # sparse ids, gaps
    msgs = [FakeMessage(i, caption=f"Series ep {i}",
                        file_name=f"S.S01E{i:03d}.1080p.mkv")
            for i in present]
    reads, _bot = _reads(msgs)
    seen = []
    cursor = None
    for _ in range(20):
        page = run(reads.browse_posts(-1001, mode="beginning", limit=3,
                                      cursor=cursor))
        seen.extend(p["message_id"] for p in page["posts"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert cursor is None, "paging never terminated"
    assert seen == present, seen  # every post, exactly once, in order


def test_browse_range_direction_forward_backward():
    # Design §3 row 4: range mode carries direction
    # "forward" | "backward" — the order results are presented in.
    msgs = [FakeMessage(i, caption=f"Series ep {i}",
                        file_name=f"S.S01E{i:03d}.1080p.mkv")
            for i in range(1, 8)]
    reads, _bot = _reads(msgs)
    back = run(reads.browse_posts(-1001, mode="range", from_id=2, to_id=6,
                                  direction="backward"))
    assert [p["message_id"] for p in back["posts"]] == [6, 5, 4, 3, 2]
    fwd = run(reads.browse_posts(-1001, mode="range", from_id=6, to_id=2,
                                 direction="forward"))
    assert [p["message_id"] for p in fwd["posts"]] == [2, 3, 4, 5, 6]
    legacy = run(reads.browse_posts(-1001, mode="range", from_id=2, to_id=6))
    assert [p["message_id"] for p in legacy["posts"]] == [2, 3, 4, 5, 6]


# --- is_indexed channel scoping (Gate 6 critic m1) ---
def _index_values(doc, path):
    """All values at a dotted path, flattening lists (Mongo-style)."""
    values = [doc]
    for part in path.split("."):
        nxt = []
        for value in values:
            if isinstance(value, list):
                nxt.extend(v for v in value if isinstance(v, dict))
            elif isinstance(value, dict):
                nxt.append(value)
            else:
                nxt = []
                break
        values = [v.get(part) for v in nxt if isinstance(v, dict)]
        out = []
        for v in values:
            if isinstance(v, list):
                out.extend(v)
            elif v is not None:
                out.append(v)
        values = out
    return values


def _index_match(doc, query):
    for key, cond in (query or {}).items():
        if key == "$or":
            if not any(_index_match(doc, sub) for sub in cond):
                return False
        elif isinstance(cond, dict) and "$elemMatch" in cond:
            elems = _index_values(doc, key)
            if not any(isinstance(e, dict) and all(
                    e.get(k) == v for k, v in cond["$elemMatch"].items())
                    for e in elems):
                return False
        elif cond not in _index_values(doc, key):
            return False
    return True


class _IndexCollection:
    """Motor-shaped find_one over fixed docs, evaluating the query
    shapes index_check issues ($or / $elemMatch / dotted equality)
    with real Mongo semantics."""

    def __init__(self, docs):
        self.docs = docs

    async def find_one(self, query):
        for doc in self.docs:
            if _index_match(doc, query):
                return doc
        return None


class _IndexDB:
    def __init__(self, colls):
        self.colls = colls

    def __getitem__(self, name):
        return _IndexCollection(self.colls.get(name, []))


def test_is_indexed_is_scoped_to_the_channel():
    # Message ids are per-channel: msg 55 exists in BOTH channels.
    # The wrong channel's series must never answer for this channel.
    wrong = {"title": "Wrong Channel Series", "tmdb_id": 111,
             "imdb_id": "tt0000111",
             "telegram": [{"id": "hash-other-channel",
                           "parts": [{"chat_id": 2222, "msg_id": 55}]}]}
    right = {"title": "Right Channel Series", "tmdb_id": 222,
             "imdb_id": "tt0000222",
             "seasons": [{"season_number": 1, "episodes": [
                 {"episode_number": 3,
                  "telegram": [{"id": "hash-right-channel",
                                "parts": [{"chat_id": 1111,
                                           "msg_id": 55}]}]}]}]}
    dbs = {"storage_1": _IndexDB({"movie": [wrong], "tv": [right]})}

    result = run(index_mod.is_indexed(
        -1001111, 55, all_dbs_getter=lambda: dbs))
    assert result["indexed"] is True
    assert result["title"] == "Right Channel Series", result
    assert result["collection"] == "tv"

    result = run(index_mod.is_indexed(
        -1009999, 55, all_dbs_getter=lambda: dbs))
    assert result["indexed"] is False, result


def test_immediate_edit_succeeds_regardless_of_prior_edits_today():
    # Yan's ruling 2026-11-30: no daily cap on the immediate path
    # either — repeated immediate edits keep succeeding (the old
    # shared-cap check refused the second edit at cap=1), and the
    # settings namespace here carries NO cap field at all, proving
    # no code reads one.
    routes = _routes_with_settings()
    db = FakeDB()
    msg = FakeMessage(4421, caption="messy",
                      file_name="Tales.of.Herding.Gods.S01E111.1080p.mkv")
    reads, _b = _reads([msg])
    writer, calls = _writer()
    engine = queue_mod.QueueEngine(
        tracking_db=db, act_runner=None, pace=0.0)
    routes_mod.configure(reads=reads, writer=writer, engine=engine)
    decision = dict(TOHG, episode_title="Ep Title")
    payload = {"secret": "test-secret", "decision": decision}

    for _ in range(3):
        result = run(routes.apply_edit(_FakeRequest(payload)))
        assert result["ok"] is True and result["outcome"] == "edited", result
    assert len(calls) == 3  # every edit actually happened


def test_library_status_reports_no_cap():
    # The bridge status no longer carries a cap field (field gone,
    # not null) — Yan's ruling 2026-11-30.
    routes = _routes_with_settings()
    db = FakeDB()
    engine = queue_mod.QueueEngine(
        tracking_db=db, act_runner=None, pace=0.0)
    routes_mod.configure(engine=engine)
    payload = {"secret": "test-secret"}
    result = run(routes.library_status(_FakeRequest(payload)))
    assert result["ok"] is True, result
    assert "fix_cap_per_day" not in result, result
    assert "cap" not in str(result).lower().replace("caption", ""), result


# ---------------- Phase 8 fix round: production-shape regressions ----------------
def test_writer_default_bot_client_edit_uses_parse_mode_enum():
    # Phase 8 Proof 4a (live): EVERY caption edit failed with
    # `Invalid parse mode "html"` — writer.py passed the STRING
    # "html" where this tree's pyrofork requires enums.ParseMode
    # (the tree's own code passes the enum: helper/task_manager.py:49
    # `parse_mode=ParseMode.HTML`; pyrofork/plugins/dl_link.py:382
    # `parse_mode=enums.ParseMode.HTML`). The old fakes accepted any
    # parse_mode — more generous than production. This fake is
    # production-shaped: it enforces pyrofork's real contract using
    # the tree's actual pyrogram enums, and the writer is driven
    # through its PRODUCTION path (no injected edit_fn; the app bot
    # client module is the fake in sys.modules).
    from pyrogram import enums

    calls = []

    class StrictBot:
        async def edit_message_caption(self, chat_id, message_id,
                                       caption=None, parse_mode=None):
            calls.append(parse_mode)
            if not isinstance(parse_mode, enums.ParseMode):
                raise ValueError(f'Invalid parse mode "{parse_mode}"')
            return None

    fake_bot_mod = types.ModuleType("Backend.pyrofork.bot")
    fake_bot_mod.StreamBot = StrictBot()
    saved = sys.modules.get("Backend.pyrofork.bot")
    sys.modules["Backend.pyrofork.bot"] = fake_bot_mod
    try:
        writer = writer_mod.CaptionWriter()  # production edit path
        result = run(writer.edit_caption(-1001, 5, "cap"))
    finally:
        if saved is None:
            sys.modules.pop("Backend.pyrofork.bot", None)
        else:
            sys.modules["Backend.pyrofork.bot"] = saved
    assert result["ok"] is True, result
    assert calls == [enums.ParseMode.HTML], calls


def test_beginning_paging_crosses_huge_id_gap():
    # Phase 8 Proof 4d (live): the Donghua channel has content at
    # id 1, then NOTHING until ~3939. The Gate 6 M2 cursor advances
    # only past RETURNED rows, so an all-empty probe window returned
    # next_cursor=None and the forward walk dead-ended at id 2.
    # Sparse fake shaped like the live channel: beginning paging
    # must reach the high-id content, every post exactly once.
    present = [1] + list(range(3939, 3950))
    msgs = [FakeMessage(i, caption=f"Series ep {i}",
                        file_name=f"S.S01E{i:03d}.1080p.mkv")
            for i in present]
    reads, _bot = _reads(msgs)
    seen = []
    cursor = None
    for _ in range(500):
        page = run(reads.browse_posts(-1001, mode="beginning", limit=5,
                                      cursor=cursor))
        seen.extend(p["message_id"] for p in page["posts"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert cursor is None, "paging never terminated"
    assert seen == present, seen  # every post, exactly once, in order


def test_stamp_choice_from_decision_is_honoured():
    # Phase 8 Proof 4a observation + design §5: the stamp choice
    # comes FROM the decision ("the bot can always override it by
    # naming the stamp in its decision"); the imdb-else-tmdb default
    # applies ONLY when the decision is silent. Before this fix the
    # act never passed item["stamp"] to the render and _stamp always
    # let caption_with_id prefer imdb — a stamp="tmdb" decision
    # rendered the identical IMDb caption as stamp="imdb".
    base = dict(name="Tales of Herding Gods", media_type="donghua",
                slot={"kind": "se", "season": 1, "episode": 51},
                ids={"tmdb": 236534, "imdb": "tt33501934"},
                quality="1080p")
    tmdb_cap = render.render_caption(**base, stamp="tmdb")
    imdb_cap = render.render_caption(**base, stamp="imdb")
    assert tmdb_cap != imdb_cap
    assert "themoviedb.org/tv/236534" in tmdb_cap, tmdb_cap
    assert "imdb.com/title/tt33501934" in imdb_cap, imdb_cap
    # The default (decision silent on the stamp) is unchanged.
    assert render.render_caption(**base) == imdb_cap
    # Validation must agree with the honoured stamp, not the default.
    ok, err, _proof = render.validate_rendering(
        tmdb_cap, media_type="donghua", slot=base["slot"],
        ids=base["ids"], stamp="tmdb")
    assert ok, err


def test_act_renders_the_decisions_stamp():
    # End-to-end plumbing: decision -> intake -> act -> render.
    msg = FakeMessage(4421, caption="messy",
                      file_name="Tales.of.Herding.Gods.S01E051.1080p.mkv")
    reads, _b = _reads([msg])
    writer, _c = _writer()
    decision = dict(TOHG, message_id=4421, season=1, episode=51,
                    stamp="tmdb")
    result = run(act_mod.run_act(decision, reads=reads, writer=writer,
                                 dry_run=True))
    assert result["outcome"] == "would_edit", result
    assert "themoviedb.org/tv/236534" in result["caption"], result
