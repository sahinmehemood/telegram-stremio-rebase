"""DM file-to-link plugin tests: auth gating, link payload, /dl command.

The plugin module is loaded by path with pyrogram and the Backend
package stubbed, so the suite stays stdlib-only like the rest.
"""

import sys
import types
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import load_module, run

ROOT = Path(__file__).resolve().parent.parent
OWNER = 111


class _Filter:
    def __and__(self, other):
        return self

    def __or__(self, other):
        return self


class FakeUser:
    def __init__(self, uid, name="Yan"):
        self.id = uid
        self.first_name = name
        self.username = "yan"


class FakeMedia:
    def __init__(self, file_name="TDH - S3 E27.mkv", file_size=989_000_000,
                 file_unique_id="UNIQ1"):
        self.file_name = file_name
        self.file_size = file_size
        self.file_unique_id = file_unique_id


class _FakeSentMsg:
    def __init__(self, parent, text):
        self.parent = parent
        self.text = text
        self.deleted = False

    async def edit_text(self, text, **kwargs):
        self.text = text
        return self

    async def delete(self):
        self.deleted = True


class FakeMessage:
    def __init__(self, mid=42, user=None, document=None, video=None, reply_to=None,
                 forward_origin=None, forward_from_chat=None,
                 forward_from_message_id=None, caption=""):
        self.id = mid
        self.from_user = user
        self.chat = SimpleNamespace(id=user.id if user else 0)
        self.document = document
        self.video = video
        self.caption = caption
        self.reply_to_message = reply_to
        self.forward_origin = forward_origin
        self.forward_from_chat = forward_from_chat
        self.forward_from_message_id = forward_from_message_id
        self.replies = []
        self.sent_msgs = []
        self.documents = []
        self.command = None

    async def reply_text(self, text, **kwargs):
        self.replies.append(text)
        m = _FakeSentMsg(self, text)
        self.sent_msgs.append(m)
        return m

    async def reply_document(self, data, **kwargs):
        self.documents.append((data, kwargs))
        return None


class BotCommand:
    def __init__(self, command, description):
        self.command = command
        self.description = description


class FakeUserbot:
    def __init__(self, fail=False, history=None):
        self.calls = []
        self.fail = fail
        self.history = history or []

    async def get_chat(self, username):
        self.calls.append(("get_chat", username))
        if self.fail:
            raise RuntimeError("boom")
        return SimpleNamespace(id=999)

    async def get_users(self, username):
        self.calls.append(("get_users", username))
        if self.fail:
            raise RuntimeError("boom")
        return SimpleNamespace(id=999)

    async def get_chat_history(self, chat_id, limit=100):
        self.calls.append(("get_chat_history", chat_id))
        for m in self.history:
            yield m


class FakeClient:
    def __init__(self, bot_id=999, commands=None):
        self.me = SimpleNamespace(id=bot_id, username="reonthebot")
        self.commands = commands if commands is not None else [
            BotCommand("start", "Start the bot"),
            BotCommand("set", "Manually add IMDb metadata"),
        ]
        self.commands_set = []
        self.copies = []
        self.copy_msg_id = 9001
        self.copy_error = None
        self.member_status = "administrator"
        self.member_error = None

    async def get_me(self):
        return self.me

    async def copy_message(self, chat_id, from_chat_id, message_id):
        self.copies.append((chat_id, from_chat_id, message_id))
        if self.copy_error is not None:
            raise self.copy_error
        return SimpleNamespace(id=self.copy_msg_id)

    async def get_chat_member(self, chat_id, user_id):
        if self.member_error is not None:
            raise self.member_error
        return SimpleNamespace(status=self.member_status)

    async def get_bot_commands(self):
        return list(self.commands)

    async def set_bot_commands(self, commands):
        self.commands_set.append(list(commands))
        self.commands = list(commands)


def install_stubs():
    """Install pyrogram + Backend stubs; return the mutable stub handles."""
    pyro = types.ModuleType("pyrogram")

    class Client:
        handlers = []

        @classmethod
        def on_message(cls, filters=None, group=0):
            def deco(fn):
                cls.handlers.append((filters, group, fn))
                return fn
            return deco

    pyro.Client = Client
    pyro.enums = SimpleNamespace(ParseMode=SimpleNamespace(HTML="html"))
    pyro.filters = SimpleNamespace(
        private=_Filter(), document=_Filter(), video=_Filter(),
        command=lambda *a, **k: _Filter(),
    )
    pyro_types = types.ModuleType("pyrogram.types")
    pyro_types.Message = object
    pyro_types.BotCommand = BotCommand
    sys.modules["pyrogram"] = pyro
    sys.modules["pyrogram.types"] = pyro_types

    backend = types.ModuleType("Backend")
    db = types.ModuleType("Backend.db")
    state = {"by_user": {}}

    async def add_api_token(name, user_id):
        doc = {"token": f"TOK-{user_id}", "name": name, "user_id": user_id}
        state["by_user"][user_id] = doc
        return doc

    async def get_api_token_by_user(user_id):
        return state["by_user"].get(user_id)

    db.add_api_token = add_api_token
    db.get_api_token_by_user = get_api_token_by_user
    backend.db = db

    config = types.ModuleType("Backend.config")
    config.Telegram = SimpleNamespace(OWNER_ID=OWNER)

    pyrofork = types.ModuleType("Backend.pyrofork")
    botmod = types.ModuleType("Backend.pyrofork.bot")
    botmod.Userbot = FakeUserbot()  # configured by default
    botmod.USERBOT_CLIENT_INDEX = -1

    helper = types.ModuleType("Backend.helper")
    encrypt = types.ModuleType("Backend.helper.encrypt")
    captured = []

    async def encode_string(data):
        captured.append(data)
        return "ENC123"

    encrypt.encode_string = encode_string

    sm = types.ModuleType("Backend.helper.settings_manager")
    current = SimpleNamespace(subscription=False, base_url="https://example.test")

    class SettingsManager:
        @staticmethod
        def current():
            return current

    sm.SettingsManager = SettingsManager

    logger_mod = types.ModuleType("Backend.logger")
    logger_mod.LOGGER = SimpleNamespace(
        info=lambda *a, **k: None, warning=lambda *a, **k: None,
        error=lambda *a, **k: None,
    )

    #----- Link Doctor stubs: file-id lookup, probe streamer, buffer state
    doctor = SimpleNamespace(file_ids_error=None, probe_mode="ok")
    pyro_helper = types.ModuleType("Backend.helper.pyro")

    async def get_file_ids(client, chat_id, message_id):
        if doctor.file_ids_error is not None:
            raise doctor.file_ids_error
        return SimpleNamespace(file_size=989_000_000, dc_id=5,
                               mime_type="video/x-matroska")

    pyro_helper.get_file_ids = get_file_ids

    bs_mod = types.ModuleType("Backend.helper.buffered_streamer")

    class FakeBufferedStreamer:
        def __init__(self, client, index):
            self.client = client
            self.index = index

        async def prefetch_stream(self, **kwargs):
            async def gen():
                if doctor.probe_mode == "hang":
                    import asyncio
                    await asyncio.sleep(60)
                if doctor.probe_mode == "error":
                    raise RuntimeError("dc unreachable")
                yield b"x" * 1024
            return gen()

    bs_mod.BufferedByteStreamer = FakeBufferedStreamer

    sb_mod = types.ModuleType("Backend.helper.stream_buffer")
    sb_mod.get_policy = lambda: SimpleNamespace(
        profile="balanced", workers=4, per_client_cap=4, cache_mb=48)
    sb_mod.METRICS = SimpleNamespace(
        snapshot=lambda: {"floods_seen": 0, "stall_timeouts": 0})

    sys.modules.update({
        "Backend": backend, "Backend.db": db, "Backend.config": config,
        "Backend.pyrofork": pyrofork, "Backend.pyrofork.bot": botmod,
        "Backend.helper": helper, "Backend.helper.encrypt": encrypt,
        "Backend.helper.settings_manager": sm, "Backend.logger": logger_mod,
        "Backend.helper.pyro": pyro_helper,
        "Backend.helper.buffered_streamer": bs_mod,
        "Backend.helper.stream_buffer": sb_mod,
    })
    return SimpleNamespace(db_state=state, captured=captured, botmod=botmod,
                           settings=current, Client=Client, doctor=doctor,
                           sys_modules={
                               "pyrogram": pyro,
                               "pyrogram.types": pyro_types,
                               "Backend": backend, "Backend.db": db,
                               "Backend.config": config,
                               "Backend.pyrofork": pyrofork,
                               "Backend.pyrofork.bot": botmod,
                               "Backend.helper": helper,
                               "Backend.helper.encrypt": encrypt,
                               "Backend.helper.settings_manager": sm,
                               "Backend.logger": logger_mod,
                               "Backend.helper.pyro": pyro_helper,
                               "Backend.helper.buffered_streamer": bs_mod,
                               "Backend.helper.stream_buffer": sb_mod,
                           })


STUBS = install_stubs()
dl = load_module("dl_link_under_test", ROOT / "Backend/pyrofork/plugins/dl_link.py")


_PRISTINE_DEDUPE = (dl._dedupe_get, dl._dedupe_put)
_PRISTINE_COLL = dl._dedupe_coll


def reset():
    sys.modules.update(STUBS.sys_modules)
    STUBS.db_state["by_user"].clear()
    STUBS.captured.clear()
    STUBS.botmod.Userbot = FakeUserbot()
    dl._dedupe_get, dl._dedupe_put = _PRISTINE_DEDUPE
    dl._dedupe_coll = _PRISTINE_COLL
    for win in dl._batch_windows.values():
        task = win.get("task")
        if task is not None and not task.done():
            task.cancel()
    dl._batch_windows.clear()
    dl.BATCH_QUIET_S = 3.0
    if hasattr(STUBS.settings, "dl_channel_id"):
        del STUBS.settings.dl_channel_id
    STUBS.settings.subscription = False
    STUBS.settings.base_url = "https://example.test"
    STUBS.doctor.file_ids_error = None
    STUBS.doctor.probe_mode = "ok"
    dl._peer_warmed = False
    dl.PROBE_TIMEOUT_S = 20.0


def test_handlers_registered():
    names = [fn.__name__ for _f, _g, fn in STUBS.Client.handlers]
    assert names == ["dl_auto_link", "dl_command", "dl_list_command", "dl_clear_command", "dl_check_command"], names


def test_pure_helpers():
    assert dl.link_payload(999, 42) == {"chat_id": 999, "msg_id": 42, "global": True}
    assert dl.build_link("https://x.test", "TOK", "ENC", "a b.mkv") == \
        "https://x.test/dl/TOK/ENC/a%20b.mkv"
    assert dl.human_size(500) == "500 B"
    assert dl.human_size(989_000_000).endswith("MB")


def test_owner_document_gets_link():
    async def main():
        reset()
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1
        text = msg.replies[0]
        assert "https://example.test/dl/TOK-111/ENC123/TDH%20-%20S3%20E27.mkv" in text, text
        assert STUBS.captured == [{"chat_id": 999, "msg_id": 42, "global": True}]
    run(main())


def test_stranger_gets_silence_in_owner_mode():
    async def main():
        reset()
        msg = FakeMessage(user=FakeUser(555), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert msg.replies == []
    run(main())


def test_subscriber_with_token_gets_link():
    async def main():
        reset()
        STUBS.settings.subscription = True
        STUBS.db_state["by_user"][555] = {"token": "TOK-SUB"}
        msg = FakeMessage(user=FakeUser(555), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1 and "/dl/TOK-SUB/" in msg.replies[0]
    run(main())


def test_subscriber_without_token_gets_silence():
    async def main():
        reset()
        STUBS.settings.subscription = True
        msg = FakeMessage(user=FakeUser(555), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert msg.replies == []
    run(main())


def test_dl_command_needs_a_replied_file():
    async def main():
        reset()
        msg = FakeMessage(user=FakeUser(OWNER))
        await dl.dl_command(FakeClient(), msg)
        assert len(msg.replies) == 1 and "Reply to a file" in msg.replies[0]
    run(main())


def test_dl_command_on_replied_video():
    async def main():
        reset()
        target = FakeMessage(mid=77, user=FakeUser(OWNER),
                             video=FakeMedia(file_name=None, file_size=10))
        msg = FakeMessage(mid=78, user=FakeUser(OWNER), reply_to=target)
        await dl.dl_command(FakeClient(), msg)
        assert len(msg.replies) == 1
        assert "/dl/TOK-111/ENC123/file_77" in msg.replies[0]
        assert STUBS.captured == [{"chat_id": 999, "msg_id": 77, "global": True}]
    run(main())


def test_peer_warmup_by_username_once():
    async def main():
        reset()
        client = FakeClient()
        for _ in range(2):
            msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
            await dl.dl_auto_link(client, msg)
            assert len(msg.replies) == 1
        warm = [c for c in STUBS.botmod.Userbot.calls if c[0] in ("get_chat", "get_users")]
        assert warm == [("get_chat", "reonthebot")], warm
    run(main())


def test_peer_warmup_failure_still_links():
    async def main():
        reset()
        STUBS.botmod.Userbot = FakeUserbot(fail=True)
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1 and "/dl/TOK-111/" in msg.replies[0]
        methods = [m for m, _u in STUBS.botmod.Userbot.calls
                   if m in ("get_chat", "get_users")]
        assert methods == ["get_chat", "get_users"], methods
    run(main())


def test_msg_id_resolved_in_userbot_view_by_unique_id():
    async def main():
        reset()
        # Same file, but the userbot's DM numbers it 15, not 42.
        twin = FakeMessage(mid=15, user=FakeUser(OWNER), document=FakeMedia())
        STUBS.botmod.Userbot = FakeUserbot(history=[twin])
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1
        assert STUBS.captured == [{"chat_id": 999, "msg_id": 15, "global": True}], \
            STUBS.captured
    run(main())


def test_msg_id_resolved_by_name_and_size_fallback():
    async def main():
        reset()
        twin = FakeMessage(mid=16, user=FakeUser(OWNER),
                           document=FakeMedia(file_unique_id="OTHER"))
        STUBS.botmod.Userbot = FakeUserbot(history=[twin])
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert STUBS.captured == [{"chat_id": 999, "msg_id": 16, "global": True}], \
            STUBS.captured
    run(main())


def test_msg_id_falls_back_to_bot_side_id():
    async def main():
        reset()
        other = FakeMessage(mid=17, user=FakeUser(OWNER),
                            document=FakeMedia(file_name="x.mkv", file_size=1,
                                                file_unique_id="ZZZ"))
        STUBS.botmod.Userbot = FakeUserbot(history=[other])
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert STUBS.captured == [{"chat_id": 999, "msg_id": 42, "global": True}], \
            STUBS.captured
    run(main())


def _check_pair(history=None):
    target = FakeMessage(mid=42, user=FakeUser(OWNER), document=FakeMedia())
    msg = FakeMessage(mid=43, user=FakeUser(OWNER), reply_to=target)
    if history is not None:
        STUBS.botmod.Userbot = FakeUserbot(history=history)
    return msg


def test_check_usage_without_reply():
    async def main():
        reset()
        msg = FakeMessage(user=FakeUser(OWNER))
        await dl.dl_check_command(FakeClient(), msg)
        assert len(msg.replies) == 1 and "pre-flight" in msg.replies[0]
    run(main())


def test_check_stranger_gets_silence():
    async def main():
        reset()
        target = FakeMessage(mid=42, user=FakeUser(555), document=FakeMedia())
        msg = FakeMessage(mid=43, user=FakeUser(555), reply_to=target)
        await dl.dl_check_command(FakeClient(), msg)
        assert msg.replies == []
    run(main())


def test_check_healthy_report():
    async def main():
        reset()
        twin = FakeMessage(mid=15, user=FakeUser(OWNER), document=FakeMedia())
        msg = _check_pair(history=[twin])
        await dl.dl_check_command(FakeClient(), msg)
        assert len(msg.replies) == 1
        text = msg.replies[0]
        for needle in ("id 15", "DC5", "Probe", "Buffer: balanced", "healthy"):
            assert needle in text, (needle, text)
    run(main())


def test_check_userbot_missing_reports_broken():
    async def main():
        reset()
        msg = _check_pair()
        STUBS.botmod.Userbot = None
        await dl.dl_check_command(FakeClient(), msg)
        assert len(msg.replies) == 1
        assert "not configured" in msg.replies[0] and "broken" in msg.replies[0]
    run(main())


def test_check_probe_timeout_reports_broken():
    async def main():
        reset()
        STUBS.doctor.probe_mode = "hang"
        dl.PROBE_TIMEOUT_S = 0.2
        msg = _check_pair(history=[])
        await dl.dl_check_command(FakeClient(), msg)
        assert len(msg.replies) == 1
        assert "no data within" in msg.replies[0] and "broken" in msg.replies[0]
    run(main())


def test_check_file_lookup_failure_reports_broken():
    async def main():
        reset()
        STUBS.doctor.file_ids_error = RuntimeError("dead reference")
        msg = _check_pair(history=[])
        await dl.dl_check_command(FakeClient(), msg)
        assert len(msg.replies) == 1
        assert "File properties" in msg.replies[0] and "broken" in msg.replies[0]
    run(main())


def test_userbot_missing_is_explained():
    async def main():
        reset()
        STUBS.botmod.Userbot = None
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1 and "no Userbot is configured" in msg.replies[0]
    run(main())


#----- Pool mode (DL Channel)

DL_ID = -1001234567890


def _pool_on(dedupe_doc=None):
    """Enable pool mode with an in-memory dedupe store; return the store."""
    STUBS.settings.dl_channel_id = DL_ID
    store = {}

    async def fake_get(unique_id):
        return dedupe_doc if dedupe_doc is not None else store.get(unique_id)

    async def fake_put(unique_id, msg_id, name=None, size=None):
        store[unique_id] = {"msg_id": msg_id}

    dl._dedupe_get, dl._dedupe_put = fake_get, fake_put
    return store


def test_pool_payload_shape():
    assert dl.pool_payload(DL_ID, 55) == {"chat_id": 1234567890, "msg_id": 55}
    assert dl.pool_payload(1234567890, 55) == {"chat_id": 1234567890, "msg_id": 55}


def test_pool_mode_copies_and_links_via_pool():
    async def main():
        reset()
        store = _pool_on()
        client = FakeClient()
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(client, msg)
        assert client.copies == [(DL_ID, OWNER, 42)], client.copies
        assert store == {"UNIQ1": {"msg_id": 9001}}, store
        assert STUBS.captured == [{"chat_id": 1234567890, "msg_id": 9001}], STUBS.captured
        assert len(msg.replies) == 1
        text = msg.replies[0]
        assert "/dl/TOK-111/ENC123/" in text and "bot pool" in text, text
        assert "userbot not used" in text
        # The userbot was never touched: no peer warm-up, no history scan.
        assert STUBS.botmod.Userbot.calls == [], STUBS.botmod.Userbot.calls
    run(main())


def test_pool_mode_dedupe_hit_skips_copy():
    async def main():
        reset()
        _pool_on(dedupe_doc={"msg_id": 777})
        client = FakeClient()
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(client, msg)
        assert client.copies == []
        assert STUBS.captured == [{"chat_id": 1234567890, "msg_id": 777}]
        assert "Already in" in msg.replies[0]
    run(main())


def test_pool_mode_copy_failure_never_falls_back():
    async def main():
        reset()
        _pool_on()
        client = FakeClient()
        client.copy_error = RuntimeError("CHAT_ADMIN_REQUIRED")
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(client, msg)
        assert len(msg.replies) == 1
        text = msg.replies[0]
        assert "Bot Admin Manager" in text and "not</b> used" in text, text
        assert STUBS.captured == []  # no link of either kind was issued
    run(main())


def test_pool_mode_works_without_userbot():
    async def main():
        reset()
        _pool_on()
        STUBS.botmod.Userbot = None
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1 and "/dl/TOK-111/ENC123/" in msg.replies[0]
    run(main())


def test_forward_from_channel_replies_id_only():
    async def main():
        reset()
        origin = SimpleNamespace(
            chat=SimpleNamespace(id=DL_ID, type="channel", title="DL Pool"),
            message_id=5)
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia(),
                          forward_origin=origin)
        client = FakeClient()
        await dl.dl_auto_link(client, msg)
        assert len(msg.replies) == 1
        text = msg.replies[0]
        assert "Channel ID" in text and str(DL_ID) in text, text
        assert STUBS.captured == [] and client.copies == []
    run(main())


def test_forward_from_other_channel_links_when_pool_on():
    async def main():
        reset()
        _pool_on()
        origin = SimpleNamespace(
            chat=SimpleNamespace(id=-1009998887776, type="channel", title="Donghua"),
            message_id=5)
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia(),
                          forward_origin=origin)
        client = FakeClient()
        await dl.dl_auto_link(client, msg)
        # A normal link request: copied into the DL Channel, pool payload.
        assert client.copies == [(DL_ID, OWNER, 42)], client.copies
        assert STUBS.captured == [{"chat_id": 1234567890, "msg_id": 9001}]
        assert "Channel ID" not in msg.replies[0]
    run(main())


def test_forward_from_dl_channel_links_original_post():
    async def main():
        reset()
        store = _pool_on()
        origin = SimpleNamespace(
            chat=SimpleNamespace(id=DL_ID, type="channel", title="DL Pool"),
            message_id=321)
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia(),
                          forward_origin=origin)
        client = FakeClient()
        await dl.dl_auto_link(client, msg)
        assert client.copies == []  # already pooled: no copy
        assert STUBS.captured == [{"chat_id": 1234567890, "msg_id": 321}], STUBS.captured
        assert store == {"UNIQ1": {"msg_id": 321}}, store
        assert "Already in DL Channel" in msg.replies[0]
    run(main())


def test_forward_from_dl_channel_without_origin_id_shows_helper():
    async def main():
        reset()
        _pool_on()
        origin = SimpleNamespace(
            chat=SimpleNamespace(id=DL_ID, type="channel", title="DL Pool"),
            message_id=None)
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia(),
                          forward_origin=origin)
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1
        assert "configured DL Channel" in msg.replies[0], msg.replies[0]
        assert STUBS.captured == []
    run(main())


def test_forward_from_user_still_links():
    async def main():
        reset()
        origin = SimpleNamespace(
            chat=SimpleNamespace(id=555, type="private", title=None),
            message_id=5)
        msg = FakeMessage(user=FakeUser(OWNER), document=FakeMedia(),
                          forward_origin=origin)
        await dl.dl_auto_link(FakeClient(), msg)
        assert STUBS.captured == [{"chat_id": 999, "msg_id": 42, "global": True}]
    run(main())


def test_check_pool_mode_healthy():
    async def main():
        reset()
        _pool_on(dedupe_doc={"msg_id": 777})
        msg = _check_pair()
        await dl.dl_check_command(FakeClient(), msg)
        assert len(msg.replies) == 1
        text = msg.replies[0]
        assert "DL Channel" in text and "already pooled as post 777" in text, text
        assert "File:" in text and "Probe:" in text and "Pool: 1 bot" in text, text
        assert "healthy" in text
        assert "✓ Userbot" not in text
    run(main())


def test_check_pool_mode_not_admin_is_degraded():
    async def main():
        reset()
        _pool_on()
        client = FakeClient()
        client.member_status = "member"
        msg = _check_pair()
        await dl.dl_check_command(client, msg)
        text = msg.replies[0]
        assert "not an admin" in text and "not pooled yet" in text, text
        assert "degraded" in text
    run(main())


def test_check_pool_mode_channel_unreachable_is_broken():
    async def main():
        reset()
        _pool_on()
        client = FakeClient()
        client.member_error = RuntimeError("boom")
        msg = _check_pair()
        await dl.dl_check_command(client, msg)
        text = msg.replies[0]
        assert "cannot access the DL Channel" in text and "broken" in text, text
    run(main())


#----- Wave 2 Phase C: batch pooling, DL Index, lifecycle

import asyncio as _asyncio
import time as _time


class FakeColl:
    """In-memory dl_link_map collection (motor-shaped)."""

    def __init__(self, docs=None):
        self.docs = {d["_id"]: dict(d) for d in (docs or [])}
        self.updates = []

    async def find_one(self, query):
        doc = self.docs.get(query.get("_id"))
        return dict(doc) if doc else None

    def find(self, query):
        async def gen():
            for doc in list(self.docs.values()):
                yield dict(doc)
        return gen()

    async def update_one(self, query, update, upsert=False):
        self.updates.append((query, update))
        doc = self.docs.setdefault(query["_id"], {"_id": query["_id"]})
        for key, value in (update.get("$set") or {}).items():
            doc[key] = value
        for key, value in (update.get("$setOnInsert") or {}).items():
            doc.setdefault(key, value)

    async def delete_one(self, query):
        self.docs.pop(query.get("_id"), None)


def test_build_m3u_format():
    out = dl.build_m3u([("A B.mkv", "http://x/1"), ("C\nD.mkv", "http://x/2")])
    assert out.startswith("#EXTM3U\n")
    assert "#EXTINF:-1,A B.mkv\nhttp://x/1\n" in out
    assert "#EXTINF:-1,C D.mkv\nhttp://x/2\n" in out  # newline in name flattened


def test_batch_two_files_one_combined_reply_and_no_m3u_spam():
    async def main():
        reset()
        _pool_on()
        dl.BATCH_DETECT_S = 0.02
        dl.BATCH_QUIET_S = 0.05
        client = FakeClient()
        m1 = FakeMessage(mid=1, user=FakeUser(OWNER),
                         document=FakeMedia("Ep 1.mkv", 100, "U1"))
        m2 = FakeMessage(mid=2, user=FakeUser(OWNER),
                         document=FakeMedia("Ep 2.mkv", 200, "U2"))
        await dl.dl_auto_link(client, m1)
        # Late m2 after m1 sent single reply -> batch deletes stale single reply cleanly
        assert len(m1.replies) == 1 and "Ep 1.mkv" in m1.replies[0]
        await dl.dl_auto_link(client, m2)
        await _asyncio.sleep(0.25)
        live = [m.text for m in m1.sent_msgs if not m.deleted]
        assert len(live) == 1, live
        text = live[0]
        assert "Ep 1.mkv" in text and "Ep 2.mkv" in text, text
        assert "<blockquote expandable>" in text, text
        assert m1.documents == [] and m2.documents == []
        assert len(client.copies) == 2
    run(main())


def test_batch_sixteen_file_burst_no_stray_single_reply():
    async def main():
        reset()
        _pool_on()
        dl.BATCH_DETECT_S = 0.05
        dl.BATCH_QUIET_S = 0.08
        client = FakeClient()
        msgs = [
            FakeMessage(mid=100 + i, user=FakeUser(OWNER),
                        document=FakeMedia(f"Show S01E{16 - i:02d}.mkv", 100 + i, f"U16_{i}"))
            for i in range(16)
        ]
        await _asyncio.gather(*(dl.dl_auto_link(client, m) for m in msgs))
        await _asyncio.sleep(0.3)
        live = [m.text for m in msgs[0].sent_msgs if not m.deleted]
        # Never emitted a standalone S01E16 single reply; only final Batch summary chunks remain live
        assert all("Batch" in t for t in live) and len(live) >= 1, live
        joined = "\n".join(live)
        for ep in range(1, 17):
            assert f"S01E{ep:02d}" in joined
        assert "S01E16" in joined and "S01E01" in joined
    run(main())


def test_batch_single_file_no_followup():
    async def main():
        reset()
        _pool_on()
        dl.BATCH_DETECT_S = 0.02
        dl.BATCH_QUIET_S = 0.05
        client = FakeClient()
        m1 = FakeMessage(mid=1, user=FakeUser(OWNER), document=FakeMedia())
        await dl.dl_auto_link(client, m1)
        await _asyncio.sleep(0.25)
        live = [m for m in m1.sent_msgs if not m.deleted]
        assert len(live) == 1 and m1.documents == []
    run(main())


def test_dedupe_put_records_index_metadata():
    async def main():
        reset()
        coll = FakeColl()
        dl._dedupe_coll = lambda: coll
        await dl._dedupe_put("U1", 5, "Name.mkv", 123)
        doc = coll.docs["U1"]
        assert doc["msg_id"] == 5 and doc["name"] == "Name.mkv" and doc["size"] == 123
        assert doc["pinned"] is False and doc["pooled_at"] > 0
        # Re-put (backfill) must not reset pooled_at or pinned
        doc["pinned"] = True
        stamp = doc["pooled_at"]
        await dl._dedupe_put("U1", 5, "Name.mkv", 123)
        assert coll.docs["U1"]["pinned"] is True
        assert coll.docs["U1"]["pooled_at"] == stamp
    run(main())


def _index_coll():
    now = _time.time()
    return FakeColl([
        {"_id": "UA", "msg_id": 11, "name": "Alpha.mkv", "size": 100,
         "pooled_at": now - 100, "pinned": True},
        {"_id": "UB", "msg_id": 12, "ts": now - 50},  # legacy doc, no metadata
        {"_id": "UC", "msg_id": 13, "name": "Beta Show.mkv", "size": 300,
         "pooled_at": now - 10, "pinned": False},
    ])


def test_index_docs_shape_sort_and_filter():
    async def main():
        reset()
        _pool_on()
        coll = _index_coll()
        dl._dedupe_coll = lambda: coll
        docs = await dl._index_docs()
        assert [d["msg_id"] for d in docs] == [13, 12, 11]  # newest first
        assert docs[1]["name"] == "DL post 12" and docs[1]["pinned"] is False
        assert docs[0]["pinned"] is False and docs[2]["pinned"] is True
        hits = await dl._index_docs("beta")
        assert [d["msg_id"] for d in hits] == [13]
    run(main())


def test_dl_list_command_replies_with_links():
    async def main():
        reset()
        _pool_on()
        dl._dedupe_coll = lambda: _index_coll()
        msg = FakeMessage(user=FakeUser(OWNER))
        msg.command = ["dl", "list"]
        await dl.dl_command(FakeClient(), msg)
        assert len(msg.replies) == 1
        text = msg.replies[0]
        assert "DL Index" in text and "Alpha.mkv" in text and "📌" in text, text
        assert "/dl/TOK-111/ENC123/" in text
    run(main())


def test_dl_pin_and_unpin_by_reply():
    async def main():
        reset()
        store = _pool_on(dedupe_doc={"msg_id": 9001, "name": "TDH - S3 E27.mkv"})
        coll = FakeColl([{"_id": "UNIQ1", "msg_id": 9001}])
        dl._dedupe_coll = lambda: coll
        target = FakeMessage(mid=7, user=FakeUser(OWNER), document=FakeMedia())
        msg = FakeMessage(user=FakeUser(OWNER), reply_to=target)
        msg.command = ["dl", "pin"]
        await dl.dl_command(FakeClient(), msg)
        assert coll.docs["UNIQ1"]["pinned"] is True
        assert "Pinned" in msg.replies[0]
        msg2 = FakeMessage(user=FakeUser(OWNER), reply_to=target)
        msg2.command = ["dl", "unpin"]
        await dl.dl_command(FakeClient(), msg2)
        assert coll.docs["UNIQ1"]["pinned"] is False
    run(main())


def test_expired_msg_ids_rules():
    now = 1_000_000_000.0
    docs = [
        {"msg_id": 1, "pooled_at": now - 40 * 86400},                    # old -> expired
        {"msg_id": 2, "pooled_at": now - 40 * 86400, "pinned": True},    # pinned -> kept
        {"msg_id": 3, "pooled_at": now - 5 * 86400},                     # fresh -> kept
        {"msg_id": 4, "ts": now - 90 * 86400},                           # legacy ts -> expired
    ]
    assert dl.expired_msg_ids(docs, 30, now) == [1, 4]
    assert dl.expired_msg_ids(docs, 0, now) == []  # 0 = never


def test_html_escaped_in_userbot_link_and_check_and_dllist():
    async def main():
        reset()
        tricky = FakeMedia(file_name="A&B <1080p>.mkv")
        msg = FakeMessage(user=FakeUser(OWNER), document=tricky)
        await dl.dl_auto_link(FakeClient(), msg)
        assert len(msg.replies) == 1
        assert "A&amp;B &lt;1080p&gt;.mkv" in msg.replies[0]

        target = FakeMessage(mid=42, user=FakeUser(OWNER), document=tricky)
        chk = FakeMessage(mid=43, user=FakeUser(OWNER), reply_to=target)
        STUBS.doctor.file_ids_error = RuntimeError("<bad & error>")
        await dl.dl_check_command(FakeClient(), chk)
        assert len(chk.replies) == 1
        assert "A&amp;B &lt;1080p&gt;.mkv" in chk.replies[0]
        assert "&lt;bad &amp; error&gt;" in chk.replies[0]

        _pool_on()
        coll = _index_coll()
        dl._dedupe_coll = lambda: coll
        lm = FakeMessage(user=FakeUser(OWNER))
        lm.command = ["dllist", "Alpha"]
        await dl.dl_list_command(FakeClient(), lm)
        assert len(lm.replies) == 1 and "Alpha.mkv" in lm.replies[0]
    run(main())


def test_dl_sweep_batches_and_serializes_concurrent_calls():
    import asyncio
    import time

    async def main():
        reset()
        now = time.time()
        docs = []
        for i in range(1, 621):
            # Half old (>40d) across all batches (including past 500), half fresh
            age = 40 * 86400 if i % 2 == 0 else 86400
            docs.append({
                "_id": f"ID{i}",
                "msg_id": i,
                "name": f"File{i}.mkv",
                "pooled_at": now - age,
                "pinned": False,
                "extra_blob": "x" * 64,
            })
        coll = FakeColl(docs)
        dl._dedupe_coll = lambda: coll
        _pool_on()
        STUBS.settings.dl_expire_days = 30

        deleted_batches = []

        class _SweepBot:
            async def delete_messages(self, chat_id, msg_ids):
                deleted_batches.append(list(msg_ids))
                await asyncio.sleep(0.01)

            async def get_messages(self, chat_id, msg_ids):
                return [
                    SimpleNamespace(id=mid, empty=False, document=True, video=None)
                    for mid in msg_ids
                ]

        STUBS.botmod.StreamBot = _SweepBot()
        # Run two sweeps concurrently — lock must serialize them cleanly
        r1, r2 = await asyncio.gather(dl._run_sweep(), dl._run_sweep())
        total_deleted = r1[0] + r2[0]
        assert total_deleted == 310, f"expected 310 expired deletions, got {(r1, r2)}"
        assert all(len(b) <= 100 for b in deleted_batches), deleted_batches
        assert len(coll.docs) == 310
    run(main())


def test_index_docs_top_limit_and_projection_fallback():
    async def main():
        reset()
        docs = [
            {"_id": f"U{i}", "msg_id": i, "name": f"Ep {i:03d}.mkv", "size": i * 10, "pooled_at": float(i), "pinned": i == 99}
            for i in range(1, 101)
        ]
        # FakeColl without projection arg falls back smoothly
        coll_no_proj = FakeColl(docs)
        dl._dedupe_coll = lambda: coll_no_proj
        top3 = await dl._index_docs(limit=3)
        assert [d["msg_id"] for d in top3] == [100, 99, 98], top3
        assert top3[1]["pinned"] is True
        assert await dl._index_docs(limit=0) == []

        # Motor-shaped collection supporting projection kw/positional arg
        seen_projections = []

        class ProjColl(FakeColl):
            def find(self, query, projection=None):
                seen_projections.append(projection)
                return super().find(query)

        coll_proj = ProjColl(docs)
        dl._dedupe_coll = lambda: coll_proj
        filtered = await dl._index_docs(query="05", limit=2)
        assert seen_projections and seen_projections[0] == dl._INDEX_PROJECTION
        assert [d["msg_id"] for d in filtered] == [59, 58], filtered
    run(main())


def test_dl_jobs_tracker_and_helpers():
    saved_mods = dict(sys.modules)
    try:
        reset()
        dj = load_module("dl_jobs_under_test", ROOT / "Backend/helper/dl_jobs.py")

        async def main():
            # BackgroundJobTracker: eviction, generation guard, finalize_total, throttling, cancel
            tr = dj.BackgroundJobTracker(max_jobs=2, throttle_s=10.0)
            events = []

            async def _on_prog(job):
                events.append((job["job_id"], job["state"], job["done"]))

            j1 = tr.register("j1", 2, "saving", on_progress=_on_prog)
            j2 = tr.register("j2", 1, "saving")
            j3 = tr.register("j3", 1, "saving")
            assert "j1" not in tr.jobs and set(tr.jobs.keys()) == {"j2", "j3"}

            tr.finalize_total("j2", 0)
            assert "j2" not in tr.jobs
            tr.finalize_total("j3", 4)
            assert tr.jobs["j3"]["total"] == 4

            j4 = tr.register("j4", 2, "saving", on_progress=_on_prog)
            await tr.notify_progress(j4, force=False)  # first call runs (last_edit_ts was 0)
            await tr.notify_progress(j4, force=False)  # throttled
            assert len(events) == 1
            await tr.notify_progress(j4, force=True)   # forced bypasses throttle
            assert len(events) == 2

            marked = tr.mark_cancelled(["j4"], from_state="saving", to_state="cancelled", dispatch_async=False)
            assert len(marked) == 1 and j4["state"] == "cancelled"

            old_gen = tr.generation
            tr.clear()
            assert tr.generation == old_gen + 1 and tr.get("j4") is None

            # real_stream_active() ignores prewarm streams, detects real active streams
            cdl = types.ModuleType("Backend.helper.custom_dl")
            cdl.ACTIVE_STREAMS = {
                "pw1": {"status": "active", "meta": {"prewarm": True}},
            }
            sys.modules["Backend.helper.custom_dl"] = cdl
            assert dj.real_stream_active() is False
            cdl.ACTIVE_STREAMS["r1"] = {"status": "active", "meta": {"title": "Ep 1"}}
            assert dj.real_stream_active() is True

            # notify_dm sends HTML via StreamBot
            sent = []

            class _Bot:
                async def send_message(self, chat_id, text, **kw):
                    sent.append((chat_id, text, kw))

            STUBS.botmod.StreamBot = _Bot()
            await dj.notify_dm(111, 22, "<b>ok</b>")
            assert len(sent) == 1 and sent[0][0] == 111 and sent[0][1] == "<b>ok</b>"

        run(main())
    finally:
        sys.modules.clear()
        sys.modules.update(saved_mods)


def test_dl_common_resolve_streamer_prefers_stream_pool_and_falls_back():
    saved_mods = dict(sys.modules)
    try:
        reset()

        async def main():
            STUBS.botmod.multi_clients = {0: "C0"}
            sp = types.ModuleType("Backend.helper.stream_pool")
            sp.select_best_client = lambda dc=0: 0
            sp.get_streamer = lambda cli, idx: ("FROM_POOL", cli, idx)
            sp.get_userbot_streamer = lambda: ("UB_POOL",)
            sp.get_parallel_prefetch = lambda n: (2, 3)

            async def _gather_pool(*a, **k):
                return ["EXTRA_POOL"]

            sp.gather_extra_clients = _gather_pool
            sys.modules["Backend.helper.stream_pool"] = sp

            st, idx, extras, par, pf = await dl._c.resolve_streamer(use_userbot=False, chat_id=1, msg_id=2)
            assert st == ("FROM_POOL", "C0", 0) and extras == ["EXTRA_POOL"] and (par, pf) == (2, 3)

            # Remove stream_pool -> falls back cleanly to Backend.fastapi.routes.stream_routes
            sys.modules.pop("Backend.helper.stream_pool", None)
            sr = types.ModuleType("Backend.fastapi.routes.stream_routes")
            sr.select_best_client = lambda dc=0: 0
            sr._get_streamer = lambda cli, idx: ("FROM_ROUTES", cli, idx)
            sr._get_userbot_streamer = lambda: ("UB_ROUTES",)
            sr.get_parallel_prefetch = lambda n: (1, 1)

            async def _gather_routes(*a, **k):
                return []

            sr.gather_extra_clients = _gather_routes
            sys.modules["Backend.fastapi"] = types.ModuleType("Backend.fastapi")
            sys.modules["Backend.fastapi.routes"] = types.ModuleType("Backend.fastapi.routes")
            sys.modules["Backend.fastapi.routes.stream_routes"] = sr

            # Block real Backend.helper.stream_pool file import by setting None entry -> ImportError triggers fallback
            sys.modules["Backend.helper.stream_pool"] = None
            st2, *_ = await dl._c.resolve_streamer(use_userbot=False, chat_id=1, msg_id=2)
            assert st2 == ("FROM_ROUTES", "C0", 0)

        run(main())
    finally:
        sys.modules.clear()
        sys.modules.update(saved_mods)


def test_refactored_local_download_and_prewarm_plugins():
    saved_mods = dict(sys.modules)
    try:
        reset()

        class _Btn:
            def __init__(self, text, callback_data=None, url=None):
                self.text = text
                self.callback_data = callback_data
                self.url = url

        class _Markup:
            def __init__(self, rows):
                self.inline_keyboard = rows

        class _PyroClient(STUBS.Client):
            cb_handlers = []

            @classmethod
            def on_callback_query(cls, flt=None):
                def deco(fn):
                    cls.cb_handlers.append(fn)
                    return fn
                return deco

        sys.modules["pyrogram"].Client = _PyroClient
        sys.modules["pyrogram"].filters = SimpleNamespace(
            private=_Filter(), document=_Filter(), video=_Filter(),
            command=lambda *a, **k: _Filter(),
            regex=lambda *a, **k: _Filter(),
        )
        pt = sys.modules["pyrogram.types"]
        pt.InlineKeyboardButton = _Btn
        pt.InlineKeyboardMarkup = _Markup
        pt.CallbackQuery = object
        sys.modules.setdefault("aiofiles", types.ModuleType("aiofiles"))

        ls_mod = load_module("ls_plug_test", ROOT / "Backend/helper/local_storage.py")
        pw_mod = load_module("pw_plug_test", ROOT / "Backend/helper/prewarm.py")
        dj_mod = load_module("dj_plug_test", ROOT / "Backend/helper/dl_jobs.py")
        sb_mod = sys.modules["Backend.helper.stream_buffer"]
        sb_mod.get_policy = lambda: SimpleNamespace(enabled=True, profile="balanced", workers=4, per_client_cap=4, cache_mb=48)
        sb_mod.get_cache = lambda: SimpleNamespace(delete_many=lambda keys: 0, has_all=lambda keys: False)
        sb_mod.cache_key = lambda *a: a

        cdl = types.ModuleType("Backend.helper.custom_dl")
        cdl.ACTIVE_STREAMS = {}

        sys.modules.update({
            "Backend.helper.local_storage": ls_mod,
            "Backend.helper.prewarm": pw_mod,
            "Backend.helper.dl_jobs": dj_mod,
            "Backend.helper.custom_dl": cdl,
        })

        plugins_pkg = types.ModuleType("Backend.pyrofork.plugins")
        plugins_pkg.__path__ = [str(ROOT / "Backend/pyrofork/plugins")]
        sys.modules["Backend.pyrofork.plugins"] = plugins_pkg

        common_mod = load_module("Backend.pyrofork.plugins._dl_common", ROOT / "Backend/pyrofork/plugins/_dl_common.py")
        dl_mod = load_module("Backend.pyrofork.plugins.dl_link", ROOT / "Backend/pyrofork/plugins/dl_link.py")
        pw_hooks = load_module("Backend.pyrofork.plugins.prewarm_hooks", ROOT / "Backend/pyrofork/plugins/prewarm_hooks.py")
        ld_hooks = load_module("Backend.pyrofork.plugins.local_download_hooks", ROOT / "Backend/pyrofork/plugins/local_download_hooks.py")
        plugins_pkg._dl_common = common_mod
        plugins_pkg.dl_link = dl_mod
        plugins_pkg.prewarm_hooks = pw_hooks
        plugins_pkg.local_download_hooks = ld_hooks

        assert not hasattr(ld_hooks, "_current_batch_states")
        assert not hasattr(ld_hooks, "_cancel_all")
        for sym in (
            "build_single_dl_markup", "build_batch_dl_markup", "build_saved_dl_markup",
            "dlact_callback", "_advance_save_job", "register_save_job", "get_save_job_toast",
            "cancel_local_downloads", "clear_local_downloads", "local_storage_snapshot",
            "_valid_tg_button_url", "_MSG_LIVE", "_SAVE_JOBS",
            "_remember_msg_live", "_live_msg_route", "_live_msg_states",
        ):
            assert hasattr(ld_hooks, sym), sym
        for sym in (
            "_advance_job", "register_warm_job", "get_warm_job_toast", "clear_prewarm",
            "is_already_warmed", "enqueue_prewarm_direct", "is_warm_job_active", "_run_warm",
            "_PREWARM_JOBS",
        ):
            assert hasattr(pw_hooks, sym), sym

        coll = FakeColl()
        sys.modules["Backend.db"].dbs = {"tracking": {
            "local_media_map": coll,
            "dl_playlists": FakeColl(),
            "dl_link_map": FakeColl(),
        }}

        STUBS.settings.local_dl_enabled = True
        STUBS.settings.local_dl_dir = "/tmp/dl-test"
        STUBS.settings.local_dl_max_gb = 20
        STUBS.settings.local_dl_expire_days = 3
        STUBS.settings.lan_base_url = "http://192.168.1.50:8000"
        STUBS.settings.lan_mode = "both"
        STUBS.settings.prewarm_enabled = True
        STUBS.settings.prewarm_head_mb = 16
        STUBS.settings.prewarm_tail_mb = 4
        STUBS.settings.dl_channel_id = str(DL_ID)
        STUBS.settings.to_dict = lambda: dict(vars(STUBS.settings))

        async def main():
            # /prewarm pool enqueue honors dl_link._pool_copy override + status/cancel/clear
            async def _fake_pool_copy(cli, tgt, dl_id):
                return 777, False

            dl_mod._pool_copy = _fake_pool_copy
            pw_hooks._ensure_worker = lambda: None
            m_pw = FakeMessage(user=FakeUser(OWNER), reply_to=FakeMessage(mid=5, user=FakeUser(OWNER), document=FakeMedia()))
            m_pw.command = ["prewarm"]
            await pw_hooks.prewarm_command(FakeClient(), m_pw)
            assert m_pw.replies and "Queued Pre-Warm" in m_pw.replies[0]

            m_st = FakeMessage(user=FakeUser(OWNER))
            m_st.command = ["prewarm", "status"]
            await pw_hooks.prewarm_command(FakeClient(), m_st)
            assert "Pre-Warm Status" in m_st.replies[0]

            m_can = FakeMessage(user=FakeUser(OWNER))
            m_can.command = ["prewarm", "cancel"]
            await pw_hooks.prewarm_command(FakeClient(), m_can)
            assert "Pre-Warm cancelled" in m_can.replies[0]

            m_clr = FakeMessage(user=FakeUser(OWNER))
            m_clr.command = ["clearprewarm"]
            await pw_hooks.clear_prewarm_command(FakeClient(), m_clr)
            assert "Pre-Warm cleared" in m_clr.replies[0]

            # /download status/list/cancel/clear + dlact_callback ops (noop, rt, sv, sb, wb, rb)
            ld_hooks._ensure_worker = lambda: None
            m_dl_st = FakeMessage(user=FakeUser(OWNER))
            m_dl_st.command = ["download", "status"]
            await ld_hooks.local_download_command(FakeClient(), m_dl_st)
            assert "Local Storage Status" in m_dl_st.replies[0]

            m_dl_ls = FakeMessage(user=FakeUser(OWNER))
            m_dl_ls.command = ["downloads"]
            await ld_hooks.local_download_command(FakeClient(), m_dl_ls)
            assert "No saved local files yet" in m_dl_ls.replies[0]

            answers = []

            class _CQ:
                def __init__(self, uid, data, msg):
                    self.from_user = FakeUser(uid)
                    self.data = data
                    self.message = msg

                async def answer(self, text="", show_alert=False):
                    answers.append((text, show_alert))

            card = SimpleNamespace(
                id=300, chat=SimpleNamespace(id=OWNER), text="init",
                reply_to_message=FakeMessage(mid=10, user=FakeUser(OWNER), document=FakeMedia()),
                reply_markup=ld_hooks.build_single_dl_markup(DL_ID, 501, token="TOK", encoded="ENC", name="Ep.mkv"),
            )

            async def _edit_text(txt, **kw):
                card.text = txt
                if "reply_markup" in kw:
                    card.reply_markup = kw["reply_markup"]

            async def _edit_mk(mk):
                card.reply_markup = mk

            card.edit_text = _edit_text
            card.edit_reply_markup = _edit_mk

            await ld_hooks.dlact_callback(FakeClient(), _CQ(OWNER, "dlact:noop", card))
            assert answers[-1] == ("", False)

            await ld_hooks.dlact_callback(FakeClient(), _CQ(OWNER, f"dlact:rt:{DL_ID}:501:lan", card))
            assert answers[-1][0] == "Route: LAN" and "192.168.1.50:8000" in card.text

            await ld_hooks.dlact_callback(FakeClient(), _CQ(OWNER, f"dlact:sv:{DL_ID}:501", card))
            assert "Saving" in answers[-1][0]
            assert any(b.text == "↓ 0%" for b in card.reply_markup.inline_keyboard[0])

            ld_hooks.cancel_local_downloads(None)
            assert ld_hooks._SAVE_JOBS[f"s:{DL_ID}:501"]["state"] == "cancelled"

        run(main())
    finally:
        sys.modules.clear()
        sys.modules.update(saved_mods)
        dl._c.register_dl_link_module(dl)


def test_floodwait_retry_pool_dm_cleanup_and_save_part_resume():
    reset()
    STUBS.settings.dl_channel_id = str(DL_ID)

    # 1) call_with_flood_wait retries FloodWait and notifies on_wait callback
    waits = []
    attempts = {"n": 0}

    async def _flaky_copy(*args, **kwargs):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("FLOOD_WAIT_0: wait of 0 seconds required")
        return 808, False

    async def _check_fw_and_dm():
        orig_sleep = dl._c.asyncio.sleep
        dl._c.asyncio.sleep = lambda _s: orig_sleep(0)
        try:
            res = await dl._c.call_with_flood_wait(
                _flaky_copy, on_wait=lambda s: orig_sleep(0) if waits.append(s) is None else None
            )
            assert res == (808, False) and attempts["n"] == 2 and waits == [1.0]
        finally:
            dl._c.asyncio.sleep = orig_sleep

        # 2) Pool mode auto-deletes forwarded DM messages cleanly; Userbot mode keeps them
        deleted_batches = []

        class _PoolClient(FakeClient):
            async def copy_message(self, chat_id, from_chat_id, message_id):
                return SimpleNamespace(id=9000 + message_id)

            async def delete_messages(self, chat_id, msg_ids):
                deleted_batches.append((chat_id, list(msg_ids)))

        c = _PoolClient()
        m = FakeMessage(mid=42, user=FakeUser(OWNER), document=FakeMedia("Ep01.mkv", 2048, "UQ_DEL1"))
        await dl._send_pool_link(c, m, m, "TOK1", DL_ID)
        assert deleted_batches == [(OWNER, [42])]

        deleted_batches.clear()
        STUBS.settings.dl_channel_id = ""
        m_ub = FakeMessage(mid=43, user=FakeUser(OWNER), document=FakeMedia("Ep02.mkv", 2048, "UQ_UB1"))
        await dl.send_link(c, m_ub, m_ub)
        assert deleted_batches == []  # Userbot mode NEVER deletes source DM files
        STUBS.settings.dl_channel_id = str(DL_ID)

    run(_check_fw_and_dm())

    # 3) Local Save Option A: real_stream_active pauses keeping .part & resumes from aligned offset
    import os
    import tempfile
    import aiofiles
    saved_mods = dict(sys.modules)
    try:
        sys.modules["aiofiles"] = aiofiles
        ls_mod = load_module("Backend.helper.local_storage", ROOT / "Backend/helper/local_storage.py")
        dj_mod = load_module("Backend.helper.dl_jobs", ROOT / "Backend/helper/dl_jobs.py")
        cdl = types.ModuleType("Backend.helper.custom_dl")
        cdl.ACTIVE_STREAMS = {}
        helper_pkg = sys.modules.setdefault("Backend.helper", types.ModuleType("Backend.helper"))
        helper_pkg.local_storage = ls_mod
        helper_pkg.dl_jobs = dj_mod
        helper_pkg.custom_dl = cdl
        sys.modules.update({
            "Backend.helper.local_storage": ls_mod,
            "Backend.helper.dl_jobs": dj_mod,
            "Backend.helper.custom_dl": cdl,
        })
        plugins_pkg = types.ModuleType("Backend.pyrofork.plugins")
        plugins_pkg.__path__ = [str(ROOT / "Backend/pyrofork/plugins")]
        sys.modules["Backend.pyrofork.plugins"] = plugins_pkg
        common_mod = load_module("Backend.pyrofork.plugins._dl_common", ROOT / "Backend/pyrofork/plugins/_dl_common.py")
        plugins_pkg._dl_common = common_mod
        ld_hooks = load_module("Backend.pyrofork.plugins.local_download_hooks", ROOT / "Backend/pyrofork/plugins/local_download_hooks.py")
        coll = FakeColl()
        sys.modules["Backend.db"].dbs = {"tracking": {
            "local_media_map": coll,
            "dl_playlists": FakeColl(),
            "dl_link_map": FakeColl(),
        }}

        with tempfile.TemporaryDirectory() as tmpd:
            STUBS.settings.local_dl_enabled = True
            STUBS.settings.local_dl_dir = tmpd
            STUBS.settings.local_dl_max_gb = 20
            STUBS.settings.local_dl_expire_days = 3
            STUBS.settings.to_dict = lambda: dict(vars(STUBS.settings))

            chunk_sz = ld_hooks._DL_CHUNK_BYTES
            full_data = (b"A" * chunk_sz) + (b"B" * (chunk_sz // 2))
            total_sz = len(full_data)
            streaming_now = {"active": False}
            offsets_seen = []

            class _FakeStreamer:
                async def get_file_properties(self, chat_id, message_id):
                    return SimpleNamespace(file_size=total_sz, mime_type="video/x-matroska")

                async def prefetch_stream(self, **kw):
                    off = kw["offset"]
                    offsets_seen.append(off)

                    async def _gen():
                        if off == 0:
                            yield full_data[:chunk_sz]
                            streaming_now["active"] = True
                            yield b"IGNORED_BECAUSE_YIELDED"
                        else:
                            yield full_data[off:]

                    return _gen()

            orig_res = ld_hooks._c.resolve_streamer
            orig_rsa = ld_hooks.real_stream_active
            async def _fake_res(**_k):
                return (_FakeStreamer(), 0, [], 1, 1)
            ld_hooks._c.resolve_streamer = _fake_res
            ld_hooks.real_stream_active = lambda: streaming_now["active"]

            async def _run_pause_resume():
                ld_hooks._queue.clear()
                ld_hooks._queued_keys.clear()
                ld_hooks._SAVE_JOBS.clear()
                progress_events = []
                it = ld_hooks.DownloadItem(
                    key="1:777", chat_id=1, msg_id=777, size=total_sz, name="ResumeEp.mkv",
                    mime_type="video/x-matroska", file_unique_id="UQ_RES", use_userbot=False,
                    token="TOK", encoded="ENC", reply_chat_id=1, reply_msg_id=1,
                    silent=True, job_id="s:1:777",
                )
                async def _rec_prog(j):
                    progress_events.append(j["state"])
                ld_hooks.register_save_job("s:1:777", 1, on_progress=_rec_prog)
                orig_sleep = ld_hooks.asyncio.sleep
                ld_hooks.asyncio.sleep = lambda _s: orig_sleep(0)
                try:
                    await ld_hooks._run_download(it)
                    # Paused mid-transfer: .part stays intact, state is "paused" (not restarted at 0%)
                    part_p = os.path.join(tmpd, "ResumeEp.mkv.part")
                    assert os.path.isfile(part_p) and os.path.getsize(part_p) == chunk_sz
                    assert ld_hooks._SAVE_JOBS["s:1:777"]["state"] == "paused"
                    assert "Paused" in (ld_hooks.get_save_job_toast("s:1:777") or "")
                    # Subsequent 5s poll while streaming stays active MUST NOT spam Telegram with paused edits
                    paused_before = progress_events.count("paused")
                    paused_item = ld_hooks._queue.popleft()
                    ld_hooks._queued_keys.discard(paused_item.key)
                    await ld_hooks._run_download(paused_item)
                    assert progress_events.count("paused") == paused_before
                    # Stop streaming -> resume from offset == chunk_sz and complete!
                    streaming_now["active"] = False
                    resumed_item = ld_hooks._queue.popleft()
                    ld_hooks._queued_keys.discard(resumed_item.key)
                    await ld_hooks._run_download(resumed_item)
                    assert offsets_seen == [0, chunk_sz], offsets_seen
                    final_p = os.path.join(tmpd, "ResumeEp.mkv")
                    assert os.path.isfile(final_p) and open(final_p, "rb").read() == full_data
                    assert ld_hooks._SAVE_JOBS["s:1:777"]["state"] == "ready"
                    # Cancelling a paused queued download transitions state to cancelled
                    ld_hooks.register_save_job("s:1:778", 1)
                    ld_hooks._SAVE_JOBS["s:1:778"]["state"] = "paused"
                    it2 = ld_hooks.DownloadItem(
                        key="1:778", chat_id=1, msg_id=778, size=1024, name="Can.mkv",
                        mime_type="video/x-matroska", file_unique_id="UQ_C", use_userbot=False,
                        token="TOK", encoded="ENC", reply_chat_id=1, reply_msg_id=1,
                        silent=True, job_id="s:1:778",
                    )
                    ld_hooks._queue.append(it2)
                    ld_hooks._queued_keys.add(it2.key)
                    assert ld_hooks.cancel_local_downloads("1:778") == 1
                    assert ld_hooks._SAVE_JOBS["s:1:778"]["state"] == "cancelled"
                finally:
                    ld_hooks.asyncio.sleep = orig_sleep

            try:
                run(_run_pause_resume())
            finally:
                ld_hooks._c.resolve_streamer = orig_res
                ld_hooks.real_stream_active = orig_rsa
    finally:
        sys.modules.clear()
        sys.modules.update(saved_mods)
        dl._c.register_dl_link_module(dl)


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for fn in fns:
        fn()
        print(f"PASS {fn.__name__}")
    print(f"{len(fns)} dl_link tests passed")
