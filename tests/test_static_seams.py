"""Static seam tests: donation removal, real integration seams, and settings hygiene.

These inspect the actual files in this repo (no external patch files) so
any accidental break in a seam fails loudly.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8", errors="ignore")


def test_donation_removed():
    for rel in (
        "Backend/fastapi/routes/stremio_routes.py",
        "Backend/fastapi/templates/base.html",
        "README.md",
        "docs/index.html",
        "docs/setup.html",
    ):
        text = read(rel)
        assert "donate.weebzonex" not in text, rel
        assert "_donation" not in text, rel


def test_streamer_factory_seam():
    text = read("Backend/fastapi/routes/stream_routes.py")
    assert "BufferedByteStreamer(tg_client, index)" in text
    assert "BufferedByteStreamer(botmod.Userbot, USERBOT_CLIENT_INDEX)" in text


def test_settings_defaults_and_reinit_seam():
    text = read("Backend/helper/settings_manager.py")
    for key in ("buffer_enabled", "buffer_profile", "buffer_adaptive",
                "buffer_readahead_mb", "buffer_workers", "buffer_cache_mb",
                "buffer_disk_cache_mb", "buffer_seek_burst",
                "buffer_stall_timeout", "flood_alert_enabled",
                "prewarm_enabled", "prewarm_head_mb", "prewarm_tail_mb",
                "dl_channel_id", "dl_expire_days",
                "library_enabled", "library_channels", "library_bridge_secret"):
        assert f'"{key}"' in text, key
    assert "refresh_policy(new)" in text
    assert '"library_channels"' in text.split("_all_channel_ids")[1].split("def _sync_channel_titles")[0]


def test_settings_api_validation_seam():
    text = read("Backend/fastapi/routes/api_routes.py")
    assert '"buffer_enabled", "buffer_adaptive"' in text
    assert "_buffer_ranges" in text
    assert "buffer_profile must be conservative, balanced, aggressive or custom" in text
    assert '"prewarm_head_mb"' in text and '"prewarm_tail_mb"' in text
    assert 'payload["dl_channel_id"], "DL channel"' in text
    assert '"DL": _norm_ids' in text
    assert 'add(s.dl_channel_id, "dl")' in text
    assert 'add(ch, "library")' in text
    assert "clear_buffer_cache_api" in text


def test_settings_page_cards_and_approver_visibility():
    html = read("Backend/fastapi/templates/settings.html")
    for element_id in (
        "buffer_enabled", "buffer_profile", "buffer_adaptive",
        "buffer_readahead_mb", "buffer_workers",
        "buffer_cache_mb", "buffer_disk_cache_mb",
        "buffer_seek_burst", "buffer_stall_timeout",
        "flood_alert_enabled", "buffer-fields", "buffer-estimate",
        "clear-buffer-cache-btn",
        "prewarm_enabled", "prewarm_head_mb", "prewarm_tail_mb",
        "dl_channel_id", "dl_channel_id_clear", "dl_expire_days",
        "approver_ids_items", "approver_ids_new",
        "library_enabled", "library_bridge_secret", "library_channels_items",
    ):
        assert f'id="{element_id}"' in html, element_id
    # Approver IDs must live outside the hidden sub-fields div so dual accounts work with subscriptions off.
    sub_block = html.split('id="sub-fields"')[1].split("<!-- ── Telegram User Session")[0]
    assert 'id="approver_ids_items"' not in sub_block
    assert "buffer_health" in html
    assert "prewarm_health" in html


def test_js_presets_match_engine_profiles():
    import re
    import sys
    sys.path.insert(0, str(ROOT / "tests"))
    from _loader import load_stream_buffer

    sb = load_stream_buffer()
    html = read("Backend/fastapi/templates/settings.html")
    block = re.search(r"BUFFER_PRESETS = \{(.*?)\};", html, re.S).group(1)
    for name, prof in sb.PROFILES.items():
        m = re.search(name + r":\s*\{\s*readahead:\s*(\d+),\s*workers:\s*(\d+),\s*cache:\s*(\d+)", block)
        assert m, name
        js = tuple(int(x) for x in m.groups())
        engine = (prof["readahead_mb"], prof["workers"], prof["cache_mb"])
        assert js == engine, (name, js, engine)


def test_bot_commands_and_dl_link_seams():
    pyro = read("Backend/helper/pyro.py")
    for cmd in ('"start"', '"set"', '"dl"', '"dllist"', '"prewarm"', '"check"'):
        assert f"BotCommand({cmd}" in pyro, cmd
    dl = read("Backend/pyrofork/plugins/dl_link.py")
    assert "dl_auto_link" in dl and "dl_command" in dl and "dl_list_command" in dl
    assert "set_bot_commands" not in dl
    start = read("Backend/pyrofork/plugins/start.py")
    assert "approver_ids" in start


def test_backup_excludes_all_secrets():
    bk = read("Backend/helper/backup.py")
    for key in ("admin_password", "session_secret", "library_bridge_secret"):
        assert f'"{key}"' in bk, key


def test_startup_policy_and_library_core_seams():
    main_py = read("Backend/__main__.py")
    assert "refresh_policy(SettingsManager.current().to_dict())" in main_py
    fastapi_main = read("Backend/fastapi/main.py")
    assert "library_core_router" in fastapi_main
    assert "clear_buffer_cache_api" in fastapi_main
    tpl = read("Backend/fastapi/routes/template_routes.py")
    assert "buffer_health" in tpl and "prewarm_health" in tpl
    assert not (ROOT / "Backend/pyrofork/plugins/library_core/episode_meta.py").exists()
    assert "_title_source_kind" not in read("Backend/pyrofork/plugins/library_core/render.py")
    alerts = read("Backend/pyrofork/plugins/buffer_alerts.py")
    assert "set_flood_sender" in alerts and "flood_alert_enabled" in alerts
