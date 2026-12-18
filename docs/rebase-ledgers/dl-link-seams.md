# DL Link SEAM LEDGER — Phase 2 (Re-Base)

Base: pristine upstream `e4f11694a064729d76ac1c11c4b1975293cf8571` (v5.3.5), branch `rebase`,
on top of Phase 1 (Buffer) working state. Scope: DL Link plugin ONLY, per
`~/workspace/ts-own/docs/dl-link.md` and rebase plan Phase 2 (as amended).
This ledger equals the Phase-2 diff exactly: `git diff` on top of Phase 1 shows ONE
tracked file changed by this phase (`Backend/helper/pyro.py`, +5 / −0) plus the new
files below. Line numbers are NEW-file (post-edit) line numbers.

## New files (byte-copies of committed `origin/own` blobs, ts-own @ aebc1b6 — NEVER the working tree)

| File | Lines | Bytes | Blob hash (placed file verified = source blob) |
|---|---|---|---|
| `Backend/pyrofork/plugins/dl_link.py` | 1,211 | 48,468 | `f80b2f1054eef4737ef1aa9458db786b48224f7b` |
| `tests/test_dl_link.py` | 904 | 31,602 | `90fb8a450349702861ec83ab4ec7f9d02d3cc517` |

Source command: `git -C ~/workspace/ts-own show origin/own:<path>`. The ts-own working-tree
`dl_link.py` (uncommitted `/play` rewrite, WT hash 51af23f5…) was NOT used.
Test helper dependency `tests/_loader.py` and `tests/test_static_seams.py` were already
placed in Phase 1 and verified byte-identical to their committed `origin/own` blobs
(hashes 1c7ca4d4… and 4f09cdae… respectively) — unchanged by this phase.

## Seam 1 (the one upstream touch) — `Backend/helper/pyro.py` (+5 / −0)

- L341–345 (inside `commands = [...]`, after `BotCommand("set", …)` at L340):
  - L341: `+     # Menu entry for the DM Link plugin (handler: Backend/pyrofork/plugins/dl_link.py).`
  - L342: `+     # The list must live here: setup_bot_commands() wipes and rewrites it at`
  - L343: `+     # every startup, so a plugin registering itself at runtime loses the race.`
  - L344: `+     BotCommand("dl", "🔗 Stream/download link for a file"),`
  - L345: `+     BotCommand("check", "🩺 Pre-flight check for a file's link"),`

Fit proof: Lane A verified `pyro.py` is blob-identical between v5.3.4 and e4f1169; the
committed own-branch `pyro.py` differed from the Phase-1 assembly copy by exactly these
5 lines and nothing else. After this edit, `pyro.py` in BOTH rebase trees is byte-identical
to the committed `origin/own` blob: hash `a8e0b59736a761b2ba1098c915a1be4cde5246bf`.

Why here: `setup_bot_commands()` wipes and rewrites the bot command list at every
startup, so this list is the only place a `/dl` / `/check` menu entry survives a restart
(design `dl-link.md`). The handlers themselves live entirely in the plugin file.

## NOT touched (deliberately, Phase 2 scope)

- The DL Channel settings seams the design lists for pool mode in the full fork —
  `settings_manager.py` (`dl_channel_id` default + property + title sync),
  `templates/settings.html` (DL Channel card), `api_routes.py` (`-100…` validation,
  channel-overlap check, `dl` role in Bot Admin Manager) — belong to the Phase 4
  Settings workstream in this re-base (plan Phase 4 assembles "the DL Channel field").
  Until then the plugin reads the setting defensively:
  `_dl_channel_id()` uses `getattr(SettingsManager.current(), "dl_channel_id", None)`
  (dl_link.py L124–130), so the assembled tree runs in userbot mode and pool mode
  activates when Phase 4 lands the property — no plugin change needed then.
- `patches/integrate.patch`, `tools/reapply.sh` — not recreated in this phase
  (same as Phase 1).
- No other upstream file changed by this phase.

## Addendum — 2026-11-30: owner-ID misconfig + approver access (live incident fix)

Live DL was silently dead for the owner: `config.env` OWNER_ID held the
userbot's account id (@aliang3), so in owner-only mode `resolve_token`
returned None for Yan's real account (@shinuncut) — /dl and file sends
got total silence. Fix, deployed live 2026-11-30 14:10 IST and verified
working by Yan:
- config.env: OWNER_ID corrected to Yan's account; APPROVER_IDS set to
  the second account; settings doc `approver_ids` set to match.
- `dl_link.py` `resolve_token`: the owner-only branch now also serves
  configured approver IDs (the owner's other accounts).

## Addendum — `staging-rc` (through `b530bc9` + FastAPI cleanup)

- **`Backend/helper/pyro.py`**: bot command menu updated (`BotCommand` entries for
  `start`, `dl`, `dllist`, `prewarm`, `download`, `downloads`, `lan`, `check`,
  `clearcache`, `clearprewarm`, `cleardl`; dead `set` entry removed).
- **`Backend/helper/dl_jobs.py` & `Backend/pyrofork/plugins/_dl_common.py`**:
  - `dl_jobs.py` provides `BackgroundJobTracker`, `real_stream_active()`, `notify_dm()`,
    and `load_dl_common()` shared across Save and Pre-Warm plugins/background jobs.
  - `_dl_common.py` provides shared target/album expansion (`get_album_targets`,
    `resolve_media_target`, `UserbotUnavailableError`), `FloodWait` retry & DM cleanup
    helpers (`call_with_flood_wait`, `delete_dm_messages`), Pool-copy vs Userbot resolution,
    inline markup builders (`build_single_dl_markup`, `build_batch_dl_markup`,
    `build_saved_dl_markup`), live state/route tracking (`remember_msg_live`,
    `live_msg_route`, `live_msg_states`, `render_saved_card_text`, `safe_edit_markup`),
    and `resolve_streamer`/`get_cached_streamer` (checking `Backend.helper.stream_pool`
    first with fallback to `Backend.fastapi.routes.stream_routes`), eliminating the
    circular import between `dl_link.py` and `local_download_hooks.py`.
- **`Backend/pyrofork/plugins/dl_link.py` & `local_download_hooks.py`**:
  - Added `/dllist` (`dl_list_command`), `/download`, `/downloads`, `/lan`, `/cleardl`.
  - Added batch `FloodWait` pacing/retry updates, automatic cleanup of pooled DM
    upload messages in bot chat (keeping Userbot DM sources untouched), and chunk-aligned
    `.part` pause & resume on local downloads when live streaming activates.
  - Added album capture, hosted M3U playlist generation (`playlist_handler`), MX Player
    Pro & VLC 1-tap intent launchers (`/dl/{token}/mx/...`, `/dl/{token}/vlc/...`,
    `/dl/{token}/mx-playlist/{batch_id}`, `/dl/{token}/vlc-playlist/{batch_id}`),
    local phone-storage downloads (`local_media_map`, `/sdcard/Download/dl-links` default),
    LAN/Tailnet/Both stream base routing, and live inline button progress/route sync.
  - `local_download_hooks.py` dispatches `dlact_callback` via `_DLACT_OPS` per-op handlers
    (`_on_op_sv`, `_on_op_wm`, `_on_op_rt`, `_on_op_pn`, `_on_op_sb`, `_on_op_wb`,
    `_on_op_rb`) and `local_download_command` via `_DOWNLOAD_SUBCMDS`, backed by
    `BackgroundJobTracker` (`_SAVE_JOBS`) and `_dl_common`.
  - Note: `dl_link.py` retains `dl_auto_link`, `dl_command`, `dl_list_command`, and does
    not call `set_bot_commands` (`tests/test_static_seams.py`).
- **`Backend/helper/local_storage.py` & split helper modules**:
  - `Backend/helper/local_storage.py` focuses on `LocalPolicy`, `build_local_policy`,
    `RANGES`, Mongo `local_media_map` CRUD, `allocate_file_path`,
    `prune_expired_and_over_budget`, and `iter_local_file`, loading and re-exporting
    sibling modules via `Backend/helper/policy_utils.py` (`load_sibling`).
  - `Backend/helper/lan_routing.py`: `_is_lan_ipv4`, `detect_wifi_ip`,
    `detect_lan_base_url`, `resolve_stream_bases`, `primary_stream_base_url`,
    `resolve_request_base_url` (`LAN_MODES`).
  - `Backend/helper/playlists.py`: `extract_episode_info`, `natural_sort_key`,
    `render_m3u`, `save_playlist`, `get_playlist`, `update_playlist_messages`,
    `clear_playlists`.
  - `Backend/helper/player_launchers.py`: `build_player_intent_uri`,
    `build_mx_intent_uri`, `build_vlc_intent_uri`, `render_mx_launcher_html`,
    `render_vlc_launcher_html`, `render_batch_episodes_html`.
- **`Backend/fastapi/routes/stream_routes.py`**:
  - Added `playlist_handler` (`GET`/`HEAD /dl/{token}/playlist/{batch_id}.m3u`),
    `mx_launch_handler`, `vlc_launch_handler`, `mx_playlist_launch_handler`,
    `vlc_playlist_launch_handler`, and `_try_serve_local` two-pass local-storage fast
    path (with `X-Stream-Source: local`, `HEAD` support, and `touch_played` tracking).
  - Unified `media_streamer` + `global_media_streamer` into `_serve_single_telegram_file`,
    `virtual_media_streamer` + `global_virtual_media_streamer` into
    `_serve_virtual_telegram_file`, plus shared `_ensure_token_active`,
    `_require_playlist_doc`, and `_build_stream_meta` helpers.
- **`Backend/fastapi/routes/stremio_routes.py`**:
  - Wired `primary_stream_base_url` and `resolve_stream_bases` for LAN/Tailnet/Both
    stream URL generation.
- **`Backend/fastapi/routes/api_routes.py` & `Backend/fastapi/main.py`**:
  - Added `clear_dl_links_api` (`POST /api/admin/dl/clear`), `detect_lan_url_api`
    (`POST /api/admin/network/detect-lan`), `list_local_downloads_api`
    (`GET /api/admin/local-downloads`), `pin_local_download_api`
    (`POST /api/admin/local-downloads/pin`), `delete_local_download_api`
    (`DELETE /api/admin/local-downloads`), and `clear_local_downloads_api`
    (`POST /api/admin/local-downloads/clear`).
  - Settings validation in `update_settings_api` now validates `lan_base_url`,
    `lan_mode`, `local_dl_enabled`, `local_dl_dir` (defaulting to
    `local_storage.DEFAULT_LOCAL_DIR`), and clamps `local_dl_max_gb` /
    `local_dl_expire_days` via `local_storage.RANGES`.
- **Tests**: `tests/test_dl_link.py`, `tests/test_local_download_and_lan.py`,
  `tests/test_batch_albums_playlist_and_buttons.py`, `tests/test_clear_commands_and_live.py`,
  `tests/test_release_bugfixes.py`.
