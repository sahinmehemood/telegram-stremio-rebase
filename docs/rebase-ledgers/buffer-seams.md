# Buffer SEAM LEDGER — Phase 1 (Re-Base)

Base: pristine upstream `e4f11694a064729d76ac1c11c4b1975293cf8571` (v5.3.5), branch `rebase`.
Scope: Streaming Buffer plugin ONLY, per `docs/stream-buffer/DESIGN.md` §6 (6 seams).
This ledger equals `git diff` of the assembly tree exactly (verified: `git diff --stat`
= 6 upstream files, 278 insertions, 3 deletions; plus the new files below).
Line numbers are NEW-file (post-edit) line numbers unless marked "old".

## New files (plugin + tests, byte-copies of committed `origin/own` blobs, ts-own @ aebc1b6)

| File | Lines | Source |
|---|---|---|
| `Backend/helper/stream_buffer.py` | 856 | `git show origin/own:Backend/helper/stream_buffer.py` |
| `Backend/helper/buffered_streamer.py` | 578 | `git show origin/own:Backend/helper/buffered_streamer.py` |
| `tests/test_stream_buffer_core.py` | 188 | `git show origin/own:tests/test_stream_buffer_core.py` |
| `tests/test_buffered_streamer.py` | 219 | `git show origin/own:tests/test_buffered_streamer.py` |
| `tests/test_static_seams.py` | 266 | `git show origin/own:tests/test_static_seams.py` |
| `tests/_loader.py` | 223 | `git show origin/own:tests/_loader.py` (test helper imported by all three suites) |

## Seam 1 — `Backend/fastapi/routes/stream_routes.py` (+3 / −2)

- L20 (after old L19): `+ from Backend.helper.buffered_streamer import BufferedByteStreamer`
- L138 (old L137): `_streamer_by_client[tg_client] = ByteStreamer(tg_client, index)` →
  `BufferedByteStreamer(tg_client, index)` — inside `_get_streamer()`, the factory every
  pool client goes through.
- L476 (old L475): `_userbot_streamer = ByteStreamer(botmod.Userbot, USERBOT_CLIENT_INDEX)` →
  `BufferedByteStreamer(botmod.Userbot, USERBOT_CLIENT_INDEX)` — inside `_get_userbot_streamer()`.

  New-base adaptation (Gate 0 Lane A): upstream v5.3.5 indirects the client pool through
  `_pool: ContextVar` + `_clients()` (stream_routes L43, L92–93). The seam needs NO pool
  change: `media_streamer` builds the primary streamer via `_get_streamer(_clients()[index], index)`
  (L158) and `extra_clients_for_stream` via `_get_streamer(ec_client, ec_idx)` over `_clients()`
  (L380–386), then passes them into `prefetch_stream(..., extra_clients=...)` (L397–412).
  Swapping the class inside the two factories therefore covers owner pool AND per-user
  own-bots pools; the adapter never reads `multi_clients` itself.

## Seam 2 — `Backend/helper/settings_manager.py` (+86 / −0)

- L8: `+ from Backend.helper.stream_buffer import RANGES as _BUFFER_RANGES`
- L67–77 (`_DEFAULTS`, after `"fanart_low_res_poster"`): buffer keys —
  `buffer_enabled=True`, `buffer_profile="balanced"`, `buffer_adaptive=True`,
  `buffer_readahead_mb=16`, `buffer_workers=4`, `buffer_cache_mb=48`,
  `buffer_disk_cache_mb=512`, `buffer_seek_burst=True`, `buffer_stall_timeout=90`,
  `flood_alert_enabled=False`. No collision with upstream's new `helper_tokens` key.
- L320–374 (`class Settings`, before `#----- Lists`): `_buffer_int()` clamp helper +
  properties `buffer_enabled`, `buffer_adaptive`, `buffer_profile`, `buffer_readahead_mb`,
  `buffer_workers`, `buffer_cache_mb`, `buffer_stall_timeout`, `buffer_disk_cache_mb`,
  `buffer_seek_burst`, `flood_alert_enabled`.
- L597–615 (`SettingsManager` reinit dispatch, after the `global_search` branch, before
  `return results`): when any of the 9 buffer keys changed → `refresh_policy(new)`,
  result recorded as `results["buffer"]`. Same dispatch pattern upstream extended for
  `helper_tokens` → `own_bots.reload_helpers()`; buffer branch is additive alongside it.

## Seam 3 — `Backend/fastapi/routes/api_routes.py` (+22 / −1)

- L1811 (`update_settings_api`, `bool_keys` set, 1 line modified): appended
  `"buffer_enabled", "buffer_adaptive"`.
- L1859–1879 (after `fanart_shuffle_interval` coercion, before the poster-provider
  exclusivity check): strict buffer validation block — `buffer_profile` must be one of
  conservative/balanced/aggressive/custom (else 400 with the design message);
  `from Backend.helper.stream_buffer import RANGES as _buffer_ranges`; integer keys
  (`buffer_workers`, `buffer_readahead_mb`, `buffer_cache_mb`, `buffer_stall_timeout`,
  `buffer_disk_cache_mb`) must be real ints (bool/float/str → 400), in-range values clamp
  to `RANGES`; `flood_alert_enabled` / `buffer_seek_burst` coerced to bool.

## Seam 4 — `Backend/fastapi/templates/settings.html` (+152 / −0)

- L696–794: the Streaming Buffer settings card (verbatim proven card): enable toggle
  (`buffer_enabled`), `buffer-fields` block with profile select, adaptive toggle, numeric
  fields (readahead/workers/cache/stall/disk cache), seek-burst + flood-alert toggles,
  `buffer-estimate` line, and the live health block rendered from `buffer_health`.
  Insertion point re-anchored on the new base: after the Session card's closing `</div>`,
  before `<style>` (upstream's new Helper Bots card sits elsewhere; the old anchor region
  shifted but the anchor text is unchanged).
- L1784–1814 (before `saveSettings()`): `BUFFER_PRESETS` + `toggleBufferFields()`,
  `applyBufferProfile()`, `updateBufferEstimate()` + DOMContentLoaded wiring.
- L1900–1909 (`saveSettings()` payload, after `delete_on_metadata_fail`): the 9 buffer
  fields + `flood_alert_enabled` read from the card inputs.
- L2045–2056 (`renderSettings()`): restore the 9 buffer fields + `flood_alert_enabled`
  from the settings object, then call `toggleBufferFields()` / `applyBufferProfile()`.

## Seam 5 — `Backend/fastapi/routes/template_routes.py` (+7 / −0)

- L265–270 (`settings_page`, after `channel_titles` normalisation): try-import
  `Backend.helper.stream_buffer.snapshot` → `buffer_health` ({} on any exception).
- L277 (settings page context): `+ "buffer_health": buffer_health,`

## Seam 6 — `Backend/__main__.py` (+8 / −0)

- L38–45 (immediately after `await SettingsManager.initialize(db)`, L37): startup block —
  try `refresh_policy(SettingsManager.current().to_dict())`, warning on failure
  ("defaults apply"). Placement is the proven one (policy loads right after settings
  init, before middleware); upstream's new own-bots lines after `warm_streamers()` are
  in a different region and do not interact.

## NOT touched (deliberately, Phase 1 scope)

- The old fork's `stream_source` classification block in `get_stream_stats`
  (stream_routes) — a different feature, not a Buffer seam.
- Donation removal (DESIGN §7, separate commit), DL Link / Pre-Warm / Librarian /
  Update Manager keys, cards, and validations that share files above — later phases.
- `patches/`, `tools/reapply.sh` — not recreated in this phase.

## Addendum — `staging-rc` (through `b530bc9` + FastAPI cleanup)

- **`Backend/helper/stream_pool.py`** (shared Telegram pool & streamer registry):
  - Houses `select_best_client`, `get_parallel_prefetch`, `get_streamer`,
    `get_userbot_streamer`, `warm_streamers`, `prefetch_for`, `gather_extra_clients`,
    `db_client`, `_pool` ContextVar, and `_streamer_by_client` dict (plus `_get_streamer`,
    `_get_userbot_streamer`, `_prefetch_for`, `_db_client` aliases) so both FastAPI routes
    and Pyrofork plugins share one registry without layer-inverted imports.
- **`Backend/fastapi/routes/stream_routes.py`**:
  - Delegates pool/streamer helpers cleanly to `Backend.helper.stream_pool` when
    importable (sharing `_pool` and `_streamer_by_client` in-process), with an
    `ImportError` fallback branch preserving `_get_streamer`, `_get_userbot_streamer`,
    `select_best_client`, `get_parallel_prefetch`, `gather_extra_clients`, `_db_client`,
    `_pool`, `_streamer_by_client`, and both `BufferedByteStreamer(...)` factory seams
    for isolated test-stub runs (`tests/test_stream_pool_and_head.py`,
    `tests/test_static_seams.py`).
  - `select_best_client` penalizes cooling clients via `sb.get_cooldowns().is_cooling(idx)`.
  - `gather_extra_clients` attaches all healthy sibling pool bots when `policy.enabled`
    and `force_pool=True` (independent of `get_parallel_prefetch` cap) for failover/handoff.
  - `HEAD` requests short-circuit before `gather_extra_clients`, `prefetch_stream`, and
    `track_usage` (`tests/test_stream_pool_and_head.py`).
  - Extracted `_serve_single_telegram_file` and `_serve_virtual_telegram_file` to
    eliminate duplication across normal and global streamers.
- **`Backend/helper/policy_utils.py`, `Backend/helper/stream_buffer.py` & `Backend/helper/buffered_streamer.py`**:
  - `policy_utils.py` (`as_int`, `clamp`, `clamp_key`, `load_sibling`) deduplicates
    integer parsing/clamping across `stream_buffer.py`, `prewarm.py`, and
    `local_storage.py` (with standalone `tests/_loader.py` sibling fallback).
  - `DiskTier` includes thread-safe locking and `_gen` generation guard on `put`/`clear`,
    plus `has()` backing-file existence verification (`tests/test_release_bugfixes.py`).
  - `FloodAlerter` wired to `Backend/pyrofork/plugins/buffer_alerts.py` via
    `set_flood_sender`, gated by `flood_alert_enabled`.
- **`Backend/fastapi/routes/api_routes.py` & `Backend/fastapi/main.py`**:
  - Added `clear_buffer_cache_api` (`POST /api/admin/buffer/clear-cache`) and `buffer`
    snapshot in `get_settings_live_stats_api` (`GET /api/admin/settings/live-stats`).
  - `update_settings_api` uses `_clamp_int_fields` with `stream_buffer.RANGES`
    (`_buffer_ranges`) and coerces `buffer_enabled`, `buffer_adaptive`,
    `flood_alert_enabled`, `buffer_seek_burst` via `bool_keys`.
- **`Backend/fastapi/templates/settings.html`**:
  - Live buffer metrics block (`buffer-ram-val`, `buffer-disk-val`, `buffer-speed-val`,
    `buffer-rss-val`, `buffer-live-meta`) + `clear-buffer-cache-btn` (`clearBufferCache()`
    via `postAdminAction`).
  - `BUFFER_PRESETS` remains synced with `stream_buffer.PROFILES`
    (`tests/test_static_seams.py`).
- **`Backend/helper/pyro.py` & `Backend/pyrofork/clients.py`**:
  - Added `/clearcache` bot command; `clients.py` tolerates failed client startup (`None`)
    and clears `client_failures` on stop.
