# Pre-Warm SEAM LEDGER — Phase 3 (Re-Base)

Base: pristine upstream `e4f11694a064729d76ac1c11c4b1975293cf8571` (v5.3.5), branch `rebase`,
on top of Phase 1 (Buffer) + Phase 2 (DL Link) working state. Scope: Pre-Warm plugin ONLY,
per `docs/wave-2/DESIGN.md` Phase B and rebase plan Phase 3.
This ledger equals the Phase-3 diff exactly: on top of Phase 1+2, `git diff` changes FOUR
tracked files (settings_manager +52, api_routes +17, template_routes +7, settings.html +85;
all +0 deletions) plus the new files below. Verified by diff-of-diffs against the proof tree's
Phase 1+2 diff: every added line belongs to a Pre-Warm block named here.
Line numbers are NEW-file (post-edit) line numbers.

## New files (byte-copies of committed `origin/own` blobs, ts-own @ aebc1b6 — NEVER the working tree)

| File | Lines | Bytes | Blob hash (placed file verified = source blob) |
|---|---|---|---|
| `Backend/helper/prewarm.py` | 269 | 9,563 | `8af9efc41aedf7302e25d34a75267e874a578e06` |
| `Backend/pyrofork/plugins/prewarm_hooks.py` | 349 | 12,780 | `a8ecb8ad72eb82b36ac43e04d09e15758ab4e8b9` |
| `tests/test_wave2_prewarm.py` | 223 | — | `45546b7c6e9b8c7a97114331dd002866ba019614` |

Source command: `git -C ~/workspace/ts-own show origin/own:<path>`.
Test helper dependency `tests/_loader.py` was already placed in Phase 1 and verified
byte-identical to its committed `origin/own` blob — unchanged by this phase.

## Seam 1 — `Backend/helper/settings_manager.py` (+52 / −0)

- L9–10 (imports, after the Phase-1 buffer import): `from Backend.helper.prewarm import
  PROFILES as _PREWARM_PROFILES` + `... import RANGES as _PREWARM_RANGES`.
- L80–88 (`_DEFAULTS`, after the buffer keys): comment + 7 prewarm keys —
  `prewarm_enabled=False`, `prewarm_profile="smart"`, `prewarm_mb_per_file=256`,
  `prewarm_episodes_ahead=1`, `prewarm_trigger_pct=70`, `prewarm_daily_budget_mb=2048`,
  `prewarm_only_charging=False`. (Assembly layout differs from the own tree's combined
  dict; keys/values verbatim from the own blob.)
- Properties block in `class Settings`, after the Phase-1 buffer properties, before
  `#----- Lists`: `_prewarm_int()` clamp helper + properties `prewarm_enabled`,
  `prewarm_profile` (validated against `_PREWARM_PROFILES`, fallback `"smart"`),
  `prewarm_mb_per_file`, `prewarm_episodes_ahead`, `prewarm_trigger_pct`,
  `prewarm_daily_budget_mb`, `prewarm_only_charging` — verbatim from the own blob.
  Note: the hooks read policy live via `SettingsManager.current().to_dict()` +
  `prewarm.build_policy`, so these properties serve the Settings template/API surface;
  no SettingsManager reinit dispatch exists for prewarm in the own tree and none was added.

## Seam 2 — `Backend/fastapi/routes/api_routes.py` (+17 / −0)

- L1880–1896 (`update_settings_api`, after the Phase-1 buffer validation block, before the
  poster-provider exclusivity check): strict Pre-Warm validation — `prewarm_profile` must be
  lite/balanced/aggressive/smart (else 400); integer keys (`prewarm_mb_per_file`,
  `prewarm_episodes_ahead`, `prewarm_trigger_pct`, `prewarm_daily_budget_mb`) must be real
  ints (bool/float/str → 400), in-range values clamp to `prewarm.RANGES`;
  `prewarm_enabled` / `prewarm_only_charging` coerced to bool. Verbatim from the own blob.
  The own blob's following `dl_expire_days` block is a DL Link (Phase C) seam, NOT Pre-Warm —
  deliberately excluded (see NOT touched).

## Seam 3 — `Backend/fastapi/routes/template_routes.py` (+7 / −0)

- L271–276 (`settings_page` only, after the Phase-1 `buffer_health` try block):
  try-import `prewarm_snapshot` from `Backend.pyrofork.plugins.prewarm_hooks` →
  `prewarm_health` ({} on any exception).
- L284 (settings page context): `+ "prewarm_health": prewarm_health,`

## Seam 4 — `Backend/fastapi/templates/settings.html` (+85 / −0)

- L795–865: the Pre-Warm settings card (verbatim proven card): enable toggle
  (`prewarm_enabled`), profile select, trigger %, episodes ahead, per-file cap, daily
  budget, only-charging toggle, and the live status line rendered from `prewarm_health`.
  Insertion point re-anchored on the new base: immediately after the Phase-1 Streaming
  Buffer card's closing `</div>`, before `<style>` (the own tree anchors it before the
  DL Channel card, which is Phase-4 surface and does not exist in this tree yet).
- L1980–1986 (`saveSettings()` payload, before `flood_alert_enabled`): the 7 prewarm
  fields read from the card inputs.
- L2133–2139 (`renderSettings()`, after the `flood_alert_enabled` restore): restore the
  7 prewarm fields from the settings object.

## Seams that are NOT edits (verified against the new base, no touch needed)

- **Ingest / new-post hook** — the plugin's own handler in `prewarm_hooks.py`
  (`@Client.on_message(filters.channel & (document|video), group=12)`, after the receiver).
  Lane A: `receiver.py` and the plugins directory are blob-identical upstream — UNCHANGED,
  no receiver seam exists in the own tree and none was created.
- **Playback-started / progress hook** — no stream_routes seam exists in the own tree.
  The trigger is the Buffer adapter's progress listener: `stream_buffer.set_progress_listener`
  / `notify_progress` + `PROGRESS_MARKS` and the adapter's `meta["prewarm"]` analytics skip
  are already in the Phase-1 plugin files (byte-copies). Lane A CHANGED-COMPATIBLE note
  honoured by placement: the listener fires inside `BufferedByteStreamer.prefetch_stream`,
  i.e. only for streams actually served in-process by a streamer from the Phase-1
  factories — after upstream's own-bots decode/remap pre-phase in `stream_handler`.
  Requests upstream 302-redirects to a per-user Cloudflare Worker never reach the adapter,
  so they fire no progress trigger (accepted; the plugin warms owner-pool ids only).
- **Pool trigger** — `dl_link.py` (Phase 2, byte-copy) already calls
  `prewarm_hooks.offer_pooled` after a successful pool copy (dl_link.py L340 region). No edit.
- **Plugin registration** — no `__main__.py` or `bot.py` registration exists in the own
  tree: pyrofork auto-loads `Backend/pyrofork/plugins/` (`plugins={"root": ...}`, unchanged
  upstream per Lane A). No edit. All names the hooks import from the new base were verified
  present: `stream_routes._get_streamer / get_parallel_prefetch / select_best_client`,
  `bot.multi_clients / work_loads`, `custom_dl.ACTIVE_STREAMS`, `db.dbs / db.current_db_index`.

## Upstream `warm_pools()` interaction (Lane A note — finding)

Upstream's own `warm_pools()` (`Backend/helper/own_bots.py` L214–217, started in
`__main__.py` L82) only *instantiates client pools* for tokens that have own bots
(`pool_for(doc)` per active token doc). It fetches no media chunks, writes no chunk cache,
and touches no budget or planner state. Pre-Warm's runner uses only the owner pool
(`multi_clients` from `Backend.pyrofork.bot`) and its own persisted daily budget.
Conclusion from the code: the two never warm the same target — `warm_pools` warms
*connections*, Pre-Warm warms *file chunks* — and share no state, so they cannot
double-warm or fight. The only proximity is naming.

## NOT touched (deliberately, Phase 3 scope)

- `dl_expire_days` validation block in own `api_routes.py` (DL Link Phase C seam) — excluded.
- DL Channel settings seams (`dl_channel_id` etc.) — Phase 4 Settings workstream, as
  recorded in the Phase-2 ledger; `test_static_seams::test_dl_channel_seams` and 8 other
  pre-existing static-seam failures (donation removal, health fixes, wave-2 A/C/D and
  librarian-era assertions in the committed test file) fail identically before and after
  this phase — they belong to other workstreams and were not force-fit here.
- `Backend/__main__.py`, `Backend/fastapi/routes/stream_routes.py`, `receiver.py`,
  `Backend/helper/pyro.py` — no Pre-Warm seam in the own tree; unchanged by this phase.

## Addendum — `staging-rc` (through `b530bc9` + FastAPI cleanup)

Per the owner's standing rules (`AGENTS.md`), Pre-Warm was redesigned to **manual,
chunks-only head+tail warming** (`/prewarm`, no TMDB/poster fetches and no automatic
background channel triggers):

- **`Backend/helper/prewarm.py` & `Backend/helper/policy_utils.py`**:
  - Replaced profile/auto-trigger keys with `prewarm_enabled` (bool, default `False`),
    `prewarm_head_mb` (default `24`, `RANGES` `(1, 256)`), and `prewarm_tail_mb`
    (default `8`, `RANGES` `(0, 128)`), plus `PrewarmPolicy`, `build_policy`, `warm_plan`,
    `plan_mb`. Integer clamping delegates to `policy_utils` (`as_int`, `clamp_key`) with
    standalone fallback for `tests/_loader.py`.
- **`Backend/helper/settings_manager.py`**:
  - `_DEFAULTS` and `Settings` properties updated to `prewarm_enabled`,
    `prewarm_head_mb`, `prewarm_tail_mb`.
- **`Backend/fastapi/routes/api_routes.py` & `Backend/fastapi/main.py`**:
  - `update_settings_api` validates `prewarm_head_mb` and `prewarm_tail_mb` via
    `_clamp_int_fields(..., _prewarm_ranges)` and coerces `prewarm_enabled` via `bool_keys`.
  - Added `clear_prewarm_api` (`POST /api/admin/prewarm/clear`) and `prewarm` field in
    `get_settings_live_stats_api` (`GET /api/admin/settings/live-stats`).
- **`Backend/fastapi/routes/template_routes.py`**:
  - `settings_page` injects `prewarm_health` via `prewarm_snapshot()`.
- **`Backend/fastapi/templates/settings.html`**:
  - Pre-Warm card exposes `prewarm_enabled`, `prewarm_head_mb`, `prewarm_tail_mb`,
    live health counters (`prewarm-today-val`, `prewarm-cached-val`, `prewarm-queued-val`),
    and `clear-prewarm-btn` wired to `clearPrewarm()` -> `postAdminAction(...)`.
- **`Backend/pyrofork/plugins/prewarm_hooks.py`, `Backend/helper/dl_jobs.py`, `Backend/pyrofork/plugins/_dl_common.py` & `Backend/helper/pyro.py`**:
  - Manual `/prewarm` + `/clearprewarm` commands (`_PREWARM_SUBCMDS` dispatch),
    `prewarm_snapshot()`, `clear_prewarm()`, and silent live inline button progress
    (`_PREWARM_JOBS` backed by `dl_jobs.BackgroundJobTracker` + `_advance_job`, plus
    `real_stream_active()`, `notify_dm()`, `load_dl_common()`, and
    `_dl_common.resolve_streamer` / `resolve_media_target`).
- **Tests**: `tests/test_wave2_prewarm.py`, `tests/test_plugins_and_settings.py`,
  `tests/test_clear_commands_and_live.py`, `tests/test_release_bugfixes.py`.
