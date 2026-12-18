# Settings SEAM LEDGER — Phase 4 (Re-Base)

Base: pristine upstream `e4f11694a064729d76ac1c11c4b1975293cf8571` (v5.3.5), branch `rebase`,
on top of Phase 1 (Buffer) + Phase 2 (DL Link) + Phase 3 (Pre-Warm) working state.
Scope: the Settings workstream ONLY — what remained after Phases 1/3 landed their own
settings seams: (a) the DL Link card (channel field + expiry), (b) the Library card.
This ledger equals the Phase-4 diff exactly: on top of Phase 1+2+3, THREE tracked files
change (settings_manager +73/−1 modified line, api_routes +40/−2 modified lines,
settings.html +107/−2 modified lines; every "deletion" is a tuple/list line extended
with the new key — no behaviour removed). No new files. Line numbers are NEW-file
(post-edit) line numbers.

DL shape source: committed own tree (`git -C ~/workspace/ts-own show origin/own:<path>`,
ts-own @ aebc1b6) — DL blocks extracted verbatim except where noted.
Library shape source: the committed own tree has NO `library_*` settings handling
(verified: `git grep library_` on origin/own settings_manager / api_routes /
settings.html is empty — the in-core library kept its settings elsewhere). The Library
seams below therefore follow the established Buffer/Pre-Warm pattern exactly, with the
key list from Gate 0 Lane C (live settings doc: `library_enabled`, `library_channels`,
`library_fix_cap_per_day`, `library_bridge_secret`).

## Seam 1 — `Backend/helper/settings_manager.py` (+73 / −1 line extended)

- L88–96 (`_DEFAULTS`, after the Phase-3 prewarm keys): comment + `dl_channel_id=""`,
  `dl_expire_days=0` (verbatim own defaults), then the Library defaults —
  `library_enabled=False`, `library_channels=[]`, `library_fix_cap_per_day=5000`
  (design §6/§7: daily cap 5,000), `library_bridge_secret=""`.
- L436–460 (properties, after the Phase-3 prewarm properties, before `#----- Lists`):
  `dl_channel_id` (int id or None) + `dl_expire_days` (clamped 0–3650, bool → 0) —
  verbatim from the own blob. This is the property Phase 2's plugin already reads
  defensively via `getattr(SettingsManager.current(), "dl_channel_id", None)` —
  pool mode now activates with no plugin change.
- L462–497 (same block): Library properties following the Buffer/Pre-Warm pattern —
  `library_enabled` (bool), `library_channels` (list of ints; ALSO accepts the
  carried-over live document's dict shape — Lane C: the live doc stores it as a dict
  keyed by channel id — and returns its keys as ints, so cutover continuity holds),
  `library_fix_cap_per_day` (positive int, fallback 5000), `library_bridge_secret`
  (string; value never printed anywhere).
- L574 (`_all_channel_ids`, title sync): the single-value tuple gains `"dl_channel_id"`
  (verbatim own) — the one modified line. The DL channel's title is now synced/pruned
  with the other channel fields.

## Seam 2 — `Backend/fastapi/routes/api_routes.py` (+40 / −2 lines extended)

- L1775–1776 (`get_settings_api`): the bridge secret is masked exactly like
  `session_secret` — response carries `library_bridge_secret_set` (bool) and a blanked
  `library_bridge_secret`. The value never leaves the server through this endpoint.
- L1811–1812 (`update_settings_api`, top): an empty `library_bridge_secret` in the
  payload is dropped ("blank = keep"), same rule as `admin_password`/`session_secret`.
- L1901–1905 (`update_settings_api`, after the Phase-3 prewarm block): `dl_expire_days`
  validation — verbatim own block (Phase 3 deliberately excluded it as a DL seam):
  must be a real int (bool/float/str → 400), in-type values clamp to 0–3650.
- L1907–1925 (same place): Library validation, Buffer/Pre-Warm strict pattern —
  `library_enabled` coerced to bool; `library_channels` must be a list, entries
  coerced to ints (non-numeric → 400); `library_fix_cap_per_day` must be a real int
  and positive (else 400).
- L2006–2009 (after the `skip_channel` validation): `dl_channel_id` validated via the
  existing `_validate_channel_id(..., "DL channel")` — verbatim own block; only the
  `-100…` channel format is accepted.
- L2014–2016 + L2032 (cross-field clash check): `_channel_fields` gains
  `"dl_channel_id"` (modified line) and the groups dict gains
  `"DL": _norm_ids(payload.get("dl_channel_id", str(current.dl_channel_id or "")))`
  (verbatim own) — the DL channel may not also appear in any other channel field.
- L2054 (strip-whitespace list): gains `"dl_channel_id"` (modified line, verbatim own).
- L2672–2673 (`_bot_served_channels`, Bot Admin Manager): `if s.dl_channel_id:
  add(s.dl_channel_id, "dl")` — verbatim own; the DL channel now appears in the
  Bot Admin Manager's served-channel list so its bots can be promoted there.

## Seam 3 — `Backend/fastapi/templates/settings.html` (+107 / −2 lines extended)

- L866–897: the DL Channel card — verbatim own card (channel input with title
  display / readonly-when-set / clear button `dl_channel_id_clear`, plus the
  `dl_expire_days` number field), inserted immediately after the Phase-3 Pre-Warm
  card, before `<style>` (the own tree anchors it after Pre-Warm too). ONE wording
  deviation from the own card: the expiry help line says "Pinned files (📌 via
  /dl pin)" — the own text also mentions "or the DL Index page", which does not
  exist in this tree (out of Phase 4 scope) and was dropped rather than ship a
  reference to a missing page.
- L899–949: the Library card, built to the page's established patterns (toggle-wrap
  for `library_enabled`, number input for `library_fix_cap_per_day`, password input
  for `library_bridge_secret` that is never filled — placeholder only, guarded by
  `is defined` like the session-secret card — and the channel chip list
  `library_channels_items` + `library_channels_new` + `addItem('library_channels')`
  mirroring the manual/global-search channel lists).
- L2072–2077 (`saveSettings()` payload, after the Phase-3 prewarm fields): the two
  DL fields (verbatim own expressions) + the four Library fields
  (`library_channels: collectList('library_channels').map(Number)`,
  `library_bridge_secret` sent raw — blank means keep, enforced server-side).
- L2276–2289 (`renderSettings()`, after the skip-channel restore): the DL restore
  block (verbatim own) + `dl_expire_days` restore; Library restore — enabled, cap,
  secret field forcibly blanked (never re-filled), channels rebuilt via
  `rebuildSimpleList` with a dict-shape guard (`Array.isArray(...) ? ... :
  Object.keys(...)`) matching the manager property's tolerance of the live doc.
- L1827 (`addItem`) + L2299 (`rebuildSimpleList`): both `channelLists` arrays gain
  `'library_channels'` (the 2 modified lines) so the Library list gets the same
  `-100…` validation and chip rendering as the other channel lists.

## Hot-reload mechanism (no new code — stated for the gate)

`SettingsManager.update()` persists, flips the in-memory snapshot
(`cls._current = Settings(merged)`), then runs reinit dispatches. Buffer has an
explicit dispatch (Phase 1: `refresh_policy`). DL Link, Pre-Warm and Library have
none — in the own tree and here alike — because their readers read the live
snapshot on every use: dl_link's `_dl_channel_id()` / the sweep's
`getattr(..., "dl_expire_days", 0)`, prewarm hooks' `current().to_dict()` →
`build_policy`, and (Phase 5) the library plugin's read of `library_enabled`.
A save therefore takes effect on the next read, with no restart. Proven locally
by direct exercise of the save path against a fake DB (see the Phase 4 report).

## NOT touched (deliberately, Phase 4 scope)

- The Web DL Index page (`dl_index.html`, `dl_index_page`, `dl_index_action_api`,
  `/admin/dl-index` route/nav) — a separate own-tree feature, not in the design
  §7 table and not in this phase's scope. `test_wave2_phase_c_seams` still fails
  on those assertions (it failed before this phase, at the `dl_expire_days`
  settings assertion; it now fails later, at `dl_index_action_api`).
- `patches/integrate.patch` — not recreated (same as Phases 1–3). The patch-file
  assertions in `test_dl_channel_seams` / `test_dl_link_plugin_is_seamless` /
  `test_clients_failed_start_is_skipped` therefore still fail on file absence;
  every code assertion in `test_dl_channel_seams` passes.
- Upstream's own cards: no upstream card markup, field, or JS was altered — the
  diff is additive blocks plus the five extended tuple/list lines named above.
- The Library plugin itself (Phase 5) and the Library card's functional
  verification against it (Gate 6, per plan).

## Addendum — 2026-11-30: `library_fix_cap_per_day` knob REMOVED (Yan's ruling 2026-11-30 00:31 IST)

Yan's ruling: the daily fix cap is removed entirely (enforcement +
settings knob); supersedes the Gate 6 cap ruling. The Library card
keeps `library_enabled`, `library_channels`, `library_bridge_secret`.

- `Backend/helper/settings_manager.py`
  `f2a3de7b07aad347ad8272b23688c4b887e0c9885531fb3209795e56c63b5e27` —
  the `_DEFAULTS` entry and the `library_fix_cap_per_day` property
  are removed. The settings DATA key may remain in an existing DB
  document inert; no code reads it.
- `Backend/fastapi/routes/api_routes.py`
  `dd26a2854b4c00e758ccd0e67d804aeeabe37f9bb21a308ae3695b13a0bbbbd5` —
  the `library_fix_cap_per_day` payload validation block is removed.
- `Backend/fastapi/templates/settings.html`
  `733d852564b07610019f372be492090ccdc922c5ea21a273653ade4436be920c` —
  the "Daily fix cap" input block, its `saveSettings()` payload
  field, and its `renderSettings()` restore line are removed.

## Addendum — `staging-rc` (through `b530bc9` + FastAPI cleanup)

- **Settings keys & defaults (`Backend/helper/settings_manager.py`)**:
  - Added `approver_ids` (seeded from `Telegram.APPROVER_IDS`), `lan_base_url`, `lan_mode`
    (`"tailnet"`), `local_dl_enabled` (`True`), `local_dl_dir` (`"/sdcard/Download/dl-links"`),
    `local_dl_max_gb` (`20`), `local_dl_expire_days` (`3`).
  - Pre-Warm keys updated to `prewarm_enabled`, `prewarm_head_mb`, `prewarm_tail_mb`.
  - `_all_channel_ids` includes `"library_channels"` alongside `"dl_channel_id"`.
- **Settings API (`Backend/fastapi/routes/api_routes.py`)**:
  - `get_settings_api` masks `"admin_password"`, `"session_secret"`, and
    `"library_bridge_secret"` via `_SECRET_SETTINGS_KEYS`; `update_settings_api` drops
    blank secret values so existing secrets are preserved.
  - `update_settings_api` uses `_clamp_int_fields` for Buffer (`_buffer_ranges`),
    Pre-Warm (`_prewarm_ranges`), `dl_expire_days` `(0, 3650)`, and Local Downloads
    (`local_storage.RANGES`), plus `local_storage.DEFAULT_LOCAL_DIR` for `local_dl_dir`.
  - Validates `library_channels` format (`-100...`) and channel-overlap rules (allowing
    `LIBRARY` overlap with `AUTH`/`ANIME`/`MANUAL`/`GLOBAL SEARCH`, forbidding overlap
    with `DL`/`SKIP`/`ANNOUNCEMENT`).
  - `_bot_served_channels` includes `dl` (`s.dl_channel_id`) and `library` (`s.library_channels`).
  - Added live settings stats & admin control endpoints (`clear_buffer_cache_api`,
    `clear_prewarm_api`, `clear_dl_links_api`, `detect_lan_url_api`,
    `list_local_downloads_api`, `pin_local_download_api`, `delete_local_download_api`,
    `clear_local_downloads_api`, `get_settings_live_stats_api`).
- **Settings & Template UI (`Backend/fastapi/templates/settings.html`, `Backend/fastapi/routes/template_routes.py`)**:
  - `settings_page` injects `buffer_health`, `prewarm_health`, and `local_dl_health`.
  - `settings.html` includes `approver_ids_items` outside `sub-fields`, full-width
    DL LAN/Route rows (`lan_base_url`, `lan_mode`, `detect-lan-btn`), Local Storage card
    (`local_dl_enabled`, `local_dl_dir`, `local_dl_max_gb`, `local_dl_expire_days`,
    `clear-local-dl-btn`), Library Bridge Secret generator (`generateBridgeSecret()`),
    and live polling (`pollSettingsLiveStats()`).
  - Refactored `settings.html` JS admin actions (`clearBufferCache`, `clearPrewarm`,
    `clearDlLinks`, `detectLanUrl`, `pinLocalDownload`, `deleteLocalDownload`,
    `clearLocalDownloads`) onto shared `fetchJson(...)` and `postAdminAction(...)` helpers,
    and password/secret toggles & generators onto `toggleSecretVisibility(...)` and
    `_fillGeneratedSecret(...)`.
- **`Backend/helper/backup.py`**:
  - `export_config` excludes `admin_password`, `session_secret`, and `library_bridge_secret`.
