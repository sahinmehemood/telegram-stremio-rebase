# Library SEAM LEDGER — Phase 5 (Re-Base)

Base: pristine upstream `e4f11694a064729d76ac1c11c4b1975293cf8571` (v5.3.5), on top of
Phases 1–4 working state. Scope: the core Library plugin ONLY, per design
`redesign-caption-only-apply-2026-11-29.md` FINAL v3.3 + re-base plan Phase 5.
Phase-5 diff == this ledger: the new package below + TWO hook files/lines outside it.
No other upstream file was touched by this phase (settings keys were Phase 4).

## New package — `Backend/pyrofork/plugins/library_core/`

| File | Origin |
|---|---|
| `__init__.py` | fresh; import-safe (registers nothing, touches no DB/client) |
| `render.py` | LIFT of live `Backend/helper/library_render.py` (sha256 30e680d2…f14351) — byte-copy EXCEPT the Gate 5 fix-round-1 cut (design §7A): `prove_slot` (the provider-backed placement proof) and its `__all__` export are DELETED from the package; the header records the exception. Parser-level `validate_rendering` for ALL slot kinds. No other function in the module performs provider access (module-level imports are the pure stamp builders + parsers only) |
| `writer.py` | mechanics LIFTED from live `Backend/helper/library_writer.py` (6c87f44d…cb35cebca9d0): 30s timeout, one transport retry, shared result contract, flood/config classification. RETRY (Gate 5 fix round 1, M1 — mirrors the live writer exactly): ONLY transport failures retry, once; a parsed Telegram answer is NEVER retried — through the bot client it surfaces as a pyrofork RPCError-shaped exception (RPCError hierarchy / error_id / integer error code), classified by `_is_parsed_rpc_error` and returned after exactly one attempt. ADAPTATION: the live writer's Bot-API token source (`hermes_bot_token`) does not exist in this base — the edit goes through the app's bot client (`StreamBot.edit_message_caption`), the design §3 write client |
| `intake.py` | rules EXTRACTED from live `library_routes.py` `_validate_submit_items` (9129e4bf…141565c8): id/name/year/ids/media_type/stamp validation + stamp auto-select. Adaptations per v3.3: index-existence gate DROPPED (Telegram-only posts fixable); absolute numbering accepted; filing/displacement/group fields ignored |
| `reads.py` | fresh: read surface rows 1–8+10 via userbot; row builder extended to copy duration/width/height; step-0 `harvest` |
| `act.py` | fresh: the single shared act (door → harvest → render → compare → ONE edit → outcome+timings); `validate_slot` never called, no provider fetch, no DB write |
| `queue_engine.py` | fresh engine + bookkeeping on existing collections `library_queue` / `library_queue_history` (+ `library_meta` — the queue_flood_state doc ONLY; pace is IN-MEMORY: the 1.0s value and last-edit timestamps live in the process, design §9 requires persistence for flood only — wording corrected Gate 5 fix round 1, minor m2); pacing/flood rules EXTRACTED from live `library_queue.py` (d1711c04…bd8a1e2eb): per-channel 1.0s pace, persisted per-channel flood pause, mid-flight→pending on boot, daily cap FAILS with `daily_cap_reached`. SWITCH (fix round 1, B2): the run loop re-reads `library_enabled` on EVERY iteration via the injected enabled_getter (routes wires it to the SettingsManager snapshot); while off it processes nothing — items stay queued — and resumes when re-enabled |
| `episode_meta.py` | NEW (Gate 5 fix round 1, M2 — design §5): episode title/overview/released from LOCAL sources only, in the named order — decision-inline first (act/intake), then the `library_provider_cache` doc in the tracking DB read directly (expired/absent = miss, never a fetch), then the stored series doc (`tv` collections in the storage DBs, seasons[].episodes[]). Whole-record-wins, as in the live function: the first source holding the episode returns its whole record, fields never merged across sources. Mechanism lifted from live `library_routes._local_episode_meta` sources (2)+(3); its source (1), the title-index row, is NOT carried over (design §6 struck the index). READ-ONLY find_one only; no network, no writes, no filer |
| `routes.py` | fresh bridge routes: apply_edit, render_preview (dry_run question), submit_decisions, get_queue, control, library_status, fetch_post, fetch_posts, browse_posts, search_posts, list_channels, is_indexed. Auth: body `secret` vs settings `library_bridge_secret` (TRACKING snapshot; never printed/returned). `library_enabled` off ⇒ every call answers `{ok: False, disabled: True}` and the queue processes nothing (engine re-check per iteration, fix round 1 B2). Fix round 1 minors: `_dispatch` keeps the guard's HTTP status (401 unauthorised — m1); `_guard` returns 400 on a non-dict JSON body (m3). `start_engine()` is the boot target for the FastAPI startup registration (B2) |
| `index_check.py` | fresh row-9 side-check: read-only over `movie`/`tv` collections in all DBs, matched on the app's own telegram reference paths |
| `tests/test_library_core.py` + `tests/__init__.py` | fresh Phase-6 suite (21 tests after the Gate 5 M2 order correction: strengthened no-provider test with wired entry.metadata/validate_rendering counters + prove_slot absence assertions, writer retry pair, engine switch + boot-recovery pair, episode-meta quartet incl. the both-sources-differ cache-wins test, loader/401/400 trio) |

Lift references (hashed copies) live in `~/workspace/ts-rebase/lift-reference/`
(library_render.py, library_place.py — parser parts only were consulted; its
`validate_slot`/filing machinery was NOT lifted — library_writer.py,
library_queue.py, library_routes.py, library_norm.py, library_ids.py,
bot_library_init.py).

## Hook 1 — plugin registration/loading

- NEW single file `Backend/pyrofork/plugins/library_core_loader.py`: imports
  the package's wiring FOR REAL (Gate 5 fix round 1, M3 — it was a no-op
  package import before): `library_core.routes` and `library_core.queue_engine`
  by their canonical names. Verified from base code: `Backend/pyrofork/bot.py`
  builds the primary client with `plugins={"root": "Backend/pyrofork/plugins"}`
  and single-file plugins (dl_link.py) load from that root. Whether the pyrofork
  loader walks a package directory identically could NOT be executed in this
  staging environment (pyrofork is not installed in the VM) — so the mechanism
  is this shim, loaded exactly like dl_link.py. IDEMPOTENT: the shim only
  imports modules; sys.modules caching makes the shim path and the FastAPI
  path resolve to the SAME module objects (asserted in the test suite), the
  router is mounted once in main.py, and the engine is built lazily once by
  routes._get_engine. Registration story: shim import (pyrofork plugins root)
  + fastapi mount + startup event. Package loading via the loader is therefore
  CODE-READ + shim-guaranteed, not runtime-proven (named UNPROVEN in the
  phase report; runtime proof is Gate 6).

## Hook 2 — FastAPI route mount + startup, `Backend/fastapi/main.py` (+9 lines)

- After the four upstream `app.include_router(...)` lines (+3): a comment line,
  `from Backend.pyrofork.plugins.library_core.routes import router as library_core_router`,
  `app.include_router(library_core_router)`.
- Startup registration (+6, Gate 5 fix round 1 B2): two blank lines, then
  `@app.on_event("startup")` on `async def _library_core_startup()`, which
  imports `start_engine` from the package routes and awaits it — constructing
  the QueueEngine and calling start() (design §9 mid-flight→pending recovery
  + persisted flood-state load). Verified: `git diff` on main.py is exactly
  these 9 added lines and nothing else.

## Hook 3 — settings read (NO code in this phase)

- The plugin reads `library_enabled`, `library_channels` (dict-keyed-by-id and
  list shapes both accepted — the property landed in Phase 4), 
  `library_fix_cap_per_day`, `library_bridge_secret` from the Phase-4
  `SettingsManager` snapshot (TRACKING DB only). No file changed here.

## NOT crossed over (by design)

The filer, placement gates (`validate_slot` is never called on the fix path),
capture/remove/insert, the db_lock filing path, provider lookup, and notebook
(title-index) access — none of it exists in the package. The queue writes ONLY
its own bookkeeping rows; the act writes NOTHING except the Telegram caption edit.

## Correction (2026-11-29, Phase 6 import fix — package-internal, NOT a seam)

- The package's four lazy db imports (`routes.py` ×2, `index_check.py`, `episode_meta.py`) read `from Backend.helper.database import db`, a name the base does not define; corrected to the live-proven `from Backend import db` (the `Backend/__init__.py` singleton). No base file changed. Regression: `library_core/tests/test_real_imports.py`.

## Addendum (2026-11-29, Phase 6 reads fix — package-internal, NOT a seam)

Two production-shaped gaps found by Phase 6 staging attempt 3, fixed in
`library_core/reads.py` + `library_core/tests/test_library_core.py` only
(assembly + proof, sha256-identical):

- **Bug 1 — `search_posts` hard failure.** `reads.py` passed `offset_id=` to
  pyrofork's `search_messages`; the real pyrofork 2.3.61 signature
  (`pyrogram/methods/messages/search_messages.py:65-74`, wheel from the
  uv.lock pin) is `(chat_id, query="", offset=0, filter=EMPTY, limit=0,
  from_user=None, thread_id=None)` — no `offset_id`. The old test fake
  accepted `offset_id`, masking it. Fix: pass `offset=`; the cursor for this
  row is now a sequential result offset (pyrofork's `offset` semantics),
  `next_cursor = offset + len(rows)`. `FakeUserbot.search_messages` now
  carries the exact real signature, and the new regression test
  `test_search_posts_matches_real_pyrofork_signature` inspects the real
  `SearchMessages.search_messages` signature, asserts the fake's parameters
  equal it, and pages through the fake (a wrong kwarg raises the same
  TypeError as live — verified against the pre-fix code).
- **Bug 2 — document posts lost duration/width/height.** `message_to_row`
  read the fields off the media object only; a parsed pyrofork `Document`
  has none — for a video sent as a file they live on the
  `DocumentAttributeVideo` entry of the document's `attributes` (raw fields
  `duration`/`w`/`h`). Fix: `_document_video_fields()` in `reads.py` reads
  that attribute when the media is a document and any of the three fields
  is missing. Regression tests:
  `test_document_video_attribute_yields_duration_width_height` (raw-shaped
  attribute, duration 754.0, w 854, h 480, plus caption/file_name/size/mime)
  and `test_document_without_video_attribute_yields_none_honestly`.
- Suite after fix: test_library_core 24/24 (21 + 3 new) in both trees;
  test_real_imports unchanged. Full report:
  `~/workspace/goals/librarian-backend-filters-and-provider-fix/hidden_files/phase6-reads-fix.md`.

## Addendum (2026-11-30, Phase 6 reads fix round 2 — package-internal, NOT a seam)

Round 1's document-fields fix could never fire on real messages: Phase 6
attempt 4 proved live that the parsed pyrofork `Document` has NO
`attributes` attribute at all, so `_document_video_fields()` (which read
`document.attributes`) always saw an empty list. Fixed in
`library_core/reads.py` + `library_core/tests/test_library_core.py` only
(assembly + proof, sha256-identical):

- `_document_video_fields(message)` now walks the RAW chain
  `message.raw.media.document.attributes` and takes
  duration/`w`→width/`h`→height from the `DocumentAttributeVideo` entry.
  Real shapes (installed pyrofork 2.3.69 in the test venv; tree pins
  2.3.61, same type/field names per round 1's wheel inspection):
  parsed `Message.raw` — `types/messages_and_media/message.py:564,679`
  (`raw: raw.types.Message`, set in `_parse`); parsed `Document` —
  `types/messages_and_media/document.py:30,57-68` (file_id/file_name/
  mime_type/file_size/date/thumbs only, no attributes);
  `raw/types/message.py:186,213` (.media), `raw/types/
  message_media_document.py:34` (.document), `raw/types/document.py:34,65`
  (.attributes), `raw/types/document_attribute_video.py:34,73,78-81`
  (`__slots__`/init: duration, w, h). Pyrofork's own parser uses the
  same chain (`message.py:1119-1121`: media.document.attributes).
  Any missing link (.raw/media/document/attributes) yields None
  honestly — TOHG 4421's raw document carries ONLY
  DocumentAttributeFilename, so its None stands as correct.
- Tests reshaped to production shape: `FakeDocument` has NO
  `.attributes` attribute (asserted in the positive test); the video
  data lives on a fake `.raw` chain (`FakeRawMessage` →
  `FakeRawMediaDocument` → `FakeRawDocument` → attributes list).
  Fail-first demonstrated: reshaped tests against round 1's reads.py —
  positive test FAILED (`assert None == 754.0`), 2 honesty tests
  passed; after the fix all green.
- Suites: test_library_core 25/25 (24 round-1 + 1 new no-raw honesty
  test) and test_real_imports 1/1, in BOTH trees.
- Hashes: reads.py `a3a203bdcf1ceddd75d8b7caa93f32c47a23ec767205888ac45268d797213421`;
  test_library_core.py `4e681337ca4c729a8594589fe5ab8f42c57f671dbdbab278595acca2e8228b6f`.
- Full report:
  `~/workspace/goals/librarian-backend-filters-and-provider-fix/hidden_files/phase6-reads-fix2.md`.

## Addendum — Gate 6 fix round (2026-11-30)

Combined fix round for the Gate 6 senior review (B-1/B-2 housekeeping)
and adversarial critic (M1/M2 majors; m1–m6 minors). Applied
identically to BOTH trees; every changed package file is
sha256-identical assembly ↔ proof. Full report:
`~/workspace/goals/librarian-backend-filters-and-provider-fix/hidden_files/gate6-fix-round.md`.

Package changes (`Backend/pyrofork/plugins/library_core/`):

- `queue_engine.py` `8589a79120f624a457697989c4f1fa68a1c13a28c9bfec631ce7216bb65e77e9` —
  M1: claim-time flood eligibility (`_claim` scans oldest-first and
  skips channels inside a persisted flood pause; the loop claims the
  oldest CLAIMABLE row and, when none is claimable, sleeps bounded
  by the earliest pause expiry — no busy-spin, no in-loop sleep on a
  paused row; the flood-outcome path parks the row `flood_paused`
  and returns immediately). m4: `control stop` awaits the cancelled
  loop and returns `running` rows to `pending` immediately. m2
  support: `immediate_cap_reached()` / `record_immediate()` share
  the queue's daily counter with immediate mode.
- `reads.py` `4c644ce3a3cd23c278b3914a60dbdf36b0f4ebf6484aa970b195952de8cb2e8c` —
  M2: beginning-mode cursor = id after the last RETURNED row (was:
  probe position past fetched-but-unreturned rows). m6: range mode
  accepts design Row 4's `direction: "forward" | "backward"` (order
  of presentation; absent = legacy from→to order).
- `index_check.py` `223d1325da044cab52d8407e68a5dff0825bb144665467b07ec1a0f02c0972eb` —
  m1: is_indexed scoped by channel, mirroring the app's own
  `get_media_ids_by_part` (parts `$elemMatch` on {chat_id, msg_id}
  or the encoded pair hash; channel in the index's bare-number form).
- `routes.py` `f8e0dbedc007c5f6cd8508f1a13124d4fa581647d4d526a512ded0d88739bd8b` —
  m2: `apply_edit` refuses with `daily_cap_reached` at the shared
  cap and records successful immediate edits via the engine;
  `browse_posts` forwards `direction`.
- `intake.py` `3e8ca0fd7da6038d8ced4f09d1a1af10c5d04aceb901253e0f937d8cbd0095c2` —
  m5: dead `… if False else …` expression removed (grep-verified
  no-op, no callers).
- `tests/test_library_core.py` `f4208119e86698a65cefde0ad78850fa7de3655b7e04f052420cb6cac3d5eba4` —
  6 new Gate 6 regression tests, all demonstrated fail-first against
  the pre-fix code (6 failed), then green.

Suites (documented runner, per-suite, BOTH trees): library_core
32/32 (26 prior + 6 new); `tests/` 109 passed / 11 failed — the 11
are exactly the Gate 6 named pre-existing set, no new failure.

Bot surface (`~/workspace/ts-rebase/bot-surface/`, staged copy —
m3 + surface side of m2/m6): `render_preview` tool added (12 tools;
`__init__.py` `e47049a319b9c2d023cdb8440fc49c6faebb9ce5459210bdfa503b93e569f947`,
`plugin.yaml` `ff138e325dcbecb6a7f50ffd1a96f56ef10e1ea044b95b70d17260979255f0f4`);
`_decision` now forwards `preserve_tokens` / `episode_overview` /
`episode_released`; `browse_posts` forwards validated `direction`;
MANUAL.md documents render_preview + the immediate-mode cap
(`87720e47a77e560fff9eb154304bb4e5ebcf7b51a92c84924d518e910332d255`).
New surface suite `bot-surface/tests/test_bot_surface.py`
(`77c2302f4b670474f2f3be97797c241b2bf5e6697a8ba29745764c2d47490441`):
3 tests, fail-first 3/3, then 3/3 green.

## Addendum — 2026-11-30: daily fix cap REMOVED (Yan's ruling 2026-11-30 00:31 IST)

Yan's ruling: the daily fix cap is GONE entirely; he does not need a
daily cap at all. This supersedes the Gate 6 cap ruling (m2 above:
shared cap, `immediate_cap_reached()` / `record_immediate()`,
`daily_cap_reached` refusals — all removed).

- `queue_engine.py` `ef3f31091a0fab2c78a5e4e886f2b28dc22024253199eb1da1852f5ea6453550` —
  `cap_getter` constructor arg, `_today_count()`, the `_process`
  cap check, `immediate_cap_reached()` / `record_immediate()`, and
  the `cap_counted`/`cap_day` bookkeeping writes are all removed.
  The queue drains what the bot submits at the 1.0s pace until empty.
- `routes.py` `317dafcf7b264bfe88ff7eac9bc3d205a802c52403aa2c1477cef73360a130e0` —
  engine wiring no longer passes a cap getter (the plugin never
  reads `library_fix_cap_per_day`); `apply_edit` runs the act
  unconditionally; `library_status` no longer returns
  `fix_cap_per_day` (the field is GONE, not nulled).
- Tests: `test_daily_cap_fails_remaining_items` and
  `test_immediate_edit_checks_and_increments_daily_cap` removed;
  replaced by `test_batch_beyond_old_cap_drains_completely`
  (5,001-item batch drains, zero cap failures),
  `test_immediate_edit_succeeds_regardless_of_prior_edits_today`,
  and `test_library_status_reports_no_cap`. library_core suite
  33/33 in both trees.
- Bot surface: MANUAL.md + `__init__.py` status description no
  longer promise a cap ("no daily cap" stated plainly).

## Addendum — 2026-11-30: Phase 8 fix round (writer parse-mode, beginning paging, stamp honouring)

Three defects found by the Phase 8 live proofs (hidden_files/phase8-live-proofs.md, Proofs 4a/4b/4c/4e, 4d, and the 4a stamp observation). All fixed in BOTH trees; changed files sha256-identical across assembly/ and proof/.

- `writer.py` `123bc65a3e91704aff92f68bc1e7cead4e920034d2c766b1641841cfb7a939c9` — DEFECT 1 (blocker): the production edit path passed `parse_mode="html"` (string); this tree's pyrofork requires `enums.ParseMode` and raised `Invalid parse mode "html"` before any Telegram call, so every caption edit failed live. Now passes `enums.ParseMode.HTML`, mirroring the tree's own proven pattern (helper/task_manager.py:49 `parse_mode=ParseMode.HTML`; pyrofork/plugins/dl_link.py:382 `parse_mode=enums.ParseMode.HTML`). Regression: `test_writer_default_bot_client_edit_uses_parse_mode_enum` drives the PRODUCTION path (no injected edit_fn) against a strict fake bot client that rejects a non-ParseMode parse_mode with pyrofork's exact error, using the real `pyrogram.enums`. Fail-first: reproduced the live error verbatim.
- `reads.py` `60a6738563cc862d3c0be64bd7bb4efc7418ffbc354c4562663924744e68fe8d` — DEFECT 2: beginning-mode paging dead-ended on id gaps. Cursor rules now: (a) page truncated by limit → cursor = last returned id + 1 (Gate 6 M2 property preserved); (b) page not truncated → cursor = probe position, so an all-empty window advances past the probed gap; (c) termination (next_cursor None) only when the probe has passed the channel's newest id (from a newest-first `get_chat_history(limit=1)` probe) with every fetched row returned. Regression: `test_beginning_paging_crosses_huge_id_gap` (sparse fake shaped like the live Donghua channel: id 1, gap, content from 3939 — every post exactly once); the M2 test `test_beginning_paging_returns_every_post_exactly_once` passes unchanged.
- `render.py` `3735f1064e936f1ffbe89cc1035d77736d5e39fd91b57b222d87f7a36c758ffc` + `act.py` `90fd1d7cda116d1766c91472fcf737029f82e8aeabd385138e75a7716f5da57e` — CHECK 3 was a real defect, not informational: design §5 (redesign-caption-only-apply-2026-11-29.md v3.3) states the stamp choice comes from the decision and "the bot can always override it by naming the stamp in its decision"; the imdb-else-tmdb default "applies only when the bot's decision is silent on the stamp". Intake already validated and auto-selected `item["stamp"]`, but the act never passed it to the render and `_stamp` always let `caption_with_id` prefer imdb — a stamp=tmdb decision rendered the identical IMDb caption. Plumbing fixed: act → `render_caption(..., stamp=item["stamp"])` → `_stamp` offers `caption_with_id` only the named provider's id; `validate_rendering`/`_stamp_error` take the same stamp so validation agrees with the honoured choice. Default (silent decision) unchanged. tvdb/kitsu stamps keep the default path — `build_id_link` can only stamp imdb/tmdb. Regressions: `test_stamp_choice_from_decision_is_honoured`, `test_act_renders_the_decisions_stamp`.
- Tests: `tests/test_library_core.py` `2b6cd78a7a8675cbc147758d582f7fe51279e90de50985153d7f4dbdf5dc9ad1` — 4 new tests, all fail-first against the pre-fix code. Suites: library_core 37/37 in both trees; tree `tests/` landscape unchanged 109 passed / 11 failed (identical failure sets in both trees).
