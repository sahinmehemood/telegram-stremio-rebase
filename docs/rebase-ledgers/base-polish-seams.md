# Ledger #5 — base polish seams: upstream donation/promo removal

*Applied 2026-11-29 to BOTH `~/workspace/ts-rebase/assembly` and `~/workspace/ts-rebase/proof`. Local work only; no device access.*
*Source of the change: standalone commit `099011ba3e5458262fbb594176f1789a265f24c5` ("feat: remove donation and promotional content") in `~/workspace/ts-own` (branch `own-v534`), identical to the removal carried in re-base commit `a9479daad75b9896e8a743d1c578a010c8a7a23f` against `e4f1169`. Derivation: `~/workspace/goals/librarian-backend-filters-and-provider-fix/hidden_files/ledger5-donation-removal-derivation.md`.*
*Totals match the source commit exactly: 5 files, 1 insertion, 21 deletions.*
*Out of scope and untouched: the operator's own subscription/UPI payment feature, upstream attribution/licence/artwork-CDN links. No `library_core` files touched.*

## Per-file record (identical in both trees)

### 1. `Backend/fastapi/routes/stremio_routes.py` — 6 deletions, 1 insertion (2452 → 2447 lines)
Diff vs `e4f1169`:
- Deleted the `_donation()` pseudo-stream definition (assembly lines 46–49: `def _donation():` + body building the "❤️ Support" stream pointing at `https://donate.weebzonex.workers.dev`, plus its trailing blank line).
- Changed line 2270: `return {"streams": [_donation()]}` → `return {"streams": []}` (the 1 insertion).
- Deleted line 2291: `streams.append(_donation())`.
- Post sha256: `4e98a1b1364f815136a525ef08598627bd66f882d45d09886ca8a77dbd910441` (pre: `a3954df1b8a3…`, pristine `e4f1169`).

### 2. `Backend/fastapi/templates/base.html` — 2 deletions (940 → 938 lines)
Diff vs `e4f1169`:
- Deleted line 535: sidebar menu-row "Support the project" donate anchor.
- Deleted line 565: mobile sheet-link "Support" donate anchor.
- (The unrelated `('/admin/dl-index', 'DL Index', …)` nav line from `a9479da` was NOT applied — it belongs to the DL Link seam set, not ledger #5.)
- Post sha256: `f263fcc41441090eaf309cb02da0586c7702f8186be6505ec314ef16195eab05` (pre: `294cf8f9f10c…`).

### 3. `README.md` — 11 deletions (1096 → 1085 lines)
Diff vs `e4f1169`:
- Deleted lines 9–12: the centred Donate badge block (`<p align="center">` + shields badge anchor to the donate URL + `</p>` + trailing blank).
- Deleted lines 1056–1062: the whole `## ❤️ Support the project` section (heading, sentence, bold donate link, its trailing `---` separator, and the blank after it). Separator lines confirmed at application time: the section was bracketed by `---` at line 1054 (kept, precedes Contributors after removal) and `---` at line 1061 (removed with the section), exactly mirroring the old fork's hunk shape; result reads `---` / blank / `## 🏅 Contributors`.
- Post sha256: `410511bd53508789421061a7fa6f087e1595006c7a3ee7a7cc5da6b436017849` (pre: `5752d0918f35…`).

### 4. `docs/index.html` — 1 deletion (248 → 247 lines)
Diff vs `e4f1169`:
- Deleted line 241: footer nav "Support the project" donate anchor.
- Post sha256: `63c0a4f4db37a14225f938a5f3d54f3ae331eedb453c8aa44cf23cf1153cc1d1` (pre: `694403bfee45…`).

### 5. `docs/setup.html` — 1 deletion (321 → 320 lines)
Diff vs `e4f1169`:
- Deleted line 314: footer nav "Support the project" donate anchor.
- Post sha256: `218b29c6e89c6cf9df4e6afa9efa3167e9af95abd56eac44c347df55586d40ac` (pre: `a4dc6a32b29e…`).

## Verification
- All 5 files were byte-identical to pristine `e4f1169` in both trees before application; all 9 spots matched the derivation verbatim at the stated lines — no spot was force-fit.
- Changed files are sha256-identical assembly ↔ proof (hashes above).
- Post-removal grep (plain text read) on both trees over the 5 files: `donate.weebzonex` = 0, `_donation` = 0, case-insensitive `donat` = 0 in every file.
- Fork regression test `test_donation_removed` (`tests/test_static_seams.py`, present in both assembled trees): its assertions were replicated exactly as text checks (for each of the 5 files: `"donate.weebzonex" not in text` and `"_donation" not in text`) — PASS in both trees. Pytest itself was not executed in this session (see application report for why).

## Addendum — `staging-rc` (through `b530bc9` + FastAPI cleanup)

- **Donation / upstream banner removal verified**:
  - `Backend/fastapi/templates/base.html` had the upstream promo/banner markup removed (`da52b75`) and responsive header wrapping (`flex-wrap: wrap`) added (`4846292`); `test_donation_removed` continues to pass across all 5 files.
- **Minimalist UI & low-strain theme system (`Backend/fastapi/themes.py` + `Backend/fastapi/templates/*.html`)**:
  - `THEMES` expanded to 10 themes (`ink`, `paper` default, `night`, `mono`, `slate`, `snow`, `dusk`, `moss`, `nord`, `sand`), each carrying `colors.on_primary` for contrast (`stremio_configure.html` and admin templates updated to match).
  - Settings, Tools, Dashboard, Media Edit, Access, Subscriptions, Requests, and Catalogs templates unified to the mobile-first minimalist Settings aesthetic (`4fd5b3d`, `66ce0ab`, `a174ac9`, `4846292`, `b530bc9`).
- **Route & bugfix polish**:
  - `Backend/fastapi/routes/template_routes.py`: `edit_media_page` preserves `HTTPException` (e.g. 404) instead of wrapping it into HTTP 500 (`tests/test_release_bugfixes.py`).
  - `Backend/helper/pyro.py`: `get_readable_time` formats durations >= 24 days cleanly using `divmod` instead of `%d` day-of-month formatting.
