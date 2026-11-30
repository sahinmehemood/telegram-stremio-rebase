# PLATFORM SEAM LEDGER — DB-name resolution (`TS_DB_NAME`)

Base: upstream `e4f1169` (v5.3.5). This seam is the ONLY change to
`Backend/helper/database.py` in the re-base, applied identically to the
assembly tree (on top of commit `91236df`, uncommitted working state — a
second commit follows Gate 6) and to the proof tree.

Tests: `tests/test_db_name_resolution.py` (new file, 19 tests, both
trees; runner: `/tmp/dbtest-venv/bin/python -m pytest` with
`DATABASE='mongodb://x,mongodb://y'`).

## Why it exists

Upstream hardcodes `db_name="dbFyvio"` in `Database.__init__` and
`connect()` uses `client[self.db_name]` for every URI — the database
name in the URI is never read. A staging boot with the live URIs would
therefore read **and write the live `dbFyvio` databases** (Phase 6
staging report §3, the stop that blocked Gate 6). This seam gives the
assembled tree the DB-isolation route the live tree already runs.

## The change (line-level, `Backend/helper/database.py`, +38 / −2)

| Lines (post-change) | Change |
|---|---|
| 1 | `import os` added |
| 41–74 | `_DB_NAME_DEFAULT = "dbFyvio"`, `_DB_NAME_RE = ^[A-Za-z0-9_-]{1,64}$`, `_DB_NAME_NS_RE = ^dbFyvio_[a-z0-9_]+$`, and `_resolve_db_name(explicit)` — verbatim lift (region byte-identical to the live extract, verified programmatically) |
| 78–81 | `Database.__init__(self, db_name: str = None)` (was `= "dbFyvio"`); `self.db_name, _source = _resolve_db_name(db_name)` + `LOGGER.info(f"Database name: {self.db_name} (source: {_source})")` (was `self.db_name = db_name`) |

Nothing else in the file changed. `connect()` / `connect_storage_db()`
already consume `self.db_name` upstream, so no call-site change was
needed.

## Semantics (live, mirrored exactly — do not "improve")

Precedence: explicit arg > `TS_DB_NAME` env > default.

| Input | Result |
|---|---|
| env unset, empty, or whitespace-only | `("dbFyvio", "default")` — empty is a **fallback, not a rejection** |
| `TS_DB_NAME=dbFyvio` | `("dbFyvio", "env")` |
| `TS_DB_NAME=dbFyvio_staging` | `("dbFyvio_staging", "env")` — env holds the **full name**, not a bare suffix |
| `TS_DB_NAME=staging`, `prod`, `dbFyvio_Prod`, `dbFyvio-staging` | `ValueError` (namespace allowlist `^dbFyvio_[a-z0-9_]+$`) |
| `TS_DB_NAME=../x`, `dbFyvio_staging/x`, 65+ chars | `ValueError` (shape regex) |
| explicit arg, any shape-valid name | accepted — shape regex only, **no** namespace allowlist (code-trusted, e.g. the old Phase 3 staging shim) |
| explicit arg malformed | `ValueError` |

## Safety property

With `TS_DB_NAME` unset, the resolved name is exactly `"dbFyvio"` and
behaviour is upstream-identical (same default, same `client[self.db_name]`
consumption). The seam can only move a boot **away** from live when the
operator explicitly sets a valid staging namespace; a typo raises
`ValueError` at construction instead of silently landing on live.

## Provenance

Lifted verbatim from the live tree's proven code:
`~/telegram-stremio/Backend/helper/database.py` on the Narzo (read-only
extract via `narzo.sh`, 2026-11-29).
- Whole live file sha256: `51c0c50c8ebfd535a8617070a208ed73a6dbb0d9c5ffd645c730b21f57fb6fdc`
- Extract (line 2 + lines 43–81) saved at `~/workspace/ts-rebase/lift-reference/live_db_name_mechanism.txt`, sha256 `cddfbd84be7ef8c862d141dd4e735fae1c005e59848362e62ef7bf3445463e30`
- Ported region in both assembled trees verified byte-identical to that extract.
- Resulting `database.py` sha256 (both trees): `cec0f3791fe81c685b05c6cee5c0ac24b5f3c1eb9e6ca90eefdc2c1cec12071b`

**Not ported (deliberately):** the live file's `import copy` and
`from Backend.helper.library_ids import canonical_channel_id` — neither
is used by the resolution mechanism (grep-verified closure: `os`, the
two regexes, the default constant, `_resolve_db_name`, and the
`__init__` consumption are the whole closure). No other live-only
helper is referenced by the mechanism.
