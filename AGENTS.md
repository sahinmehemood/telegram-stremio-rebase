# AGENTS.md — read this first

You are looking at **Yan's live system**, not a playground project. It
runs in production on his phone and serves his personal streaming
library + the Media Manager bot. Work carefully: understand before you
change, and never guess — if something is not verifiable, say so.

## Read in this order

1. **[PLUGINS.md](PLUGINS.md)** — what happened, how each plugin works,
   the caption rules, and the honest open-items list
2. **[FEATURES.md](FEATURES.md)** — what the system provides and the
   full history of the work
3. **[docs/rebase-ledgers/](docs/rebase-ledgers/)** — the per-plugin
   build record: every file, every seam, every lift source

## What this is

- Upstream `weebzone/Telegram-Stremio` **v5.3.5** + five additions:
  Streaming Buffer, DL Link, Pre-Warm, the Settings page, and
  **Library Core** (`Backend/pyrofork/plugins/library_core/`)
- Live since 2026-11-30 (branch `rebase`); the previous system is a
  different repo (`pi-media`, branch `own`) — do not mix the two
- The bot that drives Library Core (`@mediamanagerthehdbot`, a Hermes
  profile with a 12-tool library plugin) lives **outside** this repo,
  on the device. This repo is the backend + the app.

## Architecture invariants — do not break these

- **Bot = brain, backend = hands.** All research and judgement happen
  in the bot. The backend validates a decision, renders locally, and
  makes **one** Telegram caption edit. The fix path does no provider
  fetch, no filing, no database writes beyond queue bookkeeping.
- **No series records / vault / notebook in the backend.** Every fact
  rides inside the bot's decision.
- **A rendered caption must parse back to the intended slot** (series,
  season/episode, stamp) before any edit is made — see `render.py`.
- **Staging must set `TS_DB_NAME`.** Upstream hardcodes the database
  name; a staging boot without the seam writes the LIVE database.

## The owner's standing rules

- **Captions: series name + SxxExx + quality + stamp. NO episode
  titles, ever** — even when a provider has one.
- File-detail tokens in a caption come **only** from the bot's
  `preserve_tokens` decision field. The backend never harvests tokens
  itself, and release groups / uploader tags / promo junk never belong.
- **No daily fix cap** — it was removed by the owner's ruling; do not
  reintroduce one.
- A caption needs a quality token (supplied by the bot, or read from
  caption/filename/video height; never silently guessed as 1080p).
- Episode metadata in Stremio comes from the filing under the
  TMDB/IMDb ID, never from caption text.
- `library_channels` is enforced on Library writes, and `skip_channel` /
  `announcement_channel` / `dl_channel_id` are never write targets.

## Status on `Dev` (updated 2026-12-17)

- `episode_meta.py` has been removed per the owner's order — captions
  never carry episode titles.
- Pre-Warm is manual and chunks-only (`/prewarm` head + tail), with
  no TMDB/poster fetching or background auto-triggers.
- The bot must still send `preserve_tokens` (and `quality` when missing
  from file metadata); that is a bot-side responsibility.

## How to work on this repo

- Spec/design before code; small diffs; one concern at a time
- Tests must mirror production shapes (fresh handles, real accessors) —
  a green suite with generous fakes is a failed suite
- Update the relevant file in `docs/rebase-ledgers/` with every change,
  in the same commit
- **Never commit** `config.env`, `*.session`, tokens, or any credential
- If you cannot verify a claim against the code or a live check, label
  it UNPROVEN instead of presenting it as done
