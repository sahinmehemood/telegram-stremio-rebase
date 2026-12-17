# Features — what this system gives you, and everything we did to build it

*Last updated: 2026-11-30. Companion to [PLUGINS.md](PLUGINS.md) (how it
works) and [`docs/rebase-ledgers/`](docs/rebase-ledgers/) (the build
record). This file is the user-facing list: what the finished system
actually provides, and the full history of the work.*

## Features it provides

### Streaming (the base app, upstream v5.3.5)

- Telegram channels become a private streaming library in Stremio / Nuvio
- Web admin panel, catalogs, multi-bot streaming pool

### Streaming Buffer (ours)

- Streams start and seek fast: a buffered streamer with read-ahead and a
  chunk cache serves every pool client instead of the stock streamer
- Flood-limit resilient: Telegram rate limits are absorbed by the buffer
  instead of stalling playback
- Tunable from the Settings page

### DL Link (ours)

- `/dl` on any file gives a direct playable link: the file is copied into
  the DL Channel and the full bot pool streams it (the userbot never
  streams)
- A fresh `/dl` is required per file; links are per-file, not permanent
- DL Channel is set on the Settings page (its own card, with an expiry
  setting for pooled copies and Authorized User IDs for dual accounts),
  and pooled files can be browsed in Telegram via `/dl list` or `/dllist`

### Pre-Warm (ours)

- Manual `/prewarm` command in Telegram DM warms head + tail chunks into
  the shared chunk cache before playback (chunks only — no TMDB/posters
  or background auto-triggers)
- Controlled from the Settings page (`/prewarm status` and `/prewarm
  cancel` also available in Telegram)

### Settings page (ours — the single control surface)

- Every feature above is a card on one page: Buffer, Pre-Warm, DL
  Channel, and the Library card (Library on/off, channel list, bridge
  secret — masked on read, never wiped by an empty save)
- Settings hot-reload: changes apply without restarting the app
- **No daily fix cap anywhere** (removed 2026-11-30 by Yan's ruling)

### Library Core + Media Manager bot (ours — the caption fixer)

What the bot (`@mediamanagerthehdbot`) can do, through its 12 tools:

- **Fix a single post** from a Telegram link, **walk a whole series**
  serially from a starting post, **pull every post of a series name**,
  or **scan/audit a channel** — then fix what's improper and leave
  what's proper untouched
- **Reads with full file details**: fetch one post, fetch many, browse a
  channel, or search posts — every read carries caption + real file
  name + size + duration + dimensions, read live from Telegram
- **Preview before editing**: a dry-run renders the exact caption a fix
  would produce, with nothing edited
- **Two modes, one act**: immediate fixes, and a queue for batches —
  per-channel 1.0s pacing, flood pauses that persist across restarts,
  queued items survive a restart, and a fix that already matches is
  reported `already_matches` instead of wasting an edit
- **Control**: pause / resume / stop the queue, set the pace, and a
  status check that verifies the bot can actually edit in a channel
  before work starts
- **Is-indexed check**: ask whether a post is already in the Stremio
  library before touching it
- **Hard cases handled**: absolute numbering, specials (Season 0),
  split files (`.mkv.001` …), and safe refusals — packs, episode ranges
  and subtitle posts are never rendered as single episodes
- **Every caption is proven before it is edited**: the rendered caption
  is parsed back and must land on the intended season/episode slot and
  carry the intended stamp, or the fix is refused with a readable reason
- **Speed by design**: the fix path does no network research and no
  provider fetch — the bot supplies the facts, the backend renders
  locally and makes one edit. That is why it feels instant compared to
  the old system

### Safety / platform (ours)

- **Staging isolation** (`TS_DB_NAME`): a test copy of the app runs
  against its own database and can never touch the live library
- **No secrets in this repo**: config, sessions and tokens live only on
  the device

## Everything we did (the work, in order)

**Before the re-base (the old system, `pi-media` `own` branch)**

- Weeks of Librarian builds on the old tree: series records/vault,
  a fix queue, provider lookups, audits that found ~43 issues, a
  barebones cutover, speed work that cut a median fix from ~50s to ~5.5s
- Yan's verdict over time: it worked, but it was layered and fragile —
  so on 2026-11-29 he ordered the redesign and then the re-base

**The re-base (2026-11-29 → 11-30)**

- Library redesign taken to FINAL v3.3: caption-only apply, provider
  lookup in the backend **cut**, notebook/records **struck** — the bot
  carries every fact inside its decision
- Phase 0 — ground verification against the real upstream code
- Phase 1 — Streaming Buffer plugin, gated
- Phase 2 — DL Link plugin, gated
- Phase 3 — Pre-Warm plugin, gated
- Phase 4 — Settings page (DL Channel + Library cards), gated
- Phase 5 — Library Core plugin built to v3.3, Gate 5 review + fix round
- Phase 6 — full staging verification; staging was caught about to write
  the **live** database (upstream hardcodes the DB name), so the
  `TS_DB_NAME` platform seam was designed, built and tested first
- Gate 6 — **signed 2026-11-30 00:20 IST**: whole tree proven equal to
  the sum of the five plugin ledgers, 40 paths, zero exceptions
- Phase 7 — **cutover 2026-11-30 ~00:29 IST**: live service re-pointed
  to this tree; old tree kept untouched on the phone as the rollback

**After cutover (2026-11-30)**

- Daily fix cap removed everywhere (Yan's ruling), live
- Writer parse-mode fix + the decision's stamp choice honoured in the
  renderer, live
- Bot reloaded (`/new`) onto the new 12-tool surface; Yan ran it live
  the same morning (Mob Psycho 100, Chainsaw Man and more)
- Two findings from those live runs, verified in the code and recorded
  in PLUGINS.md as open items: (1) the backend still fills episode
  titles from local stored data when the bot sends none — against Yan's
  new no-episode-titles ruling, a backend change pending his order;
  (2) file detail tokens reach captions only via the bot's
  `preserve_tokens` — the bot was taught to send them (no code change)
- This GitHub repo created and the whole system pushed to it, with
  PLUGINS.md, these features, and the full build ledgers — the first
  off-device backup of the new system
