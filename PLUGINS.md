# This repo — what it is, what happened, and how it works

*Last updated: 2026-11-30. This file is the plain-language record of this
system: why it exists, what is inside it, how the pieces work, and what is
still open. The upstream README below it describes the base app.*

## What happened (the short story)

The old system (the `own` branch of `pi-media`, still kept untouched) had
grown in layers for weeks: a library system, a vault of series records, a
queue, patches on patches. It worked, but it was slow and fragile.

On 2026-11-29 the whole thing was **re-based**: instead of patching the old
tree again, the system was rebuilt fresh on the latest official upstream
release and only the wanted features were carried over, each as a clean
plugin with its own design, gate review, and tests. Nothing from the old
tree's working files was copied blindly — every plugin below was lifted
from committed, reviewed code or written fresh against a written design.

- Base: official `weebzone/Telegram-Stremio` **v5.3.5** (commit `e4f1169`)
- Branch: `rebase`
- Gate 6 signed 2026-11-30 00:20 IST (whole tree proven equal to the sum
  of its plugin ledgers, zero exceptions)
- **Cutover 2026-11-30 ~00:29 IST**: the live service on the Narzo phone
  was re-pointed from the old tree (`~/telegram-stremio`) to this tree
  (`~/telegram-stremio-rebase`). The old tree is still on the phone,
  untouched, as the rollback.
- This repo was created on GitHub on 2026-11-30 and this branch pushed to
  it, so the live system finally has an off-device backup. Before that,
  the system existed only on the build machine and on the phone.

## The plugins

*Full technical detail for every plugin — every file touched, every seam,
every lift source with hashes — is in [`docs/rebase-ledgers/`](docs/rebase-ledgers/):
one ledger per plugin (Buffer, DL Link, Pre-Warm, Settings, Library,
Platform, Base polish). Those ledgers are the build record Gate 6 was
signed against. The sections below are the plain-language version.*

### 1. Streaming Buffer — `Backend/helper/stream_buffer.py`, `buffered_streamer.py`

Makes streams start and seek fast. Every streaming client in the pool
goes through a buffered streamer instead of the stock one: it reads
ahead, caches chunks, and survives Telegram flood limits gracefully.
This is the plugin behind the streaming speed of the live app.
Settings live on the Settings page.

### 2. DL Link — `Backend/pyrofork/plugins/dl_link.py`

The `/dl` feature. A fresh `/dl` per file copies the file into the DL
Channel; the full bot pool then streams it, so a direct link plays
without the original channel's limits. The userbot is never used for
streaming. One seam only in upstream code (the bot command list);
everything else is the plugin file itself.

### 3. Pre-Warm — settings + API/template seams

Warms up a title before it is played (metadata, posters, first chunks),
so opening something popular does not start cold. Controlled from the
Settings page.

### 4. Settings page — the only admin surface for all of this

One Settings page carries every toggle: the plugins above, and the
**Library card** (Library on/off, the channel list, the bot/bridge
settings). There is no separate Library page.
**Daily fix cap: REMOVED by Yan's ruling (2026-11-30)** — no cap in the
queue, in immediate edits, or in settings.

### 5. Library Core — `Backend/pyrofork/plugins/library_core/` (the Media Manager's backend)

The heart of the system. It fixes Telegram post captions so the app
indexes every file correctly in Stremio. Design v3.3, caption-only.

**How the work is split:**

- **The bot is the brain.** The Media Manager bot (`@mediamanagerthehdbot`,
  a Hermes profile) reads posts, identifies the series from the caption
  **and the real file name together**, researches the correct facts, and
  submits a *decision* per post: series name, TMDB/IMDb IDs, the stamp
  choice, season/episode (or absolute number), and the file's detail
  tokens. There are **no stored series records** any more — every fact
  the backend needs rides inside the decision itself.
- **The backend is the hands.** It validates the decision, harvests the
  live Telegram message (current caption, real file name, quality),
  renders the caption locally from a fixed template, proves it parses
  back to the intended slot, and makes **one** Telegram caption edit.
  The act writes nothing else: no filing, no database writes, no
  provider research. The app itself indexes the edited caption under
  its stamp ID, as it does for any post.
- **Two modes, one act:** immediate mode (fix now, one by one) and queue
  mode (batch; per-channel 1.0s pace, flood pauses persisted, items
  survive restarts). Both run the exact same act.
- **Reads** go through the userbot (Telegram refuses history reads to
  bot accounts) and carry the full post row: caption, file name, size,
  duration, width/height, sent date.

**The package:** `intake.py` (decision validation + stamp auto-select),
`reads.py` (read surface + step-0 harvest), `act.py` (the single shared
act), `render.py` (caption templates, stamp, parser-level proof for
every slot kind), `writer.py` (the one-edit writer; only transport
failures retry, a Telegram answer never does), `queue_engine.py`
(queue, pacing, flood state), `episode_meta.py` (episode info from
local sources only — see below), `routes.py` (the bridge the bot's
plugin talks to), `index_check.py` (read-only "is it in Stremio" check).

## Caption rules (Yan's rulings, incl. 2026-11-30)

A proper series caption is exactly:

```
Series Name S01E01 1080p <detail tokens>.mkv
+ the stamp link (TMDB or IMDb)
```

- **No episode titles in captions — ever** (Yan, 2026-11-30). The series
  name + season/episode + quality + stamp is the whole caption. The
  episode's own name is extra words that were never wanted.
- **File details come from the bot.** Detail tokens (source like AMZN /
  NF, WEB-DL / BluRay / WEBRip, codec x264 / x265 / HEVC, audio AAC /
  DDP5.1 / Atmos, 10bit, HDR, [E-Sub], [Dual Audio]) are read by the bot
  off the real file name and sent in its decision as `preserve_tokens`.
  The backend prints exactly those tokens after the quality — it does
  **not** harvest tokens itself. If the bot sends none, the caption
  carries none and those details are lost from the caption. Release
  group names, uploader tags and promo junk are never sent.
- **Quality** comes from the file itself (file name, else caption, else
  the house default 1080p, marked assumed). A caption with no quality
  can never index.
- **Episode metadata is not the caption's job.** Episode title,
  description and poster shown in Stremio come from the filing under
  the TMDB/IMDb ID — not from caption text. A clean caption loses
  nothing in Stremio.

## Known open items (honest list, 2026-11-30)

1. **Episode-title fill-in (backend).** If the bot sends no episode
   title, `episode_meta.py` fills one in from local sources only (the
   provider cache, then the stored series doc — no network fetch), and
   the renderer puts it in the caption. That behaviour predates Yan's
   2026-11-30 no-episode-titles ruling and contradicts it. Removing the
   fill-in is a small backend change, pending Yan's explicit order.
   (Verified live 2026-11-30: Mob Psycho 100 and Chainsaw Man fixes
   came out with TMDB episode titles for this reason.)
2. **Bot must be taught `preserve_tokens`.** The field exists in the
   bot's tool and in backend intake, and the renderer honours it
   (verified: `Chainsaw Man S01E05 1080p AMZN WEB-DL.mkv`), but the bot
   was not sending it, so file details were dropped from captions.
   Bot-side instruction only; no code change needed.
3. **Phase 8 live proofs + rollback drill** from the re-base plan were
   still open at cutover; the system is live and in daily use by Yan
   through the bot.

## Platform seam (not a plugin, but load-bearing)

`Backend/helper/database.py` gained `TS_DB_NAME`: upstream hardcodes the
database name, so without this seam a staging copy would read and write
the **live** databases. The seam lets staging boot against an isolated
`dbFyvio_staging` database. It is the only change to that file.

## Base polish

Upstream donation/promo content removed (the "Support" pseudo-stream
and donate links). Upstream attribution, licence and the operator's own
features untouched.
