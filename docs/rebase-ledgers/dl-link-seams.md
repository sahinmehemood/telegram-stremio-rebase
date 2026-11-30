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
