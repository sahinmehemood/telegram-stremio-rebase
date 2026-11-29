"""Library caption renderer — LIFTED from the live tree's
Backend/helper/library_render.py (lift 2026-11-29, sha256 in
ledgers/library-seams.md), with ONE cut-list exception (Gate 5 fix
round 1, design §7A): the live module's async prove_slot() — the
full-path placement proof that runs the REAL entry.metadata() and
therefore needs provider access — is NOT carried into this package.
Placement proof is OUT of this system, not dormant in it, so the
function and its __all__ export are deleted here; everything else
is the byte-copy. The package uses validate_rendering (parser-level
proof for ALL slot kinds incl. special S00 + absolute) on the fix
path; validate_slot is never called by the act. Original header
follows, with the prove_slot passages removed with the function.

Library caption renderer + validator (build-spec Phase 2, §2.1).

Renders the one proper caption per D§3 from a structured decision —
the bot never writes caption text; this module owns the templates,
the stamp, the length rule and the positional Part rule.

Return contract for validate_rendering (consumed by library_place
in the live tree; here only by the act):

    (ok: bool, error: str | None, proof: "parser" | "placement_pending")

- "parser": the rendered caption was parsed back through the real
  parser path (Backend.helper.metadata.parse.parse_media_name — the
  parser entry.metadata() runs on every name) and landed on the
  intended slot. Only movie and seasoned S/E slots can be proven
  this way.
- "placement_pending": the slot kind (special S00 / absolute) can
  never be proven by a stock-parser round-trip — metadata()
  normalises season 0 to None and its absolute-recovery pass runs
  on anime channels only (§2.1). validate_rendering therefore runs
  the placement-aware checks that need no provider data (stamp ids,
  glued S00E token / "- N" absolute token present, episode parses
  back, quality parses) and returns ok=True with proof
  "placement_pending". A failed check returns ok=False with proof
  "placement_pending" and a descriptive error — the item is rejected
  exactly like a failed round-trip.

Every call to validate_rendering is timed into VALIDATE_TIMINGS_MS
(the §2.4 p95 measurement seam).

No imports from librarian_simple.py / librarian.py. The stamp is
rendered by the REAL entry.caption_with_id / build_id_link — never
reimplemented here.
"""

from __future__ import annotations

import html
import re
import time

from Backend.helper.metadata.common import extract_default_id
from Backend.helper.metadata.entry import build_id_link, caption_with_id
from Backend.helper.metadata.parse import extract_absolute_episode, parse_media_name
from Backend.helper.split_files import parse_combined_episodes

__all__ = [
    "RenderError",
    "VALIDATE_TIMINGS_MS",
    "render_caption",
    "analyse_part_marker",
    "classify_source",
    "is_episode_target",
    "validate_rendering",
    "quality_token",
    "file_name_quality",
    "caption_quality",
    "normalize_quality",
    "resolve_quality",
    "check_kind_match",
]

TELEGRAM_CAPTION_LIMIT = 1024

# Per-call timings (ms) of validate_rendering — §2.4 measurement seam.
VALIDATE_TIMINGS_MS: list = []


class RenderError(ValueError):
    """A rendering / validation failure with a repairable reason."""


# ---------------------------------------------------------------------------
# Subtitle recognition — the real helper (Backend/helper/subtitles.py
# is_subtitle_file: name ends with one of SUBTITLE_EXTS). Imported
# lazily so this module never drags the subtitle ingest chain into
# importers that only render; the fallback tuple is that module's
# own SUBTITLE_EXTS, verbatim.
# ---------------------------------------------------------------------------

_SUBTITLE_EXTS = (".srt", ".vtt", ".ass", ".ssa", ".sub")


def _is_subtitle_file(name) -> bool:
    try:
        from Backend.helper.subtitles import is_subtitle_file

        return bool(is_subtitle_file(name))
    except Exception:
        return bool(name) and str(name).lower().strip().endswith(_SUBTITLE_EXTS)


# ---------------------------------------------------------------------------
# Part-marker position analysis (D§3 — position decides what "Part" means)
# ---------------------------------------------------------------------------

_WORD_NUMBERS = {
    "one": 1, "two": 2, "three": 3, "four": 4, "five": 5,
    "six": 6, "seven": 7, "eight": 8, "nine": 9, "ten": 10,
}
_PART_TOKEN = r"(?:part|cd|disc|disk)"
_FRONT_RE = re.compile(
    rf"^\W{{0,3}}{_PART_TOKEN}[\s._-]*(\d{{1,3}})\b", re.IGNORECASE)
_TITLE_PART_RE = re.compile(
    r":\s*" + _PART_TOKEN + r"\s+(\d{1,3}|one|two|three|four|five|six|seven|eight|nine|ten)\b",
    re.IGNORECASE)
_END_RE = re.compile(
    rf"{_PART_TOKEN}[\s._-]*(\d{{1,3}})\s*(?:\.(?:mkv|mp4|avi|m4v|mov|webm|ts|zip)(?:\.\d{{2,3}})?)?\s*$",
    re.IGNORECASE)
_ANY_PART_RE = re.compile(
    r"\b" + _PART_TOKEN + r"[\s._-]*(\d{1,3}|one|two|three|four|five|six|seven|eight|nine|ten)\b",
    re.IGNORECASE)


def _part_index(raw: str) -> int | None:
    raw = raw.lower()
    if raw.isdigit():
        return int(raw)
    return _WORD_NUMBERS.get(raw)


def analyse_part_marker(source_name) -> dict:
    """Classify a "Part N" marker in a post's current caption/file name.

    Returns {"position": "front" | "end" | "title" | None,
             "index": int | None} per D§3's positional rule:
    - at the very beginning, before the title -> "front" (split marker)
    - immediately before the extension, at the very end -> "end"
      (split marker)
    - in the title's own place — after the main title, normally after
      a colon ("Harry Potter and the Deathly Hallows: Part 1") ->
      "title": literal title text, protected, never a split marker.
    Any other in-title occurrence is likewise protected ("title"):
    only the front and end positions are ever split markers.
    """
    if not source_name:
        return {"position": None, "index": None}
    s = str(source_name).strip()
    m = _FRONT_RE.search(s)
    if m:
        return {"position": "front", "index": int(m.group(1))}
    m = _TITLE_PART_RE.search(s)
    if m:
        return {"position": "title", "index": _part_index(m.group(1))}
    m = _END_RE.search(s)
    if m:
        return {"position": "end", "index": int(m.group(1))}
    m = _ANY_PART_RE.search(s)
    if m:
        return {"position": "title", "index": _part_index(m.group(1))}
    return {"position": None, "index": None}


# ---------------------------------------------------------------------------
# Source classification — packs / ranges / subtitles are never rendered
# as single episodes (D§3).
# ---------------------------------------------------------------------------

def classify_source(caption, file_name) -> str:
    """Classify a post from its witnesses: "subtitle" | "pack" |
    "range" | "single".

    The parse name follows the app's witness rule (receiver.py:57-61):
    the caption if one exists, else the file name. Subtitle posts are
    recognised by the real subtitles helper logic (file extension),
    checked against both witnesses — a subtitle post's file is a
    subtitle whatever its caption says.
    """
    if _is_subtitle_file(file_name) or _is_subtitle_file(caption):
        return "subtitle"
    source = caption if caption else file_name
    if not source:
        return "single"
    target = str(source).split("\n")[0].strip()
    combined = parse_combined_episodes(target)
    if combined:
        if combined.get("start") is not None and combined.get("end") is not None:
            return "range"
        return "pack"
    parsed = parse_media_name(target)
    season, episode = parsed.get("season"), parsed.get("episode")
    if isinstance(episode, list):
        return "range"
    if isinstance(season, list):
        return "pack"
    if season is not None and episode is None:
        return "pack"
    return "single"


_COMPACT_SEASON_RE = re.compile(r"(?i)\bS\d{1,2}\b")


def _title_source_kind(name: str) -> str:
    """Pack/range classification for a *clean library title* (the
    render guard's input), as opposed to a post's raw caption.

    classify_source's "season parsed, no episode -> pack" rule is the
    safe reading for a post witness, but a spelled season suffix is
    part of a library title's own name ("My Senior Brother Is Too
    Steady 4th Season" is one series' title, and its posts are single
    episodes). A title is a pack only on structural evidence: a
    combined-episodes span, a season/episode list, or compact release
    syntax (S01) that never appears in a clean title. Post-level pack
    recognition stays with classify_source on the post's witnesses,
    which intake runs before any rendering is requested."""
    cls = classify_source(name, None)
    if cls != "pack":
        return cls
    parsed = parse_media_name(name)
    if isinstance(parsed.get("season"), list):
        return "pack"
    if parse_combined_episodes(name):
        return "pack"
    if _COMPACT_SEASON_RE.search(name):
        return "pack"
    return "single"


def is_episode_target(caption, file_name) -> bool:
    """True only when the post is a single renderable episode/movie.
    Subtitle posts (and packs/ranges) are not episode targets."""
    return classify_source(caption, file_name) == "single"



# ---------------------------------------------------------------------------
# Quality tokens (F35) — the shared quality chain.
#
# One helper for every consumer (receiver's file-name fallback, the
# bridge's quality resolution): a literal "4K" token resolves to "4K"
# in BOTH the file-name step and the caption step, and "2160p" is
# normalised to "4K" — the string live index entries store — so a
# 2160p file files under the same slot as 4K entries.
# ---------------------------------------------------------------------------

_RES_WITH_P_RE = re.compile(r"(?i)(?<![\w])(?:240|360|480|576|720|1080|1440|2160|4320)p(?![\w])")
_RES_GLUED_RE = re.compile(r"(?i)(?<!\d)(?:240|360|480|576|720|1080|1440|2160|4320)p(?!\d)")
_RES_BARE_TRAILING_RE = re.compile(
    r"(?i)(?<![\w])(?:240|360|480|576|720|1080|1440|2160|4320)(?![\w])"
    r"(?=(?:[\s._-]*(?:\.[a-z0-9]{2,4})?)$)")
_FOUR_K_RE = re.compile(r"(?i)(?<![\w])4k(?![\w])")


def quality_token(text):
    """The resolution token in a caption / file name, or None.
    "2160p" (and bare "2160") normalise to "4K"."""
    if not text:
        return None
    for pattern in (_RES_WITH_P_RE, _RES_GLUED_RE, _RES_BARE_TRAILING_RE):
        match = pattern.search(str(text))
        if match:
            token = match.group(0).lower()
            if token in ("2160p", "2160"):
                return "4K"
            return token if token.endswith("p") else f"{token}p"
    return None


def file_name_quality(file_name):
    """Quality from a file name: a literal 4K token wins, else the
    resolution token (2160p -> 4K)."""
    if not file_name:
        return None
    if _FOUR_K_RE.search(str(file_name)):
        return "4K"
    return quality_token(file_name)


def caption_quality(caption):
    """Quality from a caption — F35 parity: the caption step gets
    the same 4K case as the file-name step."""
    if not caption:
        return None
    if _FOUR_K_RE.search(str(caption)):
        return "4K"
    return quality_token(caption)


def normalize_quality(quality):
    """Normalise a stored quality string: 2160p/2160 -> 4K."""
    if quality is None:
        return None
    q = str(quality).strip()
    if q.lower() in ("2160p", "2160"):
        return "4K"
    return q


def resolve_quality(indexed_as, file_name, caption):
    """-> (quality, assumed) from the post's own evidence, in order:
    the stored index quality, the file name, then the caption, then
    the house default 1080p (marked assumed)."""
    stored = (indexed_as or {}).get("quality")
    if stored:
        return normalize_quality(stored), False
    token = file_name_quality(file_name)
    if token:
        return token, False
    token = caption_quality(caption)
    if token:
        return token, False
    return "1080p", True


# Backwards-compatible private name (the bridge's chain used it).
_quality_token = quality_token


def check_kind_match(record_media_type, indexed_media_type, *,
                     record_numbering=None):
    """F34: cross-check the record's kind against the post's indexed
    media type. Returns a readable error string on mismatch, else
    None. "movie" is the only movie kind; every other record type
    (tv / anime / donghua / series / cartoon) is episodic."""
    if not record_media_type or not indexed_media_type:
        return None
    rec_movie = str(record_media_type).lower() == "movie" or \
        str(record_numbering or "").lower() == "movie"
    idx_movie = str(indexed_media_type).lower() == "movie"
    if rec_movie and not idx_movie:
        return (f"kind mismatch: the record is a movie but the post is "
                f"indexed as {indexed_media_type!r} (an episode post)")
    if idx_movie and not rec_movie:
        return (f"kind mismatch: the record is episodic "
                f"({record_media_type!r}) but the post is indexed as a movie")
    return None


# ---------------------------------------------------------------------------
# Rendering (D§3 templates)
# ---------------------------------------------------------------------------

def _part_index_value(part) -> int | None:
    if part is None:
        return None
    if isinstance(part, dict):
        idx = part.get("index")
    else:
        idx = part
    if idx is None:
        return None
    return int(idx)


def _build_line1(*, name, media_type, slot, quality, tokens, episode_title,
                 part, is_zip, year) -> str:
    kind = slot.get("kind")
    details = " ".join(t for t in tokens if t)
    ext = ".zip" if is_zip else ".mkv"
    if kind == "movie":
        parts = [name]
        if year is not None:
            parts.append(str(year))
        parts.append(quality)
        if details:
            parts.append(details)
        line1 = " ".join(parts) + ext
    elif kind in ("se", "special"):
        season = slot.get("season")
        if season is None:
            season = 0 if kind == "special" else 1
        episode = slot.get("episode")
        if episode is None:
            raise RenderError(f"slot missing episode: {slot!r}")
        line1 = f"{name} S{int(season):02d}E{int(episode):02d}"
        if episode_title:
            line1 += f" {episode_title}"
        line1 += f" {quality}"
        if details:
            line1 += f" {details}"
        line1 += ext
    elif kind == "absolute":
        absolute = slot.get("absolute")
        if absolute is None:
            raise RenderError(f"slot missing absolute: {slot!r}")
        # D§3 literal form: details BEFORE quality in the absolute form.
        line1 = f"{name} - {int(absolute)}"
        if details:
            line1 += f" {details}"
        line1 += f" {quality}" + ext
    else:
        raise RenderError(f"unknown slot kind: {kind!r}")
    idx = _part_index_value(part)
    if idx is not None:
        line1 += f".{idx:03d}"
    return line1


def _stamp(line1: str, *, ids, media_type, stamp=None) -> str:
    ids = ids or {}
    # Design §5: the stamp choice comes FROM the decision; the
    # imdb-else-tmdb default inside caption_with_id applies only
    # when the decision is silent. A named imdb/tmdb stamp is
    # honoured by offering caption_with_id ONLY that provider's id.
    # (tvdb/kitsu name providers build_id_link cannot stamp; they
    # keep the default path — only imdb/tmdb are stampable.)
    imdb_id = ids.get("imdb")
    tmdb_id = ids.get("tmdb")
    if stamp == "imdb":
        tmdb_id = None
    elif stamp == "tmdb":
        imdb_id = None
    out = caption_with_id(
        line1,
        {
            "imdb_id": imdb_id,
            "tmdb_id": tmdb_id,
            "media_type": media_type,
        },
    )
    if out is None:
        raise RenderError("no stampable ID")
    return out


def render_caption(*, name, media_type, slot, ids, quality,
                   preserve_tokens=(), episode_title=None, part=None,
                   is_zip=False, year=None, indexed_media_type=None,
                   stamp=None) -> str:
    """Render the proper caption for one decision (D§3).

    slot: {"kind": "se", "season": int, "episode": int}
        | {"kind": "special", "season": 0, "episode": int}
        | {"kind": "absolute", "absolute": int}
        | {"kind": "movie"}
    ids: {"imdb": ..., "tmdb": ..., "tvdb": ..., "kitsu": ...}
        (values or None; the stamp uses imdb, else tmdb — the real
        caption_with_id decides).
    stamp: the decision's stamp choice (design §5) — "imdb"/"tmdb"
        names the provider whose link is rendered; None keeps the
        default (imdb if present, else tmdb).
    quality: a token like "1080p" / "4K".
    year: movies only (D§3: year is movies-only).

    Raises RenderError: "no stampable ID" when neither an imdb nor a
    tmdb id is stampable; when the source name is itself a pack /
    range / subtitle (never rendered as a single episode); and when
    the caption cannot be brought under Telegram's 1024-char limit
    by shedding preserve_tokens (decoration) from the end — title,
    numbering, quality, episode title and the stamp are never shed.
    """
    if indexed_media_type is not None:
        _kind_err = check_kind_match(media_type, indexed_media_type)
        if _kind_err:
            raise RenderError(_kind_err)
    if not name or not str(name).strip():
        raise RenderError("empty title")
    if not quality or not str(quality).strip():
        raise RenderError("empty quality")
    if not isinstance(slot, dict) or not slot.get("kind"):
        raise RenderError(f"malformed slot: {slot!r}")
    cls = _title_source_kind(str(name))
    if cls in ("pack", "range"):
        raise RenderError(
            f"refusing to render {cls} source as a single episode: {name!r}")
    if cls == "subtitle":
        raise RenderError(f"refusing to render subtitle post: {name!r}")

    tokens = [str(t) for t in (preserve_tokens or ()) if str(t).strip()]
    while True:
        line1 = _build_line1(
            name=str(name).strip(), media_type=media_type, slot=slot,
            quality=str(quality).strip(), tokens=tokens,
            episode_title=episode_title, part=part, is_zip=is_zip,
            year=year)
        caption = _stamp(line1, ids=ids, media_type=media_type, stamp=stamp)
        if len(caption) <= TELEGRAM_CAPTION_LIMIT:
            return caption
        if not tokens:
            raise RenderError(
                f"caption too long ({len(caption)} > "
                f"{TELEGRAM_CAPTION_LIMIT}) with no decoration left to shed")
        tokens.pop()


# ---------------------------------------------------------------------------
# Validation — per-slot-kind proof (§2.1)
# ---------------------------------------------------------------------------

def _parse_target(caption: str) -> str:
    """The name line of a stamped caption, as the parser sees it."""
    first = (caption or "").split("\n")[0].strip()
    return html.unescape(first)


def _stamp_error(caption: str, *, ids, media_type, stamp=None):
    ids = ids or {}
    # The intended stamp follows the decision's stamp choice when
    # one is named (design §5), else the imdb-else-tmdb default.
    imdb_id = ids.get("imdb") if stamp != "tmdb" else None
    tmdb_id = ids.get("tmdb") if stamp != "imdb" else None
    if build_id_link(imdb_id, tmdb_id, media_type) is None:
        return "no stampable ID"
    found = extract_default_id(caption or "")
    if found is None:
        return "stamp missing from caption"
    expected = None
    imdb = imdb_id
    if imdb and str(imdb).startswith("tt"):
        expected = str(imdb)
    elif tmdb_id is not None:
        expected = str(tmdb_id)
    if expected is not None and str(found) != expected:
        return f"stamp id mismatch: caption carries {found}, intended {expected}"
    return None


def _validate(caption, *, media_type, slot, ids, stamp=None):
    kind = (slot or {}).get("kind")
    proof = "parser" if kind in ("movie", "se") else "placement_pending"
    if not caption or not str(caption).strip():
        return (False, "empty caption", proof)
    err = _stamp_error(caption, ids=ids, media_type=media_type, stamp=stamp)
    if err:
        return (False, err, proof)
    target = _parse_target(caption)
    parsed = parse_media_name(target)
    if not parsed.get("quality"):
        return (False, f"no quality parsed from rendered caption: {target!r}", proof)
    if not parsed.get("title"):
        return (False, f"no title parsed from rendered caption: {target!r}", proof)
    season, episode = parsed.get("season"), parsed.get("episode")
    if isinstance(season, list) or isinstance(episode, list):
        return (False, f"rendered caption parses as a range: {parsed!r}", proof)

    if kind == "movie":
        if season is not None or episode is not None:
            return (False,
                    f"movie rendering parses as an episode "
                    f"(season={season}, episode={episode})", proof)
        return (True, None, proof)

    if kind == "se":
        want_s, want_e = slot.get("season"), slot.get("episode")
        if season is None or episode is None:
            return (False,
                    f"seasoned rendering parses without a slot: {parsed!r}",
                    proof)
        if int(season) != int(want_s) or int(episode) != int(want_e):
            return (False,
                    f"slot mismatch: parsed S{int(season):02d}E{int(episode):02d} "
                    f"!= intended S{int(want_s):02d}E{int(want_e):02d}", proof)
        return (True, None, proof)

    if kind == "special":
        want_e = slot.get("episode")
        token = re.search(r"S00E(\d{1,3})\b", target)
        if not token:
            return (False, "special rendering carries no glued S00E token",
                    proof)
        if int(token.group(1)) != int(want_e):
            return (False,
                    f"special slot mismatch: S00E{int(token.group(1)):02d} "
                    f"!= intended S00E{int(want_e):02d}", proof)
        if episode is None or int(episode) != int(want_e):
            return (False,
                    f"special episode does not parse back: {parsed!r}", proof)
        if season is not None:
            return (False,
                    f"special rendering parses with season={season}", proof)
        return (True, None, proof)

    if kind == "absolute":
        want = slot.get("absolute")
        if not re.search(rf"-\s*{int(want)}\b", target):
            return (False, "absolute rendering carries no '- N' token", proof)
        got = extract_absolute_episode(target, parsed)
        if got is None and episode is not None:
            got = int(episode)
        if got is None or int(got) != int(want):
            return (False,
                    f"absolute slot mismatch: parsed {got} != intended {want}",
                    proof)
        return (True, None, proof)

    return (False, f"unknown slot kind: {kind!r}", proof)


def validate_rendering(caption, *, media_type, slot, ids, stamp=None):
    """Validate a rendered caption. Returns (ok, error, proof) —
    see the module docstring for the exact contract. Every call is
    timed into VALIDATE_TIMINGS_MS (§2.4 p95 seam)."""
    started = time.perf_counter()
    try:
        return _validate(caption, media_type=media_type, slot=slot,
                         ids=ids, stamp=stamp)
    finally:
        VALIDATE_TIMINGS_MS.append((time.perf_counter() - started) * 1000.0)
