"""Intake validation for library_core decisions.

Rules EXTRACTED from the live tree's bridge intake
(Backend/fastapi/library_routes.py `_validate_submit_items`, lift
hash in ledgers/library-seams.md) and adapted to design v3.3:

- the live index-existence gate is DROPPED: a post with no record
  anywhere is fixable from its live Telegram message (design §4
  step 0), so intake never consults any index/notebook;
- absolute numbering is ACCEPTED: `numbering="absolute"` with an
  `episode` (the absolute number) and no season resolves to an
  absolute slot here (the bot resolves before submitting in the old
  system; the new core accepts the absolute form directly, §5);
- season 0 = special slot;
- stamp auto-select: imdb if ids.imdb present else tmdb (design §5);
- group-migration fields (group_from/group_to) and filing fields
  (displace_db_slot, expected_blocking_ids, auto_submit_clean) are
  IGNORED per §7/§7A — never carried into the normalised item.
"""
from __future__ import annotations

import re


def _coerce_int(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and re.fullmatch(r"-?\d+", value.strip()):
        return int(value.strip())
    return None


def validate_decision(raw):
    """Validate one decision dict.

    Returns (item, reasons): item is the normalised decision (with
    `slot` resolved) when reasons is empty, else None.
    """
    if not isinstance(raw, dict):
        return None, ["item must be an object with channel_id and message_id"]
    reasons = []

    channel_id = message_id = None
    if raw.get("channel_id") is None:
        reasons.append("channel_id is required")
    else:
        channel_id = _coerce_int(raw.get("channel_id"))
        if channel_id is None:
            reasons.append(f"channel_id must be an integer (got {raw.get('channel_id')!r})")
    if raw.get("message_id") is None:
        reasons.append("message_id is required")
    else:
        message_id = _coerce_int(raw.get("message_id"))
        if message_id is None:
            reasons.append(f"message_id must be an integer (got {raw.get('message_id')!r})")
        elif message_id <= 0:
            reasons.append(f"message_id must be a positive integer (got {message_id})")
        elif message_id > 10 ** 18:
            reasons.append(f"message_id must be no larger than 10**18 (got {message_id})")

    season = episode = absolute = None
    for key in ("season", "episode", "absolute"):
        if raw.get(key) is not None:
            value = _coerce_int(raw.get(key))
            if value is None:
                reasons.append(f"{key} must be an integer >= 0 (got {raw.get(key)!r})")
            elif key == "season" and not 0 <= value <= 1000:
                reasons.append(f"season must be between 0 and 1000 (got {value})")
            elif key == "episode" and not 1 <= value <= 100000:
                reasons.append(f"episode must be between 1 and 100000 (got {value})")
            elif key == "absolute" and not 1 <= value <= 100000:
                reasons.append(f"absolute must be between 1 and 100000 (got {value})")
            elif key == "season":
                season = value
            elif key == "episode":
                episode = value
            else:
                absolute = value

    if "overwrite" in raw and raw.get("overwrite") is not None \
            and not isinstance(raw.get("overwrite"), bool):
        reasons.append(f"overwrite must be a boolean (got {raw.get('overwrite')!r})")

    name = raw.get("name")
    if isinstance(name, str):
        name = name.strip() or None
    elif name is not None:
        reasons.append(f"name must be a string (got {name!r})")
        name = None

    year = None
    if raw.get("year") is not None:
        year = _coerce_int(raw.get("year"))
        if year is None:
            reasons.append(f"year must be an integer (got {raw.get('year')!r})")
        elif year < 1900 or year > 2100:
            reasons.append(f"year must be between 1900 and 2100 (got {year})")

    ids = {}
    if raw.get("ids") is not None:
        if not isinstance(raw.get("ids"), dict):
            reasons.append(f"ids must be an object with tmdb / imdb / tvdb / kitsu entries (got {raw.get('ids')!r})")
        else:
            for provider in ("tmdb", "tvdb", "kitsu"):
                value = raw["ids"].get(provider)
                if value is not None:
                    coerced = _coerce_int(value)
                    if coerced is None:
                        reasons.append(f"ids.{provider} must be an integer (got {value!r})")
                    elif not 0 < coerced <= 10 ** 18:
                        reasons.append(f"ids.{provider} must be a positive integer no larger than 10**18 (got {coerced})")
                    else:
                        ids[provider] = coerced
            imdb = raw["ids"].get("imdb")
            if imdb is not None:
                if isinstance(imdb, str) and re.fullmatch(r"tt\d+", imdb.strip()):
                    ids["imdb"] = imdb.strip()
                else:
                    reasons.append(f"ids.imdb must be an IMDb id of the form 'tt' followed by digits, e.g. 'tt1234567' (got {imdb!r})")

    media_type = raw.get("media_type")
    if isinstance(media_type, str):
        media_type = media_type.strip().lower() or None
        if media_type == "series":
            media_type = "tv"
    elif media_type is not None:
        reasons.append(f"media_type must be a string (got {media_type!r})")
        media_type = None

    numbering = raw.get("numbering")
    if isinstance(numbering, str):
        numbering = numbering.strip().lower() or None
    elif numbering is not None:
        reasons.append(f"numbering must be a string (got {numbering!r})")
        numbering = None

    stamp = raw.get("stamp")
    if isinstance(stamp, str):
        stamp = stamp.strip().lower() or None
    elif stamp is not None:
        reasons.append(f"stamp must be a string (got {stamp!r})")
        stamp = None
    if stamp is not None and stamp not in ("tmdb", "imdb", "tvdb", "kitsu"):
        reasons.append(f"stamp must name a provider (tmdb / imdb / tvdb / kitsu) (got {stamp!r})")
        stamp = None
    elif stamp is not None and ids.get(stamp) is None:
        reasons.append(f"stamp {stamp!r} has no matching ids.{stamp}: the stamp provider's id must ride inline")
    if stamp is None:
        if ids.get("imdb") is not None:
            stamp = "imdb"
        elif ids.get("tmdb") is not None:
            stamp = "tmdb"

    # Explicit slot dict wins when supplied.
    slot = raw.get("slot") if isinstance(raw.get("slot"), dict) else None
    is_movie = media_type == "movie" or numbering == "movie"
    if slot is None:
        if is_movie:
            slot = {"kind": "movie"}
        elif absolute is not None or numbering == "absolute":
            slot = {"kind": "absolute", "absolute": absolute if absolute is not None else episode}
        elif season is not None and episode is not None:
            slot = {"kind": "special" if season == 0 else "se",
                    "season": season, "episode": episode}
    if slot is not None:
        kind = slot.get("kind")
        if kind == "movie":
            if season is not None:
                reasons.append("season/episode on a movie decision: movie decisions take no season/episode")
        elif kind == "absolute":
            abs_val = _coerce_int(slot.get("absolute"))
            if abs_val is None or not 1 <= abs_val <= 100000:
                reasons.append("cannot determine the slot: an absolute decision needs an integer absolute number (1..100000)")
            else:
                slot = {"kind": "absolute", "absolute": abs_val}
        elif kind in ("se", "special"):
            s_val = _coerce_int(slot.get("season"))
            e_val = _coerce_int(slot.get("episode"))
            if kind == "special" and s_val is None:
                s_val = 0
            if s_val is None or not 0 <= s_val <= 1000:
                reasons.append("cannot determine the slot: a seasoned decision needs a season (0..1000)")
            elif e_val is None or not 1 <= e_val <= 100000:
                reasons.append("cannot determine the slot: a seasoned decision needs an episode (1..100000)")
            else:
                slot = {"kind": "special" if s_val == 0 else "se",
                        "season": s_val, "episode": e_val}
        else:
            reasons.append(f"unknown slot kind: {kind!r}")

    if name is None:
        reasons.append("name is required: a decision must carry the series/movie name inline (no library record is consulted)")
    if media_type is None:
        reasons.append("media_type is required: one of anime / donghua / tv / cartoon / movie, carried inline")
    elif media_type not in ("anime", "donghua", "tv", "cartoon", "movie"):
        reasons.append(f"media_type {media_type!r} is not a known type (anime / donghua / tv / cartoon / movie)")
    if ids.get("tmdb") is None and ids.get("imdb") is None:
        reasons.append("every decision needs ids.tmdb or ids.imdb inline for stamping")
    if not is_movie and slot is None:
        reasons.append("cannot determine the slot: a non-movie decision needs a season and an episode, or an absolute number")

    quality = raw.get("quality")
    if quality is not None:
        if not isinstance(quality, str) or not quality.strip():
            reasons.append(f"quality must be a non-empty string (got {quality!r})")
            quality = None
        else:
            q_low = quality.strip().lower()
            quality = "4K" if q_low in ("2160p", "2160", "4k") else quality.strip()

    is_zip = raw.get("is_zip")
    if is_zip is not None and not isinstance(is_zip, bool):
        reasons.append(f"is_zip must be a boolean (got {is_zip!r})")

    preserve_tokens = None
    if raw.get("preserve_tokens") is not None:
        pt = raw.get("preserve_tokens")
        if not isinstance(pt, (list, tuple)):
            reasons.append(f"preserve_tokens must be a list of strings (got {pt!r})")
        else:
            preserve_tokens = [str(t).strip() for t in pt if str(t).strip()]

    if reasons:
        return None, reasons
    item = {
        "channel_id": channel_id,
        "message_id": message_id,
        "name": name,
        "media_type": media_type,
        "ids": ids,
        "slot": slot,
        "stamp": stamp,
        "overwrite": bool(raw.get("overwrite") or False),
    }
    if year is not None:
        item["year"] = year
    if numbering is not None:
        item["numbering"] = numbering
    if quality is not None:
        item["quality"] = quality
    if is_zip is not None:
        item["is_zip"] = is_zip
    if preserve_tokens:
        item["preserve_tokens"] = preserve_tokens
    return item, []


def validate_decisions(items):
    """Batch intake -> (valid, rejected, duplicates_dropped)."""
    valid, rejected, seen, duplicates = [], [], set(), 0
    for index, raw in enumerate(items or []):
        item, reasons = validate_decision(raw)
        if reasons:
            rejected.append({"index": index,
                             "channel_id": raw.get("channel_id") if isinstance(raw, dict) else None,
                             "message_id": raw.get("message_id") if isinstance(raw, dict) else None,
                             "reasons": reasons})
            continue
        key = (item["channel_id"], item["message_id"])
        if key in seen:
            duplicates += 1
            continue
        seen.add(key)
        valid.append(item)
    return valid, rejected, duplicates
