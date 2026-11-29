"""Episode title / overview / released from LOCAL sources only
(design §5, Gate 5 fix round 1 M2).

Used only to fill episode fields the decision itself omits. The
order is the design's named local order:

  1. the decision's inline facts (handled by the caller — this
     module is only consulted for what the decision leaves out);
  2. the local provider cache — the `library_provider_cache`
     collection in the tracking DB, read directly; an expired or
     absent doc is a miss, never a fetch;
  3. the locally stored series document — the stored `tv` doc the
     app already keeps in its storage DBs, whose
     seasons[].episodes[] entry carries the title / overview /
     released filed previously.

The mechanism is lifted from the live tree's
library_routes._local_episode_meta (sources 2 and 3 there, in the
order the design names). Its source 1 — the post's title-index row —
is NOT carried over: design §6 struck the title index out of this
system (never read, never written). Like the live function, the
first source holding the episode wins as a WHOLE record (its
title/overview/released together); fields are never merged across
sources.

HARD LIMITS: read-only (find_one only), no network, no provider
fetch, no filer. Every source is best-effort: any failure is a miss,
never a blocked fix. When no local source holds the episode, the
caption renders without the episode-title segment (§13.3).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
PROVIDER_CACHE_COLLECTION = "library_provider_cache"


def _shape(entry):
    """Normalise one episode entry (stored-doc or provider-cache
    shape) to {"title", "overview", "released"} — the field aliases
    are the live library_place._norm_episode ones."""
    if not isinstance(entry, dict):
        return {"title": "", "overview": "", "released": ""}
    return {
        "title": entry.get("title") or entry.get("name")
        or entry.get("episode_title") or "",
        "overview": entry.get("overview")
        or entry.get("episode_overview") or "",
        "released": entry.get("released") or entry.get("firstAired")
        or entry.get("aired") or entry.get("episode_released") or "",
    }


def _any(hit):
    return bool(hit and (hit["title"] or hit["overview"]
                         or hit["released"]))


def _entry_season_episode(entry):
    """(season, episode) from a provider-cache episode entry, whose
    keys vary by provider (live _norm_episode aliases)."""
    if not isinstance(entry, dict):
        return None, None
    season = entry.get("season", entry.get("season_number",
                       entry.get("seasonNumber")))
    episode = entry.get("episode", entry.get("episode_number",
                        entry.get("episodeNumber",
                        entry.get("number"))))
    try:
        return int(season), int(episode)
    except (TypeError, ValueError):
        return None, None


def _is_expired(doc, now=None):
    """The live library_place._is_expired rule, verbatim in effect:
    a cache doc with no expires_at is expired; a past expires_at is
    expired."""
    expires = (doc or {}).get("expires_at")
    if expires is None:
        return True
    if isinstance(expires, (int, float)):
        expires = _EPOCH + timedelta(seconds=expires)
    if isinstance(expires, datetime):
        if expires.tzinfo is None:
            expires = expires.replace(tzinfo=timezone.utc)
        return expires <= (now or datetime.now(timezone.utc))
    return True


def _record_provider(item):
    """The live library_place._record_provider rule, reduced to the
    decision: the stamp names the provider, the ids carry its id."""
    provider = str((item or {}).get("stamp") or "").lower() or None
    if provider is None:
        return None, None
    ids = (item or {}).get("ids") or {}
    return provider, ids.get(provider)


async def _from_stored_doc(item, all_dbs, season, episode):
    """Source 3: the stored series doc in the storage DBs."""
    ids = (item or {}).get("ids") or {}
    for skey in sorted((k for k in all_dbs
                        if str(k).startswith("storage_")), key=str):
        try:
            coll = all_dbs[skey]["tv"]
        except Exception:
            continue
        doc = None
        try:
            if ids.get("tmdb") is not None:
                doc = await coll.find_one({"tmdb_id": ids.get("tmdb")})
            if doc is None and ids.get("imdb"):
                doc = await coll.find_one({"imdb_id": ids.get("imdb")})
        except Exception:
            doc = None
        if not doc:
            continue
        for season_doc in doc.get("seasons") or []:
            if season_doc.get("season_number") != season:
                continue
            for entry in season_doc.get("episodes") or []:
                if entry.get("episode_number") == episode:
                    hit = _shape(entry)
                    if _any(hit):
                        return hit
    return {}


async def _from_provider_cache(item, tracking_db, season, episode):
    """Source 2: the provider cache doc, read directly (no fetch)."""
    provider, provider_id = _record_provider(item)
    if not provider or provider_id is None:
        return {}
    try:
        pid = int(provider_id)
    except (TypeError, ValueError):
        return {}
    try:
        doc = await tracking_db[PROVIDER_CACHE_COLLECTION].find_one(
            {"provider": provider, "provider_id": pid,
             "kind": "episodes"})
    except Exception:
        return {}
    if doc is None or _is_expired(doc):
        return {}
    for entry in (doc.get("data") or {}).get("episodes") or []:
        s, e = _entry_season_episode(entry)
        if s == season and e == episode:
            hit = _shape(entry)
            if _any(hit):
                return hit
    return {}


async def local_episode_meta(item, *, all_dbs=None, tracking_db=None):
    """-> {"title", "overview", "released"} from local sources, or
    {} when no local source holds this episode. Read-only.

    Handles resolve lazily from the app's database module in
    production; tests inject fakes with the same shapes (a dbs dict
    of motor-shaped handles + the tracking handle).
    """
    slot = (item or {}).get("slot") or {}
    if slot.get("kind") not in ("se", "special"):
        return {}
    season, episode = slot.get("season"), slot.get("episode")
    if season is None or episode is None:
        return {}
    if all_dbs is None or tracking_db is None:
        from Backend.helper.database import db
        if all_dbs is None:
            all_dbs = db.dbs
        if tracking_db is None:
            tracking_db = db.dbs["tracking"]
    try:
        hit = await _from_provider_cache(
            item, tracking_db, season, episode)
        if _any(hit):
            return hit
    except Exception:
        pass
    try:
        return await _from_stored_doc(item, all_dbs, season, episode)
    except Exception:
        return {}
