"""Row 9 — the is-indexed side-check.

Read-only against the streaming index exactly as the app reads it:
the `movie` / `tv` collections across the tracking + storage DBs,
matched on the telegram message references the app's own indexes
use (Backend/helper/database.py: movie -> telegram.id /
telegram.parts.msg_id; tv -> seasons.episodes.telegram...).
Never a precondition for any Telegram read; writes NOTHING.

Gate 6 fix (m1): the match is scoped BY CHANNEL, mirroring the
app's own channel-scoped lookup (`Database.get_media_ids_by_part`):
a telegram entry belongs to (channel, message) iff its `parts`
hold {chat_id: channel, msg_id: message_id} or its `id` is the
encoded hash of exactly that pair. Message ids are per-channel, so
the old message-id-only match could answer with ANOTHER channel's
series. The channel form is the app's own: the bare channel number
(chat id with the -100 prefix stripped, as receiver.py derives it).
"""
from __future__ import annotations


def _index_channel(channel_id):
    """The chat_id form the streaming index stores: bare number,
    -100 prefix stripped (Backend/pyrofork/plugins/receiver.py)."""
    return int(str(int(channel_id)).replace("-100", ""))


async def is_indexed(channel_id, message_id, *, tracking_db_getter=None,
                     all_dbs_getter=None):
    if all_dbs_getter is not None:
        dbs = all_dbs_getter()
    else:
        from Backend import db
        dbs = db.dbs
    mid = int(message_id)
    channel = _index_channel(channel_id)
    legacy_hash = None
    try:
        from Backend.helper.encrypt import encode_string
        legacy_hash = await encode_string(
            {"chat_id": channel, "msg_id": mid})
    except Exception:
        legacy_hash = None  # the parts match below still scopes fully
    part_match = {"$elemMatch": {"chat_id": channel, "msg_id": mid}}
    movie_or = [{"telegram.parts": part_match}]
    tv_or = [{"seasons.episodes.telegram.parts": part_match}]
    if legacy_hash:
        movie_or.append({"telegram.id": legacy_hash})
        tv_or.append({"seasons.episodes.telegram.id": legacy_hash})
    movie_q = {"$or": movie_or}
    tv_q = {"$or": tv_or}
    for db_key, handle in dbs.items():
        for coll_name, query in (("movie", movie_q), ("tv", tv_q)):
            try:
                doc = await handle[coll_name].find_one(query)
            except Exception:
                doc = None
            if doc:
                return {"indexed": True, "source": "index",
                        "db": db_key, "collection": coll_name,
                        "title": doc.get("title"),
                        "tmdb_id": doc.get("tmdb_id"),
                        "imdb_id": doc.get("imdb_id"),
                        "media_type": coll_name}
    return {"indexed": False, "source": "index"}
