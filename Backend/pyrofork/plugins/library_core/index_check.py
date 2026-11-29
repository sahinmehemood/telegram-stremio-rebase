"""Row 9 — the is-indexed side-check.

Read-only against the streaming index exactly as the app reads it:
the `movie` / `tv` collections across the tracking + storage DBs,
matched on the telegram message references the app's own indexes
use (Backend/helper/database.py: movie -> telegram.id /
telegram.parts.msg_id; tv -> seasons.episodes.telegram...).
Never a precondition for any Telegram read; writes NOTHING.
"""
from __future__ import annotations


async def is_indexed(channel_id, message_id, *, tracking_db_getter=None,
                     all_dbs_getter=None):
    if all_dbs_getter is not None:
        dbs = all_dbs_getter()
    else:
        from Backend.helper.database import db
        dbs = db.dbs
    mid = int(message_id)
    movie_q = {"$or": [{"telegram.id": mid},
                       {"telegram.parts.msg_id": mid}]}
    tv_q = {"$or": [{"seasons.episodes.telegram.id": mid},
                    {"seasons.episodes.telegram.parts.msg_id": mid}]}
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
