"""Regression test for the Phase 6 boot failure (library_core db import).

The Phase 6 package resolved the database singleton with lazy
function-level imports of the form

    from Backend.helper.database import db

but the assembled (live-proven) base defines NO module-level ``db``
in ``Backend/helper/database.py`` — the singleton lives only in
``Backend/__init__.py`` (``db = Database()``), and every live plugin
reaches it via ``from Backend import db``. The old form therefore
raised ``ImportError: cannot import name 'db' from
'Backend.helper.database'`` the first time any of the four lazy
sites ran in production — while the suite stayed green, because
``test_library_core.py`` bootstraps a synthetic ``Backend`` package
and never loads the real ``Backend.helper.database`` at all.

This test is production-shaped where that suite is not: it spawns a
FRESH subprocess, imports the REAL assembled ``Backend`` package
(real ``Backend/__init__`` + real ``Backend.helper.database``; no
``sys.modules`` stand-ins for any Backend module), imports
``library_core.routes`` / ``index_check`` / ``episode_meta`` from it,
exercises all four lazy db sites, and proves object identity: the
handles the package resolves are seeded ONLY on ``Backend.db``, so
each site can only produce the sentinel results below if the ``db``
it imported IS ``Backend.db``.

Environment the child needs (the tree's own mechanisms, nothing
stubbed): the app's runtime deps importable (requirements.txt), and
``DATABASE`` set to at least two URIs — ``Backend.config`` reads it
from the environment and ``Database()`` refuses fewer than two.
``Database()`` does not connect at construction, so dummy URIs are
enough; no Mongo server is contacted (the seeded handles replace
``db.dbs`` before any query runs).

Run: python -m pytest Backend/pyrofork/plugins/library_core/tests/test_real_imports.py -q
"""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[5]  # tree root

_CHILD = r'''
import asyncio
import sys

import Backend
from Backend import db as backend_db

# The real database module must be the one loaded (no stand-ins).
import Backend.helper.database as real_database_module
assert real_database_module.__file__.endswith(
    "Backend/helper/database.py"), real_database_module.__file__
assert isinstance(backend_db, real_database_module.Database)

import importlib
routes = importlib.import_module(
    "Backend.pyrofork.plugins.library_core.routes")
index_check = importlib.import_module(
    "Backend.pyrofork.plugins.library_core.index_check")
episode_meta = importlib.import_module(
    "Backend.pyrofork.plugins.library_core.episode_meta")
print("imports ok", flush=True)


class _Coll:
    def __init__(self, doc):
        self._doc = doc

    async def find_one(self, query):
        return self._doc


class _Handle:
    """Motor-shaped handle: handle[collection].find_one -> doc."""

    def __init__(self, docs):
        self._docs = docs

    def __getitem__(self, name):
        return _Coll(self._docs.get(name))


# Site 1: routes._tracking_db (routes.py) — returns db.dbs["tracking"]
# verbatim; only Backend.db carries the sentinel.
sentinel = object()
backend_db.dbs["tracking"] = sentinel
assert routes._tracking_db() is sentinel
print("routes._tracking_db resolved Backend.db", flush=True)

# Site 2: index_check.is_indexed — reads db.dbs when no getter is
# injected; the seeded "tracking" handle answers a movie hit.
backend_db.dbs = {"tracking": _Handle({
    "movie": {"title": "Sentinel Movie", "tmdb_id": 7,
              "imdb_id": "tt0000007"}})}
res = asyncio.run(index_check.is_indexed(123, 456))
assert res["indexed"] is True and res["db"] == "tracking" \
    and res["title"] == "Sentinel Movie", res
print("index_check.is_indexed resolved Backend.db", flush=True)

# Shared seeded state for sites 3 and 4: a provider-cache doc only
# reachable through Backend.db.dbs["tracking"].
cache_doc = {
    "expires_at": 4102444800,  # 2100-01-01, never expired
    "data": {"episodes": [
        {"season": 1, "episode": 2, "title": "Sentinel Episode",
         "overview": "ov", "released": "2026-01-01"}]},
}
backend_db.dbs = {"tracking": _Handle(
    {episode_meta.PROVIDER_CACHE_COLLECTION: cache_doc})}
item = {"slot": {"kind": "se", "season": 1, "episode": 2},
        "stamp": "tmdb", "ids": {"tmdb": 42}}

# Site 3: episode_meta.local_episode_meta — lazy db when no handles
# are injected.
hit = asyncio.run(episode_meta.local_episode_meta(item))
assert hit.get("title") == "Sentinel Episode", hit
print("episode_meta.local_episode_meta resolved Backend.db", flush=True)

# Site 4: routes._get_episode_meta._lookup — its own lazy db import
# (all_dbs=db.dbs), plus _tracking_db() for the tracking handle.
lookup = routes._get_episode_meta()
hit = asyncio.run(lookup(item))
assert hit.get("title") == "Sentinel Episode", hit
print("routes._lookup resolved Backend.db", flush=True)

print("ALL REAL-IMPORT CHECKS PASSED", flush=True)
'''


def test_library_core_resolves_real_backend_db():
    env = dict(os.environ)
    uris = [u.strip() for u in (env.get("DATABASE") or "").split(",")
            if u.strip()]
    if len(uris) < 2:
        # Database() refuses <2 URIs at construction; it never
        # connects at import, so inert loopback URIs suffice.
        env["DATABASE"] = (
            "mongodb://127.0.0.1:27017/dbFyvio,"
            "mongodb://127.0.0.1:27018/dbFyvio")
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    proc = subprocess.run(
        [sys.executable, "-u", "-c", _CHILD],
        cwd=str(ROOT), env=env, capture_output=True, text=True,
        timeout=180)
    assert "ALL REAL-IMPORT CHECKS PASSED" in proc.stdout, (
        f"child rc={proc.returncode}\nstdout:\n{proc.stdout}\n"
        f"stderr:\n{proc.stderr}")
    assert proc.returncode == 0, (
        f"child rc={proc.returncode}\nstdout:\n{proc.stdout}\n"
        f"stderr:\n{proc.stderr}")
