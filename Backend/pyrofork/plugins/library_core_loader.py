"""Loader shim for the library_core plugin package (seam ledger hook).

pyrofork's plugin root auto-loads single-file plugins (dl_link.py,
prewarm_hooks.py); whether its loader walks a package directory the
same way could not be executed against the real loader in the
staging environment, so this single-file shim — loaded exactly like
dl_link.py — imports the package's wiring for real (Gate 5 fix
round 1, M3): the bridge routes module (which pulls in the act, the
queue engine, the read surface and the writer) and the queue engine
module itself. Importing them registers the routes module in
sys.modules under its canonical name; it does NOT mount the router
or start the engine — the FastAPI mount + startup registration in
Backend/fastapi/main.py own that, exactly once.

Idempotent by construction: Python's import system caches modules
in sys.modules, so when the FastAPI app later imports the same
routes module (and when this shim is itself imported twice), every
path resolves to the SAME module object — no double registration,
no second engine (the engine is built lazily by routes._get_engine
and cached in routes._state). The registration story is therefore:
shim import (pyrofork plugins root) + fastapi mount + startup event.
"""
from Backend.pyrofork.plugins.library_core import queue_engine  # noqa: F401
from Backend.pyrofork.plugins.library_core import routes  # noqa: F401
