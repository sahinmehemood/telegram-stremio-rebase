"""library_core — the caption-only Library core, as a plugin package.

Design: redesign-caption-only-apply-2026-11-29.md FINAL v3.3.
All new core code lives in this package: the shared act, immediate
mode, the queue engine + bookkeeping, the read surface (rows 1–10),
the render, the bridge routes, intake validation. Hooks outside the
package are enumerated in ~/workspace/ts-rebase/ledgers/library-seams.md.

Import-safe: importing this package registers nothing and touches no
database or client; production wiring resolves lazily in routes.py.
The pyrofork plugin loader imports this package from the plugins
root (see the loader shim hook in the seam ledger).
"""

__all__ = ["act", "episode_meta", "intake", "queue_engine", "reads",
           "render", "routes", "writer", "index_check"]
