"""Shared numeric policy parsing/clamping and standalone sibling-import helpers.

Standard library only so policy cores (``stream_buffer``, ``prewarm``,
``local_storage``) remain importable via ``tests/_loader.py`` without
requiring ``Backend.helper`` to be pre-imported.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import Any, Mapping, Tuple


def as_int(value: Any, default: int) -> int:
    """Best-effort int for runtime policy building (never raises).

    Accepts ints, integral floats, and integer strings; rejects booleans
    (since ``isinstance(True, int)`` is True in Python) and invalid values.
    """
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return default
    return default


def clamp(value: int, low: int, high: int) -> int:
    """Clamp integer ``value`` to the inclusive range ``[low, high]``."""
    return max(low, min(high, value))


def clamp_key(
    data: Mapping[str, Any],
    key: str,
    default: int,
    ranges: Mapping[str, Tuple[int, int]],
) -> int:
    """Read ``data[key]`` via ``as_int`` and clamp it to ``ranges[key]``."""
    low, high = ranges[key]
    return clamp(as_int(data.get(key), default), low, high)


def load_sibling(name: str, caller_file: str) -> ModuleType:
    """Import ``Backend.helper.<name>`` when packaged, or its sibling ``.py`` standalone."""
    full_name = f"Backend.helper.{name}"
    if full_name in sys.modules:
        return sys.modules[full_name]
    if hasattr(sys.modules.get("Backend.helper"), "__path__"):
        return importlib.import_module(full_name)
    alias = f"_backend_helper_{name}"
    if alias in sys.modules:
        return sys.modules[alias]
    path = Path(caller_file).resolve().with_name(f"{name}.py")
    spec = importlib.util.spec_from_file_location(alias, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load sibling module {name!r} from {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[alias] = mod
    spec.loader.exec_module(mod)
    return mod
