"""DB-name resolution tests — PLATFORM SEAM (live `_resolve_db_name` port).

Live semantics, mirrored exactly (see ledgers/platform-seams.md):
  precedence explicit arg > TS_DB_NAME env > default "dbFyvio".
  TS_DB_NAME holds the FULL database name, not a bare suffix:
  "dbFyvio_staging" is accepted, bare "staging" is REJECTED.
  Empty / whitespace-only TS_DB_NAME falls back to the default.
  Malformed (shape) or out-of-namespace values raise ValueError.

The real Backend/helper/database.py is loaded by file path with its
app-stack dependencies stubbed (motor/bson/pydantic/pymongo and the
Backend.* modules it imports) — the same stubbing pattern as _loader.py.
Standard library only.

Run: python -m pytest tests/test_db_name_resolution.py -q
"""
import importlib.util
import logging
import os
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def _stub(name, **attrs):
    mod = types.ModuleType(name)
    for k, v in attrs.items():
        setattr(mod, k, v)
    sys.modules[name] = mod
    return mod


def _load_database_module():
    if "database_under_test" in sys.modules:
        return sys.modules["database_under_test"]

    motor = _stub("motor")
    motor_asyncio = _stub("motor.motor_asyncio",
                          AsyncIOMotorClient=object, AsyncIOMotorDatabase=object)
    motor.motor_asyncio = motor_asyncio
    _stub("bson", ObjectId=object)
    _stub("pydantic", ValidationError=type("ValidationError", (Exception,), {}))
    _stub("pymongo", ASCENDING=1, DESCENDING=-1)

    _stub("Backend")
    _stub("Backend.config",
          Telegram=types.SimpleNamespace(DATABASE=["mongodb://t", "mongodb://s"]))
    _stub("Backend.helper")

    class BoundedDict(dict):
        def __init__(self, maxlen=None):
            super().__init__()
            self.maxlen = maxlen

    _stub("Backend.helper.bounded", BoundedDict=BoundedDict)
    _stub("Backend.helper.encrypt",
          decode_string=lambda s: s, encode_string=lambda s: s)
    _stub("Backend.helper.modal", Episode=object, MovieSchema=object,
          QualityDetail=object, QualityPart=object, Season=object,
          TVShowSchema=object)
    _stub("Backend.helper.settings_manager",
          SettingsManager=type("SettingsManager", (), {}))

    async def _delete_message(*a, **k):
        return None

    _stub("Backend.helper.task_manager", delete_message=_delete_message)
    _stub("Backend.logger", LOGGER=logging.getLogger("db-name-tests"))

    spec = importlib.util.spec_from_file_location(
        "database_under_test", ROOT / "Backend/helper/database.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["database_under_test"] = mod
    spec.loader.exec_module(mod)
    return mod


db_mod = _load_database_module()
resolve = db_mod._resolve_db_name


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv("TS_DB_NAME", raising=False)
    yield


# --- default / env route -------------------------------------------------

def test_unset_env_gives_default():
    assert resolve(None) == ("dbFyvio", "default")


def test_empty_env_falls_back_to_default():
    # Live rule: `raw is None or not raw.strip()` -> default (NOT a rejection)
    os.environ["TS_DB_NAME"] = ""
    assert resolve(None) == ("dbFyvio", "default")


def test_whitespace_env_falls_back_to_default():
    os.environ["TS_DB_NAME"] = "   "
    assert resolve(None) == ("dbFyvio", "default")


def test_env_full_staging_name():
    os.environ["TS_DB_NAME"] = "dbFyvio_staging"
    assert resolve(None) == ("dbFyvio_staging", "env")


def test_env_explicit_live_name():
    os.environ["TS_DB_NAME"] = "dbFyvio"
    assert resolve(None) == ("dbFyvio", "env")


def test_env_value_is_stripped():
    os.environ["TS_DB_NAME"] = "  dbFyvio_staging  "
    assert resolve(None) == ("dbFyvio_staging", "env")


# --- rejections (live-identical ValueError) -------------------------------

@pytest.mark.parametrize("bad", [
    "../x",               # path trick: fails the shape regex
    "prod",               # out of namespace
    "staging",            # bare suffix: env holds the FULL name, live rejects
    "dbFyvio_Prod",       # namespace suffix must be [a-z0-9_]
    "dbFyvio-staging",    # '-' passes shape but not the namespace regex
    "dbFyvio_staging/x",  # slash fails shape
    "a" * 65,             # over the 64-char shape limit
])
def test_env_rejections(bad):
    os.environ["TS_DB_NAME"] = bad
    with pytest.raises(ValueError):
        resolve(None)


# --- explicit argument route ----------------------------------------------

def test_explicit_arg_wins_over_env():
    os.environ["TS_DB_NAME"] = "dbFyvio_staging"
    assert resolve("dbFyvio") == ("dbFyvio", "explicit")


def test_explicit_arg_shape_only_no_namespace_allowlist():
    # Live: explicit values pass the shape regex but NOT the namespace
    # allowlist (they come from code, e.g. the Phase 3 staging shim).
    assert resolve("anyName-1_x") == ("anyName-1_x", "explicit")


def test_explicit_arg_malformed_rejected():
    with pytest.raises(ValueError):
        resolve("../x")


# --- Database.__init__ consumption -----------------------------------------

def test_database_init_unset_env():
    assert db_mod.Database().db_name == "dbFyvio"


def test_database_init_env_staging():
    os.environ["TS_DB_NAME"] = "dbFyvio_staging"
    assert db_mod.Database().db_name == "dbFyvio_staging"


def test_database_init_env_hostile_raises():
    os.environ["TS_DB_NAME"] = "prod"
    with pytest.raises(ValueError):
        db_mod.Database()
