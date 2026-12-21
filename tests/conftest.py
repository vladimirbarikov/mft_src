# pylint: disable=wrong-import-position
"""
Shared pytest fixtures for MFT Database unit tests.

Provides a fake SQLAlchemy session that serves canned rows per model class,
so mapper/loader/API logic can be tested without a real PostgreSQL database.

Version: 1.5.1
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-11-23
Last Modified: 2026-12-12
License: MIT
Status: Development
"""
import sys
import types
from pathlib import Path
from unittest.mock import Mock

import pytest

# Ensure the project root is importable when pytest runs from any directory
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from database.database import (  # noqa: E402
    SupplierData, PartData, BoxData, PalletData, ModelData,
    ConfigurationData, TransmissionData, ColorData, LineData,
)


def pytest_configure(config):
    """
    Neuter DB connector calls before pytest collects any test module.

    `endpoints/*_api.py` and `endpoints/base_modify_api.py` import
    `connect_to_database` / `check_connection` at module scope. Without
    this stub, module import may hit real PostgreSQL (create_app() in
    display APIs) or health endpoints in modify APIs would block on a
    real connection.

    Implemented as a pytest hook (not a module-level try/except) to keep
    Pylance's module-level analysis clean. `config` is required by the
    pytest hookspec even though we do not use it.
    """
    del config

    def _no_db_connection(*_args, **_kwargs):
        """No-op stand-in for connect_to_database() during tests."""
        return None

    def _no_db_check(*_args, **_kwargs):
        """No-op stand-in for check_connection() — always reports False."""
        return False

    try:
        import dags.common.connector as _connector
        setattr(_connector, "connect_to_database", _no_db_connection)
        setattr(_connector, "check_connection", _no_db_check)
    except ImportError:
        _stub = types.ModuleType("dags.common.connector")
        setattr(_stub, "connect_to_database", _no_db_connection)
        setattr(_stub, "check_connection", _no_db_check)
        sys.modules["dags.common.connector"] = _stub

    # Stub ClamAV singleton methods to safe defaults so imports of
    # endpoints/base_upload_api.py don't attempt a real clamd connection
    # on dev machines (and so is_available() is deterministic).
    # Individual tests that need virus-detection behavior re-patch via
    # monkeypatch.setattr('endpoints.base_upload_api.clamav_scanner...').
    try:
        import config.clamav_service as _clamav_module
        _scanner = getattr(_clamav_module, 'clamav_scanner', None)
        if _scanner is not None:
            setattr(_scanner, 'is_available', lambda: False)
            setattr(_scanner, 'scan_stream',
                    lambda *_args, **_kwargs: (True, 'clean'))
    except ImportError:
        pass


class FakeRow(dict):
    """Minimal stand-in for a SQLAlchemy Row (supports _asdict())."""

    def _asdict(self):
        """Return the row as a plain dict."""
        return dict(self)


class FakeResult:
    """Minimal stand-in for sqlalchemy.engine.CursorResult."""

    def __init__(self, scalar_value=None, rows=None, rowcount=0):
        self._scalar = scalar_value
        self._rows = rows or []
        self.rowcount = rowcount

    def scalar(self):
        """Return the configured scalar value."""
        return self._scalar

    def all(self):
        """Return the configured rows."""
        return list(self._rows)

    def first(self):
        """Return the first configured row or None."""
        return self._rows[0] if self._rows else None


class FakeQuery:
    """Minimal stand-in for sqlalchemy.orm.Query."""

    def __init__(self, rows: list):
        self._rows = rows

    def filter(self, *_args, **_kwargs):
        """Return self; the fake session already serves a pre-filtered set."""
        return self

    def filter_by(self, **_kwargs):
        """Return self; aliases SQLAlchemy's keyword-equality filter."""
        return self

    def where(self, *_args, **_kwargs):
        """Return self; aliases filter() for SQLAlchemy 1.4 style queries."""
        return self

    def order_by(self, *_args, **_kwargs):
        """Return self; the fake session already serves rows in fixed order."""
        return self

    def limit(self, _n):
        """Return self; the canned rows are short enough for the limit not to matter."""
        return self

    def all(self) -> list:
        """Return the canned rows."""
        return list(self._rows)

    def first(self):
        """Return the first canned row or None."""
        return self._rows[0] if self._rows else None

    def count(self) -> int:
        """Return len(self._rows); where-clauses are not simulated."""
        return len(self._rows)


class FakeSession:
    """
    Minimal stand-in for sqlalchemy.orm.Session.

    Args:
        tables: Mapping of ORM model class to a list of canned rows.
    """

    def __init__(self, tables: dict):
        self._tables = tables
        # .get(Model, pk) return values — set via set_get_result()
        self._get_results = {}
        # .execute(...).scalar() and .all() — set via set_execute_*()
        self._execute_scalar_value = 0
        self._execute_rows = []
        self._execute_rowcount = 0

        # Call counters (read-only for tests)
        self.query_calls = 0
        self.commit_calls = 0
        self.rollback_calls = 0
        self.flush_calls = 0
        self.closed = False

        # Write-layer tracking
        self.added = []
        self.deleted = []
        self.executed = []  # (query, params) tuples

    # --- configuration hooks (public test API) ---

    def set_rows(self, model_cls: type, rows: list) -> None:
        """Replace canned rows served for `model_cls`."""
        self._tables[model_cls] = rows

    def set_get_result(self, model_cls: type, pk_value, obj) -> None:
        """Set the return value of a future .get(model_cls, pk_value) call."""
        self._get_results[(model_cls, pk_value)] = obj

    def set_execute_scalar(self, value) -> None:
        """Set the scalar returned by future .execute(...).scalar() calls."""
        self._execute_scalar_value = value

    def set_execute_rows(self, rows: list) -> None:
        """Set the rows returned by future .execute(...).all() calls."""
        self._execute_rows = rows

    def set_execute_rowcount(self, value) -> None:
        """Set the rowcount returned by future .execute(...) results."""
        self._execute_rowcount = value

    # --- query API ---

    def query(self, *columns) -> FakeQuery:
        """Serve canned rows for the model class of the first column."""
        self.query_calls += 1
        first = columns[0]
        model_cls = first if isinstance(first, type) else first.class_
        return FakeQuery(self._tables.get(model_cls, []))

    def get(self, model_cls, pk_value):
        """Return the object registered via set_get_result(), or None."""
        return self._get_results.get((model_cls, pk_value))

    # --- write API ---

    def add(self, obj) -> None:
        self.added.append(obj)

    def add_all(self, objs) -> None:
        self.added.extend(objs)

    def flush(self) -> None:
        self.flush_calls += 1

    def delete(self, obj) -> None:
        self.deleted.append(obj)

    def execute(self, query, params=None) -> FakeResult:
        self.executed.append((query, params))
        return FakeResult(
            self._execute_scalar_value,
            self._execute_rows,
            self._execute_rowcount,
        )

    def refresh(self, obj) -> None:
        """No-op: FakeSession does not model server-side refresh."""

    # --- lifecycle ---

    def commit(self) -> None:
        self.commit_calls += 1

    def rollback(self) -> None:
        self.rollback_calls += 1

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def fake_db_rows() -> dict:
    """Canned database content for all entity types used by MFTObjectMapper."""
    return {
        SupplierData: [
            ('Ningbo Minda', 'SUP_00000000-0000-0000-0000-000000000001'),
            ('Nobo Automotive', 'SUP_00000000-0000-0000-0000-000000000002'),
        ],
        PartData: [
            ('09120006', 'PRT_00000000-0000-0000-0000-000000000001'),
            ('1000100XKN04A', 'PRT_00000000-0000-0000-0000-000000000002'),
        ],
        BoxData: [
            ('returnable', 400, 300, 200, 'BOX_00000000-0000-0000-0000-000000000001'),
            ('non-returnable', 275, 240, 260, 'BOX_00000000-0000-0000-0000-000000000002'),
        ],
        PalletData: [
            ('non-returnable', 1140, 1480, 620, 'PLT_00000000-0000-0000-0000-000000000001'),
        ],
        ModelData: [
            ('CC7150BA24C', 'MDL_00000000-0000-0000-0000-000000000001'),
            ('CC6450BA26B', 'MDL_00000000-0000-0000-0000-000000000002'),
        ],
        ConfigurationData: [
            ('comfort', 'CFG_00000000-0000-0000-0000-000000000001'),
            ('no data', 'CFG_00000000-0000-0000-0000-000000000002'),
        ],
        TransmissionData: [
            ('no data', 'TRN_00000000-0000-0000-0000-000000000001'),
            ('4wd', 'TRN_00000000-0000-0000-0000-000000000002'),
        ],
        ColorData: [
            ('no data', 'CLR_00000000-0000-0000-0000-000000000001'),
            ('7137M', 'CLR_00000000-0000-0000-0000-000000000002'),
        ],
        LineData: [
            ('HAA102', 'LNE_00000000-0000-0000-0000-000000000001'),
            ('HAC204', 'LNE_00000000-0000-0000-0000-000000000002'),
        ],
    }


@pytest.fixture
def fake_session(fake_db_rows) -> FakeSession:
    """Fake session pre-loaded with canned rows."""
    return FakeSession(fake_db_rows)


@pytest.fixture
def mapper(fake_session):
    """MFTObjectMapper instance backed by the fake session."""
    from dags.mft.mft_mapper import MFTObjectMapper
    return MFTObjectMapper(fake_session)


@pytest.fixture
def make_display_api(fake_session):
    """Factory: build a BaseDisplayAPI subclass wired to the fake session."""
    from endpoints.display.mft_display_api import MFTDisplayAPI

    def _make(api_cls=MFTDisplayAPI):
        api = api_cls(engine=Mock())
        # Justification: _get_session is the intended seam for injecting a
        # fake DB session in tests. Patching it here keeps
        # BaseDisplayAPI._safe_query away from a real PostgreSQL.
        # pylint: disable-next=protected-access
        api._get_session = lambda: fake_session
        return api

    return _make


@pytest.fixture
def make_modify_service(fake_session):
    """
    Factory: build a BaseModifyService subclass wired to the fake session.

    Modify services take the session directly in __init__, so no
    attribute patching is needed. Pass a subclass to test a specific
    modify API (e.g. make_modify_service(ManualChangeService)).
    """
    from endpoints.base_modify_api import BaseModifyService

    def _make(service_cls=BaseModifyService):
        return service_cls(fake_session)

    return _make
