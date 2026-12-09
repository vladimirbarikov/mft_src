# pylint: disable=wrong-import-position
"""
Shared pytest fixtures for MFT Database unit tests.

Provides a fake SQLAlchemy session that serves canned rows per model class,
so mapper/loader logic can be tested without a real PostgreSQL database.

The fixture approach:
    - MFTObjectMapper calls ``session.query(Model.col_a, Model.col_b).all()``
    - FakeSession inspects the first queried column (``columns[0].class_``)
      and returns rows registered for that model class
    - Query counting allows asserting cache behaviour

Version: 1.2.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-11-23
Last Modified: 2026-12-08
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

# Stub out the database connector BEFORE any API module is imported.
# `endpoints/*_api.py` call `create_app()` at module import time, which
# tries `connect_to_database()` against real PostgreSQL (with retries).
# Neuter it so test collection is instant and side-effect free.
def _no_db_connection(*_args, **_kwargs):
    """No-op stand-in for connect_to_database() during tests."""
    return None


try:
    import dags.tasks.connector as _connector
    setattr(_connector, "connect_to_database", _no_db_connection)
except Exception:  # pragma: no cover - defensive fallback
    _stub = types.ModuleType("dags.tasks.connector")
    setattr(_stub, "connect_to_database", _no_db_connection)
    sys.modules["dags.tasks.connector"] = _stub


class FakeQuery:
    """Minimal stand-in for sqlalchemy.orm.Query (only .all() is used)."""

    def __init__(self, rows: list):
        self._rows = rows

    def filter(self, *_args, **_kwargs):  # no-op for fake rows
        """Return self; the fake session already serves a pre-filtered set."""
        return self

    def order_by(self, *_args, **_kwargs):  # no-op for fake rows
        """Return self; the fake session already serves rows in fixed order."""
        return self

    def all(self) -> list:
        """Return the canned rows."""
        return list(self._rows)

    def first(self):  # used by get_active_part_details
        """Return the first canned row or None."""
        return self._rows[0] if self._rows else None


class FakeSession:
    """
    Minimal stand-in for sqlalchemy.orm.Session.

    Args:
        tables: Mapping of ORM model class to a list of row tuples.
                Column order inside each tuple must match the order
                requested by the mapper for that model.
    """

    def __init__(self, tables: dict):
        self._tables = tables
        self.query_calls = 0
        self.commit_calls = 0
        self.rollback_calls = 0
        self.closed = False

    def set_rows(self, model_cls: type, rows: list) -> None:
        """Replace canned rows served for `model_cls` (public test helper)."""
        self._tables[model_cls] = rows

    def query(self, *columns) -> FakeQuery:
        """
        Serve canned rows for the model class.
        
        Supports both call forms:
            session.query(ModelClass)             -> first is a class
            session.query(ModelClass.col_a, ...)  -> first is an InstrumentedAttribute
        """
        self.query_calls += 1
        first = columns[0]
        # Declarative classes are instances of `type` via DeclarativeMeta,
        # while InstrumentedAttribute is a regular object. This branch keeps
        # the FakeSession backward compatible with the mapper tests.
        model_cls = first if isinstance(first, type) else first.class_
        return FakeQuery(self._tables.get(model_cls, []))

    def commit(self) -> None:      # called by _safe_query
        self.commit_calls += 1

    def rollback(self) -> None:    # called by _safe_query on error
        self.rollback_calls += 1

    def close(self) -> None:       # called by _safe_query in finally
        self.closed = True


@pytest.fixture
def fake_db_rows() -> dict:
    """
    Canned database content for all entity types used by MFTObjectMapper.

    Row layouts mirror the mapper's queries:
        - standard lookups: (lookup_value, id)
        - composite lookups: (type, length, width, height, id)
    """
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
    from dags.tasks.mft_mapper import MFTObjectMapper
    return MFTObjectMapper(fake_session)

@pytest.fixture
def make_display_api(fake_session):
    """
    Factory: build an MFTDisplayAPI wired to the fake session.

    Isolates the only place in the test suite that touches the protected
    `_get_session` seam. Every test that needs an API instance should use
    this factory rather than subclassing or monkey-patching `_get_session`
    on its own.
    """
    from endpoints.mft_display_api import MFTDisplayAPI

    def _make():
        api = MFTDisplayAPI(engine=Mock())
        # Justification: _get_session is the intended seam for injecting a
        # fake DB session in tests. Patching it here keeps
        # BaseDisplayAPI._safe_query away from a real PostgreSQL.
        # pylint: disable-next=protected-access
        api._get_session = lambda: fake_session
        return api

    return _make
