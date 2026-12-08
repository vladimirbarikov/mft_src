"""
Unit tests for MFTDisplayAPI business logic.

One test file per source module (same pattern as test_mft_mapper.py).
The Flask endpoints are tested separately in test_mft_display_endpoints.py.
No real PostgreSQL is touched: the FakeSession fixture from conftest.py
serves canned view rows.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-08
Last Modified: 2026-12-08
License: MIT
Status: Development
"""
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from database.views import ActivePartsFullView, PartHistoryView
from endpoints.mft_display_api import MFTDisplayAPI


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture
def mft_display_api(fake_session):
    """MFTDisplayAPI wired to the shared fake session (no real PostgreSQL)."""
    api = MFTDisplayAPI(engine=Mock())
    api._get_session = lambda: fake_session
    return api


def _active_part_row(**overrides):
    """Row object carrying every attribute `universal_search` reads."""
    defaults = dict(
        part_number="09120006",
        part_name="BOLT M8",
        part_weight_kg=Decimal("1.50"),
        version_number=1,
        is_active=True,
        supplier_name="NINGBO MINDA",
        localization="YES",
        city="NINGBO",
        street="INDUSTRIAL ROAD",
        model_code="CC7150BA24C",
        model_name="JOLION",
        configuration="COMFORT",
        part_per_vehicle=4,
        line_code="HAA102",
        line_name="ASSEMBLY LINE 1",
        workshop_code="AS",
        workshop_name="ASSEMBLY",
        box_type="RETURNABLE",
        box_weight_kg=Decimal("2.00"),
        box_length_mm=400,
        box_width_mm=300,
        box_height_mm=200,
        box_vol_m3=Decimal("0.0240"),
        box_area_m2=Decimal("0.1200"),
        box_stacking=5,
        part_per_box=100,
        pallet_type="NON-RETURNABLE",
        pallet_weight_kg=Decimal("15.00"),
        pallet_length_mm=1140,
        pallet_width_mm=1480,
        pallet_height_mm=620,
        pallet_vol_m3=Decimal("1.0460"),
        pallet_area_m2=Decimal("1.6872"),
        pallet_stacking=3,
        box_per_pallet=20,
        latest_breakpoint_number="BP001",
        latest_breakpoint_date=datetime(2026, 1, 15),
        latest_change_domain="supplier",
        latest_change_nature="business",
        latest_breakpoint_status="approved",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _history_row(**overrides):
    """Row object carrying every attribute `get_part_history` reads."""
    defaults = dict(
        version_number=2,
        part_name="BOLT M8",
        supplier_name="NINGBO MINDA",
        model_code="CC7150BA24C",
        configuration="COMFORT",
        is_active=True,
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        change_source="automatic",
        change_domain="supplier",
        change_nature="business",
        change_action_type="UPDATE",
        created_at=datetime(2026, 1, 1, 9, 0, 0),
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# universal_search
# ============================================================================

def test_universal_search_normalizes_and_coerces(mft_display_api, fake_session):
    """
    Universal search:
        - one query, one commit, session closed afterwards
        - exact output column set (contract with the frontend)
        - BaseDisplayAPI normalization rules applied
        - Decimal -> float, datetime -> ISO-8601
    """
    fake_session._tables[ActivePartsFullView] = [_active_part_row()]

    result = mft_display_api.universal_search({"part_number": "0912"})

    # --- top-level shape ---
    assert result["success"] is True
    assert result["found"] is True
    assert result["total_records"] == 1
    assert result["applied_filters"] == {"part_number": "0912"}

    # --- session lifecycle ---
    assert fake_session.query_calls == 1
    assert fake_session.commit_calls == 1
    assert fake_session.closed is True

    # --- exact output schema ---
    row = result["data"][0]
    assert set(row.keys()) == {
        "PART_NUMBER", "PART_NAME", "PART_WEIGHT_KG", "VERSION", "IS_ACTIVE",
        "SUPPLIER_NAME", "LOCALIZATION", "CITY", "STREET",
        "MODEL_CODE", "MODEL_NAME", "CONFIGURATION", "PART_PER_VEHICLE",
        "LINE_CODE", "LINE_NAME", "WORKSHOP_CODE", "WORKSHOP_NAME",
        "BOX_TYPE", "BOX_WEIGHT_KG", "BOX_LENGTH_MM", "BOX_WIDTH_MM",
        "BOX_HEIGHT_MM", "BOX_VOL_M3", "BOX_AREA_M2", "BOX_STACKING",
        "PART_PER_BOX",
        "PALLET_TYPE", "PALLET_WEIGHT_KG", "PALLET_LENGTH_MM",
        "PALLET_WIDTH_MM", "PALLET_HEIGHT_MM", "PALLET_VOL_M3",
        "PALLET_AREA_M2", "PALLET_STACKING", "BOX_PER_PALLET",
        "BREAKPOINT_NUMBER", "BREAKPOINT_DATE", "CHANGE_DOMAIN",
        "CHANGE_NATURE", "BREAKPOINT_STATUS",
    }

    # --- normalization rules ---
    assert row["PART_NUMBER"] == "09120006"          # UPPERCASE
    assert row["MODEL_CODE"] == "CC7150BA24C"        # UPPERCASE
    assert row["CONFIGURATION"] == "COMFORT"         # UPPERCASE
    assert row["LINE_CODE"] == "HAA102"              # UPPERCASE
    assert row["WORKSHOP_CODE"] == "AS"              # UPPERCASE
    assert row["PART_NAME"] == "Bolt m8"             # sentence case
    assert row["SUPPLIER_NAME"] == "Ningbo minda"    # sentence case
    assert row["LOCALIZATION"] == "Yes"              # sentence case
    assert row["BOX_TYPE"] == "Returnable"           # sentence case
    assert row["PALLET_TYPE"] == "Non-returnable"    # sentence case
    assert row["CITY"] == "Ningbo"                   # title case
    assert row["STREET"] == "Industrial Road"        # title case

    # --- numeric coercions ---
    assert isinstance(row["PART_WEIGHT_KG"], float)
    assert row["PART_WEIGHT_KG"] == 1.5
    assert row["BOX_VOL_M3"] == 0.024

    # --- datetime serialization ---
    assert row["BREAKPOINT_DATE"] == "2026-01-15T00:00:00"

    # --- pass-through fields untouched ---
    assert row["VERSION"] == 1
    assert row["IS_ACTIVE"] is True
    assert row["BREAKPOINT_STATUS"] == "approved"


def test_universal_search_no_matches(mft_display_api, fake_session):
    """Empty result set yields found=False and a friendly message."""
    fake_session._tables[ActivePartsFullView] = []

    result = mft_display_api.universal_search({"part_number": "does-not-exist"})

    assert result["success"] is True
    assert result["found"] is False
    assert result["data"] == []
    assert "No parts found" in result["message"]


# ============================================================================
# get_part_history
# ============================================================================

def test_part_history_returns_versions(mft_display_api, fake_session):
    """Happy path: versions are mapped to the documented shape."""
    fake_session._tables[PartHistoryView] = [
        _history_row(version_number=2),
        _history_row(version_number=1, is_active=False),
    ]

    result = mft_display_api.get_part_history("09120006")

    assert result["success"] is True
    assert result["total_versions"] == 2
    assert [h["version"] for h in result["history"]] == [2, 1]
    first = result["history"][0]
    assert first["part_name"] == "Bolt m8"
    assert first["configuration"] == "COMFORT"
    assert first["change_action_type"] == "UPDATE"


def test_part_history_exposes_created_at_to_all_roles(mft_display_api, fake_session):
    """
    `created_at` on v_part_history is the version creation timestamp —
    business data, not an audit trail. It must reach viewer/editor users
    as well. BaseDisplayAPI.AUDIT_FIELDS no longer contains `created_at`,
    so _sanitize_data leaves it intact.
    """
    fake_session._tables[PartHistoryView] = [_history_row()]

    result = mft_display_api.get_part_history("09120006")

    assert result["success"] is True
    entry = result["history"][0]
    assert entry["created_at"] == "2026-01-01T09:00:00"


def test_part_history_empty_part_number(mft_display_api):
    """Guard: empty/whitespace part_number is rejected without touching the DB."""
    assert mft_display_api.get_part_history("")["status"] == "invalid_parameter"
    assert mft_display_api.get_part_history("   ")["status"] == "invalid_parameter"


def test_part_history_not_found(mft_display_api, fake_session):
    """Missing part returns status=not_found (mapped to HTTP 404 by decorator)."""
    fake_session._tables[PartHistoryView] = []

    result = mft_display_api.get_part_history("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"


# ============================================================================
# get_active_part_details
# ============================================================================

def test_active_part_details_returns_normalized_shape(mft_display_api, fake_session):
    """Happy path: normalized subset of the view columns."""
    fake_session._tables[ActivePartsFullView] = [_active_part_row()]

    result = mft_display_api.get_active_part_details("09120006")

    assert result["success"] is True
    data = result["data"]
    assert data["part_number"] == "09120006"
    assert data["part_name"] == "Bolt m8"
    assert data["model_code"] == "CC7150BA24C"
    assert data["configuration"] == "COMFORT"
    assert data["box_type"] == "Returnable"
    assert data["pallet_type"] == "Non-returnable"
    assert data["part_weight_kg"] == 1.5
    assert data["version"] == 1


def test_active_part_details_not_found(mft_display_api, fake_session):
    """Missing active part returns status=not_found."""
    fake_session._tables[ActivePartsFullView] = []

    result = mft_display_api.get_active_part_details("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"
