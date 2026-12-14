"""
Unit tests for PartHistoryAPI business logic.

One test file per source module (same pattern as test_mft_display_api.py).
The Flask endpoints are tested separately in test_part_history_endpoints.py.
No real PostgreSQL is touched: the FakeSession fixture from conftest.py
serves canned view rows.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-09
Last Modified: 2026-12-09
License: MIT
Status: Development
"""
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

from database.views import PartHistoryView, PartChangeSummaryView


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture
def part_history_api(make_display_api):
    """PartHistoryAPI wired to the fake session (no real PostgreSQL)."""
    from endpoints.display.part_history_api import PartHistoryAPI
    return make_display_api(PartHistoryAPI)


def _history_row(**overrides):
    """Row carrying every attribute the 4 PartHistoryAPI methods read."""
    defaults = dict(
        part_id="PRT_1",
        part_number="09120006",
        version_number=2,
        part_name="BOLT M8",
        part_weight_kg=Decimal("1.50"),
        created_at=datetime(2026, 1, 1, 9, 0, 0),
        supplier_name="NINGBO MINDA",
        localization="YES",
        model_code="CC7150BA24C",
        configuration="COMFORT",
        is_active=True,
        deactivated_at=None,
        breakpoint_id="BPT_1",
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        breakpoint_status="approved",
        description="Supplier change",
        solution="Switch supplier",
        batch_plan="PLAN01",
        batch_fact="FACT01",
        change_source="automatic",
        change_domain="supplier",
        change_nature="business",
        change_action_type="UPDATE",
        transition_new_part_id="PRT_1",
        transition_old_part_id="PRT_1",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _summary_row(**overrides):
    """Row carrying every attribute get_part_history reads from the summary view."""
    defaults = dict(
        part_number="09120006",
        total_changes=3,
        manual_changes=1,
        automatic_changes=2,
        latest_change_date=datetime(2026, 1, 15),
        latest_breakpoint_number="BP001",
        domains_affected="supplier, packaging",
        total_versions=2,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# get_part_history
# ============================================================================

def test_part_history_happy_path(part_history_api, fake_session):
    """Full history: summary + entries, normalization, sub-blocks, 2 queries."""
    fake_session.set_rows(PartHistoryView, [
        _history_row(version_number=2),
        _history_row(
            version_number=1,
            is_active=False,
            deactivated_at=datetime(2026, 1, 15),
        ),
    ])
    fake_session.set_rows(PartChangeSummaryView, [_summary_row()])

    result = part_history_api.get_part_history("09120006")

    # --- top-level shape ---
    assert result["success"] is True
    assert result["part_number"] == "09120006"
    assert result["total_versions"] == 2

    # --- summary block ---
    summary = result["summary"]
    assert summary["total_changes"] == 3
    assert summary["manual_changes"] == 1
    assert summary["automatic_changes"] == 2
    assert summary["latest_breakpoint_number"] == "BP001"
    assert summary["latest_change_date"] == "2026-01-15T00:00:00"
    assert summary["domains_affected"] == ["supplier", "packaging"]
    assert summary["total_versions"] == 2

    # --- history entries ---
    assert len(result["history"]) == 2
    first = result["history"][0]
    assert first["version"] == 2
    assert first["part_name"] == "Bolt m8"          # sentence case
    assert first["configuration"] == "COMFORT"       # UPPERCASE
    assert first["localization"] == "Yes"            # sentence case
    assert first["supplier_name"] == "Ningbo minda"  # sentence case
    assert first["part_weight_kg"] == 1.5            # Decimal -> float
    # Regression for AUDIT_FIELDS fix
    assert first["created_at"] == "2026-01-01T09:00:00"
    # Sub-blocks
    assert first["breakpoint"] == {
        "number": "BP001",
        "date": "2026-01-15T00:00:00",
        "status": "approved",
        "description": "Supplier change",
        "solution": "Switch supplier",
        "batch_plan": "PLAN01",
        "batch_fact": "FACT01",
    }
    assert first["change"] == {
        "source": "automatic",
        "domain": "supplier",
        "nature": "business",
        "action_type": "UPDATE",
    }
    assert first["transition"] == {
        "new_part_id": "PRT_1",
        "old_part_id": "PRT_1",
    }
    # Version 1 has deactivated_at
    assert result["history"][1]["deactivated_at"] == "2026-01-15T00:00:00"

    # --- two queries: history + summary ---
    assert fake_session.query_calls == 2


def test_part_history_no_summary_falls_back(part_history_api, fake_session):
    """
    Without a summary row:
      - top-level total_versions = len(unique part_id)
      - summary.total_versions = 0
    Documents the current (asymmetric) fallback behavior.
    """
    fake_session.set_rows(PartHistoryView, [
        _history_row(part_id="PRT_1", version_number=2),
        _history_row(part_id="PRT_2", version_number=1),
    ])
    fake_session.set_rows(PartChangeSummaryView, [])

    result = part_history_api.get_part_history("09120006")

    assert result["success"] is True
    assert result["total_versions"] == 2               # unique part_id count
    assert result["summary"]["total_versions"] == 0    # summary absent
    assert result["summary"]["total_changes"] == 0
    assert result["summary"]["domains_affected"] == []
    assert result["summary"]["latest_change_date"] is None


def test_part_history_without_breakpoint(part_history_api, fake_session):
    """Row without breakpoint_number / breakpoint_id -> all sub-blocks None."""
    fake_session.set_rows(PartHistoryView, [
        _history_row(
            breakpoint_id=None,
            breakpoint_number=None,
            breakpoint_date=None,
            transition_new_part_id=None,
            transition_old_part_id=None,
        ),
    ])
    fake_session.set_rows(PartChangeSummaryView, [_summary_row()])

    result = part_history_api.get_part_history("09120006")

    entry = result["history"][0]
    assert entry["breakpoint"] is None
    assert entry["change"] is None
    assert entry["transition"] is None


def test_part_history_change_gated_by_breakpoint_id(part_history_api, fake_session):
    """
    `breakpoint` is gated by breakpoint_number, while `change` / `transition`
    are gated by breakpoint_id. A row with number but no id yields a populated
    `breakpoint` and `None` for `change` / `transition`.
    """
    fake_session.set_rows(PartHistoryView, [
        _history_row(breakpoint_number="BP001", breakpoint_id=None),
    ])
    fake_session.set_rows(PartChangeSummaryView, [_summary_row()])

    result = part_history_api.get_part_history("09120006")

    entry = result["history"][0]
    assert entry["breakpoint"]["number"] == "BP001"
    assert entry["change"] is None
    assert entry["transition"] is None


def test_part_history_empty_part_number(part_history_api):
    """Guard: empty / whitespace part_number rejected before touching the DB."""
    assert part_history_api.get_part_history("")["status"] == "invalid_parameter"
    assert part_history_api.get_part_history("   ")["status"] == "invalid_parameter"


def test_part_history_not_found(part_history_api, fake_session):
    """Missing part -> not_found, only 1 query (summary skipped)."""
    fake_session.set_rows(PartHistoryView, [])

    result = part_history_api.get_part_history("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"
    assert fake_session.query_calls == 1


# ============================================================================
# get_part_versions
# ============================================================================

def test_part_versions_happy_path(part_history_api, fake_session):
    """Versions list: unique part_id count, normalization, single query."""
    fake_session.set_rows(PartHistoryView, [
        _history_row(part_id="PRT_1", version_number=2),
        _history_row(part_id="PRT_1", version_number=1),
    ])

    result = part_history_api.get_part_versions("09120006")

    assert result["success"] is True
    assert result["total_versions"] == 1  # unique part_id
    assert len(result["versions"]) == 2
    entry = result["versions"][0]
    assert entry["version"] == 2
    assert entry["part_name"] == "Bolt m8"
    assert entry["configuration"] == "COMFORT"
    # Regression for AUDIT_FIELDS fix
    assert entry["created_at"] == "2026-01-01T09:00:00"
    assert fake_session.query_calls == 1


def test_part_versions_empty_part_number(part_history_api):
    """Guard."""
    assert part_history_api.get_part_versions("")["status"] == "invalid_parameter"
    assert part_history_api.get_part_versions("   ")["status"] == "invalid_parameter"


def test_part_versions_not_found(part_history_api, fake_session):
    """Missing part -> not_found."""
    fake_session.set_rows(PartHistoryView, [])

    result = part_history_api.get_part_versions("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"


# ============================================================================
# get_part_timeline
# ============================================================================

def test_part_timeline_happy_path(part_history_api, fake_session):
    """Timeline: one entry per row with breakpoint_date."""
    fake_session.set_rows(PartHistoryView, [
        _history_row(
            version_number=1,
            breakpoint_date=datetime(2025, 6, 1),
            breakpoint_number="BP001",
        ),
        _history_row(
            version_number=2,
            breakpoint_date=datetime(2026, 1, 15),
            breakpoint_number="BP002",
        ),
    ])

    result = part_history_api.get_part_timeline("09120006")

    assert result["success"] is True
    assert result["total_events"] == 2
    assert len(result["timeline"]) == 2
    assert result["timeline"][0]["date"] == "2025-06-01T00:00:00"
    assert result["timeline"][1]["date"] == "2026-01-15T00:00:00"
    entry = result["timeline"][0]
    assert entry["event"] == "Version 1"
    assert entry["breakpoint_number"] == "BP001"
    assert entry["configuration"] == "COMFORT"
    assert fake_session.query_calls == 1


def test_part_timeline_skips_rows_without_date(part_history_api, fake_session):
    """
    Rows with breakpoint_date=None are skipped.
    Result is still success=True, just with fewer events.
    """
    fake_session.set_rows(PartHistoryView, [
        _history_row(version_number=1, breakpoint_date=datetime(2025, 6, 1)),
        _history_row(version_number=2, breakpoint_date=None),
    ])

    result = part_history_api.get_part_timeline("09120006")

    assert result["success"] is True
    assert result["total_events"] == 1
    assert len(result["timeline"]) == 1


def test_part_timeline_empty_part_number(part_history_api):
    """Guard."""
    assert part_history_api.get_part_timeline("")["status"] == "invalid_parameter"
    assert part_history_api.get_part_timeline("   ")["status"] == "invalid_parameter"


def test_part_timeline_not_found(part_history_api, fake_session):
    """Missing part -> not_found."""
    fake_session.set_rows(PartHistoryView, [])

    result = part_history_api.get_part_timeline("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"


# ============================================================================
# get_part_changes_by_breakpoint
# ============================================================================

def test_part_changes_by_breakpoint_happy_path(part_history_api, fake_session):
    """Grouping: 2 breakpoints -> 2 groups with change entries."""
    fake_session.set_rows(PartHistoryView, [
        _history_row(breakpoint_number="BP001", version_number=2),
        _history_row(breakpoint_number="BP002", version_number=1),
    ])

    result = part_history_api.get_part_changes_by_breakpoint("09120006")

    assert result["success"] is True
    assert result["total_breakpoints"] == 2
    assert len(result["breakpoints"]) == 2
    first = result["breakpoints"][0]
    assert first["breakpoint_number"] == "BP001"
    assert first["breakpoint_date"] == "2026-01-15T00:00:00"
    assert first["breakpoint_status"] == "approved"
    assert first["breakpoint_description"] == "Supplier change"
    assert len(first["changes"]) == 1
    change = first["changes"][0]
    assert change["version"] == 2
    assert change["part_name"] == "Bolt m8"
    assert change["configuration"] == "COMFORT"
    # Regression for AUDIT_FIELDS fix
    assert change["created_at"] == "2026-01-01T09:00:00"
    assert fake_session.query_calls == 1


def test_part_changes_by_breakpoint_groups_multiple_changes(part_history_api, fake_session):
    """Two rows under the same breakpoint_number -> one group, two changes."""
    fake_session.set_rows(PartHistoryView, [
        _history_row(breakpoint_number="BP001", version_number=2),
        _history_row(breakpoint_number="BP001", version_number=1),
    ])

    result = part_history_api.get_part_changes_by_breakpoint("09120006")

    assert result["total_breakpoints"] == 1
    assert len(result["breakpoints"][0]["changes"]) == 2


def test_part_changes_by_breakpoint_skips_rows_without_number(part_history_api, fake_session):
    """Rows without breakpoint_number are skipped."""
    fake_session.set_rows(PartHistoryView, [
        _history_row(breakpoint_number="BP001"),
        _history_row(breakpoint_number=None),
    ])

    result = part_history_api.get_part_changes_by_breakpoint("09120006")

    assert result["total_breakpoints"] == 1
    assert len(result["breakpoints"][0]["changes"]) == 1


def test_part_changes_by_breakpoint_empty_part_number(part_history_api):
    """Guard."""
    assert part_history_api.get_part_changes_by_breakpoint("")["status"] == "invalid_parameter"
    assert part_history_api.get_part_changes_by_breakpoint("   ")["status"] == "invalid_parameter"


def test_part_changes_by_breakpoint_not_found(part_history_api, fake_session):
    """Missing part -> not_found."""
    fake_session.set_rows(PartHistoryView, [])

    result = part_history_api.get_part_changes_by_breakpoint("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"
