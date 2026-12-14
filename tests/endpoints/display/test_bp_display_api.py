"""
Unit tests for BPDisplayAPI business logic.

One test file per source module (same pattern as test_mft_display_api.py).
The Flask endpoints are tested separately in test_bp_display_endpoints.py.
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

from database.views import (
    BreakpointDetailsView,
    PartsByBreakpointView,
    BreakpointSummaryView,
    BreakpointChangesSummaryView,
)


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture
def bp_display_api(make_display_api):
    """BPDisplayAPI wired to the fake session (no real PostgreSQL)."""
    from endpoints.display.bp_display_api import BPDisplayAPI
    return make_display_api(BPDisplayAPI)


def _bp_details_row(**overrides):
    """Row carrying every attribute get_breakpoint_history/details reads."""
    defaults = dict(
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        breakpoint_status="approved",
        change_domain="supplier",
        change_nature="business",
        description="Supplier change",
        solution="Switch to new supplier",
        source="automatic",
        batch_plan="PLAN01",
        batch_fact="FACT01",
        created_at=datetime(2026, 1, 1, 9, 0, 0),
        new_parts_count=1,
        old_parts_count=1,
        models_affected_count=2,
        models_affected="CC7150BA24C, CC6450BA26B",
        add_count=1,
        delete_count=0,
        update_count=0,
        replace_count=1,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _parts_by_bp_row(**overrides):
    """Row carrying every attribute get_breakpoint_history reads per part."""
    defaults = dict(
        breakpoint_number="BP001",
        action_type="REPLACE",
        model_code="CC7150BA24C",
        model_name="JOLION",
        old_part_id="PRT_OLD",
        old_part_number="09120006",
        old_part_name="BOLT M8",
        old_version_number=1,
        old_supplier_name="NINGBO MINDA",
        old_part_weight_kg=Decimal("1.50"),
        new_part_id="PRT_NEW",
        new_part_number="1000100XKN04A",
        new_part_name="BOLT M10",
        new_version_number=2,
        new_supplier_name="NOBO AUTOMOTIVE",
        new_part_weight_kg=Decimal("2.00"),
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _summary_row(**overrides):
    """Row carrying every attribute get_breakpoint_statistics reads."""
    defaults = dict(
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        breakpoint_status="approved",
        change_domain="supplier",
        change_nature="business",
        source="automatic",
        description="Supplier change",
        new_parts_count=1,
        old_parts_count=1,
        add_count=1,
        delete_count=0,
        update_count=0,
        replace_count=1,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _monthly_row(**overrides):
    """Row for BreakpointChangesSummaryView."""
    defaults = dict(
        month=datetime(2026, 1, 1),
        breakpoint_count=5,
        parts_affected_count=10,
        models_affected_count=3,
        change_domain="supplier",
        change_nature="business",
        source="automatic",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# get_breakpoint_history
# ============================================================================

def test_breakpoint_history_happy_path(bp_display_api, fake_session):
    """
    Full history: breakpoint + summary + parts_affected with normalization.
    Verifies 2 view queries (details + parts) and session lifecycle.
    """
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])
    fake_session.set_rows(PartsByBreakpointView, [_parts_by_bp_row()])

    result = bp_display_api.get_breakpoint_history("BP001")

    # --- top-level shape ---
    assert result["success"] is True
    assert result["total_parts_affected"] == 1

    # --- breakpoint block ---
    bp = result["breakpoint"]
    assert bp["number"] == "BP001"
    assert bp["date"] == "2026-01-15T00:00:00"
    assert bp["status"] == "approved"
    assert bp["source"] == "automatic"
    # Regression for AUDIT_FIELDS fix: created_at survives for non-admin
    assert bp["created_at"] == "2026-01-01T09:00:00"

    # --- summary block ---
    summary = result["summary"]
    assert summary["new_parts_count"] == 1
    assert summary["old_parts_count"] == 1
    assert summary["models_affected"] == "CC7150BA24C, CC6450BA26B"

    # --- parts_affected[0] ---
    change = result["parts_affected"][0]
    assert change["action_type"] == "REPLACE"
    assert change["model"]["code"] == "CC7150BA24C"
    assert change["model"]["name"] == "Jolion"
    # old part: PART_NUMBER uppercased, PART_NAME/SUPPLIER_NAME sentence-cased
    assert change["old_part"]["number"] == "09120006"
    assert change["old_part"]["name"] == "Bolt m8"
    assert change["old_part"]["supplier"] == "Ningbo minda"
    assert change["old_part"]["weight"] == 1.5
    # new part: same rules
    assert change["new_part"]["number"] == "1000100XKN04A"
    assert change["new_part"]["name"] == "Bolt m10"
    assert change["new_part"]["supplier"] == "Nobo automotive"

    # --- two queries: details + parts ---
    assert fake_session.query_calls == 2


def test_breakpoint_history_add_action(bp_display_api, fake_session):
    """ADD action: old_part is None; new_part is populated."""
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])
    fake_session.set_rows(PartsByBreakpointView, [
        _parts_by_bp_row(
            action_type="ADD",
            old_part_id=None,
            old_part_number=None,
            old_part_name=None,
            old_version_number=None,
            old_supplier_name=None,
            old_part_weight_kg=None,
        )
    ])

    result = bp_display_api.get_breakpoint_history("BP001")

    change = result["parts_affected"][0]
    assert change["action_type"] == "ADD"
    assert change["old_part"] is None
    assert change["new_part"] is not None


def test_breakpoint_history_without_model(bp_display_api, fake_session):
    """No model_code on the parts row -> model is None."""
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])
    fake_session.set_rows(PartsByBreakpointView, [
        _parts_by_bp_row(model_code=None, model_name=None)
    ])

    result = bp_display_api.get_breakpoint_history("BP001")

    assert result["parts_affected"][0]["model"] is None


def test_breakpoint_history_empty_number(bp_display_api):
    """Guard: empty / whitespace number rejected before touching DB."""
    assert bp_display_api.get_breakpoint_history("")["status"] == "invalid_parameter"
    assert bp_display_api.get_breakpoint_history("   ")["status"] == "invalid_parameter"


def test_breakpoint_history_not_found(bp_display_api, fake_session):
    """Missing breakpoint -> not_found (no parts query)."""
    fake_session.set_rows(BreakpointDetailsView, [])

    result = bp_display_api.get_breakpoint_history("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"
    # Only the details query ran; parts query skipped because of early return
    assert fake_session.query_calls == 1


# ============================================================================
# search_breakpoints
# ============================================================================

def test_search_breakpoints_happy_path(bp_display_api, fake_session):
    """Search returns formatted entries with derived total_parts_affected."""
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])

    result = bp_display_api.search_breakpoints({"breakpoint_number": "BP"})

    assert result["success"] is True
    assert result["found"] is True
    assert result["total_records"] == 1
    assert result["applied_filters"] == {"breakpoint_number": "BP"}

    row = result["data"][0]
    assert row["breakpoint_number"] == "BP001"
    assert row["breakpoint_date"] == "2026-01-15T00:00:00"
    assert row["total_parts_affected"] == 2  # new(1) + old(1)
    assert row["add_count"] == 1
    assert row["replace_count"] == 1


def test_search_breakpoints_no_matches(bp_display_api, fake_session):
    """Empty result set -> found=False, empty data."""
    fake_session.set_rows(BreakpointDetailsView, [])

    result = bp_display_api.search_breakpoints({"breakpoint_number": "ZZZ"})

    assert result["success"] is True
    assert result["found"] is False
    assert result["data"] == []


def test_search_breakpoints_null_counts_are_zero(bp_display_api, fake_session):
    """total_parts_affected must coerce None -> 0 via `or 0`."""
    fake_session.set_rows(BreakpointDetailsView, [
        _bp_details_row(new_parts_count=None, old_parts_count=None)
    ])

    result = bp_display_api.search_breakpoints({})

    assert result["data"][0]["total_parts_affected"] == 0


def test_search_breakpoints_date_filters_do_not_crash(bp_display_api, fake_session):
    """ISO date strings parse cleanly; malformed dates must not raise."""
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])

    result = bp_display_api.search_breakpoints({
        "date_from": "2026-01-01T00:00:00",
        "date_to": "2026-12-31T23:59:59",
    })
    assert result["success"] is True

    # Malformed date is silently dropped, not fatal
    result = bp_display_api.search_breakpoints({
        "date_from": "not-a-date",
    })
    assert result["success"] is True


# ============================================================================
# get_breakpoint_statistics
# ============================================================================

def test_breakpoint_statistics_aggregates(bp_display_api, fake_session):
    """
    Statistics: two view queries, sums, groupings, monthly trend.
    """
    fake_session.set_rows(BreakpointSummaryView, [
        _summary_row(),
        _summary_row(
            breakpoint_number="BP002",
            change_domain="packaging",
            change_nature="technical",
            source="manual",
            new_parts_count=2,
            old_parts_count=0,
            add_count=2,
            delete_count=0,
            update_count=0,
            replace_count=0,
        ),
    ])
    fake_session.set_rows(BreakpointChangesSummaryView, [_monthly_row()])

    result = bp_display_api.get_breakpoint_statistics()

    assert result["success"] is True
    stats = result["statistics"]
    assert stats["total_breakpoints"] == 2
    assert stats["total_parts_affected"] == 4  # (1+1) + (2+0)
    assert stats["action_counts"] == {
        "add": 3, "delete": 0, "update": 0, "replace": 1,
    }
    assert stats["by_domain"] == {"supplier": 1, "packaging": 1}
    assert stats["by_nature"] == {"business": 1, "technical": 1}
    assert stats["by_source"] == {"automatic": 1, "manual": 1}

    assert len(result["monthly_trend"]) == 1
    trend = result["monthly_trend"][0]
    assert trend["breakpoint_count"] == 5
    assert trend["month"] == "2026-01-01T00:00:00"

    assert len(result["breakpoints"]) == 2
    assert result["breakpoints"][0]["parts_affected"] == 2

    # Two view queries: summary + monthly
    assert fake_session.query_calls == 2


def test_breakpoint_statistics_empty(bp_display_api, fake_session):
    """Empty views -> zero totals, empty groupings, empty trend."""
    fake_session.set_rows(BreakpointSummaryView, [])
    fake_session.set_rows(BreakpointChangesSummaryView, [])

    result = bp_display_api.get_breakpoint_statistics()

    assert result["success"] is True
    stats = result["statistics"]
    assert stats["total_breakpoints"] == 0
    assert stats["total_parts_affected"] == 0
    assert stats["action_counts"] == {
        "add": 0, "delete": 0, "update": 0, "replace": 0,
    }
    assert stats["by_domain"] == {}
    assert stats["by_nature"] == {}
    assert stats["by_source"] == {}
    assert result["monthly_trend"] == []
    assert result["breakpoints"] == []


# ============================================================================
# get_breakpoint_details
# ============================================================================

def test_breakpoint_details_happy_path(bp_display_api, fake_session):
    """Details returns documented shape."""
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])

    result = bp_display_api.get_breakpoint_details("BP001")

    assert result["success"] is True
    data = result["data"]
    assert data["breakpoint_number"] == "BP001"
    assert data["breakpoint_date"] == "2026-01-15T00:00:00"
    assert data["source"] == "automatic"
    assert data["models_affected"] == "CC7150BA24C, CC6450BA26B"
    # Regression for AUDIT_FIELDS fix
    assert data["created_at"] == "2026-01-01T09:00:00"


def test_breakpoint_details_empty_number(bp_display_api):
    """Guard on empty / whitespace."""
    assert bp_display_api.get_breakpoint_details("")["status"] == "invalid_parameter"
    assert bp_display_api.get_breakpoint_details("   ")["status"] == "invalid_parameter"


def test_breakpoint_details_not_found(bp_display_api, fake_session):
    """Missing breakpoint -> not_found."""
    fake_session.set_rows(BreakpointDetailsView, [])

    result = bp_display_api.get_breakpoint_details("MISSING")

    assert result["success"] is False
    assert result["status"] == "not_found"
