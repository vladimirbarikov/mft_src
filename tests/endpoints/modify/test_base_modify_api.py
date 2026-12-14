"""
Unit tests for BaseModifyService.

Covers virtual-breakpoint creation (MANYYNNNNN) and audit-field
population. No real PostgreSQL is touched: the FakeSession fixture
from conftest.py serves the canned COUNT(*) scalar.

Version: 1.0.1
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-09
Last Modified: 2026-12-14
License: MIT
Status: Development
"""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

import endpoints.modify.base_modify_api as base
from database.database import PartData



def _moscow_yy() -> str:
    """Return the current year suffix (e.g. '26') used by create_virtual_breakpoint."""
    return datetime.now(ZoneInfo("Europe/Moscow")).strftime("%y")


@pytest.fixture
def modify_service(make_modify_service):
    """A fresh BaseModifyService backed by the fake session."""
    return make_modify_service()


# ========================================================================
# create_virtual_breakpoint
# ========================================================================

def test_create_virtual_breakpoint_generates_man_prefix(modify_service, fake_session):
    """
    Happy path:
        - number is MAN{yy}{count+1:05d} (yy = current Moscow year suffix)
        - status is 'closed', date is a datetime
        - description/solution set, audit not touched outside request context
        - session receives exactly one .add + one .flush
    """
    fake_session.set_execute_scalar(5)  # COUNT(*) returns 5 -> seq = 00006

    bp = modify_service.create_virtual_breakpoint(
        description="Test change",
        change_domain="supplier",
        change_nature="business",
        changed_by="user@example.com",
    )

    yy = _moscow_yy()
    assert bp.breakpoint_number == f"MAN{yy}00006"
    assert bp.breakpoint_status == "closed"
    assert bp.change_domain == "supplier"
    assert bp.change_nature == "business"
    assert bp.description_ru == "Test change"
    assert bp.solution_ru == "Manual change by user@example.com"
    assert isinstance(bp.breakpoint_date_fact, datetime)
    # created_by/updated_by stay None outside a request context (see below)
    assert bp.created_by_user_id is None
    assert bp.updated_by_user_id is None
    # exactly one .add + one .flush
    assert len(fake_session.added) == 1
    assert fake_session.flush_calls == 1


def test_create_virtual_breakpoint_zero_count_starts_at_one(modify_service, fake_session):
    """First breakpoint of the year: COUNT=0 -> seq=00001."""
    fake_session.set_execute_scalar(0)

    bp = modify_service.create_virtual_breakpoint(
        description="First change",
        change_domain="packaging",
        change_nature="technical",
        changed_by="user@example.com",
    )

    yy = _moscow_yy()
    assert bp.breakpoint_number == f"MAN{yy}00001"


def test_create_virtual_breakpoint_uses_correct_count_pattern(modify_service, fake_session):
    """The COUNT query must use the `MAN{yy}%` pattern for the current year."""
    fake_session.set_execute_scalar(2)

    modify_service.create_virtual_breakpoint(
        description="X",
        change_domain="supplier",
        change_nature="business",
        changed_by="u",
    )

    # fake_session.executed holds (query, params) tuples
    assert len(fake_session.executed) == 1
    _query, params = fake_session.executed[0]
    assert params == {"pattern": f"MAN{_moscow_yy()}%"}


# ========================================================================
# apply_audit_fields
# ========================================================================

def test_apply_audit_fields_outside_request_does_not_crash(modify_service):
    """
    get_current_user_id() raises RuntimeError outside a Flask request
    context; apply_audit_fields() must swallow it and leave the object
    untouched.
    """
    obj = PartData()
    modify_service.apply_audit_fields(obj)  # must not raise
    assert obj.created_by_user_id is None
    assert obj.updated_by_user_id is None


def test_apply_audit_fields_on_insert_sets_both(modify_service, monkeypatch):
    """When a user ID is available, set both created_by and updated_by."""
    monkeypatch.setattr(base, "get_current_user_id", lambda: "USR_1")

    obj = PartData()
    modify_service.apply_audit_fields(obj, is_update=False)

    assert obj.created_by_user_id == "USR_1"
    assert obj.updated_by_user_id == "USR_1"


def test_apply_audit_fields_on_update_preserves_created_by(modify_service, monkeypatch):
    """is_update=True must not overwrite created_by, only updated_by."""
    monkeypatch.setattr(base, "get_current_user_id", lambda: "USR_2")

    obj = PartData()
    obj.created_by_user_id = "USR_1"
    modify_service.apply_audit_fields(obj, is_update=True)

    assert obj.created_by_user_id == "USR_1"
    assert obj.updated_by_user_id == "USR_2"
