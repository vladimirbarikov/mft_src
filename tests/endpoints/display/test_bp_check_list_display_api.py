# pylint: disable=protected-access
# pylint: disable=missing-function-docstring,redefined-outer-name
"""
Unit tests for the read-only Breakpoint Checklist Display API.

Uses lightweight ORM-shaped objects and fake sessions. No PostgreSQL, Flask
request context, Docker or external service is required.

Version: 1.1.0
Compatibility: Python 3.14.4+, pytest 9.0+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-23
License: MIT
Status: Development
"""

from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from config.columns_config import (
    BP_CHECKLIST_STOCK_FIELDS as STOCK_FIELDS,
)
from database.database import BreakpointChecklistStockData
from database.views import BreakpointChecklistDisplayView
from endpoints.display.bp_check_list_display_api import (
    VERSION_METADATA_FIELDS,
    VIEW_OUTPUT_FIELDS,
    BPChecklistDisplayAPI,
    ChecklistValidationError,
    parse_version_number,
)


@pytest.fixture
def api() -> BPChecklistDisplayAPI:
    """Return a display service with a mock engine."""
    return BPChecklistDisplayAPI(Mock())


class FakeQuery:
    """Small query double recording filters and ordering expressions."""

    def __init__(self, rows: list[Any]):
        self.rows = list(rows)
        self.filters: list[Any] = []
        self.orderings: list[Any] = []

    def filter(self, *args: Any, **_kwargs: Any) -> "FakeQuery":
        self.filters.extend(args)
        return self

    def order_by(self, *args: Any, **_kwargs: Any) -> "FakeQuery":
        self.orderings.extend(args)
        return self

    def first(self) -> Any:
        return self.rows[0] if self.rows else None

    def all(self) -> list[Any]:
        return list(self.rows)


class FakeSession:
    """Read-only session double with model-based query routing."""

    def __init__(
        self,
        view_rows: list[Any] | None = None,
        snapshots: list[Any] | None = None,
        raise_on_query: bool = False,
    ):
        self.view_rows = list(view_rows or [])
        self.snapshots = list(snapshots or [])
        self.raise_on_query = raise_on_query
        self.view_queries: list[FakeQuery] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = 0

    def query(self, model: Any) -> FakeQuery:
        if self.raise_on_query:
            raise SQLAlchemyError("database unavailable")
        if model is BreakpointChecklistDisplayView:
            query = FakeQuery(self.view_rows)
            self.view_queries.append(query)
            return query
        if model is BreakpointChecklistStockData:
            return FakeQuery(self.snapshots)
        raise AssertionError(f"Unexpected query model: {model}")

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed += 1


def make_view_row(**overrides: Any) -> Any:
    """Return a display-view-shaped object with neutral defaults."""
    values: dict[str, Any] = {
        field: None for field in VIEW_OUTPUT_FIELDS
    }
    values.update({
        "checklist_id": "CHK_1",
        "breakpoint_id": "BPT_1",
        "breakpoint_number": "bp26008255",
        "version_number": 1,
        "is_current": True,
        "superseded_by_checklist_id": None,
        "superseded_reason": None,
        "checklist_status": "in_progress",
        "checklist_completed_at": None,
        "checklist_completed_by_user_id": None,
        "station_changed": False,
        "station_delivery_comment": "No change",
        "created_at": datetime(2026, 12, 22, 10, 0),
        "updated_at": datetime(2026, 12, 22, 11, 0),
        "created_by_user_id": "USR_CREATOR",
        "updated_by_user_id": "USR_EDITOR",
    })
    values.update(overrides)
    return SimpleNamespace(**values)


def make_part_row(quantity: Decimal = Decimal("0")) -> Any:
    """Return one part transition with all operational stock fields."""
    values: dict[str, Any] = {
        stock_field: quantity for stock_field in STOCK_FIELDS
    }
    values.update({
        "part_to_breakpoint_id": "PTB_1",
        "old_part": SimpleNamespace(part_number="5701200XKJ24A"),
    })
    return SimpleNamespace(**values)


def make_snapshots(
    checklist_id: str = "CHK_1",
    quantity: Decimal = Decimal("0"),
) -> list[Any]:
    """Return a complete ten-location snapshot for one part transition."""
    part_row = make_part_row(quantity)
    return [
        SimpleNamespace(
            checklist_id=checklist_id,
            part_to_breakpoint_id="PTB_1",
            part_to_breakpoint=part_row,
            stock_location=stock_field,
            quantity=quantity,
        )
        for stock_field in STOCK_FIELDS
    ]


def service_with_session(session: FakeSession) -> BPChecklistDisplayAPI:
    """Return a service using the supplied fake session."""
    service = BPChecklistDisplayAPI(Mock())
    service._get_session = Mock(return_value=session)
    return service


class TestVersionValidation:
    """Tests for explicit version number validation."""

    @pytest.mark.parametrize("value", [1, "2", " 10 "])
    def test_positive_versions_are_accepted(self, value: Any):
        assert parse_version_number(value) == int(value)

    @pytest.mark.parametrize(
        "value",
        [0, -1, True, False, None, "", "abc", "1.5"],
    )
    def test_invalid_versions_are_rejected(self, value: Any):
        with pytest.raises(
            ChecklistValidationError,
            match="positive integer",
        ):
            parse_version_number(value)


class TestViewSerialization:
    """Tests for public view and version metadata serialization."""

    def test_view_output_excludes_generic_audit_fields(self):
        assert "created_at" not in VIEW_OUTPUT_FIELDS
        assert "updated_at" not in VIEW_OUTPUT_FIELDS
        assert "created_by_user_id" not in VIEW_OUTPUT_FIELDS
        assert "updated_by_user_id" not in VIEW_OUTPUT_FIELDS

    def test_view_row_serializes_business_fields(self, api):
        row = make_view_row(
            checklist_completed_at=datetime(2026, 12, 22, 12, 0)
        )

        result = api._serialize_view_row(row)

        assert result["checklist_id"] == "CHK_1"
        assert result["version_number"] == 1
        assert result["is_current"] is True
        assert result["station_changed"] is False
        assert result["checklist_completed_at"] == "2026-12-22T12:00:00"
        assert result["exists"] is True
        assert "created_by_user_id" not in result
        assert "updated_by_user_id" not in result

    def test_version_metadata_contains_no_answers_or_stocks(self, api):
        result = api._serialize_version_metadata(make_view_row())

        assert set(result) == set(VERSION_METADATA_FIELDS)
        assert "station_changed" not in result
        assert "station_delivery_comment" not in result
        assert "stock_data" not in result


class TestChecklistDisplay:
    """Tests for active and explicit checklist version reads."""

    def test_get_active_checklist_returns_version_snapshots(self):
        snapshots = make_snapshots(quantity=Decimal("12.500"))
        session = FakeSession(
            view_rows=[make_view_row()],
            snapshots=snapshots,
        )
        service = service_with_session(session)

        result = service.get_checklist("26008255")

        assert result["success"] is True
        assert result["breakpoint_number"] == "BP26008255"
        assert result["checklist"]["version_number"] == 1
        assert result["checklist"]["is_current"] is True
        assert len(result["stock_data"]) == len(STOCK_FIELDS)
        assert result["stock_data"]["stock_1002"][0]["quantity"] == 12.5
        filters = " ".join(
            str(expression)
            for expression in session.view_queries[0].filters
        )
        assert "upper" in filters.lower()
        assert "is_current" in filters
        assert session.commits == 1
        assert session.closed == 1

    def test_get_explicit_inactive_version_uses_version_filter(self):
        session = FakeSession(
            view_rows=[make_view_row(
                checklist_id="CHK_1",
                version_number=1,
                is_current=False,
                checklist_status="completed",
            )],
            snapshots=make_snapshots(),
        )
        service = service_with_session(session)

        result = service.get_checklist_version("bp26008255", 1)

        assert result["checklist"]["is_current"] is False
        assert result["checklist"]["checklist_status"] == "completed"
        filters = " ".join(
            str(expression)
            for expression in session.view_queries[0].filters
        )
        assert "version_number" in filters
        assert "is_current" not in filters

    def test_missing_active_checklist_returns_404(self):
        session = FakeSession()
        service = service_with_session(session)

        result = service.get_checklist("BP26008255")

        assert result["success"] is False
        assert result["status"] == "not_found"
        assert result["status_code"] == 404
        assert "active checklist" in result["error"]

    def test_missing_explicit_version_returns_404(self):
        session = FakeSession()
        service = service_with_session(session)

        result = service.get_checklist_version("BP26008255", 7)

        assert result["status"] == "not_found"
        assert result["status_code"] == 404
        assert "version 7" in result["error"]

    def test_database_error_returns_500_and_closes_session(self):
        session = FakeSession(raise_on_query=True)
        service = service_with_session(session)

        result = service.get_checklist("BP26008255")

        assert result["success"] is False
        assert result["status"] == "database_error"
        assert session.rollbacks == 1
        assert session.closed == 1


class TestVersionHistory:
    """Tests for checklist version metadata history."""

    def test_versions_are_returned_newest_first_without_snapshots(self):
        session = FakeSession(view_rows=[
            make_view_row(
                checklist_id="CHK_2",
                version_number=2,
                is_current=True,
            ),
            make_view_row(
                checklist_id="CHK_1",
                version_number=1,
                is_current=False,
                superseded_by_checklist_id="CHK_2",
            ),
        ])
        service = service_with_session(session)

        result = service.get_checklist_versions("BP26008255")

        assert result["success"] is True
        assert result["total_versions"] == 2
        assert [row["version_number"] for row in result["data"]] == [2, 1]
        assert result["data"][1]["superseded_by_checklist_id"] == "CHK_2"
        assert "stock_data" not in result
        assert "station_changed" not in result["data"][0]
        orderings = " ".join(
            str(expression)
            for expression in session.view_queries[0].orderings
        )
        assert "DESC" in orderings.upper()
        filters = " ".join(
            str(expression)
            for expression in session.view_queries[0].filters
        )
        assert "upper" in filters.lower()
        assert "is_current" not in filters
        assert "version_number" not in filters

    def test_empty_version_history_returns_404(self):
        session = FakeSession()
        service = service_with_session(session)

        result = service.get_checklist_versions("BP26008255")

        assert result["status"] == "not_found"
        assert result["status_code"] == 404


class TestExcelExport:
    """Tests for flat XLSX exports of every version and status."""

    @staticmethod
    def mock_export(service: BPChecklistDisplayAPI) -> Mock:
        """Replace file generation while capturing flattened rows."""
        export_mock = Mock(return_value={
            "success": True,
            "file_path": "/tmp/checklist.xlsx",
            "filename": "checklist.xlsx",
            "row_count": len(STOCK_FIELDS),
        })
        service.export_to_excel = export_mock
        return export_mock

    def test_active_checklist_export_uses_active_lookup(self):
        session = FakeSession(
            view_rows=[make_view_row()],
            snapshots=make_snapshots(quantity=Decimal("12.500")),
        )
        service = service_with_session(session)
        export_mock = self.mock_export(service)

        result = service.export_checklist("BP26008255")

        assert result["success"] is True
        exported_rows = export_mock.call_args.kwargs["data"]
        assert len(exported_rows) == len(STOCK_FIELDS)
        assert exported_rows[0]["version_number"] == 1
        assert exported_rows[0]["quantity"] == 12.5
        assert exported_rows[0]["stock_location"] == STOCK_FIELDS[0]
        filters = " ".join(
            str(expression)
            for expression in session.view_queries[0].filters
        )
        assert "is_current" in filters

    @pytest.mark.parametrize(
        ("is_current", "checklist_status"),
        [
            (True, "in_progress"),
            (True, "completed"),
            (False, "in_progress"),
            (False, "completed"),
        ],
    )
    def test_explicit_version_export_allows_every_state(
        self,
        is_current: bool,
        checklist_status: str,
    ):
        session = FakeSession(
            view_rows=[make_view_row(
                version_number=2,
                is_current=is_current,
                checklist_status=checklist_status,
            )],
            snapshots=make_snapshots(),
        )
        service = service_with_session(session)
        export_mock = self.mock_export(service)

        result = service.export_checklist_version("BP26008255", 2)

        assert result["success"] is True
        exported_rows = export_mock.call_args.kwargs["data"]
        assert len(exported_rows) == len(STOCK_FIELDS)
        assert all(
            row["is_current"] is is_current
            and row["checklist_status"] == checklist_status
            for row in exported_rows
        )
        export_filters = export_mock.call_args.kwargs["filters"]
        assert export_filters["version_number"] == 2
        assert export_filters["is_current"] is is_current
        assert export_filters["checklist_status"] == checklist_status
        query_filters = " ".join(
            str(expression)
            for expression in session.view_queries[0].filters
        )
        assert "version_number" in query_filters
        assert "is_current" not in query_filters


class TestReadOnlyContract:
    """Ensure the display service exposes no public write workflow."""

    @pytest.mark.parametrize(
        "method_name",
        [
            "create_checklist",
            "save_checklist",
            "update_checklist",
            "complete_checklist",
            "reopen_checklist",
        ],
    )
    def test_public_mutator_is_absent(self, api, method_name: str):
        assert not hasattr(api, method_name)
