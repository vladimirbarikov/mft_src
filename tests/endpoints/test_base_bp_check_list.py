# pylint: disable=protected-access,missing-function-docstring
# pylint: disable=redefined-outer-name
"""
Unit tests for shared breakpoint checklist services.

Uses lightweight ORM-shaped objects and query doubles. No database, Flask
request context, Docker container or external service is required.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest 9.0+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-22
License: MIT
Status: Development
"""

from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from config.columns_config import (
    BP_CHECKLIST_BOOLEAN_ANSWER_FIELDS,
    BP_CHECKLIST_STOCK_FIELDS,
    BP_CHECKLIST_TEXT_ANSWER_FIELDS,
)
from database.database import (
    BreakpointChecklistData,
    BreakpointChecklistStockData,
    BreakpointData,
    PartToBreakpoint,
)
from endpoints.base_bp_check_list import (
    ANSWER_FIELDS,
    BOOLEAN_ANSWER_FIELDS,
    STOCK_FIELDS,
    TEXT_ANSWER_FIELDS,
    BaseBPChecklistAPI,
    ChecklistValidationError,
    normalize_breakpoint_number,
    parse_expected_version,
    parse_stock_quantity,
)


@pytest.fixture
def api() -> BaseBPChecklistAPI:
    """Return the shared service with a mock engine."""
    return BaseBPChecklistAPI(Mock())


class FakeQuery:
    """Small query double recording criteria and targeted locks."""

    def __init__(self, rows: list[Any]):
        self.rows = list(rows)
        self.criteria: list[Any] = []
        self.lock_target: Any = None
        self.ordering: tuple[Any, ...] = ()

    def filter(self, *criteria: Any, **_kwargs: Any) -> "FakeQuery":
        self.criteria.extend(criteria)
        return self

    def with_for_update(self, of: Any = None) -> "FakeQuery":
        self.lock_target = of
        return self

    def order_by(self, *ordering: Any, **_kwargs: Any) -> "FakeQuery":
        self.ordering = ordering
        return self

    def first(self) -> Any:
        return self.rows[0] if self.rows else None

    def all(self) -> list[Any]:
        return list(self.rows)


def make_part_row(
    row_id: str = "PTB_1",
    part_number: str = "28033050",
    quantity: Decimal = Decimal("0"),
) -> Any:
    """Return an ORM-shaped part transition with all stock columns."""
    values: dict[str, Any] = {
        field: quantity for field in STOCK_FIELDS
    }
    values.update({
        "part_to_breakpoint_id": row_id,
        "old_part": SimpleNamespace(part_number=part_number),
        "updated_by_user_id": None,
    })
    return SimpleNamespace(**values)


def make_checklist(**overrides: Any) -> Any:
    """Return a checklist-shaped object with neutral answers and metadata."""
    values: dict[str, Any] = {
        field: False if field.endswith(("_confirmed", "_completed")) else None
        for field in ANSWER_FIELDS
    }
    values.update({
        "checklist_id": "CHK_1",
        "breakpoint_id": "BPT_1",
        "version_number": 1,
        "is_current": True,
        "superseded_by_checklist_id": None,
        "superseded_reason": None,
        "checklist_status": "in_progress",
        "checklist_completed_at": None,
        "checklist_completed_by_user_id": None,
        "created_at": datetime(2026, 12, 22, 8, 0),
        "updated_at": None,
        "created_by_user_id": "USR_AUDIT",
        "updated_by_user_id": "USR_AUDIT",
    })
    values.update(overrides)
    return SimpleNamespace(**values)


class TestConfigurationContract:
    """Tests for the shared column-configuration source of truth."""

    def test_aliases_use_columns_config_constants(self) -> None:
        assert STOCK_FIELDS == BP_CHECKLIST_STOCK_FIELDS
        assert BOOLEAN_ANSWER_FIELDS == BP_CHECKLIST_BOOLEAN_ANSWER_FIELDS
        assert TEXT_ANSWER_FIELDS == BP_CHECKLIST_TEXT_ANSWER_FIELDS

    def test_answer_fields_cover_boolean_and_text_constants(self) -> None:
        assert len(STOCK_FIELDS) == 10
        assert len(BOOLEAN_ANSWER_FIELDS) == 44
        assert len(TEXT_ANSWER_FIELDS) == 12
        assert ANSWER_FIELDS == frozenset(
            BOOLEAN_ANSWER_FIELDS + TEXT_ANSWER_FIELDS
        )

    @pytest.mark.parametrize("stock_field", STOCK_FIELDS)
    def test_every_stock_has_two_boolean_answers(self, stock_field: str) -> None:
        assert f"{stock_field}_has_remains" in BOOLEAN_ANSWER_FIELDS
        assert f"{stock_field}_completed" in BOOLEAN_ANSWER_FIELDS


class TestPrimitiveValidators:
    """Tests for breakpoint, concurrency and quantity validators."""

    @pytest.mark.parametrize(
        "raw", ["26008255", "BP26008255", " bp26008255 "]
    )
    def test_normalize_breakpoint_number(self, raw: str) -> None:
        assert normalize_breakpoint_number(raw) == "BP26008255"

    @pytest.mark.parametrize(
        "raw", ["", "BP2600825", "260082550", "MAN2600001"]
    )
    def test_normalize_breakpoint_number_rejects_invalid_values(
        self, raw: str
    ) -> None:
        with pytest.raises(ChecklistValidationError):
            normalize_breakpoint_number(raw)

    @pytest.mark.parametrize(("raw", "expected"), [(1, 1), ("2", 2), (25, 25)])
    def test_parse_expected_version(self, raw: Any, expected: int) -> None:
        assert parse_expected_version(raw) == expected

    @pytest.mark.parametrize(
        "raw", [None, True, False, 0, -1, "abc", "1.5"]
    )
    def test_parse_expected_version_rejects_invalid_values(self, raw: Any) -> None:
        with pytest.raises(ChecklistValidationError, match="positive integer"):
            parse_expected_version(raw)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (0, Decimal("0")),
            ("37.125", Decimal("37.125")),
            ("999999999.999", Decimal("999999999.999")),
        ],
    )
    def test_parse_stock_quantity(self, raw: Any, expected: Decimal) -> None:
        assert parse_stock_quantity(raw) == expected

    @pytest.mark.parametrize(
        "raw", [None, True, -1, "nan", "inf", "1000000000", "0.0001"]
    )
    def test_parse_stock_quantity_rejects_invalid_values(self, raw: Any) -> None:
        with pytest.raises(ChecklistValidationError):
            parse_stock_quantity(raw)


class TestFilterValidation:
    """Tests for status filters and breakpoint creation-date filtering."""

    @pytest.mark.parametrize(
        "status", ["in_progress", "completed", "active", "inactive"]
    )
    def test_supported_status_filters(
        self, api: BaseBPChecklistAPI, status: str
    ) -> None:
        result = api._prepare_filters({"status": status.upper()})
        assert result["status"] == status

    @pytest.mark.parametrize(
        "status", ["in_process", "complete", "not_active", "approved"]
    )
    def test_removed_status_aliases_are_rejected(
        self, api: BaseBPChecklistAPI, status: str
    ) -> None:
        with pytest.raises(ChecklistValidationError, match="Invalid status"):
            api._prepare_filters({"status": status})

    def test_filter_options_expose_only_supported_statuses(
        self, api: BaseBPChecklistAPI
    ) -> None:
        result = api.get_filter_options()
        assert result["data"]["status"] == [
            "active", "completed", "in_progress", "inactive"
        ]

    def test_date_filters_use_breakpoint_created_at(
        self, api: BaseBPChecklistAPI
    ) -> None:
        query = Mock()
        query.filter.return_value = query
        api._apply_search_filters(query, {
            "date_from": date(2026, 12, 1),
            "date_to": date(2026, 12, 22),
        })
        criteria = [call.args[0] for call in query.filter.call_args_list]
        assert len(criteria) == 2
        assert "breakpoint_data.created_at >=" in str(criteria[0])
        assert "breakpoint_data.created_at <" in str(criteria[1])
        assert criteria[0].right.value == datetime(2026, 12, 1)
        assert criteria[1].right.value == datetime(2026, 12, 23)

    def test_breakpoint_number_filter_is_case_insensitive(
        self, api: BaseBPChecklistAPI
    ) -> None:
        query = Mock()
        query.filter.return_value = query
        api._apply_search_filters(
            query, {"breakpoint_number": "BP26008255"}
        )
        criterion = query.filter.call_args.args[0]
        assert "upper" in str(criterion.left).lower()
        assert criterion.right.value == "BP26008255"

    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            ("in_progress", "checklist_status"),
            ("completed", "checklist_status"),
            ("active", "is_current IS true"),
            ("inactive", "is_current IS false"),
        ],
    )
    def test_status_filter_targets_correct_column(
        self, api: BaseBPChecklistAPI, status: str, expected: str
    ) -> None:
        query = Mock()
        query.filter.return_value = query
        api._apply_search_filters(query, {"status": status})
        criterion = str(query.filter.call_args.args[0]).lower()
        assert expected.lower() in criterion

    def test_default_search_joins_only_active_checklist(self) -> None:
        query = Mock()
        query.outerjoin.return_value = query
        session = Mock()
        session.query.return_value = query
        BaseBPChecklistAPI._base_search_query(session)
        join_condition = query.outerjoin.call_args.args[1]
        assert "is_current IS true" in str(join_condition)

    def test_inactive_search_joins_all_checklist_versions(self) -> None:
        query = Mock()
        query.outerjoin.return_value = query
        session = Mock()
        session.query.return_value = query
        BaseBPChecklistAPI._base_search_query(session, include_inactive=True)
        join_condition = query.outerjoin.call_args.args[1]
        assert "is_current" not in str(join_condition)


class TestPayloadAndAnswers:
    """Tests for common payload and dependent-answer behavior."""

    def test_control_fields_are_allowed_without_becoming_answers(
        self, api: BaseBPChecklistAPI
    ) -> None:
        result = api._validate_payload({
            "expected_version": 2,
            "confirm_complete": True,
            "superseded_reason": "Correction",
        })
        assert result == ({}, {})

    def test_unknown_top_level_field_is_rejected(
        self, api: BaseBPChecklistAPI
    ) -> None:
        with pytest.raises(ChecklistValidationError, match="Unknown request"):
            api._validate_payload({"status": "completed"})

    def test_part_number_false_resets_all_stock_answers(
        self, api: BaseBPChecklistAPI
    ) -> None:
        answers = {
            "part_number_changed": False,
            "stock_1002_has_remains": True,
            "stock_1002_completed": True,
        }
        api._apply_main_answer_rules(answers)
        assert answers["stock_1002_has_remains"] is False
        assert answers["stock_1002_completed"] is False
        assert answers["checklist_interchangeable"] is True
        assert answers["require_disposal"] is False

    def test_stock_location_replaces_full_operational_snapshot(
        self, api: BaseBPChecklistAPI
    ) -> None:
        first = make_part_row("PTB_1", quantity=Decimal("10"))
        second = make_part_row(
            "PTB_2", part_number="28033051", quantity=Decimal("20")
        )
        answers: dict[str, Any] = {}
        api._apply_stock_data(
            {
                "stock_1002": [{
                    "part_to_breakpoint_id": "PTB_2",
                    "quantity": Decimal("7.5"),
                }]
            },
            [first, second],
            "USR_1",
            answers,
        )
        assert first.stock_1002 == Decimal("0")
        assert second.stock_1002 == Decimal("7.5")
        assert first.stock_1001 == Decimal("10")
        assert answers["stock_1002_has_remains"] is True


class TestChecklistSerialization:
    """Tests for version metadata and audit-field exclusion."""

    def test_blank_checklist_contains_version_metadata(
        self, api: BaseBPChecklistAPI
    ) -> None:
        result = api._serialize_checklist(None, "BPT_1")
        assert result["exists"] is False
        assert result["checklist_status"] == "not_started"
        assert result["version_number"] is None
        assert result["is_current"] is None
        assert result["superseded_by_checklist_id"] is None

    def test_persisted_checklist_contains_version_without_audit_fields(
        self, api: BaseBPChecklistAPI
    ) -> None:
        checklist = make_checklist(
            version_number=3,
            is_current=False,
            superseded_by_checklist_id="CHK_4",
            superseded_reason="Correction",
        )
        result = api._serialize_checklist(checklist, "BPT_1")
        assert result["version_number"] == 3
        assert result["is_current"] is False
        assert result["superseded_by_checklist_id"] == "CHK_4"
        assert result["superseded_reason"] == "Correction"
        assert result["exists"] is True
        assert not {
            "created_at", "updated_at", "created_by_user_id", "updated_by_user_id"
        } & set(result)


class TestVersionStockSnapshots:
    """Tests for complete and independent per-version stock snapshots."""

    def test_snapshot_contains_all_ten_locations_including_zeros(self) -> None:
        session = Mock()
        part_row = make_part_row()
        part_row.stock_1002 = Decimal("12.500")
        BaseBPChecklistAPI._snapshot_current_stocks(
            session, "CHK_1", [part_row], "USR_1"
        )
        assert session.add.call_count == len(STOCK_FIELDS)
        snapshots = [call.args[0] for call in session.add.call_args_list]
        assert all(
            isinstance(row, BreakpointChecklistStockData) for row in snapshots
        )
        assert {row.stock_location for row in snapshots} == set(STOCK_FIELDS)
        by_location = {row.stock_location: row for row in snapshots}
        assert by_location["stock_1002"].quantity == Decimal("12.500")
        assert by_location["stock_1001"].quantity == Decimal("0")
        assert all(row.checklist_id == "CHK_1" for row in snapshots)
        assert all(row.part_to_breakpoint_id == "PTB_1" for row in snapshots)
        assert all(row.created_by_user_id == "USR_1" for row in snapshots)

    def test_snapshot_serializes_zero_quantities(
        self, api: BaseBPChecklistAPI
    ) -> None:
        part_row = make_part_row()
        snapshots: list[Any] = [
            SimpleNamespace(
                part_to_breakpoint_id="PTB_1",
                part_to_breakpoint=part_row,
                stock_location="stock_1001",
                quantity=Decimal("0"),
            ),
            SimpleNamespace(
                part_to_breakpoint_id="PTB_1",
                part_to_breakpoint=part_row,
                stock_location="stock_1002",
                quantity=Decimal("12.500"),
            ),
        ]
        result = api._serialize_stock_snapshots(snapshots)
        assert result["stock_1001"][0]["quantity"] == 0.0
        assert result["stock_1002"][0]["quantity"] == 12.5
        assert set(result) == set(STOCK_FIELDS)

    def test_copy_snapshot_creates_independent_rows(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        source = SimpleNamespace(
            part_to_breakpoint_id="PTB_1",
            stock_location="stock_1002",
            quantity=Decimal("12.500"),
        )
        session = Mock()
        monkeypatch.setattr(
            BaseBPChecklistAPI,
            "_get_stock_snapshots",
            Mock(return_value=[source]),
        )
        BaseBPChecklistAPI._copy_stock_snapshots(
            session, "CHK_1", "CHK_2", "USR_2"
        )
        target = session.add.call_args.args[0]
        assert target is not source
        assert target.checklist_id == "CHK_2"
        assert target.part_to_breakpoint_id == "PTB_1"
        assert target.stock_location == "stock_1002"
        assert target.quantity == Decimal("12.500")
        assert target.created_by_user_id == "USR_2"
        assert not hasattr(source, "checklist_id")


class TestTargetedLookups:
    """Tests for active-version selection, case folding and targeted locks."""

    def test_get_breakpoint_uses_case_insensitive_lookup_and_lock(self) -> None:
        breakpoint_row = SimpleNamespace(breakpoint_id="BPT_1")
        query = FakeQuery([breakpoint_row])
        session = Mock()
        session.query.return_value = query
        result = BaseBPChecklistAPI._get_breakpoint(
            session, "BP26008255", lock=True
        )
        assert result is breakpoint_row
        criterion = query.criteria[0]
        assert "upper" in str(criterion.left).lower()
        assert criterion.right.value == "BP26008255"
        assert query.lock_target is BreakpointData

    def test_get_active_checklist_filters_current_version_and_locks(self) -> None:
        checklist = SimpleNamespace(checklist_id="CHK_1")
        query = FakeQuery([checklist])
        session = Mock()
        session.query.return_value = query
        result = BaseBPChecklistAPI._get_active_checklist(
            session, "BPT_1", lock=True
        )
        assert result is checklist
        criteria = " ".join(str(item).lower() for item in query.criteria)
        assert "breakpoint_id" in criteria
        assert "is_current IS true".lower() in criteria
        assert query.lock_target is BreakpointChecklistData

    def test_get_part_rows_uses_targeted_lock(self) -> None:
        part_row = make_part_row()
        query = FakeQuery([part_row])
        session = Mock()
        session.query.return_value = query
        result = BaseBPChecklistAPI._get_part_rows(
            session, "BPT_1", lock=True
        )
        assert result == [part_row]
        assert query.lock_target is PartToBreakpoint
        assert query.ordering


class TestCompletionRules:
    """Smoke coverage for the shared completion validator."""

    def test_minimal_no_change_checklist_has_no_completion_errors(
        self, api: BaseBPChecklistAPI
    ) -> None:
        checklist = make_checklist(
            part_number_changed=False,
            package_size_changed=False,
            package_capacity_changed=False,
            station_changed=False,
            staff_change_wl="No change",
            staff_change_dl="No change",
            equipment_change_wl="No change",
            equipment_change_dl="No change",
        )
        assert api._completion_errors(checklist, [make_part_row()]) == []
