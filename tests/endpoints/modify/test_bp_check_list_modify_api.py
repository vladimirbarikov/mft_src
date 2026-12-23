# pylint: disable=too-many-lines,protected-access
# pylint: disable=missing-function-docstring,redefined-outer-name
"""
Unit tests for versioned Breakpoint Checklist Modify API business logic.

Uses fake sessions and ORM-shaped objects without PostgreSQL, Flask requests,
Docker or external services. Covers replacement versions, independent stock
snapshots, no-op behavior, optimistic concurrency and administrator correction.

Version: 1.0.1
Compatibility: Python 3.14.4+, pytest 9.0+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-22
License: MIT
Status: Development
"""

from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from config.columns_config import (
    BP_CHECKLIST_STOCK_FIELDS as STOCK_FIELDS,
)
from database.database import (
    BreakpointChecklistData,
    BreakpointChecklistStockData,
    BreakpointData,
    PartToBreakpoint,
)
from endpoints.base_bp_check_list import (
    ANSWER_FIELDS,
    ChecklistValidationError,
)
from endpoints.modify.bp_check_list_modify_api import (
    BPChecklistModifyAPI,
    parse_superseded_reason,
    require_expected_version,
)


@pytest.fixture
def api() -> BPChecklistModifyAPI:
    """Return a modify service with a mock engine."""
    return BPChecklistModifyAPI(Mock())


class FakeQuery:
    """Small SQLAlchemy Query stand-in."""

    def __init__(self, rows: list[Any]):
        self.rows = list(rows)

    def filter(self, *_args: Any, **_kwargs: Any) -> "FakeQuery":
        return self

    def with_for_update(self, of: Any = None) -> "FakeQuery":
        del of
        return self

    def order_by(self, *_args: Any, **_kwargs: Any) -> "FakeQuery":
        return self

    def first(self) -> Any:
        return self.rows[0] if self.rows else None

    def all(self) -> list[Any]:
        return list(self.rows)


class SnapshotQuery(FakeQuery):
    """Apply the checklist_id equality filter used by snapshot lookup."""

    def __init__(self, rows: list[Any]):
        super().__init__(rows)
        self.checklist_id: str | None = None

    def filter(self, *args: Any, **_kwargs: Any) -> "SnapshotQuery":
        if args:
            self.checklist_id = getattr(args[0].right, "value", None)
        return self

    def all(self) -> list[Any]:
        return [
            row for row in self.rows
            if self.checklist_id is None
            or row.checklist_id == self.checklist_id
        ]


class FakeSession:
    """Session double with source/target versions and separate snapshots."""

    def __init__(
        self,
        breakpoint_row: Any = None,
        checklist: Any = None,
        part_rows: list[Any] | None = None,
        snapshots: list[Any] | None = None,
        raise_on_query: bool = False,
    ):
        self.breakpoint_row = breakpoint_row
        self.checklist = checklist
        self.target_checklist: Any = None
        self.part_rows = list(part_rows or [])
        self.snapshots = list(snapshots or [])
        self.raise_on_query = raise_on_query
        self.added: list[Any] = []
        self.commits = 0
        self.rollbacks = 0
        self.flushes = 0
        self.events: list[tuple[str, Any]] = []
        self.closed = 0

    def query(self, model: Any) -> FakeQuery:
        if self.raise_on_query:
            raise SQLAlchemyError("database unavailable")
        if model is BreakpointData:
            rows = [self.breakpoint_row] if self.breakpoint_row else []
            return FakeQuery(rows)
        if model is BreakpointChecklistData:
            rows = [self.checklist] if self.checklist else []
            return FakeQuery(rows)
        if model is PartToBreakpoint:
            return FakeQuery(self.part_rows)
        if model is BreakpointChecklistStockData:
            return SnapshotQuery(self.snapshots)
        raise AssertionError(f"Unexpected query model: {model}")

    def add(self, instance: Any) -> None:
        self.added.append(instance)
        if isinstance(instance, BreakpointChecklistData):
            self.events.append(("add_checklist", instance.is_current))
            self.target_checklist = instance
        elif isinstance(instance, BreakpointChecklistStockData):
            instance.part_to_breakpoint = next(
                row for row in self.part_rows
                if row.part_to_breakpoint_id
                == instance.part_to_breakpoint_id
            )
            self.snapshots.append(instance)

    def flush(self) -> None:
        source_is_current = (
            self.checklist.is_current if self.checklist else None
        )
        self.events.append(("flush", source_is_current))
        self.flushes += 1
        target = self.target_checklist
        if target is not None and not target.checklist_id:
            target.checklist_id = f"CHK_{target.version_number}"

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed += 1


def make_breakpoint() -> Any:
    """Return the minimum breakpoint object used by write operations."""
    return SimpleNamespace(
        breakpoint_id="BPT_1",
        breakpoint_number="bp26008255",
    )


def make_part_row(
    row_id: str = "PTB_1",
    part_number: str = "5701200XKJ24A",
    quantity: Decimal = Decimal("0"),
) -> Any:
    """Return an ORM-shaped part transition with all stock columns."""
    values: dict[str, Any] = {
        stock_field: quantity for stock_field in STOCK_FIELDS
    }
    values.update({
        "part_to_breakpoint_id": row_id,
        "old_part": SimpleNamespace(part_number=part_number),
        "updated_by_user_id": None,
    })
    return SimpleNamespace(**values)


def make_checklist(**overrides: Any) -> Any:
    """Return a checklist with neutral answers and version metadata."""
    values: dict[str, Any] = {
        field: None for field in ANSWER_FIELDS
    }
    for field in ANSWER_FIELDS:
        if field.endswith(("_confirmed", "_completed")):
            values[field] = False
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
        "part_number_changed": True,
        "created_by_user_id": "USR_CREATOR",
        "updated_by_user_id": "USR_CREATOR",
    })
    values.update(overrides)
    return SimpleNamespace(**values)


def make_completed_checklist(**overrides: Any) -> Any:
    """Return a completable no-part-change checklist."""
    checklist = make_checklist(
        checklist_status="completed",
        part_number_changed=False,
        bom_replaced_parts=True,
        bom_new_parts=True,
        bom_old_parts=True,
        disposal_by_localization=False,
        checklist_interchangeable=True,
        require_disposal=False,
        impossible_disposal=False,
        package_size_changed=False,
        package_capacity_changed=False,
        station_changed=False,
        staff_change_wl="No change",
        staff_change_dl="No change",
        equipment_change_wl="No change",
        equipment_change_dl="No change",
        checklist_completed_at="2026-12-22T12:00:00",
        checklist_completed_by_user_id="USR_COMPLETER",
    )
    for stock_field in STOCK_FIELDS:
        setattr(checklist, f"{stock_field}_has_remains", False)
        setattr(checklist, f"{stock_field}_completed", False)
    for field, value in overrides.items():
        setattr(checklist, field, value)
    return checklist


def make_snapshots(
    checklist_id: str = "CHK_1",
    part_rows: list[Any] | None = None,
    stock_quantities: dict[str, Decimal] | None = None,
) -> list[Any]:
    """Return a complete source snapshot for every supplied part row."""
    rows = list(part_rows or [])
    quantities = stock_quantities or {}
    return [
        SimpleNamespace(
            checklist_id=checklist_id,
            part_to_breakpoint_id=row.part_to_breakpoint_id,
            part_to_breakpoint=row,
            stock_location=stock_field,
            quantity=quantities.get(
                stock_field,
                getattr(row, stock_field) or Decimal("0"),
            ),
        )
        for row in rows
        for stock_field in STOCK_FIELDS
    ]


def service_with_session(session: FakeSession) -> BPChecklistModifyAPI:
    """Return a modify service using the supplied fake session."""
    service = BPChecklistModifyAPI(Mock())
    service._get_session = Mock(return_value=session)
    return service


class TestPayloadControls:
    """Tests for modify-specific optimistic concurrency and reasons."""

    def test_expected_version_is_required(self):
        with pytest.raises(
            ChecklistValidationError,
            match="expected_version is required",
        ):
            require_expected_version({})

    def test_expected_version_is_parsed(self):
        assert require_expected_version({"expected_version": "2"}) == 2

    def test_superseded_reason_is_trimmed(self):
        assert parse_superseded_reason({
            "superseded_reason": "  Correction  "
        }) == "Correction"

    @pytest.mark.parametrize("reason", ["", "   ", 123, True])
    def test_invalid_superseded_reason_is_rejected(self, reason: Any):
        with pytest.raises(
            ChecklistValidationError,
            match="non-empty string",
        ):
            parse_superseded_reason({"superseded_reason": reason})

    def test_confirm_complete_is_rejected_for_patch(self, api):
        api._get_session = Mock()

        with pytest.raises(
            ChecklistValidationError,
            match="not allowed when modifying",
        ):
            api.modify_checklist(
                "BP26008255",
                {
                    "expected_version": 1,
                    "confirm_complete": True,
                },
                None,
                False,
            )

        api._get_session.assert_not_called()


class TestVersionCreation:
    """Tests for effective PATCH operations creating version N+1."""

    def test_answer_change_creates_new_active_version(self):
        part_row = make_part_row(quantity=Decimal("5"))
        source = make_checklist(staff_change_wl="Original")
        source_snapshots = make_snapshots(part_rows=[part_row])
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=source,
            part_rows=[part_row],
            snapshots=source_snapshots,
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Updated"},
                "superseded_reason": "Staffing correction",
            },
            "USR_EDITOR",
            False,
        )

        target = session.target_checklist
        assert result["success"] is True
        assert result["created"] is True
        assert result["no_op"] is False
        assert target is not None
        assert target.version_number == 2
        assert target.is_current is True
        assert target.checklist_status == "in_progress"
        assert target.staff_change_wl == "Updated"
        assert source.is_current is False
        assert source.superseded_by_checklist_id == target.checklist_id
        assert source.superseded_reason == "Staffing correction"
        assert source.updated_by_user_id == "USR_EDITOR"
        assert target.created_by_user_id == "USR_EDITOR"
        assert session.commits == 1
        assert session.closed == 1

    def test_source_is_flushed_inactive_before_active_target_insert(self):
        part_row = make_part_row()
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(),
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Updated"},
            },
            "USR_EDITOR",
            False,
        )

        checklist_events = [
            event for event in session.events
            if event[0] in {"flush", "add_checklist"}
        ]
        assert checklist_events[:2] == [
            ("flush", False),
            ("add_checklist", True),
        ]

    def test_unchanged_answers_are_copied_to_target(self):
        part_row = make_part_row()
        source = make_checklist(
            station_changed=True,
            station_delivery_adjustment=True,
            station_delivery_comment="Keep this comment",
        )
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=source,
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Updated"},
            },
            "USR_EDITOR",
            False,
        )

        target = session.target_checklist
        assert target.station_changed is True
        assert target.station_delivery_adjustment is True
        assert target.station_delivery_comment == "Keep this comment"

    def test_one_stock_change_preserves_other_snapshot_locations(self):
        part_row = make_part_row(quantity=Decimal("5"))
        source = make_checklist()
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=source,
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "stock_data": {
                    "stock_1002": [{
                        "part_to_breakpoint_id": "PTB_1",
                        "quantity": Decimal("15.500"),
                    }],
                },
            },
            "USR_EDITOR",
            False,
        )

        target_snapshots = [
            row for row in session.snapshots
            if row.checklist_id == "CHK_2"
        ]
        quantities = {
            row.stock_location: row.quantity
            for row in target_snapshots
        }
        assert part_row.stock_1002 == Decimal("15.500")
        assert part_row.stock_1001 == Decimal("5")
        assert quantities["stock_1002"] == Decimal("15.500")
        assert quantities["stock_1001"] == Decimal("5")
        assert result["stock_data"]["stock_1002"][0]["quantity"] == 15.5
        assert session.target_checklist.stock_1002_has_remains is True
        assert len(target_snapshots) == len(STOCK_FIELDS)

    def test_target_snapshots_are_independent_objects(self):
        part_row = make_part_row(quantity=Decimal("5"))
        source_snapshots = make_snapshots(part_rows=[part_row])
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(),
            part_rows=[part_row],
            snapshots=source_snapshots,
        )
        service = service_with_session(session)

        service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Updated"},
            },
            "USR_EDITOR",
            False,
        )

        target_snapshots = [
            row for row in session.snapshots
            if row.checklist_id == "CHK_2"
        ]
        assert len(target_snapshots) == len(STOCK_FIELDS)
        assert all(
            target not in source_snapshots
            for target in target_snapshots
        )
        original_source_quantity = source_snapshots[0].quantity
        target_snapshots[0].quantity = Decimal("999")
        assert source_snapshots[0].quantity == original_source_quantity

    def test_part_number_false_clears_all_operational_and_snapshot_stocks(self):
        part_row = make_part_row(quantity=Decimal("5"))
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(),
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"part_number_changed": False},
            },
            "USR_EDITOR",
            False,
        )

        target_snapshots = [
            row for row in session.snapshots
            if row.checklist_id == "CHK_2"
        ]
        assert all(
            getattr(part_row, stock_field) == 0
            for stock_field in STOCK_FIELDS
        )
        assert all(
            row.quantity == 0 for row in target_snapshots
        )

    def test_stock_data_is_rejected_when_part_number_false(self):
        part_row = make_part_row(quantity=Decimal("5"))
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(),
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        with pytest.raises(ChecklistValidationError, match="not allowed"):
            service.modify_checklist(
                "BP26008255",
                {
                    "expected_version": 1,
                    "answers": {"part_number_changed": False},
                    "stock_data": {
                        "stock_1002": [{
                            "part_to_breakpoint_id": "PTB_1",
                            "quantity": 1,
                        }],
                    },
                },
                None,
                False,
            )

        assert session.rollbacks == 1
        assert session.target_checklist is None


class TestNoOp:
    """Tests ensuring identical PATCH requests do not modify anything."""

    def test_empty_patch_is_no_op(self):
        part_row = make_part_row(quantity=Decimal("5"))
        source = make_checklist(updated_by_user_id="USR_ORIGINAL")
        source_snapshots = make_snapshots(part_rows=[part_row])
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=source,
            part_rows=[part_row],
            snapshots=source_snapshots,
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {"expected_version": 1},
            "USR_EDITOR",
            False,
        )

        assert result["success"] is True
        assert result["created"] is False
        assert result["no_op"] is True
        assert result["checklist"]["version_number"] == 1
        assert source.is_current is True
        assert source.updated_by_user_id == "USR_ORIGINAL"
        assert part_row.updated_by_user_id is None
        assert session.target_checklist is None
        assert not session.added
        assert session.commits == 0

    def test_identical_answers_and_stock_are_no_op(self):
        part_row = make_part_row(quantity=Decimal("5"))
        source = make_checklist(
            staff_change_wl="Same",
            stock_1002_has_remains=True,
        )
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=source,
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Same"},
                "stock_data": {
                    "stock_1002": [{
                        "part_to_breakpoint_id": "PTB_1",
                        "quantity": Decimal("5"),
                    }],
                },
            },
            "USR_EDITOR",
            False,
        )

        assert result["no_op"] is True
        assert session.target_checklist is None
        assert session.commits == 0


class TestConcurrencyAndAccess:
    """Tests for version conflicts, missing rows and completed access."""

    def test_stale_expected_version_returns_409(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(version_number=2),
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {"expected_version": 1},
            None,
            False,
        )

        assert result["status"] == "version_conflict"
        assert result["status_code"] == 409
        assert result["details"]["actual_version"] == 2
        assert session.target_checklist is None

    def test_missing_breakpoint_returns_404(self):
        session = FakeSession()
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {"expected_version": 1},
            None,
            False,
        )

        assert result["status"] == "not_found"
        assert result["status_code"] == 404

    def test_missing_active_checklist_returns_404(self):
        session = FakeSession(breakpoint_row=make_breakpoint())
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {"expected_version": 1},
            None,
            False,
        )

        assert result["status"] == "not_found"
        assert result["status_code"] == 404

    def test_editor_cannot_modify_completed_checklist(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_completed_checklist(),
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Correction"},
            },
            "USR_EDITOR",
            False,
        )

        assert result["status"] == "checklist_completed"
        assert result["status_code"] == 409
        assert session.target_checklist is None
        assert session.commits == 0

    def test_admin_completed_correction_requires_reason(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_completed_checklist(),
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Correction"},
            },
            "USR_ADMIN",
            True,
        )

        assert result["status"] == "superseded_reason_required"
        assert result["status_code"] == 400
        assert session.target_checklist is None

    def test_admin_completed_correction_creates_in_progress_version(self):
        part_row = make_part_row()
        source = make_completed_checklist()
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=source,
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {
                "expected_version": 1,
                "answers": {"staff_change_wl": "Corrected"},
                "superseded_reason": "Administrative correction",
            },
            "USR_ADMIN",
            True,
        )

        target = session.target_checklist
        assert result["created"] is True
        assert target.version_number == 2
        assert target.checklist_status == "in_progress"
        assert target.checklist_completed_at is None
        assert target.checklist_completed_by_user_id is None
        assert source.checklist_status == "completed"
        assert source.is_current is False
        assert source.superseded_reason == "Administrative correction"

    def test_database_error_rolls_back_and_returns_500(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            raise_on_query=True,
        )
        service = service_with_session(session)

        result = service.modify_checklist(
            "BP26008255",
            {"expected_version": 1},
            None,
            False,
        )

        assert result["status"] == "database_error"
        assert result["status_code"] == 500
        assert session.rollbacks == 1
        assert session.closed == 1


class TestCompletion:
    """Tests for confirmed completion without version replacement."""

    def test_expected_version_is_required_before_session(self, api):
        api._get_session = Mock()

        with pytest.raises(
            ChecklistValidationError,
            match="expected_version is required",
        ):
            api.complete_checklist(
                "BP26008255",
                {"confirm_complete": True},
                None,
            )

        api._get_session.assert_not_called()

    def test_confirmation_is_required(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_completed_checklist(
                checklist_status="in_progress"
            ),
        )
        service = service_with_session(session)

        result = service.complete_checklist(
            "BP26008255",
            {"expected_version": 1},
            None,
        )

        assert result["status"] == "confirmation_required"
        assert result["status_code"] == 409
        assert session.commits == 0

    def test_stale_expected_version_returns_409(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(version_number=2),
        )
        service = service_with_session(session)

        result = service.complete_checklist(
            "BP26008255",
            {"expected_version": 1, "confirm_complete": True},
            None,
        )

        assert result["status"] == "version_conflict"
        assert result["status_code"] == 409

    def test_valid_completion_changes_status_without_new_version(self):
        part_row = make_part_row()
        checklist = make_completed_checklist(
            checklist_status="in_progress",
            checklist_completed_at=None,
            checklist_completed_by_user_id=None,
        )
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=checklist,
            part_rows=[part_row],
            snapshots=make_snapshots(part_rows=[part_row]),
        )
        service = service_with_session(session)

        result = service.complete_checklist(
            "BP26008255",
            {"expected_version": 1, "confirm_complete": True},
            "USR_EDITOR",
        )

        assert result["success"] is True
        assert result["checklist"]["checklist_status"] == "completed"
        assert result["checklist"]["version_number"] == 1
        assert checklist.checklist_completed_by_user_id == "USR_EDITOR"
        assert session.target_checklist is None
        assert not session.added
        assert session.commits == 1

    def test_completed_checklist_is_idempotent(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_completed_checklist(),
        )
        service = service_with_session(session)

        result = service.complete_checklist(
            "BP26008255",
            {"expected_version": 1, "confirm_complete": True},
            None,
        )

        assert result["success"] is True
        assert result["message"] == "Checklist is already completed"
        assert session.commits == 0

    def test_completion_validation_uses_snapshots(self):
        part_row = make_part_row(quantity=Decimal("5"))
        checklist = make_completed_checklist(
            checklist_status="in_progress",
            part_number_changed=True,
            stock_1002_has_remains=False,
        )
        snapshots = make_snapshots(
            part_rows=[part_row],
            stock_quantities={"stock_1002": Decimal("5")},
        )
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=checklist,
            part_rows=[part_row],
            snapshots=snapshots,
        )
        service = service_with_session(session)

        result = service.complete_checklist(
            "BP26008255",
            {"expected_version": 1, "confirm_complete": True},
            None,
        )

        assert result["status"] == "completion_validation_error"
        assert any(
            "positive quantities contradict" in error
            for error in result["details"]
        )

    @pytest.mark.parametrize(
        "extra_payload",
        [
            {"answers": {"station_changed": False}},
            {"stock_data": {"stock_1002": []}},
            {"superseded_reason": "Not allowed"},
        ],
    )
    def test_completion_rejects_modifications(
        self, api, extra_payload: dict[str, Any]
    ):
        api._get_session = Mock()
        payload = {
            "expected_version": 1,
            "confirm_complete": True,
            **extra_payload,
        }

        with pytest.raises(
            ChecklistValidationError,
            match="Completion does not accept",
        ):
            api.complete_checklist(
                "BP26008255", payload, None
            )

        api._get_session.assert_not_called()
