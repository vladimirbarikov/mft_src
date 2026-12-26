# pylint: disable=protected-access,too-many-public-methods
"""
Unit tests for Breakpoint Notification Upload API services.

Uses mocked sessions and ORM-shaped lightweight objects. No PostgreSQL, Docker,
Flask request context or Airflow service is required.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest 9.0+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

from datetime import date
from types import SimpleNamespace
from typing import Any, Tuple
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from endpoints.upload import bp_notification_upload_api as api


@pytest.fixture
def service() -> api.BPNotificationUploadAPI:
    """Return a service with a non-null mock engine."""
    return api.BPNotificationUploadAPI(Mock())


@pytest.fixture
def session() -> Mock:
    """Return a mock database session."""
    return Mock()


def stub_create_dependencies(
    service: api.BPNotificationUploadAPI,
    session: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> Tuple[SimpleNamespace, SimpleNamespace]:
    """Replace creation dependencies and return breakpoint and notification."""
    breakpoint_row = SimpleNamespace(breakpoint_id="BPT_1")
    notification = SimpleNamespace(version_number=1)

    monkeypatch.setattr(
        service, "_get_session", Mock(return_value=session)
    )
    monkeypatch.setattr(
        service, "_get_breakpoint", Mock(return_value=breakpoint_row)
    )
    monkeypatch.setattr(
        service, "_unproduced_note", Mock(return_value=None)
    )
    monkeypatch.setattr(
        service,
        "_build_notification_snapshot",
        Mock(return_value=notification),
    )
    monkeypatch.setattr(
        service, "_manual_changes", Mock(return_value={})
    )
    monkeypatch.setattr(
        service, "_apply_manual_changes", Mock()
    )
    monkeypatch.setattr(
        service,
        "_serialize_notification",
        Mock(return_value={"version_number": 1}),
    )
    session.query.return_value.where.return_value.first.return_value = None
    return breakpoint_row, notification


def stub_complete_dependencies(
    service: api.BPNotificationUploadAPI,
    session: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> Tuple[SimpleNamespace, SimpleNamespace]:
    """Replace completion dependencies and return breakpoint and notification."""
    breakpoint_row = SimpleNamespace(breakpoint_id="BPT_1")
    notification = SimpleNamespace(
        version_number=1,
        notification_status="in_progress",
        source_file=b"source",
        notification_completed_at=None,
        notification_completed_by_user_id=None,
        updated_by_user_id=None,
    )

    monkeypatch.setattr(
        service, "_get_session", Mock(return_value=session)
    )
    monkeypatch.setattr(
        service, "_get_breakpoint", Mock(return_value=breakpoint_row)
    )
    monkeypatch.setattr(
        service, "_get_notification_version", Mock(return_value=notification)
    )
    monkeypatch.setattr(
        service, "_completion_errors", Mock(return_value=[])
    )
    monkeypatch.setattr(
        service,
        "_serialize_notification",
        Mock(side_effect=lambda row: {
            "version_number": row.version_number,
            "notification_status": row.notification_status,
        }),
    )
    return breakpoint_row, notification


class TestUnproducedBatches:
    """Tests for monitoring aggregation and warning behaviour."""

    def test_merge_filters_breakpoint_and_deduplicates_dates(self):
        violations = [
            {
                "breakpoint_id": "BPT_1",
                "violations": [
                    {
                        "unproduced_batches": [
                            {
                                "batch": "RAM2466",
                                "production_dates_after_violation": [
                                    date(2026, 11, 10),
                                    date(2026, 11, 9),
                                ],
                            },
                        ],
                    },
                    {
                        "unproduced_batches": [
                            {
                                "batch": "RAM2466",
                                "production_dates_after_violation": [
                                    date(2026, 11, 10),
                                ],
                            },
                            {
                                "batch": "RAM2467",
                                "production_dates_after_violation": [
                                    date(2026, 11, 11),
                                ],
                            },
                        ],
                    },
                ],
            },
            {
                "breakpoint_id": "BPT_OTHER",
                "violations": [
                    {
                        "unproduced_batches": [
                            {
                                "batch": "OTHER1",
                                "production_dates_after_violation": [
                                    date(2026, 11, 12),
                                ],
                            },
                        ],
                    },
                ],
            },
        ]

        result = api.BPNotificationUploadAPI._merge_unproduced_batches(
            violations,
            "BPT_1",
        )

        assert result == {
            "RAM2466": {date(2026, 11, 9), date(2026, 11, 10)},
            "RAM2467": {date(2026, 11, 11)},
        }

    def test_unproduced_note_returns_none_and_warning(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        session.query.return_value.all.return_value = ["plan day"]
        monkeypatch.setattr(
            api.BreakpointMonitoringService,
            "sequence_violations",
            lambda _self, _days: [],
        )
        warnings = []

        result = service._unproduced_note(session, "BPT_1", warnings)

        assert result is None
        assert warnings == [
            "No unproduced batches were found for this breakpoint"
        ]

    def test_unproduced_note_formats_sorted_merged_batches(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        session.query.return_value.all.return_value = ["plan day"]
        violations = [
            {
                "breakpoint_id": "BPT_1",
                "violations": [
                    {
                        "unproduced_batches": [
                            {
                                "batch": "RAM2466",
                                "production_dates_after_violation": [
                                    date(2026, 11, 10),
                                    date(2026, 11, 9),
                                ],
                            },
                        ],
                    },
                ],
            },
        ]
        monkeypatch.setattr(
            api.BreakpointMonitoringService,
            "sequence_violations",
            lambda _self, _days: violations,
        )
        monkeypatch.setattr(
            api,
            "format_unproduced_batches",
            lambda batches: (
                f"{batches[0]['batch']}: "
                + ", ".join(
                    item.isoformat()
                    for item in batches[0][
                        "production_dates_after_violation"
                    ]
                )
            ),
        )

        result = service._unproduced_note(session, "BPT_1", [])

        assert result == "RAM2466: 2026-11-09, 2026-11-10"


class TestCreateNotification:
    """Tests for version 1 creation and transaction handling."""

    @pytest.mark.parametrize(
        "control_field",
        ["expected_version", "confirm_complete", "superseded_reason"],
    )
    def test_create_rejects_control_fields(
        self,
        service: api.BPNotificationUploadAPI,
        control_field: str,
    ):
        with pytest.raises(api.NotificationValidationError) as exc_info:
            service.create_notification(
                "BP26000001",
                {control_field: True},
                "USR_1",
            )

        assert "Creation does not accept control fields" in str(
            exc_info.value
        )

    def test_create_success(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        breakpoint_row, notification = stub_create_dependencies(
            service, session, monkeypatch
        )
        service_any: Any = service
        service_any._manual_changes.return_value = {
            "batch_fact": "RAM2466"
        }
        payload = {"batch_fact": "RAM2466"}

        result = service.create_notification(
            "bp26000001",
            payload,
            "USR_1",
        )

        assert result["success"] is True
        assert result["created"] is True
        assert result["breakpoint_number"] == "BP26000001"
        assert result["notification"] == {"version_number": 1}
        service_any._get_breakpoint.assert_called_once_with(
            session,
            "BP26000001",
            lock=True,
        )
        service_any._manual_changes.assert_called_once_with(
            notification,
            payload,
        )
        service_any._apply_manual_changes.assert_called_once_with(
            notification,
            {"batch_fact": "RAM2466"},
        )
        session.add.assert_called_once_with(notification)
        session.flush.assert_called_once()
        session.commit.assert_called_once()
        session.close.assert_called_once()
        assert breakpoint_row.breakpoint_id == "BPT_1"

    def test_create_returns_conflict_for_any_existing_version(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        stub_create_dependencies(service, session, monkeypatch)
        session.query.return_value.where.return_value.first.return_value = (
            SimpleNamespace(notification_id="NTF_1")
        )

        service_any: Any = service
        result = service.create_notification(
            "BP26000001",
            {},
            "USR_1",
        )

        assert result["status"] == "conflict"
        assert result["status_code"] == 409
        service_any._build_notification_snapshot.assert_not_called()
        session.commit.assert_not_called()
        session.close.assert_called_once()

    def test_create_rolls_back_when_breakpoint_is_missing(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        monkeypatch.setattr(
            service, "_get_session", Mock(return_value=session)
        )
        monkeypatch.setattr(
            service,
            "_get_breakpoint",
            Mock(side_effect=api.NotificationValidationError(
                "Breakpoint not found",
                status="not_found",
                status_code=404,
            )),
        )

        with pytest.raises(api.NotificationValidationError):
            service.create_notification("BP26000001", {}, "USR_1")

        session.rollback.assert_called_once()
        session.close.assert_called_once()

    @pytest.mark.parametrize(
        "exception,expected_status",
        [
            (
                IntegrityError("statement", {}, Exception("duplicate")),
                "integrity_error",
            ),
            (SQLAlchemyError("database failure"), "database_error"),
        ],
    )
    def test_create_handles_database_errors(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
        exception: SQLAlchemyError,
        expected_status: str,
    ):
        stub_create_dependencies(service, session, monkeypatch)
        session.flush.side_effect = exception

        result = service.create_notification(
            "BP26000001",
            {},
            "USR_1",
        )

        assert result["status"] == expected_status
        session.rollback.assert_called_once()
        session.close.assert_called_once()


class TestCompleteNotification:
    """Tests for confirmation, concurrency and completion transactions."""

    def test_complete_rejects_unexpected_fields(
        self,
        service: api.BPNotificationUploadAPI,
    ):
        with pytest.raises(api.NotificationValidationError) as exc_info:
            service.complete_notification(
                "BP26000001",
                {
                    "expected_version": 1,
                    "confirm_complete": True,
                    "batch_fact": "RAM2466",
                },
                "USR_1",
            )

        assert "unexpected fields: batch_fact" in str(exc_info.value)

    @pytest.mark.parametrize("value", [None, 0, -1, True, "invalid"])
    def test_complete_requires_valid_expected_version(
        self,
        service: api.BPNotificationUploadAPI,
        value: Any,
    ):
        with pytest.raises(api.NotificationValidationError):
            service.complete_notification(
                "BP26000001",
                {"expected_version": value},
                "USR_1",
            )

    def test_complete_returns_version_conflict(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        stub_complete_dependencies(service, session, monkeypatch)

        result = service.complete_notification(
            "BP26000001",
            {"expected_version": 2, "confirm_complete": True},
            "USR_1",
        )

        assert result["status"] == "version_conflict"
        assert result["details"] == {
            "expected_version": 2,
            "actual_version": 1,
        }
        session.commit.assert_not_called()
        session.close.assert_called_once()

    def test_complete_requires_explicit_confirmation(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        stub_complete_dependencies(service, session, monkeypatch)

        result = service.complete_notification(
            "BP26000001",
            {"expected_version": 1},
            "USR_1",
        )

        assert result["status"] == "confirmation_required"
        assert result["details"]["confirm_complete"] is True
        session.commit.assert_not_called()

    def test_complete_is_idempotent_for_completed_version(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        _, notification = stub_complete_dependencies(
            service, session, monkeypatch
        )

        service_any: Any = service
        notification.notification_status = "completed"

        result = service.complete_notification(
            "BP26000001",
            {"expected_version": 1, "confirm_complete": True},
            "USR_1",
        )

        assert result["success"] is True
        assert result["message"] == "Notification is already completed"
        service_any._completion_errors.assert_not_called()
        session.commit.assert_not_called()

    def test_complete_returns_validation_errors(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        stub_complete_dependencies(service, session, monkeypatch)
        service_any: Any = service
        service_any._completion_errors.return_value = [
            "source_file is required"
        ]

        result = service.complete_notification(
            "BP26000001",
            {"expected_version": 1, "confirm_complete": True},
            "USR_1",
        )

        assert result["status"] == "completion_validation_error"
        assert result["details"] == ["source_file is required"]
        session.commit.assert_not_called()

    def test_complete_success(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        breakpoint_row, notification = stub_complete_dependencies(
            service, session, monkeypatch
        )

        service_any: Any = service
        result = service.complete_notification(
            "bp26000001",
            {"expected_version": "1", "confirm_complete": True},
            "USR_1",
        )

        assert result["success"] is True
        assert result["message"] == "Notification completed"
        assert result["notification"]["notification_status"] == "completed"
        assert notification.notification_completed_at is not None
        assert notification.notification_completed_by_user_id == "USR_1"
        assert notification.updated_by_user_id == "USR_1"
        service_any._get_breakpoint.assert_called_once_with(
            session,
            "BP26000001",
            lock=True,
        )
        service_any._get_notification_version.assert_called_once_with(
            session,
            breakpoint_row.breakpoint_id,
            lock=True,
        )
        session.commit.assert_called_once()
        session.close.assert_called_once()

    @pytest.mark.parametrize(
        "exception,expected_status",
        [
            (
                IntegrityError("statement", {}, Exception("integrity")),
                "integrity_error",
            ),
            (SQLAlchemyError("database failure"), "database_error"),
        ],
    )
    def test_complete_handles_database_errors(
        self,
        service: api.BPNotificationUploadAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
        exception: SQLAlchemyError,
        expected_status: str,
    ):
        stub_complete_dependencies(service, session, monkeypatch)
        session.commit.side_effect = exception

        result = service.complete_notification(
            "BP26000001",
            {"expected_version": 1, "confirm_complete": True},
            "USR_1",
        )

        assert result["status"] == expected_status
        session.rollback.assert_called_once()
        session.close.assert_called_once()
