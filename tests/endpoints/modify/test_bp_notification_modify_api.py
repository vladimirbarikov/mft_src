# pylint: disable=protected-access,too-many-public-methods
"""
Unit tests for Breakpoint Notification Modify API services.

Uses mocked sessions and lightweight ORM-shaped objects. Document validation
uses real in-memory XLSX/PDF samples and mocked ClamAV responses. No PostgreSQL,
Docker, Flask request context or external antivirus service is required.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest 9.0+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

from io import BytesIO
from types import SimpleNamespace
from typing import Any, Tuple
from unittest.mock import Mock

from openpyxl import Workbook
import pytest
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from endpoints.modify import bp_notification_modify_api as api


@pytest.fixture
def service() -> api.BPNotificationModifyAPI:
    """Return a service with a non-null mock engine."""
    return api.BPNotificationModifyAPI(Mock())


@pytest.fixture
def session() -> Mock:
    """Return a mock database session."""
    return Mock()


def make_notification(version_number: int = 1) -> SimpleNamespace:
    """Return an active notification-shaped object."""
    return SimpleNamespace(
        notification_id=f"NTF_{version_number}",
        version_number=version_number,
        is_current=True,
        notification_status="in_progress",
        superseded_by_notification_id=None,
        superseded_reason=None,
        source_file=b"source",
        approved_file=None,
        feedback_file=None,
        notification_completed_at=None,
        notification_completed_by_user_id=None,
        updated_by_user_id=None,
    )


def stub_modify_dependencies(
    service: api.BPNotificationModifyAPI,
    session: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> Tuple[SimpleNamespace, SimpleNamespace, SimpleNamespace]:
    """Replace modification dependencies and return breakpoint/source/target."""
    breakpoint_row = SimpleNamespace(breakpoint_id="BPT_1")
    source = make_notification(1)
    target = make_notification(2)
    target.notification_id = "NTF_2"

    monkeypatch.setattr(
        service, "_get_session", Mock(return_value=session)
    )
    monkeypatch.setattr(
        service, "_get_breakpoint", Mock(return_value=breakpoint_row)
    )
    monkeypatch.setattr(
        service, "_get_notification_version", Mock(return_value=source)
    )
    monkeypatch.setattr(
        service, "_manual_changes", Mock(return_value={})
    )
    monkeypatch.setattr(
        service, "_copy_notification_version", Mock(return_value=target)
    )
    monkeypatch.setattr(
        service, "_apply_manual_changes", Mock()
    )
    monkeypatch.setattr(
        service,
        "_serialize_notification",
        Mock(side_effect=lambda row: {
            "version_number": row.version_number,
            "notification_status": row.notification_status,
        }),
    )
    return breakpoint_row, source, target


def stub_complete_dependencies(
    service: api.BPNotificationModifyAPI,
    session: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> Tuple[SimpleNamespace, SimpleNamespace]:
    """Replace completion dependencies and return breakpoint/notification."""
    breakpoint_row = SimpleNamespace(breakpoint_id="BPT_1")
    notification = make_notification(1)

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


def stub_document_dependencies(
    service: api.BPNotificationModifyAPI,
    session: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> Tuple[SimpleNamespace, SimpleNamespace]:
    """Replace document persistence dependencies and return source objects."""
    breakpoint_row, notification = stub_complete_dependencies(
        service,
        session,
        monkeypatch,
    )
    monkeypatch.setattr(service, "_validate_document", Mock())
    return breakpoint_row, notification


def make_xlsx() -> bytes:
    """Return a valid minimal XLSX workbook."""
    stream = BytesIO()
    workbook = Workbook()
    active_sheet = workbook.active
    assert active_sheet is not None
    active_sheet["A1"] = "G-BOM source"
    workbook.save(stream)
    workbook.close()
    return stream.getvalue()


class TestPayloadHelpers:
    """Tests for optimistic concurrency and replacement reasons."""

    def test_expected_version_is_required(self):
        with pytest.raises(api.NotificationValidationError):
            api.require_expected_version({})

    @pytest.mark.parametrize("value", [0, -1, True, "invalid"])
    def test_expected_version_must_be_positive_integer(self, value: Any):
        with pytest.raises(api.NotificationValidationError):
            api.require_expected_version({"expected_version": value})

    def test_expected_version_accepts_numeric_string(self):
        assert api.require_expected_version({"expected_version": "2"}) == 2

    def test_superseded_reason_is_normalized(self):
        assert api.parse_superseded_reason({
            "superseded_reason": "  Correction  "
        }) == "Correction"

    @pytest.mark.parametrize("reason", ["", "   ", 123])
    def test_invalid_superseded_reason_is_rejected(self, reason: Any):
        with pytest.raises(api.NotificationValidationError):
            api.parse_superseded_reason({
                "superseded_reason": reason,
            })


class TestModifyNotification:
    """Tests for version replacement, no-op and administrative corrections."""

    def test_no_op_does_not_modify_source_or_create_version(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        service_any: Any = service
        _, source, _ = stub_modify_dependencies(
            service, session, monkeypatch
        )

        result = service.modify_notification(
            "BP26000001",
            {"expected_version": 1},
            "USR_1",
            False,
        )

        assert result["success"] is True
        assert result["no_op"] is True
        assert result["created"] is False
        assert source.is_current is True
        service_any._copy_notification_version.assert_not_called()
        session.flush.assert_not_called()
        session.add.assert_not_called()
        session.commit.assert_not_called()
        session.close.assert_called_once()

    def test_version_conflict(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        stub_modify_dependencies(service, session, monkeypatch)

        result = service.modify_notification(
            "BP26000001",
            {"expected_version": 2, "batch_fact": "RAM2466"},
            "USR_1",
            False,
        )

        assert result["status"] == "version_conflict"
        assert result["details"]["actual_version"] == 1
        session.commit.assert_not_called()

    def test_editor_cannot_correct_completed_version(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        _, source, _ = stub_modify_dependencies(
            service, session, monkeypatch
        )
        source.notification_status = "completed"

        result = service.modify_notification(
            "BP26000001",
            {
                "expected_version": 1,
                "batch_fact": "RAM2466",
                "superseded_reason": "Correction",
            },
            "USR_EDITOR",
            False,
        )

        assert result["status"] == "notification_completed"
        assert result["status_code"] == 409
        session.commit.assert_not_called()

    def test_admin_correction_requires_reason(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        _, source, _ = stub_modify_dependencies(
            service, session, monkeypatch
        )
        source.notification_status = "completed"

        result = service.modify_notification(
            "BP26000001",
            {"expected_version": 1, "batch_fact": "RAM2466"},
            "USR_ADMIN",
            True,
        )

        assert result["status"] == "superseded_reason_required"
        assert result["status_code"] == 400
        session.commit.assert_not_called()

    def test_effective_patch_creates_version_and_flushes_before_insert(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        service_any: Any = service
        breakpoint_row, source, target = stub_modify_dependencies(
            service, session, monkeypatch
        )
        changes = {"batch_fact": "RAM2466"}
        service_any._manual_changes.return_value = changes

        result = service.modify_notification(
            "bp26000001",
            {"expected_version": 1, **changes},
            "USR_1",
            False,
        )

        assert result["success"] is True
        assert result["created"] is True
        assert result["no_op"] is False
        assert result["notification"]["version_number"] == 2
        assert source.is_current is False
        assert source.superseded_reason == "Notification modification"
        assert source.superseded_by_notification_id == "NTF_2"
        assert source.updated_by_user_id == "USR_1"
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
        service_any._copy_notification_version.assert_called_once_with(
            source,
            "USR_1",
            None,
        )
        service_any._apply_manual_changes.assert_called_once_with(
            target,
            changes,
        )
        call_names = [call[0] for call in session.mock_calls]
        assert call_names.index("flush") < call_names.index("add")
        session.add.assert_called_once_with(target)
        session.commit.assert_called_once()

    def test_admin_correction_uses_supplied_reason(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        service_any: Any = service
        _, source, _ = stub_modify_dependencies(
            service, session, monkeypatch
        )
        source.notification_status = "completed"
        service_any._manual_changes.return_value = {
            "batch_fact": "RAM2466"
        }

        result = service.modify_notification(
            "BP26000001",
            {
                "expected_version": 1,
                "batch_fact": "RAM2466",
                "superseded_reason": "Production correction",
            },
            "USR_ADMIN",
            True,
        )

        assert result["created"] is True
        assert source.superseded_reason == "Production correction"
        service_any._copy_notification_version.assert_called_once_with(
            source,
            "USR_ADMIN",
            "Production correction",
        )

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
    def test_database_errors_roll_back(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
        exception: SQLAlchemyError,
        expected_status: str,
    ):
        service_any: Any = service
        stub_modify_dependencies(service, session, monkeypatch)
        service_any._manual_changes.return_value = {
            "batch_fact": "RAM2466"
        }
        session.flush.side_effect = exception

        result = service.modify_notification(
            "BP26000001",
            {"expected_version": 1, "batch_fact": "RAM2466"},
            "USR_1",
            False,
        )

        assert result["status"] == expected_status
        session.rollback.assert_called_once()
        session.close.assert_called_once()


class TestCompleteNotification:
    """Tests for confirmed completion without version replacement."""

    def test_completion_rejects_unexpected_fields(
        self,
        service: api.BPNotificationModifyAPI,
    ):
        with pytest.raises(api.NotificationValidationError):
            service.complete_notification(
                "BP26000001",
                {
                    "expected_version": 1,
                    "confirm_complete": True,
                    "batch_fact": "RAM2466",
                },
                "USR_1",
            )

    def test_completion_version_conflict(
        self,
        service: api.BPNotificationModifyAPI,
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
        session.commit.assert_not_called()

    def test_completion_requires_confirmation(
        self,
        service: api.BPNotificationModifyAPI,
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
        session.commit.assert_not_called()

    def test_completion_is_idempotent(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        service_any: Any = service
        _, notification = stub_complete_dependencies(
            service, session, monkeypatch
        )
        notification.notification_status = "completed"

        result = service.complete_notification(
            "BP26000001",
            {"expected_version": 1, "confirm_complete": True},
            "USR_1",
        )

        assert result["message"] == "Notification is already completed"
        service_any._completion_errors.assert_not_called()
        session.commit.assert_not_called()

    def test_completion_validation_errors(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        service_any: Any = service
        stub_complete_dependencies(service, session, monkeypatch)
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

    def test_completion_success(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        _, notification = stub_complete_dependencies(
            service, session, monkeypatch
        )

        result = service.complete_notification(
            "BP26000001",
            {"expected_version": "1", "confirm_complete": True},
            "USR_1",
        )

        assert result["message"] == "Notification completed"
        assert notification.notification_status == "completed"
        assert notification.notification_completed_at is not None
        assert notification.notification_completed_by_user_id == "USR_1"
        assert notification.updated_by_user_id == "USR_1"
        session.commit.assert_called_once()


class TestDocumentValidation:
    """Tests for file constraints, real formats and mandatory antivirus."""

    @pytest.fixture(autouse=True)
    def bypass_antivirus(self, monkeypatch: pytest.MonkeyPatch):
        """Isolate format tests from the external antivirus service."""
        monkeypatch.setattr(
            api.BPNotificationModifyAPI,
            "_scan_document",
            Mock(),
        )

    def test_unsupported_document_field(self):
        with pytest.raises(api.NotificationValidationError):
            api.BPNotificationModifyAPI._validate_document(
                "unknown_file",
                "file.pdf",
                b"%PDF-1.4",
            )

    def test_filename_and_content_are_required(self):
        with pytest.raises(api.NotificationValidationError):
            api.BPNotificationModifyAPI._validate_document(
                "approved_file",
                "",
                b"%PDF-1.4",
            )
        with pytest.raises(api.NotificationValidationError):
            api.BPNotificationModifyAPI._validate_document(
                "approved_file",
                "file.pdf",
                b"",
            )

    def test_document_size_limit(self):
        content = b"x" * (api.BP_NOTIFICATION_MAX_DOCUMENT_SIZE + 1)

        with pytest.raises(api.NotificationValidationError) as exc_info:
            api.BPNotificationModifyAPI._validate_document(
                "approved_file",
                "file.pdf",
                content,
            )

        assert exc_info.value.status_code == 413

    @pytest.mark.parametrize(
        "document_field,filename",
        [
            ("source_file", "source.pdf"),
            ("approved_file", "approved.xlsx"),
            ("feedback_file", "feedback.txt"),
        ],
    )
    def test_extension_must_match_document_field(
        self,
        document_field: str,
        filename: str,
    ):
        with pytest.raises(api.NotificationValidationError):
            api.BPNotificationModifyAPI._validate_document(
                document_field,
                filename,
                b"content",
            )

    @pytest.mark.parametrize(
        "document_field",
        ["approved_file", "feedback_file"],
    )
    def test_valid_pdf_is_accepted(self, document_field: str):
        api.BPNotificationModifyAPI._validate_document(
            document_field,
            "document.pdf",
            b"%PDF-1.4\n%%EOF",
        )

    def test_invalid_pdf_is_rejected(self):
        with pytest.raises(api.NotificationValidationError):
            api.BPNotificationModifyAPI._validate_document(
                "approved_file",
                "document.pdf",
                b"not a PDF",
            )

    def test_valid_xlsx_is_accepted(self):
        api.BPNotificationModifyAPI._validate_document(
            "source_file",
            "source.xlsx",
            make_xlsx(),
        )

    def test_invalid_xlsx_is_rejected(self):
        with pytest.raises(api.NotificationValidationError):
            api.BPNotificationModifyAPI._validate_document(
                "source_file",
                "source.xlsx",
                b"not an Excel workbook",
            )

class TestAntivirusScan:
    """Tests for mandatory ClamAV scanning without the format-test bypass."""
    def test_antivirus_unavailable_rejects_upload(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ):
        monkeypatch.setattr(
            api.clamav_scanner,
            "is_available",
            Mock(return_value=False),
        )

        with pytest.raises(api.NotificationValidationError) as exc_info:
            api.BPNotificationModifyAPI._scan_document(
                "document.pdf",
                b"%PDF-1.4",
            )

        assert exc_info.value.status == "antivirus_unavailable"
        assert exc_info.value.status_code == 503

    def test_infected_document_is_rejected(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ):
        monkeypatch.setattr(
            api.clamav_scanner,
            "is_available",
            Mock(return_value=True),
        )
        monkeypatch.setattr(
            api.clamav_scanner,
            "scan_stream",
            Mock(return_value=(False, "Eicar-Test-Signature")),
        )

        with pytest.raises(api.NotificationValidationError) as exc_info:
            api.BPNotificationModifyAPI._scan_document(
                "document.pdf",
                b"%PDF-1.4",
            )

        assert exc_info.value.status == "virus_detected"

    def test_clean_antivirus_scan_is_accepted(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ):
        scanner = Mock()
        scanner.is_available.return_value = True
        scanner.scan_stream.return_value = (True, "OK")
        monkeypatch.setattr(api, "clamav_scanner", scanner)

        api.BPNotificationModifyAPI._scan_document(
            "document.pdf",
            b"%PDF-1.4",
        )

        scanner.scan_stream.assert_called_once_with(
            b"%PDF-1.4",
            "document.pdf",
        )


class TestUploadDocument:
    """Tests for document replacement without business versioning."""

    def test_upload_document_success(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        _, notification = stub_document_dependencies(
            service, session, monkeypatch
        )
        notification.approved_file = b"old document"
        content = b"%PDF-1.4\nnew document"

        result = service.upload_document(
            "BP26000001",
            "approved_file",
            "1",
            "approved.pdf",
            content,
            "USR_1",
        )

        assert result["success"] is True
        assert result["replaced"] is True
        assert result["version_number"] == 1
        assert result["size"] == len(content)
        assert notification.version_number == 1
        assert notification.approved_file == content
        assert notification.updated_by_user_id == "USR_1"
        session.add.assert_not_called()
        session.commit.assert_called_once()
        session.close.assert_called_once()

    def test_upload_document_version_conflict(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        _, notification = stub_document_dependencies(
            service, session, monkeypatch
        )
        original = notification.approved_file

        result = service.upload_document(
            "BP26000001",
            "approved_file",
            2,
            "approved.pdf",
            b"%PDF-1.4",
            "USR_1",
        )

        assert result["status"] == "version_conflict"
        assert notification.approved_file == original
        session.commit.assert_not_called()

    def test_document_validation_runs_before_opening_transaction(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
    ):
        monkeypatch.setattr(
            service, "_get_session", Mock(return_value=session)
        )
        monkeypatch.setattr(
            service,
            "_validate_document",
            Mock(side_effect=api.NotificationValidationError(
                "Invalid document"
            )),
        )

        with pytest.raises(api.NotificationValidationError):
            service.upload_document(
                "BP26000001",
                "approved_file",
                1,
                "approved.pdf",
                b"invalid",
                "USR_1",
            )

        session.rollback.assert_not_called()
        session.close.assert_not_called()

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
    def test_upload_document_database_errors(
        self,
        service: api.BPNotificationModifyAPI,
        session: Mock,
        monkeypatch: pytest.MonkeyPatch,
        exception: SQLAlchemyError,
        expected_status: str,
    ):
        stub_document_dependencies(service, session, monkeypatch)
        session.commit.side_effect = exception

        result = service.upload_document(
            "BP26000001",
            "approved_file",
            1,
            "approved.pdf",
            b"%PDF-1.4",
            "USR_1",
        )

        assert result["status"] == expected_status
        session.rollback.assert_called_once()
        session.close.assert_called_once()
