"""
Service tests for Breakpoint Notification Display API.

Covers notification version parsing, immutable part serialization,
document metadata and XLSX row preparation without a real database.

Version: 1.0.0
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock
from zipfile import ZipFile

import pytest
from openpyxl import load_workbook

from config.xlsx_config import BP_NOTIFICATION_XLSX_CONFIG
from endpoints.base_bp_notification import NotificationValidationError
from endpoints.display.bp_notification_display_api import (
    BPNotificationDisplayAPI,
)


@pytest.fixture(name="service")
def service_fixture() -> BPNotificationDisplayAPI:
    """Return a display service without initializing a real database engine."""
    return BPNotificationDisplayAPI(engine=Mock())


def make_notification(**overrides: Any) -> SimpleNamespace:
    """Build a notification-like object with only required test attributes."""
    values = {
        "notification_id": "NTF_00000000-0000-0000-0000-000000000001",
        "breakpoint_id": "BP_00000000-0000-0000-0000-000000000001",
        "breakpoint_number": "BP26014549",
        "version_number": 2,
        "is_current": False,
        "notification_status": "completed",
        "notification_date": date(2026, 12, 26),
        "created_at": datetime(2026, 12, 25, 10, 30),
        "updated_at": datetime(2026, 12, 26, 11, 45),
        "created_by_user_id": "editor",
        "updated_by_user_id": "admin",
        "superseded_by_notification_id": (
            "NTF_00000000-0000-0000-0000-000000000002"
        ),
        "superseded_reason": "Corrective version",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def make_part(**overrides: Any) -> SimpleNamespace:
    """Build an immutable notification part snapshot."""
    values = {
        "notification_part_id": (
            "NPT_00000000-0000-0000-0000-000000000001"
        ),
        "notification_id": "NTF_00000000-0000-0000-0000-000000000001",
        "part_to_breakpoint_id": (
            "PTB_00000000-0000-0000-0000-000000000001"
        ),
        "model_id": "MDL_00000000-0000-0000-0000-000000000001",
        "configuration_id": "CFG_00000000-0000-0000-0000-000000000001",
        "bom_product_code": "haa",
        "model_code": "HAA101",
        "model_name": "jolion",
        "configuration": "premium",
        "old_part_id": "PRT_00000000-0000-0000-0000-000000000001",
        "old_part_number": "OLD-001",
        "old_part_name_ch": "旧零件",
        "old_part_name_ru": "Старая деталь",
        "old_quantity_per_line": "HAA101: 2; HAA201: 2",
        "old_line_names": "HAA101: Первая линия",
        "old_supplier_names": "Поставщик А",
        "old_workshop_codes": "WS01",
        "old_workshop_names": "Сборка",
        "new_part_id": "PRT_00000000-0000-0000-0000-000000000002",
        "new_part_number": "NEW-001",
        "new_part_name_ch": "新零件",
        "new_part_name_ru": "Новая деталь",
        "new_quantity_per_line": "HAA101: 3; HAA201: 3",
        "new_line_names": "HAA101: Первая линия",
        "new_supplier_names": "Поставщик Б",
        "new_workshop_codes": "WS01",
        "new_workshop_names": "Сборка",
        "interchangeable": True,
        "production_part_disposal": False,
        "stock_3029": Decimal("12.500"),
        "created_by_user_id": "editor",
        "updated_by_user_id": "editor",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def make_serialized_part(**overrides: Any) -> dict[str, Any]:
    """Serialize a part snapshot for XLSX row-preparation tests."""
    part = cast(Any, make_part(**overrides))
    return BPNotificationDisplayAPI._serialize_part_rows([part])[0]


def install_fake_safe_query(
    service: BPNotificationDisplayAPI,
    session: Any,
) -> None:
    """Execute the service query callback against a mocked session."""
    service_any = cast(Any, service)
    service_any._safe_query = Mock(
        side_effect=lambda callback: callback(session)
    )


def configure_document_query(
    service: BPNotificationDisplayAPI,
    session: Any,
    notification: Any,
) -> Mock:
    """Configure the joined notification query used for document downloads."""
    install_fake_safe_query(service, session)

    document_query = Mock()
    joined_query = Mock()
    filtered_query = Mock()
    document_query.join.return_value = joined_query
    joined_query.filter.return_value = filtered_query
    filtered_query.filter.return_value = filtered_query
    filtered_query.first.return_value = notification
    session.query.return_value = document_query
    return filtered_query


def make_export_notification(
    part_count: int = 1,
) -> dict[str, Any]:
    """Build display data sufficient for real XLSX generation."""
    return {
        "notification_id": "notification-id",
        "version_number": 2,
        "notification_date": date(2026, 12, 26),
        "description_ch": "中文说明",
        "description_ru": "Описание переключения",
        "unproduced_batches_note": "RAM2466: 2026-12-25",
        "safety_stock_note": "OLD-001: 12.5",
        "batch_plan": "RAM2466",
        "batch_fact": "RAM2466",
        "batch_feedback": "RAM2467",
        "breakpoint_date_fact": date(2026, 12, 25),
        "breakpoint_date_feedback": date(2026, 12, 26),
        "body_number_plan": "BODY-PLAN",
        "body_number_feedback": "BODY-FEEDBACK",
        "parts": [
            make_serialized_part()
            for _ in range(part_count)
        ],
    }


def load_generated_workbook(
    result: dict[str, Any],
) -> tuple[Path, Any, Any]:
    """Open a generated workbook and return its path and active worksheet."""
    output_path = Path(result["file_path"])
    workbook = load_workbook(output_path)
    worksheet = workbook.active
    assert worksheet is not None
    return output_path, workbook, worksheet


class TestVersionParsing:
    """Validate public notification version numbers."""

    @pytest.mark.parametrize(
        ("raw_value", "expected"),
        [
            (1, 1),
            ("2", 2),
            (" 10 ", 10),
        ],
    )
    def test_parse_version_number_accepts_positive_integer(
        self,
        raw_value: Any,
        expected: int,
    ) -> None:
        """Positive integers and their string forms are accepted."""
        assert BPNotificationDisplayAPI.parse_version_number(
            raw_value
        ) == expected

    @pytest.mark.parametrize(
        "raw_value",
        [None, "", "abc", 0, -1, True, False, 1.5],
    )
    def test_parse_version_number_rejects_invalid_value(
        self,
        raw_value: Any,
    ) -> None:
        """Zero, negative, boolean and non-integer values are rejected."""
        with pytest.raises(NotificationValidationError):
            BPNotificationDisplayAPI.parse_version_number(raw_value)


class TestPartSerialization:
    """Verify JSON-safe immutable part snapshots."""

    def test_serialize_part_rows_preserves_line_quantities(
        self,
    ) -> None:
        """Equal quantities on different lines are not collapsed."""
        rows = BPNotificationDisplayAPI._serialize_part_rows([
            cast(Any, make_part()),
        ])

        assert len(rows) == 1
        assert rows[0]["old_part_number"] == "OLD-001"
        assert rows[0]["new_part_number"] == "NEW-001"
        assert (
            rows[0]["old_quantity_per_line"]
            == "HAA101: 2; HAA201: 2"
        )
        assert (
            rows[0]["new_quantity_per_line"]
            == "HAA101: 3; HAA201: 3"
        )
        assert rows[0]["stock_3029"] == 12.5

    def test_serialize_part_rows_handles_empty_collection(self) -> None:
        """A notification without part changes returns an empty list."""
        assert BPNotificationDisplayAPI._serialize_part_rows([]) == []


class TestDocuments:
    """Verify document-presence flags and download metadata."""

    def test_document_details_for_excel(self) -> None:
        """Source documents retain their Excel extension and MIME type."""
        extension, mime_type = BPNotificationDisplayAPI._document_details(
            "source_file",
            b"PK\x03\x04" + b"test-content",
        )

        assert extension == "xlsx"
        assert "spreadsheet" in mime_type

    def test_document_details_for_pdf(self) -> None:
        """Approved and feedback documents use PDF metadata."""
        for field_name in ("approved_file", "feedback_file"):
            extension, mime_type = (
                BPNotificationDisplayAPI._document_details(
                    field_name,
                    b"%PDF-1.7\ntest-content",
                )
            )

            assert extension == "pdf"
            assert mime_type == "application/pdf"

    def test_get_document_presence_does_not_load_binary_content(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Presence flags are built from three projected document columns."""
        session = Mock()
        first_query = Mock()
        filtered_query = Mock()
        first_query.filter.return_value = filtered_query
        filtered_query.first.return_value = SimpleNamespace(
            source_file=b"xlsx",
            approved_file=None,
            feedback_file=b"pdf",
        )
        session.query.return_value = first_query

        result = service._get_document_presence(session, "notification-id")

        assert result == {
            "has_source_file": True,
            "has_approved_file": False,
            "has_feedback_file": True,
        }
        session.query.assert_called_once()
        first_query.filter.assert_called_once()
        filtered_query.first.assert_called_once_with()


class TestXLSXRows:
    """Verify export-specific data preparation without workbook rendering."""

    def test_join_part_values(self) -> None:
        """Unique non-empty field values are sorted and joined."""
        parts = [
            {"model_code": "premium"},
            {"model_code": "HAA101"},
            {"model_code": None},
            {"model_code": ""},
            {"model_code": "HAA101"},
        ]

        result = BPNotificationDisplayAPI._join_part_values(
            parts,
            "model_code",
        )

        assert result == "HAA101; premium"
        assert BPNotificationDisplayAPI._join_part_values(
            [],
            "model_code",
        ) is None

    def test_part_export_rows_contains_remove_and_add(self) -> None:
        """A replacement generates separate removal and addition rows."""
        rows = BPNotificationDisplayAPI._part_export_rows([
            make_serialized_part(),
        ])

        assert len(rows) == 2
        assert rows[0]["operation"] == "Добавить"
        assert rows[0]["part_number"] == "NEW-001"
        assert rows[0]["part_name_ru"] == "Новая деталь"
        assert rows[1]["operation"] == "Удалить"
        assert rows[1]["part_number"] == "OLD-001"
        assert rows[1]["part_name_ru"] == "Старая деталь"

    def test_part_export_rows_uses_chinese_name_fallback(self) -> None:
        """Chinese snapshot values remain available when Russian is missing."""
        part = make_serialized_part(
            old_part_name_ru=None,
            new_part_name_ru=None,
        )

        rows = BPNotificationDisplayAPI._part_export_rows([part])

        assert rows[0]["part_name_ch"] == "新零件"
        assert rows[0]["part_name_ru"] is None
        assert rows[1]["part_name_ch"] == "旧零件"
        assert rows[1]["part_name_ru"] is None

    def test_part_export_rows_skips_missing_sides(self) -> None:
        """ADD and DELETE transitions do not create empty opposite rows."""
        added = make_serialized_part(
            old_part_id=None,
            old_part_number=None,
            old_part_name_ch=None,
            old_part_name_ru=None,
        )
        removed = make_serialized_part(
            new_part_id=None,
            new_part_number=None,
            new_part_name_ch=None,
            new_part_name_ru=None,
        )

        rows = BPNotificationDisplayAPI._part_export_rows([
            added,
            removed,
        ])

        assert len(rows) == 2
        assert [row["operation"] for row in rows] == [
            "Добавить",
            "Удалить",
        ]


class TestNotificationRetrieval:
    """Verify active, historical and version-list service responses."""

    def test_get_active_notification(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Active display combines view, parts and document-presence data."""
        service_any = cast(Any, service)
        session = Mock()
        install_fake_safe_query(service, session)

        row = SimpleNamespace(notification_id="notification-id")
        view_query = Mock()
        view_query.first.return_value = row
        service_any._view_query = Mock(return_value=view_query)
        service_any._get_part_rows = Mock(return_value=["part-row"])
        service_any._get_document_presence = Mock(return_value={
            "has_source_file": True,
            "has_approved_file": False,
            "has_feedback_file": False,
        })
        service_any._serialize_display_row = Mock(return_value={
            "notification_id": "notification-id",
            "parts": [],
        })

        result = service.get_notification("bp26014549")

        assert result == {
            "success": True,
            "breakpoint_number": "BP26014549",
            "notification": {
                "notification_id": "notification-id",
                "parts": [],
            },
        }
        service_any._view_query.assert_called_once_with(
            session,
            "BP26014549",
            None,
        )
        service_any._get_part_rows.assert_called_once_with(
            session,
            "notification-id",
        )
        service_any._get_document_presence.assert_called_once_with(
            session,
            "notification-id",
        )

    def test_get_active_notification_not_found(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Missing active notification returns a service-level 404."""
        service_any = cast(Any, service)
        session = Mock()
        install_fake_safe_query(service, session)

        view_query = Mock()
        view_query.first.return_value = None
        service_any._view_query = Mock(return_value=view_query)

        service_any._get_part_rows = Mock()
        service_any._get_document_presence = Mock()

        result = service.get_notification("BP26014549")

        assert result["success"] is False
        assert result["status"] == "not_found"
        assert result["status_code"] == 404
        service_any._get_part_rows.assert_not_called()
        service_any._get_document_presence.assert_not_called()

    def test_get_notification_version_parses_version(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Historical display passes the parsed version to shared retrieval."""
        service_any = cast(Any, service)
        service_any._get_notification = Mock(return_value={
            "success": True,
        })

        result = service.get_notification_version("BP26014549", "3")

        assert result["success"] is True
        service_any._get_notification.assert_called_once_with(
            "BP26014549",
            3,
        )

    def test_get_notification_versions(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Version metadata preserves newest-to-oldest query ordering."""
        service_any = cast(Any, service)
        session = Mock()
        install_fake_safe_query(service, session)

        rows = [
            SimpleNamespace(version_number=2),
            SimpleNamespace(version_number=1),
        ]
        view_query = Mock()
        ordered_query = Mock()
        ordered_query.all.return_value = rows
        view_query.order_by.return_value = ordered_query
        service_any._view_query = Mock(return_value=view_query)
        service_any._serialize_version_metadata = Mock(
            side_effect=lambda row: {
                "version_number": row.version_number,
            }
        )

        result = service.get_notification_versions("bp26014549")

        assert result == {
            "success": True,
            "breakpoint_number": "BP26014549",
            "total_versions": 2,
            "data": [
                {"version_number": 2},
                {"version_number": 1},
            ],
        }
        service_any._view_query.assert_called_once_with(
            session,
            "BP26014549",
            current_only=False,
        )
        view_query.order_by.assert_called_once()

    def test_get_notification_versions_not_found(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """An empty version chain returns a service-level 404."""
        service_any = cast(Any, service)
        session = Mock()
        install_fake_safe_query(service, session)

        view_query = Mock()
        ordered_query = Mock()
        ordered_query.all.return_value = []
        view_query.order_by.return_value = ordered_query
        service_any._view_query = Mock(return_value=view_query)

        result = service.get_notification_versions("BP26014549")

        assert result["success"] is False
        assert result["status"] == "not_found"
        assert result["status_code"] == 404
        assert "data" not in result


class TestDocumentDownload:
    """Verify active and historical binary-document downloads."""

    def test_download_active_document(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Active document response contains bytes, filename and MIME type."""
        session = Mock()
        notification = SimpleNamespace(
            source_file=None,
            approved_file=b"%PDF-1.7\ncontent",
            feedback_file=None,
            version_number=2,
        )
        filtered_query = configure_document_query(
            service,
            session,
            notification,
        )

        result = service.download_document(
            "bp26014549",
            "approved_file",
        )

        assert result == {
            "success": True,
            "content": b"%PDF-1.7\ncontent",
            "filename": "BP26014549_v2_approved_file.pdf",
            "mimetype": "application/pdf",
            "document_field": "approved_file",
            "version_number": 2,
        }
        assert filtered_query.filter.call_count == 1
        filtered_query.first.assert_called_once_with()

    def test_download_historical_excel_document(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Historical source document keeps its XLSX format and version."""
        session = Mock()
        content = b"PK\x03\x04xlsx-content"
        notification = SimpleNamespace(
            source_file=content,
            approved_file=None,
            feedback_file=None,
            version_number=1,
        )
        configure_document_query(service, session, notification)

        result = service.download_document(
            "BP26014549",
            "source_file",
            version_number="1",
        )

        assert result["success"] is True
        assert result["content"] == content
        assert result["filename"] == "BP26014549_v1_source_file.xlsx"
        assert "spreadsheet" in result["mimetype"]
        assert result["version_number"] == 1

    def test_download_document_notification_not_found(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Missing notification version returns a service-level 404."""
        session = Mock()
        configure_document_query(service, session, None)

        result = service.download_document(
            "BP26014549",
            "approved_file",
        )

        assert result["success"] is False
        assert result["status"] == "not_found"
        assert result["status_code"] == 404

    def test_download_document_not_attached(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """An absent document does not produce an empty file download."""
        session = Mock()
        notification = SimpleNamespace(
            source_file=None,
            approved_file=None,
            feedback_file=None,
            version_number=2,
        )
        configure_document_query(service, session, notification)

        result = service.download_document(
            "BP26014549",
            "feedback_file",
        )

        assert result["success"] is False
        assert result["status"] == "document_not_found"
        assert result["status_code"] == 404

    def test_download_document_rejects_unknown_field(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Arbitrary notification columns cannot be downloaded."""
        with pytest.raises(NotificationValidationError):
            service.download_document(
                "BP26014549",
                "description_ru",
            )


class TestExportService:
    """Verify active and historical export orchestration."""

    def test_export_active_notification(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Active export uses the current notification version."""
        service_any = cast(Any, service)
        notification = make_export_notification()
        service_any._get_notification = Mock(return_value={
            "success": True,
            "notification": notification,
        })
        service_any._build_notification_export = Mock(return_value={
            "success": True,
            "filename": "BP26014549_v2_switch_notification.xlsx",
        })

        result = service.export_notification("bp26014549")

        assert result["success"] is True
        service_any._get_notification.assert_called_once_with(
            "BP26014549",
            None,
        )
        service_any._build_notification_export.assert_called_once_with(
            notification,
            "BP26014549",
        )

    def test_export_historical_notification(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Historical export passes a validated explicit version."""
        service_any = cast(Any, service)
        notification = make_export_notification()
        service_any._get_notification = Mock(return_value={
            "success": True,
            "notification": notification,
        })
        service_any._build_notification_export = Mock(return_value={
            "success": True,
        })

        result = service.export_notification_version(
            "BP26014549",
            "1",
        )

        assert result["success"] is True
        service_any._get_notification.assert_called_once_with(
            "BP26014549",
            1,
        )

    def test_export_propagates_notification_error(
        self,
        service: BPNotificationDisplayAPI,
    ) -> None:
        """Workbook generation is skipped when notification is missing."""
        service_any = cast(Any, service)
        service_any._get_notification = Mock(return_value={
            "success": False,
            "status": "not_found",
            "status_code": 404,
        })
        service_any._build_notification_export = Mock()

        result = service.export_notification("BP26014549")

        assert result["success"] is False
        assert result["status"] == "not_found"
        service_any._build_notification_export.assert_not_called()


class TestRealXLSXExport:
    """Generate and inspect actual notification workbooks."""

    def test_workbook_content_and_text_logo_fallback(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Workbook contains header, dynamic rows, slogan and print area."""
        logo_settings = BP_NOTIFICATION_XLSX_CONFIG["logo"]
        monkeypatch.setitem(
            logo_settings,
            "path",
            tmp_path / "missing_hmmr_logo.png",
        )

        result = BPNotificationDisplayAPI._build_notification_export(
            make_export_notification(),
            "BP26014549",
        )

        assert result["success"] is True
        assert (
            result["filename"]
            == "BP26014549_v2_switch_notification.xlsx"
        )

        output_path, workbook, worksheet = load_generated_workbook(result)
        try:
            settings = BP_NOTIFICATION_XLSX_CONFIG["part_rows"]
            start_row = settings["start_row"]
            slogan_row = start_row + max(
                settings["template_row_count"],
                2,
            )

            assert worksheet.title == (
                BP_NOTIFICATION_XLSX_CONFIG["sheet_name"]
            )
            assert worksheet["A3"].value == "BP26014549"
            assert worksheet["A7"].value == "Описание переключения"
            assert "Непроизведенные партии" in worksheet["A8"].value
            assert "Остатки деталей" in worksheet["A9"].value

            assert worksheet.cell(start_row, 3).value == "Добавить"
            assert worksheet.cell(start_row, 4).value == "NEW-001"
            assert worksheet.cell(start_row, 6).value == "Новая деталь"
            assert (
                worksheet.cell(start_row, 7).value
                == "HAA101: 3; HAA201: 3"
            )
            assert worksheet.cell(start_row, 10).value == "Да"

            assert worksheet.cell(start_row + 1, 3).value == "Удалить"
            assert worksheet.cell(start_row + 1, 4).value == "OLD-001"
            assert worksheet.cell(start_row + 1, 6).value == "Старая деталь"
            assert (
                worksheet.cell(start_row + 1, 7).value
                == "HAA101: 2; HAA201: 2"
            )

            assert worksheet.cell(slogan_row, 10).value == (
                settings["slogan_text"]
            )
            assert worksheet.print_area
            assert f"$K${slogan_row + 1}" in str(worksheet.print_area)

            fallback_cell = logo_settings["fallback_coordinate"]
            assert logo_settings["fallback_text"] in (
                worksheet[fallback_cell].value
            )
        finally:
            workbook.close()
            output_path.unlink(missing_ok=True)

    def test_dynamic_rows_move_slogan_and_print_area(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Extra parts expand the table instead of overwriting the slogan."""
        monkeypatch.setitem(
            BP_NOTIFICATION_XLSX_CONFIG["logo"],
            "path",
            tmp_path / "missing_hmmr_logo.png",
        )
        settings = BP_NOTIFICATION_XLSX_CONFIG["part_rows"]
        part_count = settings["template_row_count"] + 2

        result = BPNotificationDisplayAPI._build_notification_export(
            make_export_notification(part_count=part_count),
            "BP26014549",
        )
        output_path, workbook, worksheet = load_generated_workbook(result)

        try:
            expected_export_rows = part_count * 2
            slogan_row = settings["start_row"] + expected_export_rows

            assert worksheet.cell(slogan_row, 10).value == (
                settings["slogan_text"]
            )
            assert f"$K${slogan_row + 1}" in str(worksheet.print_area)
            assert worksheet.cell(
                slogan_row - 1,
                3,
            ).value == "Удалить"
        finally:
            workbook.close()
            output_path.unlink(missing_ok=True)

    def test_real_logo_is_embedded_when_available(self) -> None:
        """A configured PNG logo is stored inside the XLSX package."""
        logo_path = Path(BP_NOTIFICATION_XLSX_CONFIG["logo"]["path"])
        if not logo_path.is_file():
            pytest.skip("Local confidential HMMR logo is not available")

        result = BPNotificationDisplayAPI._build_notification_export(
            make_export_notification(),
            "BP26014549",
        )
        output_path = Path(result["file_path"])

        try:
            with ZipFile(output_path) as archive:
                media_files = [
                    name
                    for name in archive.namelist()
                    if name.startswith("xl/media/")
                ]

            assert media_files
        finally:
            output_path.unlink(missing_ok=True)
