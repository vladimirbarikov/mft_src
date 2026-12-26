"""
Flask endpoint tests for Breakpoint Notification Display API.

Covers real routes, JWT authentication, service-response serialization,
XLSX/document downloads, health checks and API documentation.

Version: 1.0.0
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

from pathlib import Path
from typing import Any, Generator
from unittest.mock import Mock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

import endpoints.display.bp_notification_display_api as display_module
from endpoints.auth import generate_token
from endpoints.base_bp_notification import NotificationValidationError
from endpoints.display.bp_notification_display_api import create_app


BASE_URL = "/api/bp/notification/display"
BP_URL = f"{BASE_URL}/breakpoints/BP26014549/notification"


@pytest.fixture(name="app")
def app_fixture() -> Any:
    """Create the real Flask application in testing mode."""
    app = create_app()
    app.config.update({
        "TESTING": True,
        "RATELIMIT_ENABLED": False,
    })
    return app


@pytest.fixture(name="client")
def client_fixture(app: Any) -> Any:
    """Return a Flask test client."""
    return app.test_client()


@pytest.fixture(name="auth_headers")
def auth_headers_fixture() -> dict[str, str]:
    """Return a valid viewer JWT suitable for every read-only route."""
    token = generate_token(
        "test_viewer",
        roles=["viewer"],
    )
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture(name="api_service")
def api_service_fixture() -> Generator[Mock, None, None]:
    """Replace service construction while preserving real Flask routes."""
    with patch.object(
        display_module,
        "get_notification_display_api",
    ) as factory:
        service = Mock()
        factory.return_value = service
        yield service


def response_json(response: Any) -> dict[str, Any]:
    """Return a checked JSON object from a Flask response."""
    payload = response.get_json()
    assert isinstance(payload, dict)
    return payload


class TestAuthentication:
    """Verify JWT protection of business endpoints."""

    def test_notification_requires_authentication(
        self,
        client: Any,
        api_service: Mock,
    ) -> None:
        """Business routes reject requests without a bearer token."""
        response = client.get(BP_URL)

        assert response.status_code == 401
        api_service.get_notification.assert_not_called()

    def test_viewer_can_read_notification(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Viewer role is sufficient for read-only display."""
        api_service.get_notification.return_value = {
            "success": True,
            "notification": {
                "notification_id": "notification-id",
                "parts": [],
            },
        }

        response = client.get(BP_URL, headers=auth_headers)

        assert response.status_code == 200
        assert response_json(response)["success"] is True
        api_service.get_notification.assert_called_once_with(
            "BP26014549"
        )


class TestSearchAndDisplay:
    """Verify search, display and version-history routes."""

    def test_search_get(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """GET search forwards query-string filters."""
        api_service.search_breakpoints.return_value = {
            "success": True,
            "data": [],
        }

        response = client.get(
            f"{BASE_URL}/breakpoints/search?status=active",
            headers=auth_headers,
        )

        assert response.status_code == 200
        api_service.search_breakpoints.assert_called_once_with({
            "status": "active",
        })

    def test_search_post(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """POST search forwards a JSON filter object."""
        filters = {
            "status": "completed",
            "limit": 50,
        }
        api_service.search_breakpoints.return_value = {
            "success": True,
            "data": [],
        }

        response = client.post(
            f"{BASE_URL}/breakpoints/search",
            headers=auth_headers,
            json=filters,
        )

        assert response.status_code == 200
        api_service.search_breakpoints.assert_called_once_with(filters)

    def test_search_rejects_non_object_json(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """A JSON array is not accepted as a filter object."""
        response = client.post(
            f"{BASE_URL}/breakpoints/search",
            headers=auth_headers,
            json=["active"],
        )

        assert response.status_code == 400
        assert response_json(response)["success"] is False
        api_service.search_breakpoints.assert_not_called()

    def test_get_notification_version(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Historical display forwards the route version as an integer."""
        api_service.get_notification_version.return_value = {
            "success": True,
            "notification": {
                "version_number": 1,
                "parts": [],
            },
        }

        response = client.get(
            f"{BP_URL}/versions/1",
            headers=auth_headers,
        )

        assert response.status_code == 200
        api_service.get_notification_version.assert_called_once_with(
            "BP26014549",
            1,
        )

    def test_get_notification_versions(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Version-history route returns service metadata."""
        api_service.get_notification_versions.return_value = {
            "success": True,
            "total_versions": 2,
            "data": [
                {"version_number": 2},
                {"version_number": 1},
            ],
        }

        response = client.get(
            f"{BP_URL}/versions",
            headers=auth_headers,
        )

        assert response.status_code == 200
        assert response_json(response)["total_versions"] == 2
        api_service.get_notification_versions.assert_called_once_with(
            "BP26014549"
        )

    def test_filter_options(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Filter-options route returns frontend select values."""
        api_service.get_filter_options.return_value = {
            "success": True,
            "data": {
                "status": [
                    "active",
                    "completed",
                    "in_progress",
                    "inactive",
                ],
            },
        }

        response = client.get(
            f"{BASE_URL}/filter-options",
            headers=auth_headers,
        )

        assert response.status_code == 200
        assert response_json(response)["success"] is True
        api_service.get_filter_options.assert_called_once_with()


class TestErrorMapping:
    """Verify service errors become correct HTTP responses."""

    def test_service_not_found_response(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Service-level status_code is consumed as the HTTP status."""
        api_service.get_notification.return_value = {
            "success": False,
            "status": "not_found",
            "status_code": 404,
            "error": "Notification not found",
        }

        response = client.get(BP_URL, headers=auth_headers)
        payload = response_json(response)

        assert response.status_code == 404
        assert payload["status"] == "not_found"
        assert "status_code" not in payload

    def test_validation_exception(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Notification validation exceptions retain their HTTP status."""
        api_service.get_notification_version.side_effect = (
            NotificationValidationError(
                "Invalid version",
                status="validation_error",
                status_code=400,
            )
        )

        response = client.get(
            f"{BP_URL}/versions/1",
            headers=auth_headers,
        )

        assert response.status_code == 400
        assert response_json(response)["error"] == "Invalid version"

    def test_database_exception(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """SQLAlchemy failures return a sanitized HTTP 500 response."""
        api_service.get_notification.side_effect = SQLAlchemyError(
            "database details"
        )

        response = client.get(BP_URL, headers=auth_headers)
        payload = response_json(response)

        assert response.status_code == 500
        assert payload["status"] == "database_error"
        assert payload["error"] == "Database error"
        assert "database details" not in response.get_data(as_text=True)

    def test_unexpected_exception(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Unexpected failures return a sanitized internal-error response."""
        api_service.get_notification.side_effect = RuntimeError(
            "sensitive details"
        )

        response = client.get(BP_URL, headers=auth_headers)
        payload = response_json(response)

        assert response.status_code == 500
        assert payload["status"] == "internal_error"
        assert "sensitive details" not in response.get_data(as_text=True)


class TestDownloads:
    """Verify XLSX and binary-document Flask responses."""

    def test_export_active_notification(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
        tmp_path: Path,
    ) -> None:
        """Active export sends the generated file as an attachment."""
        export_path = tmp_path / "active.xlsx"
        content = b"PK\x03\x04active-xlsx"
        export_path.write_bytes(content)
        api_service.export_notification.return_value = {
            "success": True,
            "file_path": str(export_path),
            "filename": "BP26014549_v2_switch_notification.xlsx",
        }

        response = client.get(
            f"{BP_URL}/export",
            headers=auth_headers,
        )

        assert response.status_code == 200
        assert response.data == content
        assert "attachment" in response.headers["Content-Disposition"]
        assert "switch_notification.xlsx" in (
            response.headers["Content-Disposition"]
        )
        api_service.export_notification.assert_called_once_with(
            "BP26014549"
        )

    def test_export_historical_notification(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
        tmp_path: Path,
    ) -> None:
        """Historical export forwards an explicit version number."""
        export_path = tmp_path / "historical.xlsx"
        export_path.write_bytes(b"PK\x03\x04historical-xlsx")
        api_service.export_notification_version.return_value = {
            "success": True,
            "file_path": str(export_path),
            "filename": "BP26014549_v1_switch_notification.xlsx",
        }

        response = client.get(
            f"{BP_URL}/versions/1/export",
            headers=auth_headers,
        )

        assert response.status_code == 200
        api_service.export_notification_version.assert_called_once_with(
            "BP26014549",
            1,
        )

    def test_export_error_remains_json(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Export errors are not passed to Flask send_file."""
        api_service.export_notification.return_value = {
            "success": False,
            "status": "not_found",
            "status_code": 404,
            "error": "Notification not found",
        }

        response = client.get(
            f"{BP_URL}/export",
            headers=auth_headers,
        )

        assert response.status_code == 404
        assert response.is_json
        assert response_json(response)["status"] == "not_found"

    def test_download_active_document(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Active document is returned with binary content and filename."""
        content = b"%PDF-1.7\napproved"
        api_service.download_document.return_value = {
            "success": True,
            "content": content,
            "filename": "BP26014549_v2_approved_file.pdf",
            "mimetype": "application/pdf",
            "document_field": "approved_file",
            "version_number": 2,
        }

        response = client.get(
            f"{BP_URL}/documents/approved_file",
            headers=auth_headers,
        )

        assert response.status_code == 200
        assert response.data == content
        assert response.mimetype == "application/pdf"
        assert "approved_file.pdf" in (
            response.headers["Content-Disposition"]
        )
        api_service.download_document.assert_called_once_with(
            "BP26014549",
            "approved_file",
        )

    def test_download_historical_document(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Historical document route forwards field and version."""
        api_service.download_document.return_value = {
            "success": True,
            "content": b"PK\x03\x04source",
            "filename": "BP26014549_v1_source_file.xlsx",
            "mimetype": (
                "application/vnd.openxmlformats-officedocument."
                "spreadsheetml.sheet"
            ),
            "document_field": "source_file",
            "version_number": 1,
        }

        response = client.get(
            f"{BP_URL}/versions/1/documents/source_file",
            headers=auth_headers,
        )

        assert response.status_code == 200
        api_service.download_document.assert_called_once_with(
            "BP26014549",
            "source_file",
            1,
        )

    def test_document_error_remains_json(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Missing documents return JSON instead of an empty attachment."""
        api_service.download_document.return_value = {
            "success": False,
            "status": "document_not_found",
            "status_code": 404,
            "error": "Document is not attached",
        }

        response = client.get(
            f"{BP_URL}/documents/feedback_file",
            headers=auth_headers,
        )

        assert response.status_code == 404
        assert response.is_json
        assert response_json(response)["status"] == "document_not_found"


class TestHealthAndDocumentation:
    """Verify unauthenticated operational endpoints."""

    @pytest.mark.parametrize(
        ("connected", "expected_status", "expected_database"),
        [
            (True, "healthy", "connected"),
            (False, "degraded", "disconnected"),
        ],
    )
    def test_health(
        self,
        client: Any,
        connected: bool,
        expected_status: str,
        expected_database: str,
    ) -> None:
        """Health reports DB state without requiring authentication."""
        with patch.object(
            display_module,
            "check_connection",
            return_value=connected,
        ), patch.object(
            display_module,
            "get_engine",
            return_value=Mock(),
        ):
            response = client.get(f"{BASE_URL}/health")

        payload = response_json(response)

        assert response.status_code == 200
        assert payload["status"] == expected_status
        assert payload["database_status"] == expected_database
        assert payload["features"]["read_only"] is True
        assert payload["features"]["template_free_xlsx_export"] is True

    def test_api_documentation(self, client: Any) -> None:
        """Documentation describes display, downloads and XLSX exports."""
        response = client.get(f"{BASE_URL}/")
        payload = response_json(response)

        assert response.status_code == 200
        assert payload["name"] == "BP Notification Display API"
        assert payload["document_fields"] == [
            "source_file",
            "approved_file",
            "feedback_file",
        ]
        assert any(
            "strictly read-only" in note
            for note in payload["notes"]
        )
        assert any(
            "without a static template" in note
            for note in payload["notes"]
        )

    def test_mutation_method_is_not_allowed(
        self,
        client: Any,
        auth_headers: dict[str, str],
        api_service: Mock,
    ) -> None:
        """Display service exposes no notification mutation route."""
        response = client.patch(BP_URL, headers=auth_headers, json={})

        assert response.status_code == 405
        api_service.get_notification.assert_not_called()
