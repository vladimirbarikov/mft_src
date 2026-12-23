# pylint: disable=missing-function-docstring,redefined-outer-name
# pylint: disable=import-outside-toplevel,unnecessary-lambda
"""
Flask endpoint tests for the Breakpoint Checklist Display API.

Tests exercise real read-only routing, JWT authentication, response mapping,
active and historical version endpoints, search and removal of write methods, XLSX export.
The database-backed service is replaced by a Mock.

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, pytest 9.0+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-23
License: MIT
Status: Development
"""

from unittest.mock import Mock

import pytest

from endpoints.auth import (
    ADMIN_ROLE,
    EDITOR_ROLE,
    VIEWER_ROLE,
    generate_token,
)


@pytest.fixture(scope="module")
def checklist_display_module():
    """Return the imported display module containing the Flask app."""
    import endpoints.display.bp_check_list_display_api as module

    module.app.config["TESTING"] = True
    return module


@pytest.fixture
def client(checklist_display_module):
    """Return a fresh client and reset rate-limit storage."""
    checklist_display_module.limiter.reset()
    return checklist_display_module.app.test_client()


@pytest.fixture
def service(checklist_display_module, monkeypatch):
    """Replace the database-backed display service with a fresh Mock."""
    mock_service = Mock()
    mock_service.search_breakpoints.return_value = {
        "success": True,
        "found": True,
        "total_records": 1,
        "returned_records": 1,
        "limit": 100,
        "offset": 0,
        "applied_filters": {},
        "data": [{
            "breakpoint_number": "BP26008255",
            "checklist_id": "CHK_2",
            "version_number": 2,
            "is_current": True,
        }],
    }
    mock_service.get_checklist.return_value = {
        "success": True,
        "breakpoint_number": "BP26008255",
        "checklist": {
            "checklist_id": "CHK_2",
            "version_number": 2,
            "is_current": True,
            "checklist_status": "in_progress",
        },
        "stock_data": {"stock_1001": []},
    }
    mock_service.get_checklist_versions.return_value = {
        "success": True,
        "breakpoint_number": "BP26008255",
        "total_versions": 2,
        "data": [
            {
                "checklist_id": "CHK_2",
                "version_number": 2,
                "is_current": True,
            },
            {
                "checklist_id": "CHK_1",
                "version_number": 1,
                "is_current": False,
            },
        ],
    }
    mock_service.get_checklist_version.return_value = {
        "success": True,
        "breakpoint_number": "BP26008255",
        "checklist": {
            "checklist_id": "CHK_1",
            "version_number": 1,
            "is_current": False,
            "checklist_status": "completed",
        },
        "stock_data": {"stock_1001": []},
    }
    mock_service.get_filter_options.return_value = {
        "success": True,
        "data": {
            "breakpoint_status": [
                "approved", "published", "closed", "no data"
            ],
            "bom_product_code": ["A08-R-BOM"],
            "workshop_code": ["WELD"],
            "status": [
                "active", "completed", "in_progress", "inactive"
            ],
        },
        "date_formats": ["DD.MM.YYYY", "YYYY-MM-DD"],
    }
    monkeypatch.setattr(
        checklist_display_module,
        "get_checklist_display_api",
        lambda: mock_service,
    )
    return mock_service


@pytest.fixture
def admin_headers():
    token = generate_token(
        "admin",
        "admin@example.com",
        [ADMIN_ROLE],
        user_id="USR_ADMIN",
    )
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def editor_headers():
    token = generate_token(
        "editor",
        "editor@example.com",
        [EDITOR_ROLE],
        user_id="USR_EDITOR",
    )
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def viewer_headers():
    token = generate_token(
        "viewer",
        "viewer@example.com",
        [VIEWER_ROLE],
        user_id="USR_VIEWER",
    )
    return {"Authorization": f"Bearer {token}"}


BASE_URL = "/api/bp/checklist/display"
SEARCH_URL = f"{BASE_URL}/breakpoints/search"
CHECKLIST_URL = (
    f"{BASE_URL}/breakpoints/BP26008255/checklist"
)
VERSIONS_URL = f"{CHECKLIST_URL}/versions"
VERSION_URL = f"{VERSIONS_URL}/1"
EXPORT_URL = f"{CHECKLIST_URL}/export"
VERSION_EXPORT_URL = f"{VERSION_URL}/export"

class TestPublicEndpoints:
    """Tests for endpoints that do not require JWT."""

    def test_health_connected(
        self, client, checklist_display_module, monkeypatch
    ):
        monkeypatch.setattr(
            checklist_display_module, "get_engine", lambda: Mock()
        )
        monkeypatch.setattr(
            checklist_display_module,
            "check_connection",
            lambda _: True,
        )

        response = client.get(f"{BASE_URL}/health")

        assert response.status_code == 200
        body = response.get_json()
        assert body["status"] == "healthy"
        assert body["service"] == "BP Checklist Display API"
        assert body["version"] == "1.1.0"
        assert body["database_status"] == "connected"
        assert body["features"]["read_only"] is True
        assert body["features"]["checklist_version_history"] is True
        assert body["features"]["checklist_excel_export"] is True

    def test_health_disconnected(
        self, client, checklist_display_module, monkeypatch
    ):
        monkeypatch.setattr(
            checklist_display_module, "get_engine", lambda: Mock()
        )
        monkeypatch.setattr(
            checklist_display_module,
            "check_connection",
            lambda _: False,
        )

        response = client.get(f"{BASE_URL}/health")

        assert response.status_code == 200
        assert response.get_json()["status"] == "degraded"
        assert response.get_json()["database_status"] == "disconnected"

    def test_documentation(self, client):
        response = client.get(f"{BASE_URL}/")

        assert response.status_code == 200
        body = response.get_json()
        assert body["name"] == "BP Checklist Display API"
        assert body["version"] == "1.1.0"
        assert body["filters"]["status"] == [
            "active", "completed", "in_progress", "inactive"
        ]
        assert "This service is strictly read-only" in body["notes"]
        assert not any(
            endpoint.startswith(("PATCH", "DELETE"))
            for endpoint in body["endpoints"]
        )


class TestAuthenticationAndReadAccess:
    """Tests for JWT and viewer/editor/admin read access."""

    @pytest.mark.parametrize(
        ("method", "url"),
        [
            ("get", SEARCH_URL),
            ("post", SEARCH_URL),
            ("get", CHECKLIST_URL),
            ("get", VERSIONS_URL),
            ("get", VERSION_URL),
            ("get", f"{BASE_URL}/filter-options"),
            ("get", EXPORT_URL),
            ("get", VERSION_EXPORT_URL),
        ],
    )
    def test_endpoint_without_token_returns_401(
        self, client, method: str, url: str
    ):
        response = getattr(client, method)(url)

        assert response.status_code == 401

    @pytest.mark.parametrize(
        "headers_fixture",
        ["viewer_headers", "editor_headers", "admin_headers"],
    )
    def test_all_roles_can_read_active_checklist(
        self, client, service, request, headers_fixture: str
    ):
        headers = request.getfixturevalue(headers_fixture)

        response = client.get(CHECKLIST_URL, headers=headers)

        assert response.status_code == 200
        service.get_checklist.assert_called_once_with("BP26008255")

    def test_viewer_can_read_filter_options(
        self, client, viewer_headers, service
    ):
        response = client.get(
            f"{BASE_URL}/filter-options",
            headers=viewer_headers,
        )

        assert response.status_code == 200
        service.get_filter_options.assert_called_once_with()


class TestSearchEndpoints:
    """Tests for GET/POST breakpoint search."""

    def test_get_search_passes_query_filters(
        self, client, viewer_headers, service
    ):
        response = client.get(
            SEARCH_URL,
            query_string={
                "breakpoint_number": "26008255",
                "status": "inactive",
                "date_from": "01.08.2026",
                "limit": "50",
            },
            headers=viewer_headers,
        )

        assert response.status_code == 200
        service.search_breakpoints.assert_called_once_with({
            "breakpoint_number": "26008255",
            "status": "inactive",
            "date_from": "01.08.2026",
            "limit": "50",
        })

    def test_post_search_passes_json_filters(
        self, client, editor_headers, service
    ):
        payload = {
            "bom_product_code": "A08-R-BOM",
            "status": "completed",
        }

        response = client.post(
            SEARCH_URL,
            headers=editor_headers,
            json=payload,
        )

        assert response.status_code == 200
        service.search_breakpoints.assert_called_once_with(payload)

    def test_post_search_accepts_empty_body(
        self, client, viewer_headers, service
    ):
        response = client.post(SEARCH_URL, headers=viewer_headers)

        assert response.status_code == 200
        service.search_breakpoints.assert_called_once_with({})

    def test_search_rejects_json_array(
        self, client, viewer_headers, service
    ):
        response = client.post(
            SEARCH_URL,
            headers=viewer_headers,
            json=[],
        )

        assert response.status_code == 400
        service.search_breakpoints.assert_not_called()


class TestChecklistReadEndpoints:
    """Tests for active, historical and version-list reads."""

    def test_get_active_checklist(
        self, client, viewer_headers, service
    ):
        response = client.get(CHECKLIST_URL, headers=viewer_headers)

        assert response.status_code == 200
        body = response.get_json()
        assert body["checklist"]["version_number"] == 2
        assert body["checklist"]["is_current"] is True
        assert "stock_data" in body
        service.get_checklist.assert_called_once_with("BP26008255")

    def test_get_missing_active_checklist_returns_404(
        self, client, viewer_headers, service
    ):
        service.get_checklist.return_value = {
            "success": False,
            "status": "not_found",
            "status_code": 404,
            "error": "No active checklist found",
        }

        response = client.get(CHECKLIST_URL, headers=viewer_headers)

        assert response.status_code == 404
        assert "status_code" not in response.get_json()

    def test_get_version_history(
        self, client, editor_headers, service
    ):
        response = client.get(VERSIONS_URL, headers=editor_headers)

        assert response.status_code == 200
        body = response.get_json()
        assert body["total_versions"] == 2
        assert body["data"][1]["is_current"] is False
        assert "stock_data" not in body
        service.get_checklist_versions.assert_called_once_with(
            "BP26008255"
        )

    def test_get_explicit_inactive_version(
        self, client, viewer_headers, service
    ):
        response = client.get(VERSION_URL, headers=viewer_headers)

        assert response.status_code == 200
        body = response.get_json()
        assert body["checklist"]["version_number"] == 1
        assert body["checklist"]["is_current"] is False
        assert "stock_data" in body
        service.get_checklist_version.assert_called_once_with(
            "BP26008255", 1
        )

    def test_missing_explicit_version_returns_404(
        self, client, viewer_headers, service
    ):
        service.get_checklist_version.return_value = {
            "success": False,
            "status": "not_found",
            "status_code": 404,
            "error": "Checklist version not found",
        }

        response = client.get(VERSION_URL, headers=viewer_headers)

        assert response.status_code == 404
        assert response.get_json()["status"] == "not_found"

    def test_zero_version_maps_service_validation_to_400(
        self,
        client,
        viewer_headers,
        service,
        checklist_display_module,
    ):
        service.get_checklist_version.side_effect = (
            checklist_display_module.ChecklistValidationError(
                "version_number must be a positive integer"
            )
        )

        response = client.get(
            f"{VERSIONS_URL}/0",
            headers=viewer_headers,
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "validation_error"

    @pytest.mark.parametrize("suffix", ["-1", "abc", "1.5"])
    def test_invalid_version_route_returns_404(
        self, client, viewer_headers, service, suffix: str
    ):
        response = client.get(
            f"{VERSIONS_URL}/{suffix}",
            headers=viewer_headers,
        )

        assert response.status_code == 404
        service.get_checklist_version.assert_not_called()


class TestExcelExportEndpoints:
    """Tests for active and historical XLSX downloads."""

    @staticmethod
    def export_result(tmp_path, filename: str) -> dict:
        """Create a temporary downloadable file and export metadata."""
        file_path = tmp_path / filename
        file_path.write_bytes(b"XLSX test content")
        return {
            "success": True,
            "file_path": str(file_path),
            "filename": filename,
            "row_count": 20,
        }

    def test_active_checklist_download(
        self,
        client,
        viewer_headers,
        service,
        tmp_path,
    ):
        service.export_checklist.return_value = self.export_result(
            tmp_path,
            "checklist_v2.xlsx",
        )

        response = client.get(EXPORT_URL, headers=viewer_headers)

        assert response.status_code == 200
        assert response.data == b"XLSX test content"
        assert response.mimetype == (
            "application/vnd.openxmlformats-officedocument."
            "spreadsheetml.sheet"
        )
        disposition = response.headers["Content-Disposition"]
        assert "attachment;" in disposition
        assert "checklist_v2.xlsx" in disposition
        service.export_checklist.assert_called_once_with("BP26008255")

    def test_explicit_inactive_version_download(
        self,
        client,
        editor_headers,
        service,
        tmp_path,
    ):
        service.export_checklist_version.return_value = self.export_result(
            tmp_path,
            "checklist_v1_completed.xlsx",
        )

        response = client.get(
            VERSION_EXPORT_URL,
            headers=editor_headers,
        )

        assert response.status_code == 200
        assert response.data == b"XLSX test content"
        assert response.mimetype == (
            "application/vnd.openxmlformats-officedocument."
            "spreadsheetml.sheet"
        )
        disposition = response.headers["Content-Disposition"]
        assert "attachment;" in disposition
        assert "checklist_v1_completed.xlsx" in disposition
        service.export_checklist_version.assert_called_once_with(
            "BP26008255",
            1,
        )

    def test_missing_export_version_returns_404(
        self,
        client,
        viewer_headers,
        service,
    ):
        service.export_checklist_version.return_value = {
            "success": False,
            "status": "not_found",
            "status_code": 404,
            "error": "Checklist version not found",
        }

        response = client.get(
            VERSION_EXPORT_URL,
            headers=viewer_headers,
        )

        assert response.status_code == 404
        assert response.is_json
        assert response.get_json()["status"] == "not_found"
        assert "status_code" not in response.get_json()


class TestReadOnlyRoutes:
    """Ensure display exposes no checklist mutation methods."""

    @pytest.mark.parametrize("method", ["post", "patch", "put", "delete"])
    def test_checklist_write_method_is_not_allowed(
        self, client, admin_headers, service, method: str
    ):
        response = getattr(client, method)(
            CHECKLIST_URL,
            headers=admin_headers,
            json={},
        )

        assert response.status_code == 405
        service.get_checklist.assert_not_called()
        service.get_checklist_version.assert_not_called()

    @pytest.mark.parametrize("method", ["post", "patch", "put", "delete"])
    def test_version_write_method_is_not_allowed(
        self, client, admin_headers, method: str
    ):
        response = getattr(client, method)(
            VERSION_URL,
            headers=admin_headers,
            json={},
        )

        assert response.status_code == 405


class TestErrorMapping:
    """Tests for consistent display error responses."""

    def test_service_error_without_status_code_defaults_to_500(
        self, client, viewer_headers, service
    ):
        service.get_checklist.return_value = {
            "success": False,
            "status": "database_error",
            "error": "Database error",
        }

        response = client.get(CHECKLIST_URL, headers=viewer_headers)

        assert response.status_code == 500
        assert response.get_json()["success"] is False

    def test_unexpected_service_exception_returns_500(
        self, client, viewer_headers, service
    ):
        service.get_checklist.side_effect = RuntimeError(
            "sensitive detail"
        )

        response = client.get(CHECKLIST_URL, headers=viewer_headers)

        assert response.status_code == 500
        body = response.get_json()
        assert body["status"] == "internal_error"
        assert body["error"] == "Internal server error"
        assert "sensitive detail" not in body["error"]

    def test_value_error_returns_400(
        self, client, viewer_headers, service
    ):
        service.search_breakpoints.side_effect = ValueError(
            "Invalid value"
        )

        response = client.get(SEARCH_URL, headers=viewer_headers)

        assert response.status_code == 400
        assert response.get_json()["status"] == "bad_request"
