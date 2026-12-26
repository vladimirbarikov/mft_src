# pylint: disable=too-many-public-methods
"""
Flask endpoint tests for Breakpoint Notification Modify API.

Tests real routing, JWT authentication, RBAC and multipart uploads while
replacing service calls, database health checks and ClamAV with mocks.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, pytest 9.0+
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

from io import BytesIO
from typing import Any
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from endpoints.auth import (
    ADMIN_ROLE,
    EDITOR_ROLE,
    VIEWER_ROLE,
    generate_token,
)
from endpoints.base_bp_notification import NotificationValidationError


BASE_URL = "/api/bp/notification/modify"
MODIFY_URL = f"{BASE_URL}/breakpoints/BP26000001/notification"
COMPLETE_URL = f"{MODIFY_URL}/complete"
DOCUMENT_URL = f"{MODIFY_URL}/documents/approved_file"
HEALTH_URL = f"{BASE_URL}/health"


@pytest.fixture(scope="module")
def notification_module():
    """Return the API module with Flask testing mode enabled."""
    from endpoints.modify import bp_notification_modify_api as module

    module.app.config["TESTING"] = True
    return module


@pytest.fixture
def client(notification_module):
    """Return a fresh client and reset rate-limit storage."""
    notification_module.limiter.reset()
    return notification_module.app.test_client()


@pytest.fixture
def api_service(notification_module, monkeypatch) -> Mock:
    """Replace the service factory and return its service mock."""
    service = Mock()
    monkeypatch.setattr(
        notification_module,
        "get_notification_modify_api",
        Mock(return_value=service),
    )
    return service


@pytest.fixture
def viewer_headers() -> dict[str, str]:
    """Return viewer JWT headers."""
    token = generate_token(
        "viewer",
        "viewer@example.com",
        [VIEWER_ROLE],
        user_id="USR_VIEWER",
    )
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def editor_headers() -> dict[str, str]:
    """Return editor JWT headers."""
    token = generate_token(
        "editor",
        "editor@example.com",
        [EDITOR_ROLE],
        user_id="USR_EDITOR",
    )
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def admin_headers() -> dict[str, str]:
    """Return admin JWT headers."""
    token = generate_token(
        "admin",
        "admin@example.com",
        [ADMIN_ROLE],
        user_id="USR_ADMIN",
    )
    return {"Authorization": f"Bearer {token}"}


def successful_modification(no_op: bool = False) -> dict[str, Any]:
    """Return a successful modification service result."""
    return {
        "success": True,
        "created": not no_op,
        "no_op": no_op,
        "breakpoint_number": "BP26000001",
        "notification": {
            "version_number": 1 if no_op else 2,
            "notification_status": "in_progress",
        },
    }


class TestPublicEndpoints:
    """Tests for API documentation and dependency health."""

    def test_documentation(self, client):
        response = client.get(f"{BASE_URL}/")

        assert response.status_code == 200
        body = response.get_json()
        assert body["name"] == "BP Notification Modify API"
        assert body["version"] == "1.0.0"
        assert body["document_upload"]["antivirus_required"] is True
        assert body["document_upload"]["maximum_size"] == "5 MB"
        endpoints = body["endpoints"]
        assert (
            f"PATCH {BASE_URL}/breakpoints/{{bp}}/notification"
            in endpoints
        )
        assert (
            f"POST {BASE_URL}/breakpoints/{{bp}}/notification/complete"
            in endpoints
        )
        assert (
            f"POST {BASE_URL}/breakpoints/{{bp}}/notification/"
            "documents/{field}" in endpoints
        )
        assert f"GET {HEALTH_URL}" in endpoints

    def test_health_all_dependencies_available(
        self,
        client,
        notification_module,
        monkeypatch,
    ):
        monkeypatch.setattr(notification_module, "get_engine", Mock)
        monkeypatch.setattr(
            notification_module,
            "check_connection",
            lambda _engine: True,
        )
        scanner = Mock()
        scanner.is_available.return_value = True
        monkeypatch.setattr(notification_module, "clamav_scanner", scanner)

        response = client.get(HEALTH_URL)

        assert response.status_code == 200
        body = response.get_json()
        assert body["status"] == "healthy"
        assert body["service"] == "BP Notification Modify API"
        assert body["version"] == "1.0.0"
        assert body["database_status"] == "connected"
        assert body["antivirus_available"] is True
        assert body["features"]["mandatory_antivirus_scan"] is True

    def test_health_database_disconnected(
        self,
        client,
        notification_module,
        monkeypatch,
    ):
        monkeypatch.setattr(notification_module, "get_engine", Mock)
        monkeypatch.setattr(
            notification_module,
            "check_connection",
            lambda _engine: False,
        )
        scanner = Mock()
        scanner.is_available.return_value = True
        monkeypatch.setattr(notification_module, "clamav_scanner", scanner)

        response = client.get(HEALTH_URL)

        assert response.status_code == 200
        assert response.get_json()["status"] == "degraded"
        assert response.get_json()["database_status"] == "disconnected"

    def test_health_antivirus_unavailable(
        self,
        client,
        notification_module,
        monkeypatch,
    ):
        monkeypatch.setattr(notification_module, "get_engine", Mock)
        monkeypatch.setattr(
            notification_module,
            "check_connection",
            lambda _engine: True,
        )
        scanner = Mock()
        scanner.is_available.return_value = False
        monkeypatch.setattr(notification_module, "clamav_scanner", scanner)

        response = client.get(HEALTH_URL)

        assert response.status_code == 200
        assert response.get_json()["status"] == "degraded"
        assert response.get_json()["antivirus_available"] is False


class TestAuthentication:
    """Tests for JWT protection and editor/admin write access."""

    @pytest.mark.parametrize(
        ("method", "url"),
        [
            ("patch", MODIFY_URL),
            ("post", COMPLETE_URL),
            ("post", DOCUMENT_URL),
        ],
    )
    def test_write_endpoints_require_jwt(
        self,
        client,
        method: str,
        url: str,
    ):
        response = getattr(client, method)(url)

        assert response.status_code == 401

    @pytest.mark.parametrize(
        ("method", "url"),
        [
            ("patch", MODIFY_URL),
            ("post", COMPLETE_URL),
            ("post", DOCUMENT_URL),
        ],
    )
    def test_viewer_cannot_write(
        self,
        client,
        viewer_headers,
        method: str,
        url: str,
    ):
        response = getattr(client, method)(
            url,
            json={},
            headers=viewer_headers,
        )

        assert response.status_code == 403


class TestModifyEndpoint:
    """Tests for versioned modification and error serialization."""

    def test_editor_modification_success(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.modify_notification.return_value = (
            successful_modification()
        )
        payload = {"expected_version": 1, "batch_fact": "RAM2466"}

        response = client.patch(
            MODIFY_URL,
            json=payload,
            headers=editor_headers,
        )

        assert response.status_code == 201
        assert response.get_json()["created"] is True
        api_service.modify_notification.assert_called_once_with(
            "BP26000001",
            payload,
            "USR_EDITOR",
            False,
        )

    def test_admin_modification_passes_admin_flag(
        self,
        client,
        api_service: Mock,
        admin_headers,
    ):
        api_service.modify_notification.return_value = (
            successful_modification()
        )
        payload = {
            "expected_version": 1,
            "batch_fact": "RAM2466",
            "superseded_reason": "Correction",
        }

        response = client.patch(
            MODIFY_URL,
            json=payload,
            headers=admin_headers,
        )

        assert response.status_code == 201
        api_service.modify_notification.assert_called_once_with(
            "BP26000001",
            payload,
            "USR_ADMIN",
            True,
        )

    def test_no_op_returns_200(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.modify_notification.return_value = (
            successful_modification(no_op=True)
        )

        response = client.patch(
            MODIFY_URL,
            json={"expected_version": 1},
            headers=editor_headers,
        )

        assert response.status_code == 200
        assert response.get_json()["no_op"] is True

    def test_version_conflict_preserves_http_status(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.modify_notification.return_value = {
            "success": False,
            "status": "version_conflict",
            "error": "Notification version has changed",
            "status_code": 409,
        }

        response = client.patch(
            MODIFY_URL,
            json={"expected_version": 2},
            headers=editor_headers,
        )

        assert response.status_code == 409
        assert response.get_json()["status"] == "version_conflict"

    def test_non_object_json_is_rejected(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        response = client.patch(
            MODIFY_URL,
            json=[],
            headers=editor_headers,
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "validation_error"
        api_service.modify_notification.assert_not_called()

    def test_validation_error_preserves_custom_status(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.modify_notification.side_effect = (
            NotificationValidationError(
                "Notification not found",
                status="not_found",
                status_code=404,
            )
        )

        response = client.patch(
            MODIFY_URL,
            json={"expected_version": 1},
            headers=editor_headers,
        )

        assert response.status_code == 404
        assert response.get_json()["status"] == "not_found"

    def test_database_error_returns_500(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.modify_notification.side_effect = SQLAlchemyError(
            "database failure"
        )

        response = client.patch(
            MODIFY_URL,
            json={"expected_version": 1},
            headers=editor_headers,
        )

        assert response.status_code == 500
        assert response.get_json()["status"] == "database_error"


class TestCompleteEndpoint:
    """Tests for confirmed completion."""

    def test_complete_success(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.complete_notification.return_value = {
            "success": True,
            "message": "Notification completed",
        }
        payload = {"expected_version": 2, "confirm_complete": True}

        response = client.post(
            COMPLETE_URL,
            json=payload,
            headers=editor_headers,
        )

        assert response.status_code == 200
        assert response.get_json()["message"] == "Notification completed"
        api_service.complete_notification.assert_called_once_with(
            "BP26000001",
            payload,
            "USR_EDITOR",
        )

    def test_complete_empty_body_is_forwarded_as_empty_object(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.complete_notification.return_value = {
            "success": True,
        }

        response = client.post(
            COMPLETE_URL,
            headers=editor_headers,
        )

        assert response.status_code == 200
        api_service.complete_notification.assert_called_once_with(
            "BP26000001",
            {},
            "USR_EDITOR",
        )


class TestDocumentEndpoint:
    """Tests for multipart document upload and validation statuses."""

    def test_document_upload_success(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.upload_document.return_value = {
            "success": True,
            "message": "Document uploaded",
            "version_number": 1,
            "replaced": False,
        }
        content = b"%PDF-1.4\nTest document"

        response = client.post(
            DOCUMENT_URL,
            data={
                "expected_version": "1",
                "file": (BytesIO(content), "approved.pdf"),
            },
            content_type="multipart/form-data",
            headers=editor_headers,
        )

        assert response.status_code == 200
        assert response.get_json()["message"] == "Document uploaded"
        api_service.upload_document.assert_called_once_with(
            "BP26000001",
            "approved_file",
            "1",
            "approved.pdf",
            content,
            "USR_EDITOR",
        )

    def test_document_file_is_required(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        response = client.post(
            DOCUMENT_URL,
            data={"expected_version": "1"},
            content_type="multipart/form-data",
            headers=editor_headers,
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "validation_error"
        api_service.upload_document.assert_not_called()

    @pytest.mark.parametrize(
        "status,status_code",
        [
            ("antivirus_unavailable", 503),
            ("file_too_large", 413),
            ("virus_detected", 400),
        ],
    )
    def test_document_validation_statuses(
        self,
        client,
        api_service: Mock,
        editor_headers,
        status: str,
        status_code: int,
    ):
        api_service.upload_document.side_effect = (
            NotificationValidationError(
                "Document rejected",
                status=status,
                status_code=status_code,
            )
        )

        response = client.post(
            DOCUMENT_URL,
            data={
                "expected_version": "1",
                "file": (BytesIO(b"%PDF-1.4"), "approved.pdf"),
            },
            content_type="multipart/form-data",
            headers=editor_headers,
        )

        assert response.status_code == status_code
        assert response.get_json()["status"] == status
