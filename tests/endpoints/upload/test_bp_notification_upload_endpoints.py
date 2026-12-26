# pylint: disable=too-many-public-methods
"""
Flask endpoint tests for Breakpoint Notification Upload API.

Tests real routing, JWT authentication and RBAC while replacing service calls
and database health checks with mocks. No PostgreSQL or Docker is required.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, pytest 9.0+
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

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


BASE_URL = "/api/bp/notification"
SEARCH_URL = f"{BASE_URL}/breakpoints/search"
CREATE_URL = (
    f"{BASE_URL}/breakpoints/BP26000001/notification"
)
COMPLETE_URL = f"{CREATE_URL}/complete"
FILTER_OPTIONS_URL = f"{BASE_URL}/filter-options"
HEALTH_URL = f"{BASE_URL}/health"


@pytest.fixture(scope="module")
def notification_module():
    """Return the API module with Flask testing mode enabled."""
    from endpoints.upload import bp_notification_upload_api as module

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
        "get_notification_api",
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


def successful_notification() -> dict[str, Any]:
    """Return a minimal successful notification result."""
    return {
        "success": True,
        "breakpoint_number": "BP26000001",
        "notification": {
            "version_number": 1,
            "notification_status": "in_progress",
        },
    }


class TestPublicEndpoints:
    """Tests for health and API documentation."""

    def test_health_connected(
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

        response = client.get(HEALTH_URL)

        assert response.status_code == 200
        body = response.get_json()
        assert body["status"] == "healthy"
        assert body["service"] == "BP Notification Upload API"
        assert body["version"] == "1.0.0"
        assert body["database_status"] == "connected"
        assert body["features"]["airflow_dag_used"] is False

    def test_health_disconnected(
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

        response = client.get(HEALTH_URL)

        assert response.status_code == 200
        body = response.get_json()
        assert body["status"] == "degraded"
        assert body["database_status"] == "disconnected"

    def test_documentation(self, client):
        response = client.get(f"{BASE_URL}/")

        assert response.status_code == 200
        body = response.get_json()
        assert body["name"] == "BP Notification Upload API"
        assert body["version"] == "1.0.0"
        assert body["filters"]["limit"] == "1..500, default 100"
        assert body["complete_payload"] == {
            "expected_version": 1,
            "confirm_complete": True,
        }
        endpoints = body["endpoints"]
        assert f"GET/POST {SEARCH_URL}" in endpoints
        assert (
            f"POST {BASE_URL}/breakpoints/{{bp}}/notification"
            in endpoints
        )
        assert (
            f"POST {BASE_URL}/breakpoints/{{bp}}/notification/complete"
            in endpoints
        )
        assert f"GET {HEALTH_URL}" in endpoints


class TestAuthentication:
    """Tests for JWT protection and role-based write access."""

    @pytest.mark.parametrize(
        ("method", "url"),
        [
            ("get", SEARCH_URL),
            ("post", SEARCH_URL),
            ("post", CREATE_URL),
            ("post", COMPLETE_URL),
            ("get", FILTER_OPTIONS_URL),
        ],
    )
    def test_protected_endpoints_require_jwt(
        self,
        client,
        method: str,
        url: str,
    ):
        response = getattr(client, method)(url)

        assert response.status_code == 401

    @pytest.mark.parametrize(
        "headers_fixture",
        ["viewer_headers", "editor_headers", "admin_headers"],
    )
    def test_all_roles_can_search(
        self,
        client,
        api_service: Mock,
        request,
        headers_fixture: str,
    ):
        api_service.search_breakpoints.return_value = {
            "success": True,
            "data": [],
        }

        response = client.get(
            SEARCH_URL,
            headers=request.getfixturevalue(headers_fixture),
        )

        assert response.status_code == 200
        assert response.get_json()["success"] is True

    @pytest.mark.parametrize(
        "headers_fixture",
        ["viewer_headers", "editor_headers", "admin_headers"],
    )
    def test_all_roles_can_get_filter_options(
        self,
        client,
        api_service: Mock,
        request,
        headers_fixture: str,
    ):
        api_service.get_filter_options.return_value = {
            "success": True,
            "data": {},
        }

        response = client.get(
            FILTER_OPTIONS_URL,
            headers=request.getfixturevalue(headers_fixture),
        )

        assert response.status_code == 200
        assert response.get_json()["success"] is True

    @pytest.mark.parametrize("url", [CREATE_URL, COMPLETE_URL])
    def test_viewer_cannot_write(
        self,
        client,
        viewer_headers,
        url: str,
    ):
        response = client.post(
            url,
            json={},
            headers=viewer_headers,
        )

        assert response.status_code == 403


class TestSearchEndpoint:
    """Tests for GET/POST filters and error serialization."""

    def test_get_filters_are_passed_to_service(
        self,
        client,
        api_service: Mock,
        viewer_headers,
    ):
        api_service.search_breakpoints.return_value = {
            "success": True,
            "data": [],
        }

        response = client.get(
            f"{SEARCH_URL}?breakpoint_number=BP26000001&limit=25",
            headers=viewer_headers,
        )

        assert response.status_code == 200
        api_service.search_breakpoints.assert_called_once_with({
            "breakpoint_number": "BP26000001",
            "limit": "25",
        })

    def test_post_filters_are_passed_to_service(
        self,
        client,
        api_service: Mock,
        viewer_headers,
    ):
        api_service.search_breakpoints.return_value = {
            "success": True,
            "data": [],
        }
        filters = {
            "breakpoint_number": "BP26000001",
            "limit": 25,
            "offset": 50,
        }

        response = client.post(
            SEARCH_URL,
            json=filters,
            headers=viewer_headers,
        )

        assert response.status_code == 200
        api_service.search_breakpoints.assert_called_once_with(filters)

    def test_empty_post_body_uses_empty_filters(
        self,
        client,
        api_service: Mock,
        viewer_headers,
    ):
        api_service.search_breakpoints.return_value = {
            "success": True,
            "data": [],
        }

        response = client.post(
            SEARCH_URL,
            headers=viewer_headers,
        )

        assert response.status_code == 200
        api_service.search_breakpoints.assert_called_once_with({})

    def test_non_object_json_is_rejected(
        self,
        client,
        viewer_headers,
    ):
        response = client.post(
            SEARCH_URL,
            json=[],
            headers=viewer_headers,
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "validation_error"

    def test_validation_error_preserves_status_and_details(
        self,
        client,
        api_service: Mock,
        viewer_headers,
    ):
        api_service.search_breakpoints.side_effect = (
            NotificationValidationError(
                "Breakpoint not found",
                details={"breakpoint_number": "BP26000001"},
                status="not_found",
                status_code=404,
            )
        )

        response = client.get(SEARCH_URL, headers=viewer_headers)

        assert response.status_code == 404
        body = response.get_json()
        assert body["status"] == "not_found"
        assert body["details"]["breakpoint_number"] == "BP26000001"

    def test_database_error_returns_500(
        self,
        client,
        api_service: Mock,
        viewer_headers,
    ):
        api_service.search_breakpoints.side_effect = SQLAlchemyError(
            "database failure"
        )

        response = client.get(SEARCH_URL, headers=viewer_headers)

        assert response.status_code == 500
        assert response.get_json()["status"] == "database_error"

    def test_unexpected_error_returns_500(
        self,
        client,
        api_service: Mock,
        viewer_headers,
    ):
        api_service.search_breakpoints.side_effect = RuntimeError(
            "unexpected failure"
        )

        response = client.get(SEARCH_URL, headers=viewer_headers)

        assert response.status_code == 500
        assert response.get_json()["status"] == "internal_error"


class TestCreateEndpoint:
    """Tests for creation status codes and payload forwarding."""

    @pytest.mark.parametrize(
        "headers_fixture,expected_user",
        [
            ("editor_headers", "USR_EDITOR"),
            ("admin_headers", "USR_ADMIN"),
        ],
    )
    def test_create_success(
        self,
        client,
        api_service: Mock,
        request,
        headers_fixture: str,
        expected_user: str,
    ):
        api_service.create_notification.return_value = (
            successful_notification()
        )
        payload = {"batch_fact": "RAM2466"}

        response = client.post(
            CREATE_URL,
            json=payload,
            headers=request.getfixturevalue(headers_fixture),
        )

        assert response.status_code == 201
        assert response.get_json()["success"] is True
        api_service.create_notification.assert_called_once_with(
            "BP26000001",
            payload,
            expected_user,
        )

    def test_create_conflict_preserves_http_status(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.create_notification.return_value = {
            "success": False,
            "status": "conflict",
            "error": "Notification already exists",
            "status_code": 409,
        }

        response = client.post(
            CREATE_URL,
            json={},
            headers=editor_headers,
        )

        assert response.status_code == 409
        assert response.get_json()["status"] == "conflict"

    def test_create_rejects_non_object_json(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        response = client.post(
            CREATE_URL,
            json=[],
            headers=editor_headers,
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "validation_error"
        api_service.create_notification.assert_not_called()

    def test_create_rejects_malformed_json(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        response = client.post(
            CREATE_URL,
            data="{",
            content_type="application/json",
            headers=editor_headers,
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "validation_error"
        api_service.create_notification.assert_not_called()


class TestCompleteEndpoint:
    """Tests for completion payload forwarding and error responses."""

    def test_complete_success(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        result = successful_notification()
        result["message"] = "Notification completed"
        result["notification"]["notification_status"] = "completed"
        api_service.complete_notification.return_value = result
        payload = {"expected_version": 1, "confirm_complete": True}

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

    def test_complete_version_conflict(
        self,
        client,
        api_service: Mock,
        editor_headers,
    ):
        api_service.complete_notification.return_value = {
            "success": False,
            "status": "version_conflict",
            "error": "Notification version has changed",
            "details": {
                "expected_version": 2,
                "actual_version": 1,
            },
            "status_code": 409,
        }

        response = client.post(
            COMPLETE_URL,
            json={"expected_version": 2, "confirm_complete": True},
            headers=editor_headers,
        )

        assert response.status_code == 409
        assert response.get_json()["details"]["actual_version"] == 1
