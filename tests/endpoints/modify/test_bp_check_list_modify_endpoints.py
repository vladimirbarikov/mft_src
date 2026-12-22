# pylint: disable=missing-function-docstring,redefined-outer-name
# pylint: disable=import-outside-toplevel,unnecessary-lambda
"""
Flask endpoint tests for the Breakpoint Checklist Modify API.

Tests exercise real routing, JWT/RBAC, optimistic concurrency payloads,
administrator correction, no-op status mapping and confirmed completion.
The database-backed service is replaced by a Mock.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, pytest 9.0+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-22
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
def checklist_modify_module():
    """Return the imported modify module containing the Flask app."""
    import endpoints.modify.bp_check_list_modify_api as module

    module.app.config["TESTING"] = True
    return module


@pytest.fixture
def client(checklist_modify_module):
    """Return a fresh client and reset rate-limit storage."""
    checklist_modify_module.limiter.reset()
    return checklist_modify_module.app.test_client()


@pytest.fixture
def service(checklist_modify_module, monkeypatch):
    """Replace the database-backed modify service with a fresh Mock."""
    mock_service = Mock()
    mock_service.modify_checklist.return_value = {
        "success": True,
        "created": True,
        "no_op": False,
        "message": "Checklist version 2 created",
        "breakpoint_number": "BP26008255",
        "checklist": {
            "checklist_id": "CHK_2",
            "version_number": 2,
            "is_current": True,
            "checklist_status": "in_progress",
        },
        "stock_data": {"stock_1001": []},
    }
    mock_service.complete_checklist.return_value = {
        "success": True,
        "message": "Checklist completed",
        "breakpoint_number": "BP26008255",
        "checklist": {
            "checklist_id": "CHK_2",
            "version_number": 2,
            "is_current": True,
            "checklist_status": "completed",
        },
        "stock_data": {"stock_1001": []},
    }
    monkeypatch.setattr(
        checklist_modify_module,
        "get_checklist_modify_api",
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


BASE_URL = "/api/bp/checklist/modify"
CHECKLIST_URL = (
    f"{BASE_URL}/breakpoints/BP26008255/checklist"
)
COMPLETE_URL = f"{CHECKLIST_URL}/complete"


class TestPublicEndpoints:
    """Tests for health and documentation."""

    def test_health_connected(
        self, client, checklist_modify_module, monkeypatch
    ):
        monkeypatch.setattr(
            checklist_modify_module, "get_engine", lambda: Mock()
        )
        monkeypatch.setattr(
            checklist_modify_module,
            "check_connection",
            lambda _: True,
        )

        response = client.get(f"{BASE_URL}/health")

        assert response.status_code == 200
        body = response.get_json()
        assert body["status"] == "healthy"
        assert body["service"] == "BP Checklist Modify API"
        assert body["version"] == "1.0.0"
        assert body["database_status"] == "connected"
        assert body["features"]["no_op_detection"] is True
        assert body["features"]["admin_completed_correction"] is True

    def test_health_disconnected(
        self, client, checklist_modify_module, monkeypatch
    ):
        monkeypatch.setattr(
            checklist_modify_module, "get_engine", lambda: Mock()
        )
        monkeypatch.setattr(
            checklist_modify_module,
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
        assert body["name"] == "BP Checklist Modify API"
        assert body["version"] == "1.0.0"
        assert body["modify_payload"]["expected_version"] == 1
        assert body["complete_payload"]["confirm_complete"] is True
        assert "Reopen is not supported" in body["notes"]
        assert not any(
            endpoint.startswith("GET")
            and "/checklist" in endpoint
            and "/health" not in endpoint
            for endpoint in body["endpoints"]
        )


class TestAuthenticationAndRoles:
    """Tests for JWT and editor/admin write requirements."""

    @pytest.mark.parametrize(
        ("method", "url"),
        [
            ("patch", CHECKLIST_URL),
            ("post", COMPLETE_URL),
        ],
    )
    def test_write_without_token_returns_401(
        self, client, method: str, url: str
    ):
        response = getattr(client, method)(url, json={})

        assert response.status_code == 401

    @pytest.mark.parametrize(
        ("method", "url"),
        [
            ("patch", CHECKLIST_URL),
            ("post", COMPLETE_URL),
        ],
    )
    def test_viewer_cannot_write(
        self,
        client,
        viewer_headers,
        service,
        method: str,
        url: str,
    ):
        response = getattr(client, method)(
            url,
            headers=viewer_headers,
            json={},
        )

        assert response.status_code == 403
        service.modify_checklist.assert_not_called()
        service.complete_checklist.assert_not_called()


class TestModifyEndpoint:
    """Tests for active checklist replacement versions."""

    def test_editor_modification_returns_201_and_admin_false(
        self, client, editor_headers, service
    ):
        payload = {
            "expected_version": 1,
            "answers": {"staff_change_wl": "Updated"},
        }

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json=payload,
        )

        assert response.status_code == 201
        body = response.get_json()
        assert body["created"] is True
        assert body["no_op"] is False
        assert body["checklist"]["version_number"] == 2
        assert "status_code" not in body
        service.modify_checklist.assert_called_once_with(
            "BP26008255",
            payload,
            "USR_EDITOR",
            False,
        )

    def test_admin_modification_passes_admin_true(
        self, client, admin_headers, service
    ):
        payload = {
            "expected_version": 1,
            "answers": {"staff_change_wl": "Corrected"},
            "superseded_reason": "Administrative correction",
        }

        response = client.patch(
            CHECKLIST_URL,
            headers=admin_headers,
            json=payload,
        )

        assert response.status_code == 201
        service.modify_checklist.assert_called_once_with(
            "BP26008255",
            payload,
            "USR_ADMIN",
            True,
        )

    def test_no_op_returns_200_without_created_status(
        self, client, editor_headers, service
    ):
        service.modify_checklist.return_value = {
            "success": True,
            "created": False,
            "no_op": True,
            "message": "No checklist changes detected",
            "checklist": {
                "version_number": 1,
                "is_current": True,
            },
            "stock_data": {},
        }

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={"expected_version": 1},
        )

        assert response.status_code == 200
        assert response.get_json()["no_op"] is True
        assert "status_code" not in response.get_json()

    def test_version_conflict_returns_409(
        self, client, editor_headers, service
    ):
        service.modify_checklist.return_value = {
            "success": False,
            "status": "version_conflict",
            "status_code": 409,
            "error": "Checklist version has changed",
            "details": {
                "expected_version": 1,
                "actual_version": 2,
            },
        }

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={"expected_version": 1},
        )

        assert response.status_code == 409
        assert response.get_json()["details"]["actual_version"] == 2

    def test_editor_completed_correction_returns_409(
        self, client, editor_headers, service
    ):
        service.modify_checklist.return_value = {
            "success": False,
            "status": "checklist_completed",
            "status_code": 409,
            "error": (
                "Only an administrator can correct a completed checklist"
            ),
        }

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={
                "expected_version": 1,
                "answers": {"staff_change_wl": "Correction"},
            },
        )

        assert response.status_code == 409
        assert response.get_json()["status"] == "checklist_completed"

    def test_admin_reason_required_returns_400(
        self, client, admin_headers, service
    ):
        service.modify_checklist.return_value = {
            "success": False,
            "status": "superseded_reason_required",
            "status_code": 400,
            "error": (
                "Administrative correction requires superseded_reason"
            ),
        }

        response = client.patch(
            CHECKLIST_URL,
            headers=admin_headers,
            json={
                "expected_version": 1,
                "answers": {"staff_change_wl": "Correction"},
            },
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == (
            "superseded_reason_required"
        )

    def test_modify_requires_json_body(
        self, client, editor_headers, service
    ):
        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
        )

        assert response.status_code == 400
        assert "JSON object body is required" in (
            response.get_json()["error"]
        )
        service.modify_checklist.assert_not_called()

    def test_modify_rejects_json_array(
        self, client, editor_headers, service
    ):
        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json=[],
        )

        assert response.status_code == 400
        service.modify_checklist.assert_not_called()

    def test_modify_validation_error_returns_details(
        self,
        client,
        editor_headers,
        service,
        checklist_modify_module,
    ):
        service.modify_checklist.side_effect = (
            checklist_modify_module.ChecklistValidationError(
                "expected_version is required"
            )
        )

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={},
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "validation_error"
        assert response.get_json()["error"] == (
            "expected_version is required"
        )


class TestCompleteEndpoint:
    """Tests for confirmed active-version completion."""

    @pytest.mark.parametrize(
        ("headers_fixture", "expected_user"),
        [
            ("editor_headers", "USR_EDITOR"),
            ("admin_headers", "USR_ADMIN"),
        ],
    )
    def test_complete_passes_payload_and_user(
        self,
        client,
        service,
        request,
        headers_fixture: str,
        expected_user: str,
    ):
        headers = request.getfixturevalue(headers_fixture)
        payload = {
            "expected_version": 2,
            "confirm_complete": True,
        }

        response = client.post(
            COMPLETE_URL,
            headers=headers,
            json=payload,
        )

        assert response.status_code == 200
        assert response.get_json()["checklist"]["checklist_status"] == (
            "completed"
        )
        service.complete_checklist.assert_called_once_with(
            "BP26008255",
            payload,
            expected_user,
        )

    def test_complete_without_body_passes_empty_payload(
        self, client, editor_headers, service
    ):
        response = client.post(
            COMPLETE_URL,
            headers=editor_headers,
        )

        assert response.status_code == 200
        service.complete_checklist.assert_called_once_with(
            "BP26008255", {}, "USR_EDITOR"
        )

    def test_missing_expected_version_returns_400(
        self,
        client,
        editor_headers,
        service,
        checklist_modify_module,
    ):
        service.complete_checklist.side_effect = (
            checklist_modify_module.ChecklistValidationError(
                "expected_version is required"
            )
        )

        response = client.post(
            COMPLETE_URL,
            headers=editor_headers,
            json={"confirm_complete": True},
        )

        assert response.status_code == 400
        assert response.get_json()["error"] == (
            "expected_version is required"
        )

    def test_confirmation_required_returns_409(
        self, client, editor_headers, service
    ):
        service.complete_checklist.return_value = {
            "success": False,
            "status": "confirmation_required",
            "status_code": 409,
            "error": (
                "Checklist completion requires explicit confirmation"
            ),
            "details": {
                "confirm_complete": True,
                "version_number": 2,
            },
        }

        response = client.post(
            COMPLETE_URL,
            headers=editor_headers,
            json={"expected_version": 2},
        )

        assert response.status_code == 409
        assert response.get_json()["details"]["confirm_complete"] is True

    def test_completion_validation_failure_returns_400(
        self, client, editor_headers, service
    ):
        service.complete_checklist.return_value = {
            "success": False,
            "status": "completion_validation_error",
            "status_code": 400,
            "error": "Checklist cannot be completed",
            "details": ["station_changed is required"],
        }

        response = client.post(
            COMPLETE_URL,
            headers=editor_headers,
            json={
                "expected_version": 2,
                "confirm_complete": True,
            },
        )

        assert response.status_code == 400
        assert response.get_json()["details"] == [
            "station_changed is required"
        ]

    def test_completed_idempotency_returns_200(
        self, client, admin_headers, service
    ):
        service.complete_checklist.return_value = {
            "success": True,
            "message": "Checklist is already completed",
            "checklist": {
                "version_number": 2,
                "checklist_status": "completed",
            },
            "stock_data": {},
        }

        response = client.post(
            COMPLETE_URL,
            headers=admin_headers,
            json={
                "expected_version": 2,
                "confirm_complete": True,
            },
        )

        assert response.status_code == 200
        assert response.get_json()["message"] == (
            "Checklist is already completed"
        )


class TestAbsentRoutes:
    """Ensure modify does not expose display, upload or reopen routes."""

    @pytest.mark.parametrize("method", ["get", "post", "put", "delete"])
    def test_checklist_route_supports_only_patch(
        self, client, admin_headers, service, method: str
    ):
        response = getattr(client, method)(
            CHECKLIST_URL,
            headers=admin_headers,
            json={},
        )

        assert response.status_code == 405
        service.modify_checklist.assert_not_called()
        service.complete_checklist.assert_not_called()

    def test_reopen_route_is_absent(
        self, client, admin_headers, service
    ):
        response = client.post(
            f"{CHECKLIST_URL}/reopen",
            headers=admin_headers,
        )

        assert response.status_code == 404
        service.modify_checklist.assert_not_called()
        service.complete_checklist.assert_not_called()


class TestErrorMapping:
    """Tests for consistent service and unexpected-error responses."""

    def test_service_error_without_status_code_defaults_to_500(
        self, client, editor_headers, service
    ):
        service.modify_checklist.return_value = {
            "success": False,
            "status": "database_error",
            "error": "Database error",
        }

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={"expected_version": 1},
        )

        assert response.status_code == 500
        assert response.get_json()["success"] is False

    def test_unexpected_service_exception_returns_500(
        self, client, editor_headers, service
    ):
        service.modify_checklist.side_effect = RuntimeError(
            "sensitive detail"
        )

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={"expected_version": 1},
        )

        assert response.status_code == 500
        body = response.get_json()
        assert body["status"] == "internal_error"
        assert body["error"] == "Internal server error"
        assert "sensitive detail" not in body["error"]

    def test_value_error_returns_400(
        self, client, editor_headers, service
    ):
        service.modify_checklist.side_effect = ValueError(
            "Invalid value"
        )

        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={"expected_version": 1},
        )

        assert response.status_code == 400
        assert response.get_json()["status"] == "bad_request"
