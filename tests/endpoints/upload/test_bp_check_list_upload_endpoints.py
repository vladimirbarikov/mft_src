# pylint: disable=too-many-lines
# pylint: disable=missing-function-docstring,redefined-outer-name
# pylint: disable=import-outside-toplevel,unnecessary-lambda
"""
Flask endpoint tests for the Breakpoint Checklist Upload API.

Tests exercise real routing, JWT authentication, RBAC, JSON parsing, response
serialization, HTTP status mapping and removal of legacy checklist routes.
The database-backed service is replaced by a Mock, so no PostgreSQL or Docker
service is contacted.

Version: 2.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, pytest 9.0+
Maintainer: PLD Engineering Center
Created: 2026-12-19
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


@pytest.fixture(scope='module')
def checklist_module():
    """Return the imported API module containing the shared Flask app."""
    import endpoints.upload.bp_check_list_upload_api as module
    module.app.config['TESTING'] = True
    return module


@pytest.fixture
def client(checklist_module):
    """Return a fresh client and reset shared rate-limit storage."""
    checklist_module.limiter.reset()
    return checklist_module.app.test_client()


@pytest.fixture
def service(checklist_module, monkeypatch):
    """Replace the database-backed service factory with one fresh Mock."""
    mock_service = Mock()
    mock_service.search_breakpoints.return_value = {
        'success': True,
        'found': True,
        'total_records': 1,
        'returned_records': 1,
        'limit': 100,
        'offset': 0,
        'applied_filters': {},
        'data': [{'breakpoint_number': 'BP26008255'}],
    }
    mock_service.create_checklist.return_value = {
        'success': True,
        'created': True,
        'breakpoint_number': 'BP26008255',
        'checklist': {
            'exists': True,
            'checklist_status': 'in_progress',
            'version_number': 1,
            'is_current': True,
        },
        'stock_data': {},
    }
    mock_service.complete_checklist.return_value = {
        'success': True,
        'breakpoint_number': 'BP26008255',
        'checklist': {
            'exists': True,
            'checklist_status': 'completed',
            'version_number': 1,
            'is_current': True,
        },
        'stock_data': {},
    }
    mock_service.get_filter_options.return_value = {
        'success': True,
        'data': {
            'breakpoint_status': ['approved', 'published', 'closed', 'no data'],
            'bom_product_code': ['A08-R-BOM'],
            'workshop_code': ['WELD'],
        },
        'date_formats': ['DD.MM.YYYY', 'YYYY-MM-DD'],
        'status': ['active', 'completed', 'in_progress', 'inactive'],
    }
    monkeypatch.setattr(
        checklist_module, 'get_checklist_api', lambda: mock_service
    )
    return mock_service


@pytest.fixture
def admin_headers():
    token = generate_token(
        'admin', 'admin@example.com', [ADMIN_ROLE], user_id='USR_ADMIN'
    )
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def editor_headers():
    token = generate_token(
        'editor', 'editor@example.com', [EDITOR_ROLE], user_id='USR_EDITOR'
    )
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def viewer_headers():
    token = generate_token(
        'viewer', 'viewer@example.com', [VIEWER_ROLE], user_id='USR_VIEWER'
    )
    return {'Authorization': f'Bearer {token}'}


SEARCH_URL = '/api/bp/checklist/breakpoints/search'
CHECKLIST_URL = '/api/bp/checklist/breakpoints/BP26008255/checklist'


class TestPublicEndpoints:
    """Tests for endpoints that do not require JWT."""

    def test_health_connected(self, client, checklist_module, monkeypatch):
        monkeypatch.setattr(checklist_module, 'get_engine', lambda: Mock())
        monkeypatch.setattr(checklist_module, 'check_connection', lambda _: True)
        response = client.get('/api/bp/checklist/health')
        assert response.status_code == 200
        body = response.get_json()
        assert body['service'] == 'BP Checklist Upload API'
        assert body['version'] == '2.0.0'
        assert body['database_status'] == 'connected'
        assert body['features']['versioned_stock_snapshots'] is True
        assert body['features']['confirmed_checklist_completion'] is True

    def test_health_disconnected(self, client, checklist_module, monkeypatch):
        monkeypatch.setattr(checklist_module, 'get_engine', lambda: Mock())
        monkeypatch.setattr(checklist_module, 'check_connection', lambda _: False)
        response = client.get('/api/bp/checklist/health')
        assert response.status_code == 200
        assert response.get_json()['status'] == 'degraded'
        assert response.get_json()['database_status'] == 'disconnected'

    def test_documentation(self, client):
        response = client.get('/api/bp/checklist/')
        assert response.status_code == 200
        body = response.get_json()
        assert body['name'] == 'BP Checklist Upload API'
        assert body['version'] == '2.0.0'
        assert 'date_from' in body['filters']
        assert 'status' in body['filters']
        assert 'stock_data' in body['create_payload']
        assert body['complete_payload']['confirm_complete'] is True
        assert not any(
            endpoint.startswith('PATCH')
            for endpoint in body['endpoints']
        )
        assert not any(
            endpoint.endswith('/reopen')
            for endpoint in body['endpoints']
        )


class TestAuthenticationAndRoles:
    """Tests for JWT and viewer/editor/admin authorization."""

    @pytest.mark.parametrize(
        ('method', 'url'),
        [
            ("get", SEARCH_URL),
            ("post", SEARCH_URL),
            ("post", CHECKLIST_URL),
            ("post", f"{CHECKLIST_URL}/complete"),
            ("get", "/api/bp/checklist/filter-options"),
        ],
    )
    def test_endpoint_without_token_returns_401(self, client, method, url):
        response = getattr(client, method)(url)
        assert response.status_code == 401

    @pytest.mark.parametrize(
        ('method', 'url'),
        [
            ("post", CHECKLIST_URL),
            ("post", f"{CHECKLIST_URL}/complete"),
        ],
    )
    def test_viewer_cannot_write(
        self, client, viewer_headers, service, method, url
    ):
        response = getattr(client, method)(url, headers=viewer_headers, json={})
        assert response.status_code == 403
        service.create_checklist.assert_not_called()
        service.complete_checklist.assert_not_called()

    def test_viewer_can_search(self, client, viewer_headers, service):
        response = client.get(SEARCH_URL, headers=viewer_headers)
        assert response.status_code == 200
        service.search_breakpoints.assert_called_once()

    def test_viewer_can_read_filter_options(self, client, viewer_headers, service):
        response = client.get(
            '/api/bp/checklist/filter-options', headers=viewer_headers
        )
        assert response.status_code == 200
        service.get_filter_options.assert_called_once_with()


class TestSearchEndpoints:
    """Tests for GET/POST breakpoint search."""

    def test_get_search_passes_query_filters(self, client, editor_headers, service):
        response = client.get(
            SEARCH_URL,
            query_string={
                'breakpoint_number': '26008255',
                'breakpoint_status': 'APPROVED',
                'date_from': '01.08.2026',
                'date_to': '31.08.2026',
                'limit': '50',
                'offset': '10',
            },
            headers=editor_headers,
        )
        assert response.status_code == 200
        assert response.get_json()['data'][0]['breakpoint_number'] == 'BP26008255'
        service.search_breakpoints.assert_called_once_with({
            'breakpoint_number': '26008255',
            'breakpoint_status': 'APPROVED',
            'date_from': '01.08.2026',
            'date_to': '31.08.2026',
            'limit': '50',
            'offset': '10',
        })

    def test_post_search_passes_json_filters(self, client, admin_headers, service):
        payload = {'bom_product_code': 'A08-R-BOM', 'workshop_code': 'WELD'}
        response = client.post(SEARCH_URL, headers=admin_headers, json=payload)
        assert response.status_code == 200
        service.search_breakpoints.assert_called_once_with(payload)

    def test_post_search_accepts_empty_body(self, client, viewer_headers, service):
        response = client.post(SEARCH_URL, headers=viewer_headers)
        assert response.status_code == 200
        service.search_breakpoints.assert_called_once_with({})

    def test_search_validation_error_returns_400(
        self, client, viewer_headers, service, checklist_module
    ):
        service.search_breakpoints.side_effect = (
            checklist_module.ChecklistValidationError('Invalid date')
        )
        response = client.get(
            SEARCH_URL, query_string={'date_from': 'invalid'},
            headers=viewer_headers,
        )
        assert response.status_code == 400
        body = response.get_json()
        assert body['success'] is False
        assert body['status'] == 'validation_error'
        assert body['error'] == 'Invalid date'
        assert 'status_code' not in body

    def test_search_not_found_is_still_successful_empty_result(
        self, client, viewer_headers, service
    ):
        service.search_breakpoints.return_value = {
            'success': True,
            'found': False,
            'total_records': 0,
            'data': [],
        }
        response = client.get(SEARCH_URL, headers=viewer_headers)
        assert response.status_code == 200
        assert response.get_json()['found'] is False
        assert response.get_json()['data'] == []


class TestChecklistCreate:
    """Tests for checklist version 1 creation."""

    def test_create_returns_201_and_passes_user_id(
        self, client, editor_headers, service
    ):
        payload = {"answers": {"part_number_changed": False}}

        response = client.post(
            CHECKLIST_URL,
            headers=editor_headers,
            json=payload,
        )

        assert response.status_code == 201
        assert response.get_json()["created"] is True
        assert response.get_json()["checklist"]["version_number"] == 1
        service.create_checklist.assert_called_once_with(
            "BP26008255", payload, "USR_EDITOR"
        )

    def test_create_supports_checklist_alias(
        self, client, admin_headers, service
    ):
        payload = {"checklist": {"station_changed": False}}

        response = client.post(
            CHECKLIST_URL,
            headers=admin_headers,
            json=payload,
        )

        assert response.status_code == 201
        service.create_checklist.assert_called_once_with(
            "BP26008255", payload, "USR_ADMIN"
        )

    def test_create_duplicate_returns_409(
        self, client, admin_headers, service
    ):
        service.create_checklist.return_value = {
            "success": False,
            "status": "conflict",
            "status_code": 409,
            "error": "Checklist already exists",
        }

        response = client.post(
            CHECKLIST_URL,
            headers=admin_headers,
            json={},
        )

        assert response.status_code == 409
        assert response.get_json()["status"] == "conflict"
        assert "status_code" not in response.get_json()

    def test_create_requires_json_body(
        self, client, admin_headers, service
    ):
        response = client.post(CHECKLIST_URL, headers=admin_headers)

        assert response.status_code == 400
        assert "JSON object body is required" in response.get_json()["error"]
        service.create_checklist.assert_not_called()

    def test_create_rejects_json_array(
        self, client, admin_headers, service
    ):
        response = client.post(
            CHECKLIST_URL,
            headers=admin_headers,
            json=[],
        )

        assert response.status_code == 400
        service.create_checklist.assert_not_called()

    def test_create_validation_error_returns_details(
        self, client, admin_headers, service, checklist_module
    ):
        service.create_checklist.side_effect = (
            checklist_module.ChecklistValidationError(
                "Invalid checklist",
                details=["part_number_changed is required"],
            )
        )

        response = client.post(
            CHECKLIST_URL,
            headers=admin_headers,
            json={},
        )

        assert response.status_code == 400
        assert response.get_json()["details"] == [
            "part_number_changed is required"
        ]


class TestChecklistWorkflowEndpoints:
    """Tests for confirmed completion of the active checklist version."""

    def test_complete_without_body_passes_empty_payload(
        self, client, admin_headers, service
    ):
        response = client.post(
            f"{CHECKLIST_URL}/complete",
            headers=admin_headers,
        )

        assert response.status_code == 200
        assert response.get_json()["checklist"]["checklist_status"] == (
            "completed"
        )
        service.complete_checklist.assert_called_once_with(
            "BP26008255", {}, "USR_ADMIN"
        )

    def test_complete_passes_confirmation_and_expected_version(
        self, client, editor_headers, service
    ):
        payload = {
            "expected_version": 1,
            "confirm_complete": True,
        }

        response = client.post(
            f"{CHECKLIST_URL}/complete",
            headers=editor_headers,
            json=payload,
        )

        assert response.status_code == 200
        service.complete_checklist.assert_called_once_with(
            "BP26008255", payload, "USR_EDITOR"
        )

    def test_complete_confirmation_required_returns_409(
        self, client, editor_headers, service
    ):
        service.complete_checklist.return_value = {
            "success": False,
            "status": "confirmation_required",
            "status_code": 409,
            "error": "Checklist completion requires explicit confirmation",
            "details": {
                "warning": "Completion finishes the active checklist version.",
                "confirm_complete": True,
                "version_number": 1,
            },
        }

        response = client.post(
            f"{CHECKLIST_URL}/complete",
            headers=editor_headers,
            json={},
        )

        assert response.status_code == 409
        body = response.get_json()
        assert body["status"] == "confirmation_required"
        assert body["details"]["confirm_complete"] is True
        assert "status_code" not in body

    def test_complete_version_conflict_returns_409(
        self, client, editor_headers, service
    ):
        service.complete_checklist.return_value = {
            "success": False,
            "status": "version_conflict",
            "status_code": 409,
            "error": "Checklist version has changed",
            "details": {
                "expected_version": 1,
                "actual_version": 2,
            },
        }

        response = client.post(
            f"{CHECKLIST_URL}/complete",
            headers=editor_headers,
            json={
                "expected_version": 1,
                "confirm_complete": True,
            },
        )

        assert response.status_code == 409
        assert response.get_json()["details"]["actual_version"] == 2

    def test_complete_validation_failure_returns_400(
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
            f"{CHECKLIST_URL}/complete",
            headers=editor_headers,
            json={"confirm_complete": True},
        )

        assert response.status_code == 400
        assert response.get_json()["details"] == [
            "station_changed is required"
        ]


class TestRemovedChecklistRoutes:
    """Ensure read, patch and reopen are not exposed by upload API."""

    def test_get_checklist_is_not_allowed(self, client, viewer_headers):
        response = client.get(CHECKLIST_URL, headers=viewer_headers)

        assert response.status_code == 405

    def test_patch_checklist_is_not_allowed(self, client, editor_headers):
        response = client.patch(
            CHECKLIST_URL,
            headers=editor_headers,
            json={},
        )

        assert response.status_code == 405

    def test_reopen_route_is_absent(self, client, admin_headers, service):
        response = client.post(
            f"{CHECKLIST_URL}/reopen",
            headers=admin_headers,
        )

        assert response.status_code == 404
        service.create_checklist.assert_not_called()
        service.complete_checklist.assert_not_called()


class TestErrorMapping:
    """Tests for consistent service and unexpected-error responses."""

    def test_service_error_without_status_code_defaults_to_500(
        self, client, viewer_headers, service
    ):
        service.search_breakpoints.return_value = {
            'success': False,
            'status': 'database_error',
            'error': 'Database error',
        }
        response = client.get(SEARCH_URL, headers=viewer_headers)
        assert response.status_code == 500
        assert response.get_json()['success'] is False

    def test_unexpected_service_exception_returns_500(
        self, client, viewer_headers, service
    ):
        service.search_breakpoints.side_effect = RuntimeError('sensitive detail')
        response = client.get(SEARCH_URL, headers=viewer_headers)
        assert response.status_code == 500
        body = response.get_json()
        assert body['error'] == 'Internal server error'
        assert 'sensitive detail' not in body['error']

    def test_value_error_returns_400(self, client, viewer_headers, service):
        service.search_breakpoints.side_effect = ValueError('Invalid value')
        response = client.get(SEARCH_URL, headers=viewer_headers)
        assert response.status_code == 400
        assert response.get_json()['status'] == 'bad_request'
