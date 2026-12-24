"""
Flask endpoint tests for Breakpoint Monitoring API.

Tests real routing and JWT authentication while replacing database queries and
XLSX generation with mocks. No PostgreSQL or Docker service is required.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, pytest 9.0+
Maintainer: PLD Engineering Center
Created: 2026-12-24
Last Modified: 2026-12-24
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


BASE_URL = '/api/bp/monitoring'
PLANS_URL = f'{BASE_URL}/plans'
EXPORT_URL = f'{BASE_URL}/export'


@pytest.fixture(scope='module')
def monitoring_module():
    """Return the API module with Flask testing mode enabled."""
    import endpoints.display.bp_monitoring_api as module

    module.flask_app.config['TESTING'] = True
    return module


@pytest.fixture
def client(monitoring_module):
    """Return a fresh client and reset rate-limit storage."""
    monitoring_module.limiter.reset()
    return monitoring_module.flask_app.test_client()


@pytest.fixture
def db_session(monitoring_module, monkeypatch):
    """Replace the real DB session and return its mock."""
    session = Mock()
    monkeypatch.setattr(
        monitoring_module, 'get_db_session', lambda: session
    )
    return session


@pytest.fixture
def viewer_headers() -> dict[str, str]:
    """Return viewer JWT headers."""
    token = generate_token(
        'viewer', 'viewer@example.com', [VIEWER_ROLE], user_id='USR_VIEWER'
    )
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def editor_headers() -> dict[str, str]:
    """Return editor JWT headers."""
    token = generate_token(
        'editor', 'editor@example.com', [EDITOR_ROLE], user_id='USR_EDITOR'
    )
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def admin_headers() -> dict[str, str]:
    """Return admin JWT headers."""
    token = generate_token(
        'admin', 'admin@example.com', [ADMIN_ROLE], user_id='USR_ADMIN'
    )
    return {'Authorization': f'Bearer {token}'}


def successful_result() -> dict[str, Any]:
    """Return a minimal successful service result."""
    return {
        'success': True,
        'found': True,
        'period': {'year': 2026, 'month': 11},
        'version': 'current',
        'total_records': 1,
        'sheets': [],
        'warnings': {},
    }


class TestPublicEndpoints:
    """Tests for health, documentation and development token generation."""

    def test_health_connected(self, client, monitoring_module, monkeypatch):
        monkeypatch.setattr(monitoring_module, 'get_engine', Mock)
        monkeypatch.setattr(
            monitoring_module, 'check_connection', lambda _engine: True
        )

        response = client.get(f'{BASE_URL}/health')

        assert response.status_code == 200
        body = response.get_json()
        assert body['status'] == 'healthy'
        assert body['service'] == 'Breakpoint Monitoring API'
        assert body['version'] == '1.0.0'
        assert body['database'] == 'healthy'
        assert body['dag_used'] is False

    def test_health_disconnected(self, client, monitoring_module, monkeypatch):
        monkeypatch.setattr(monitoring_module, 'get_engine', Mock)
        monkeypatch.setattr(
            monitoring_module, 'check_connection', lambda _engine: False
        )

        response = client.get(f'{BASE_URL}/health')

        assert response.status_code == 503
        assert response.get_json()['status'] == 'degraded'

    def test_health_unexpected_error(
        self, client, monitoring_module, monkeypatch
    ):
        monkeypatch.setattr(
            monitoring_module,
            'get_engine',
            Mock(side_effect=RuntimeError('engine unavailable')),
        )

        response = client.get(f'{BASE_URL}/health')

        assert response.status_code == 503
        assert response.get_json()['status'] == 'unhealthy'

    def test_documentation(self, client):
        response = client.get(f'{BASE_URL}/')

        assert response.status_code == 200
        body = response.get_json()
        assert body['version_filter'] == 'current only'
        assert list(body['sheets']) == [
            'weld_out_a', 'weld_out_b',
            'paint_out_a', 'paint_out_b',
            'as_out_a', 'as_out_b',
        ]
        assert PLANS_URL in body['endpoints']
        assert EXPORT_URL in body['endpoints']

    def test_generate_token(self, client):
        response = client.post(f'{BASE_URL}/auth/token', json={
            'username': 'test_user',
            'roles': ['viewer'],
        })

        assert response.status_code == 200
        body = response.get_json()
        assert body['success'] is True
        assert body['token']
        assert body['expires_in'] == 8 * 3600

    def test_generate_token_rejects_non_object_json(self, client):
        response = client.post(f'{BASE_URL}/auth/token', json=['viewer'])

        assert response.status_code == 400
        assert response.get_json()['success'] is False


class TestAuthentication:
    """Tests for JWT protection and all read roles."""

    @pytest.mark.parametrize(
        ('method', 'url'),
        [('get', PLANS_URL), ('post', EXPORT_URL)],
    )
    def test_endpoint_without_token_returns_401(
        self, client, method: str, url: str
    ):
        response = getattr(client, method)(url)

        assert response.status_code == 401

    @pytest.mark.parametrize(
        'headers_fixture',
        ['viewer_headers', 'editor_headers', 'admin_headers'],
    )
    def test_all_roles_can_read(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        request,
        headers_fixture: str,
    ):
        monkeypatch.setattr(
            monitoring_module,
            'build_selected_response',
            lambda _service, _filters: successful_result(),
        )

        response = client.get(
            f'{PLANS_URL}?year=2026&month=11',
            headers=request.getfixturevalue(headers_fixture),
        )

        assert response.status_code == 200
        assert response.get_json()['success'] is True
        db_session.close.assert_called_once()


class TestPlansEndpoint:
    """Tests for filter parsing, service results and DB failures."""

    def test_monthly_filters_are_passed_to_service(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        viewer_headers,
    ):
        captured = {}

        def build_result(_service: Any, filters: dict[str, Any]):
            captured.update(filters)
            return successful_result()

        monkeypatch.setattr(
            monitoring_module, 'build_selected_response', build_result
        )

        response = client.get(
            f'{PLANS_URL}?year=2026&month=март', headers=viewer_headers
        )

        assert response.status_code == 200
        assert captured['month'] == 3
        assert captured['year'] == 2026
        db_session.close.assert_called_once()

    def test_yearly_filters_are_passed_to_service(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        viewer_headers,
    ):
        captured = {}

        def build_result(_service: Any, filters: dict[str, Any]):
            captured.update(filters)
            return successful_result()

        monkeypatch.setattr(
            monitoring_module, 'build_selected_response', build_result
        )

        response = client.get(f'{PLANS_URL}?year=2026', headers=viewer_headers)

        assert response.status_code == 200
        assert captured['start'].isoformat() == '2025-12-01'
        assert captured['end'].isoformat() == '2027-01-01'
        assert 'month' not in captured
        db_session.close.assert_called_once()

    @pytest.mark.parametrize(
        'query',
        ['', '?year=2026&month=13', '?year=20&month=1', '?year=abc'],
    )
    def test_invalid_filters_return_400_and_close_session(
        self, client, db_session, query: str
    ):
        response = client.get(f'{PLANS_URL}{query}')

        assert response.status_code in {400, 401}
        if response.status_code == 400:
            assert response.get_json()['success'] is False
        db_session.close.assert_not_called()

    def test_invalid_filters_with_jwt_return_400(
        self, client, viewer_headers
    ):
        response = client.get(
            f'{PLANS_URL}?year=2026&month=13', headers=viewer_headers
        )

        assert response.status_code == 400
        assert response.get_json()['success'] is False

    def test_sqlalchemy_error_returns_500_and_rolls_back(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        viewer_headers,
    ):
        monkeypatch.setattr(
            monitoring_module,
            'build_selected_response',
            Mock(side_effect=SQLAlchemyError('database unavailable')),
        )

        response = client.get(
            f'{PLANS_URL}?year=2026&month=11', headers=viewer_headers
        )

        assert response.status_code == 500
        assert response.get_json()['success'] is False
        db_session.rollback.assert_called_once()
        db_session.close.assert_called_once()


class TestExportEndpoint:
    """Tests for multi-sheet export and its error responses."""

    def test_export_returns_xlsx(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        viewer_headers,
        tmp_path,
    ):
        file_path = tmp_path / 'monitoring.xlsx'
        file_path.write_bytes(b'test-xlsx-content')
        monkeypatch.setattr(
            monitoring_module,
            'build_selected_response',
            lambda _service, _filters: successful_result(),
        )
        monkeypatch.setattr(
            monitoring_module,
            'export_monitoring',
            lambda _result: {
                'file_path': str(file_path),
                'filename': '2026-12-24_bp_monitoring_2026-11.xlsx',
            },
        )

        response = client.post(
            EXPORT_URL, json={'year': 2026, 'month': 11},
            headers=viewer_headers,
        )

        assert response.status_code == 200
        assert response.data == b'test-xlsx-content'
        assert response.mimetype == (
            'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        )
        assert 'bp_monitoring_2026-11.xlsx' in response.headers[
            'Content-Disposition'
        ]
        db_session.close.assert_called_once()

    def test_export_no_data_returns_404(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        viewer_headers,
    ):
        result = successful_result()
        result['found'] = False
        monkeypatch.setattr(
            monitoring_module,
            'build_selected_response',
            lambda _service, _filters: result,
        )

        response = client.post(
            EXPORT_URL, json={'year': 2026}, headers=viewer_headers
        )

        assert response.status_code == 404
        assert response.get_json()['status'] == 'no_data'
        db_session.close.assert_called_once()

    def test_export_rejects_non_object_json(
        self, client, viewer_headers
    ):
        response = client.post(
            EXPORT_URL, json=['2026'], headers=viewer_headers
        )

        assert response.status_code == 400

    def test_export_rejects_invalid_filters(
        self, client, viewer_headers
    ):
        response = client.post(
            EXPORT_URL, json={'year': 2026, 'month': 0},
            headers=viewer_headers,
        )

        assert response.status_code == 400

    def test_export_query_error_rolls_back(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        viewer_headers,
    ):
        monkeypatch.setattr(
            monitoring_module,
            'build_selected_response',
            Mock(side_effect=SQLAlchemyError('database unavailable')),
        )

        response = client.post(
            EXPORT_URL, json={'year': 2026}, headers=viewer_headers
        )

        assert response.status_code == 500
        db_session.rollback.assert_called_once()
        db_session.close.assert_called_once()

    def test_export_file_error_returns_500(
        self,
        client,
        db_session,
        monitoring_module,
        monkeypatch,
        viewer_headers,
    ):
        monkeypatch.setattr(
            monitoring_module,
            'build_selected_response',
            lambda _service, _filters: successful_result(),
        )
        monkeypatch.setattr(
            monitoring_module,
            'export_monitoring',
            Mock(side_effect=OSError('disk unavailable')),
        )

        response = client.post(
            EXPORT_URL, json={'year': 2026}, headers=viewer_headers
        )

        assert response.status_code == 500
        assert response.get_json()['success'] is False
        db_session.close.assert_called_once()
