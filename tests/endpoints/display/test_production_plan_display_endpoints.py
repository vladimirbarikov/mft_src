# pylint: disable=missing-function-docstring
# pylint: disable=redefined-outer-name
# pylint: disable=unnecessary-lambda
"""
Flask endpoint tests for production_plan_display_api.

Covers routing, JWT authentication, validation, HTTP status mapping and session
cleanup without a real database. Business logic is tested separately in
test_production_plan_display_api.py.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest, Flask 6.0.2+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from endpoints.auth import ADMIN_ROLE, VIEWER_ROLE, generate_token
from endpoints.modify.base_modify_api import limiter
import endpoints.display.production_plan_display_api as api_module


BASE = '/api/production-plan/display'


class FakeSession:
    """Track rollback and cleanup for endpoint tests."""

    def __init__(self):
        self.rollback_count = 0
        self.close_count = 0

    def rollback(self):
        self.rollback_count += 1

    def close(self):
        self.close_count += 1


@pytest.fixture
def flask_client():
    api_module.flask_app.config['TESTING'] = True
    limiter.reset()
    return api_module.flask_app.test_client()


@pytest.fixture
def fake_session():
    return FakeSession()


@pytest.fixture
def service():
    double = Mock()
    double.flatten_for_export.side_effect = (
        api_module.ProductionPlanDisplayService.flatten_for_export
    )
    double.build_response.return_value = {
        'success': True,
        'found': True,
        'period': {'month': 11, 'month_name': 'November', 'year': 2026},
        'version': 'current',
        'total_records': 1,
        'sheets': [{'sheet': 'WELD_in_A', 'rows': [{
            'batch': 'RAP2471', 'batch_date': '2026-11-03',
            'model': 'a01g-r-bom', 'model_code': 'CC7150BA24C',
            'engine': 'GW4B15L', 'transmission': '4x2',
            'configuration': 'comfort', 'quantity': 94,
            'comments': 'paired batch', 'version_number': 2,
            'is_current': True, 'plan_id': 'PLN_1',
            'plan_group_id': 'GROUP_1', 'days': {'2': 87, '3': 7},
            'total': 94,
        }]}],
    }
    double.build_year_response.return_value = {
        'success': True,
        'found': True,
        'period': {'year': 2026, 'days_in_year': 365},
        'version': 'current',
        'total_records': 2,
        'months': [{'total_records': 0, 'sheets': []} for _ in range(13)],
    }
    return double


@pytest.fixture
def patched_client(flask_client, fake_session, service, monkeypatch):
    monkeypatch.setattr(api_module, 'get_db_session', lambda: fake_session)
    monkeypatch.setattr(
        api_module, 'ProductionPlanDisplayService', lambda _session: service
    )
    return flask_client


@pytest.fixture
def export_backend(tmp_path, monkeypatch):
    """Replace only filesystem export; real response flattening still runs."""
    file_path = tmp_path / 'production_plan_test.xlsx'
    file_path.write_bytes(b'fake-xlsx-content')
    backend = Mock()
    backend.export_to_excel.return_value = {
        'success': True,
        'file_path': str(file_path),
        'filename': 'production_plan_test.xlsx',
    }
    monkeypatch.setattr(api_module, 'get_engine', lambda: object())
    monkeypatch.setattr(api_module, 'BaseDisplayAPI', lambda _engine: backend)
    return backend


def headers(role=ADMIN_ROLE):
    token = generate_token(
        username=f'test_{role}', email=f'{role}@example.com', roles=[role]
    )
    return {'Authorization': f'Bearer {token}'}


# Public endpoints

def test_documentation_returns_200_and_disables_statistics(flask_client):
    response = flask_client.get(f'{BASE}/')
    assert response.status_code == 200
    body = response.get_json()
    assert body['name'] == 'Production Plan Display API'
    assert body['version'] == '1.0.0'
    assert body['statistics_included'] is False
    assert f'{BASE}/plans' in body['endpoints']


def test_health_returns_200_when_database_is_healthy(flask_client, monkeypatch):
    monkeypatch.setattr(api_module, 'get_engine', lambda: object())
    monkeypatch.setattr(api_module, 'check_connection', lambda _engine: True)
    response = flask_client.get(f'{BASE}/health')
    assert response.status_code == 200
    body = response.get_json()
    assert body['status'] == 'healthy'
    assert body['database'] == 'healthy'
    assert body['version'] == '1.0.0'
    assert body['dag_used'] is False


def test_health_returns_503_when_database_is_unavailable(flask_client, monkeypatch):
    monkeypatch.setattr(api_module, 'get_engine', lambda: object())
    monkeypatch.setattr(api_module, 'check_connection', lambda _engine: False)
    response = flask_client.get(f'{BASE}/health')
    assert response.status_code == 503
    assert response.get_json()['status'] == 'degraded'


def test_auth_token_endpoint_returns_token(flask_client):
    response = flask_client.post(f'{BASE}/auth/token', json={
        'username': 'viewer', 'email': 'viewer@example.com', 'roles': ['viewer'],
    })
    assert response.status_code == 200
    assert response.get_json()['token']
    assert response.get_json()['user']['roles'] == ['viewer']


# Authentication and validation

def test_plans_require_jwt(flask_client):
    response = flask_client.get(f'{BASE}/plans?month=11&year=2026&version=current')
    assert response.status_code == 401


def test_plans_reject_invalid_bearer_token(flask_client):
    response = flask_client.get(
        f'{BASE}/plans?month=11&year=2026&version=current',
        headers={'Authorization': 'Bearer invalid.token.value'},
    )
    assert response.status_code == 401


@pytest.mark.parametrize('query', [
    'month=unknown&year=2026&version=current',
    'month=11&version=current',
    'month=13&year=2026&version=current',
    'month=November&year=26&version=current',
    'month=November&year=2026&version=0',
    'month=November&year=2026&version=unknown',
    'year=2026&version=1',
    'year=0001',
    'month=all&year=2026&version=2',
])
def test_invalid_filters_return_400_without_opening_session(
    patched_client, query, service
):
    response = patched_client.get(f'{BASE}/plans?{query}', headers=headers())
    assert response.status_code == 400
    assert response.get_json()['success'] is False
    service.build_response.assert_not_called()
    service.build_year_response.assert_not_called()


# Yearly display

@pytest.mark.parametrize('query', [
    'year=2026',
    'year=2026&version=current',
    'month=all&year=2026',
    'month=year&year=2026&version=действующая',
    'month=год&year=2026',
])
def test_year_plan_returns_200_with_current_version(
    patched_client, service, query
):
    response = patched_client.get(
        f'{BASE}/plans?{query}', headers=headers(VIEWER_ROLE),
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['version'] == 'current'
    assert len(body['months']) == 13
    filters = service.build_year_response.call_args.args[0]
    assert filters['year'] == 2026
    assert filters['start'].isoformat() == '2025-12-01'
    assert filters['version'] == 'current'
    service.build_response.assert_not_called()


# Monthly display

def test_current_november_plan_returns_200_for_viewer(patched_client, service):
    response = patched_client.get(
        f'{BASE}/plans?month=Ноябрь&year=2026&version=действующая',
        headers=headers(VIEWER_ROLE),
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['total_records'] == 1
    filters = service.build_response.call_args.args[0]
    assert filters['month'] == 11
    assert filters['year'] == 2026
    assert filters['version'] == 'current'


def test_historical_version_returns_200(patched_client, service):
    response = patched_client.get(
        f'{BASE}/plans?month=11&year=2026&version=1', headers=headers(),
    )
    assert response.status_code == 200
    filters = service.build_response.call_args.args[0]
    assert filters['version'] == 1


def test_version_defaults_to_current(patched_client, service):
    response = patched_client.get(
        f'{BASE}/plans?month=11&year=2026', headers=headers(),
    )
    assert response.status_code == 200
    filters = service.build_response.call_args.args[0]
    assert filters['version'] == 'current'


def test_empty_month_returns_200_with_found_false(patched_client, service):
    service.build_response.return_value = {
        'success': True, 'found': False, 'total_records': 0, 'sheets': [],
        'message': 'No production plans found for these filters.',
    }
    response = patched_client.get(
        f'{BASE}/plans?month=12&year=2026&version=1', headers=headers(),
    )
    assert response.status_code == 200
    assert response.get_json()['found'] is False


def test_success_closes_session_without_rollback(patched_client, fake_session):
    response = patched_client.get(
        f'{BASE}/plans?month=11&year=2026', headers=headers(),
    )
    assert response.status_code == 200
    assert fake_session.rollback_count == 0
    assert fake_session.close_count == 1


def test_database_error_returns_500_rolls_back_and_hides_sql(
    patched_client, service, fake_session
):
    service.build_response.side_effect = SQLAlchemyError('sensitive SQL')
    response = patched_client.get(
        f'{BASE}/plans?month=11&year=2026', headers=headers(),
    )
    assert response.status_code == 500
    assert response.get_json()['error'] == 'Failed to read production plans.'
    assert 'sensitive SQL' not in response.get_data(as_text=True)
    assert fake_session.rollback_count == 1
    assert fake_session.close_count == 1


# Excel export

def test_export_requires_jwt(flask_client):
    response = flask_client.post(
        f'{BASE}/export', json={'month': 11, 'year': 2026},
    )
    assert response.status_code == 401


def test_export_rejects_non_json_and_historical_year(patched_client, service):
    non_json = patched_client.post(
        f'{BASE}/export', data='not-json', headers=headers(),
    )
    historical_year = patched_client.post(
        f'{BASE}/export', json={'year': 2026, 'version': 1}, headers=headers(),
    )
    assert non_json.status_code == 400
    assert historical_year.status_code == 400
    service.build_response.assert_not_called()
    service.build_year_response.assert_not_called()


def test_export_monthly_historical_version_returns_xlsx(
    patched_client, export_backend, fake_session
):
    response = patched_client.post(
        f'{BASE}/export',
        json={'month': 'Ноябрь', 'year': 2026, 'version': 1},
        headers=headers(VIEWER_ROLE),
    )
    assert response.status_code == 200
    assert response.data == b'fake-xlsx-content'
    assert response.mimetype == (
        'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
    )
    assert 'production_plan_test.xlsx' in response.headers['Content-Disposition']
    call = export_backend.export_to_excel.call_args.kwargs
    assert call['filters'] == {'month': 11, 'year': 2026, 'version': 1}
    assert call['data'][0]['Batch'] == 'RAP2471'
    assert call['data'][0]['Total'] == 94
    assert fake_session.close_count == 1


def test_export_current_year_uses_yearly_response(
    patched_client, service, export_backend
):
    response = patched_client.post(
        f'{BASE}/export', json={'year': 2026}, headers=headers(),
    )
    assert response.status_code == 200
    filters = service.build_year_response.call_args.args[0]
    assert filters['year'] == 2026
    assert filters['version'] == 'current'
    export_backend.export_to_excel.assert_called_once()


def test_export_no_data_returns_404_without_creating_file(
    patched_client, service, export_backend
):
    service.build_response.return_value = {
        'success': True, 'found': False, 'total_records': 0, 'sheets': [],
    }
    response = patched_client.post(
        f'{BASE}/export', json={'month': 11, 'year': 2026}, headers=headers(),
    )
    assert response.status_code == 404
    assert response.get_json()['status'] == 'no_data'
    export_backend.export_to_excel.assert_not_called()


def test_export_backend_failure_returns_500(
    patched_client, export_backend
):
    export_backend.export_to_excel.return_value = {
        'success': False, 'error': 'disk full',
    }
    response = patched_client.post(
        f'{BASE}/export', json={'month': 11, 'year': 2026}, headers=headers(),
    )
    assert response.status_code == 500
    assert response.get_json()['error'] == 'Failed to export production plans.'
