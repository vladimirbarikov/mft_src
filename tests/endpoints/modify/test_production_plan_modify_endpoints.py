# pylint: disable=missing-function-docstring
# pylint: disable=redefined-outer-name
# pylint: disable=unnecessary-lambda
"""
Flask endpoint tests for production_plan_modify_api.

Covers routing, JWT/RBAC, validation, HTTP status mapping, commit/rollback and
session cleanup. Business logic is tested separately in
test_production_plan_modify_api.py; no real database is contacted.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest, Flask 6.0.2+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from endpoints.auth import (
    ADMIN_ROLE,
    EDITOR_ROLE,
    VIEWER_ROLE,
    generate_token,
)
from endpoints.modify.base_modify_api import limiter
import endpoints.modify.production_plan_modify_api as api_module


BASE = '/api/production-plan/modify'


class FakeSession:
    """Track transaction boundaries for endpoint tests."""

    def __init__(self):
        self.commit_count = 0
        self.rollback_count = 0
        self.close_count = 0

    def commit(self):
        self.commit_count += 1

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
def plan():
    return SimpleNamespace(
        plan_id='PLN_CURRENT', plan_group_id='GROUP_1', version_number=2
    )


@pytest.fixture
def service(plan):
    double = Mock()
    double.get_plan.return_value = plan
    double.get_versions.return_value = (plan, [plan])
    double.serialize.side_effect = lambda item, include_days=True: {
        'plan_id': item.plan_id,
        'plan_group_id': item.plan_group_id,
        'version_number': item.version_number,
        'days': [] if include_days else None,
    } if include_days else {
        'plan_id': item.plan_id,
        'plan_group_id': item.plan_group_id,
        'version_number': item.version_number,
    }
    double.serialize_changes.side_effect = lambda changes: changes
    double.modify.return_value = {
        'is_new_version': False,
        'previous_plan_id': plan.plan_id,
        'plan': plan,
        'changes_applied': {},
    }
    double.rollback.return_value = {
        'is_new_version': False,
        'previous_plan_id': plan.plan_id,
        'plan': plan,
        'target_version': 2,
    }
    return double


@pytest.fixture
def patched_client(flask_client, fake_session, service, monkeypatch):
    monkeypatch.setattr(api_module, 'get_db_session', lambda: fake_session)
    monkeypatch.setattr(
        api_module, 'ProductionPlanModifyService', lambda _session: service
    )
    return flask_client


def headers(role=ADMIN_ROLE):
    token = generate_token(
        username=f'test_{role}', email=f'{role}@example.com', roles=[role]
    )
    return {'Authorization': f'Bearer {token}'}


def valid_patch(**overrides):
    payload = {
        'changes': {'quantity': 100},
        'change_reason': 'Correct monthly quantity',
        'expected_version': 2,
    }
    payload.update(overrides)
    return payload


def valid_rollback(**overrides):
    payload = {'reason': 'Restore approved plan', 'expected_version': 2}
    payload.update(overrides)
    return payload


# Public endpoints

def test_documentation_returns_200(flask_client):
    response = flask_client.get(f'{BASE}/')
    assert response.status_code == 200
    body = response.get_json()
    assert body['name'] == 'Production Plan Modify API'
    assert body['version'] == '1.0.0'
    assert f'{BASE}/plans/{{plan_id}}' in body['endpoints']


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
        'username': 'planner', 'email': 'planner@example.com',
        'roles': ['editor'],
    })
    assert response.status_code == 200
    assert response.get_json()['token']
    assert response.get_json()['user']['roles'] == ['editor']


# Authentication and RBAC

@pytest.mark.parametrize('method,path,payload', [
    ('get', f'{BASE}/plans/PLN_1', None),
    ('get', f'{BASE}/plans/PLN_1/versions', None),
    ('patch', f'{BASE}/plans/PLN_1', valid_patch()),
    ('post', f'{BASE}/plans/PLN_1/versions/1/rollback', valid_rollback()),
])
def test_data_endpoints_require_jwt(flask_client, method, path, payload):
    response = getattr(flask_client, method)(path, json=payload)
    assert response.status_code == 401


@pytest.mark.parametrize('method,path,payload', [
    ('patch', f'{BASE}/plans/PLN_1', valid_patch()),
    ('post', f'{BASE}/plans/PLN_1/versions/1/rollback', valid_rollback()),
])
def test_viewer_cannot_write(patched_client, method, path, payload):
    response = getattr(patched_client, method)(
        path, json=payload, headers=headers(VIEWER_ROLE)
    )
    assert response.status_code == 403


def test_viewer_can_read_plan_and_versions(patched_client):
    plan_response = patched_client.get(
        f'{BASE}/plans/PLN_CURRENT', headers=headers(VIEWER_ROLE)
    )
    versions_response = patched_client.get(
        f'{BASE}/plans/PLN_CURRENT/versions', headers=headers(VIEWER_ROLE)
    )
    assert plan_response.status_code == 200
    assert versions_response.status_code == 200


# GET plan

def test_get_plan_returns_serialized_plan(patched_client, service):
    response = patched_client.get(
        f'{BASE}/plans/PLN_CURRENT', headers=headers()
    )
    assert response.status_code == 200
    assert response.get_json()['plan']['plan_id'] == 'PLN_CURRENT'
    service.get_plan.assert_called_once_with('PLN_CURRENT')


def test_get_plan_not_found_returns_404_and_closes_session(
    patched_client, service, fake_session
):
    service.get_plan.side_effect = api_module.PlanNotFoundError('Not found')
    response = patched_client.get(f'{BASE}/plans/PLN_MISSING', headers=headers())
    assert response.status_code == 404
    assert response.get_json()['success'] is False
    assert fake_session.rollback_count == 1
    assert fake_session.close_count == 1


def test_get_plan_database_error_returns_500(patched_client, service):
    service.get_plan.side_effect = SQLAlchemyError('SQL details must stay hidden')
    response = patched_client.get(f'{BASE}/plans/PLN_1', headers=headers())
    assert response.status_code == 500
    assert response.get_json()['error'] == 'Failed to read production plan.'


# PATCH plan

def test_patch_rejects_non_json_body(patched_client):
    response = patched_client.patch(
        f'{BASE}/plans/PLN_CURRENT', data='not-json', headers=headers()
    )
    assert response.status_code == 400
    assert response.get_json()['error'] == 'Validation error'


def test_patch_rejects_unknown_change_field(patched_client, service):
    response = patched_client.patch(
        f'{BASE}/plans/PLN_CURRENT', headers=headers(),
        json=valid_patch(changes={'is_current': True}),
    )
    assert response.status_code == 400
    assert 'Unknown fields' in str(response.get_json()['details'])
    service.modify.assert_not_called()


def test_patch_noop_returns_200_without_new_version(
    patched_client, fake_session
):
    response = patched_client.patch(
        f'{BASE}/plans/PLN_CURRENT', headers=headers(), json=valid_patch()
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['is_new_version'] is False
    assert body['new_version'] == 2
    assert fake_session.commit_count == 1
    assert fake_session.close_count == 1


def test_patch_new_version_returns_201(patched_client, service, plan):
    new_plan = SimpleNamespace(
        plan_id='PLN_NEW', plan_group_id='GROUP_1', version_number=3
    )
    service.modify.return_value = {
        'is_new_version': True,
        'previous_plan_id': plan.plan_id,
        'plan': new_plan,
        'changes_applied': {'quantity': 100},
    }
    response = patched_client.patch(
        f'{BASE}/plans/PLN_CURRENT', headers=headers(EDITOR_ROLE),
        json=valid_patch(),
    )
    assert response.status_code == 201
    body = response.get_json()
    assert body['previous_plan_id'] == 'PLN_CURRENT'
    assert body['new_plan_id'] == 'PLN_NEW'
    assert body['old_version'] == 2
    assert body['new_version'] == 3


def test_patch_not_found_returns_404(patched_client, service):
    service.modify.side_effect = api_module.PlanNotFoundError('Missing plan')
    response = patched_client.patch(
        f'{BASE}/plans/PLN_MISSING', headers=headers(), json=valid_patch()
    )
    assert response.status_code == 404


def test_patch_version_conflict_returns_409_and_rolls_back(
    patched_client, service, fake_session
):
    service.modify.side_effect = api_module.PlanConflictError('Version conflict')
    response = patched_client.patch(
        f'{BASE}/plans/PLN_CURRENT', headers=headers(), json=valid_patch()
    )
    assert response.status_code == 409
    assert fake_session.commit_count == 0
    assert fake_session.rollback_count == 1
    assert fake_session.close_count == 1


def test_patch_invalid_reference_returns_400(patched_client, service):
    service.modify.side_effect = ValueError("Model 'UNKNOWN' not found.")
    response = patched_client.patch(
        f'{BASE}/plans/PLN_CURRENT', headers=headers(), json=valid_patch()
    )
    assert response.status_code == 400
    assert 'not found' in response.get_json()['error']


def test_patch_database_error_returns_500_without_sql_details(
    patched_client, service
):
    service.modify.side_effect = SQLAlchemyError('sensitive SQL')
    response = patched_client.patch(
        f'{BASE}/plans/PLN_CURRENT', headers=headers(), json=valid_patch()
    )
    assert response.status_code == 500
    assert 'sensitive SQL' not in response.get_json()['error']


# Versions

def test_get_versions_returns_group_history(patched_client, service, plan):
    response = patched_client.get(
        f'{BASE}/plans/PLN_CURRENT/versions', headers=headers()
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['plan_group_id'] == plan.plan_group_id
    assert body['total_versions'] == 1
    assert 'days' not in body['versions'][0]
    service.get_versions.assert_called_once_with('PLN_CURRENT')


def test_get_versions_missing_plan_returns_404(patched_client, service):
    service.get_versions.side_effect = api_module.PlanNotFoundError('Missing')
    response = patched_client.get(
        f'{BASE}/plans/PLN_MISSING/versions', headers=headers()
    )
    assert response.status_code == 404


# Rollback

def test_rollback_rejects_nonpositive_version(patched_client, service):
    response = patched_client.post(
        f'{BASE}/plans/PLN_CURRENT/versions/0/rollback',
        headers=headers(), json=valid_rollback(),
    )
    assert response.status_code == 400
    service.rollback.assert_not_called()


def test_rollback_rejects_short_reason(patched_client, service):
    response = patched_client.post(
        f'{BASE}/plans/PLN_CURRENT/versions/1/rollback',
        headers=headers(), json=valid_rollback(reason='no'),
    )
    assert response.status_code == 400
    service.rollback.assert_not_called()


def test_rollback_current_version_returns_200(patched_client):
    response = patched_client.post(
        f'{BASE}/plans/PLN_CURRENT/versions/2/rollback',
        headers=headers(), json=valid_rollback(),
    )
    assert response.status_code == 200
    assert response.get_json()['is_new_version'] is False


def test_rollback_creates_new_version_and_returns_201(
    patched_client, service, plan
):
    new_plan = SimpleNamespace(
        plan_id='PLN_RESTORED', plan_group_id='GROUP_1', version_number=3
    )
    service.rollback.return_value = {
        'is_new_version': True,
        'previous_plan_id': plan.plan_id,
        'plan': new_plan,
        'target_version': 1,
    }
    response = patched_client.post(
        f'{BASE}/plans/PLN_CURRENT/versions/1/rollback',
        headers=headers(EDITOR_ROLE), json=valid_rollback(),
    )
    assert response.status_code == 201
    body = response.get_json()
    assert body['new_plan_id'] == 'PLN_RESTORED'
    assert body['target_version'] == 1
    assert body['new_version'] == 3


def test_rollback_missing_target_returns_404(patched_client, service):
    service.rollback.side_effect = api_module.PlanNotFoundError(
        'Version 9 not found'
    )
    response = patched_client.post(
        f'{BASE}/plans/PLN_CURRENT/versions/9/rollback',
        headers=headers(), json=valid_rollback(),
    )
    assert response.status_code == 404


def test_rollback_conflict_returns_409(patched_client, service, fake_session):
    service.rollback.side_effect = api_module.PlanConflictError('Stale version')
    response = patched_client.post(
        f'{BASE}/plans/PLN_CURRENT/versions/1/rollback',
        headers=headers(), json=valid_rollback(),
    )
    assert response.status_code == 409
    assert fake_session.rollback_count == 1
    assert fake_session.close_count == 1
