"""
Unit tests for the MFT Modify API Flask endpoints.

Exercises the Flask layer end-to-end (routing, JWT auth, role guards,
status -> HTTP mapping) without touching a real PostgreSQL. Business
logic is covered separately in test_mft_modify_api.py.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-10
Last Modified: 2026-12-10
License: MIT
Status: Development
"""
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

from database.database import ModelData, ConfigurationData, LineData, PartData, PartToModel
from database.views import ActivePartsFullView, PartHistoryView
from endpoints.auth import (
    generate_token,
    ADMIN_ROLE,
    EDITOR_ROLE,
    VIEWER_ROLE,
)


class _FakeRow(dict):
    """Stand-in for a SQLAlchemy Row; supports ._asdict() used by get_part_versions."""
    def _asdict(self):
        return dict(self)


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture(scope='module')
def modify_flask_app():
    """Reuse the module-level flask_app built at import time by create_modify_app()."""
    from endpoints.modify.mft_modify_api import flask_app as app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def modify_flask_client(modify_flask_app):
    """Fresh test client per test, rate-limit storage cleared each time."""
    from endpoints.base_modify_api import limiter
    limiter.reset()
    return modify_flask_app.test_client()


@pytest.fixture
def patched_modify_client(modify_flask_client, monkeypatch, fake_session):
    """
    Flask test client with get_db_session patched to the shared FakeSession.

    Without this, every protected endpoint would call the real
    get_db_session() -> Session(get_engine()) where get_engine() is
    stubbed to None -> boom.
    """
    import endpoints.modify.mft_modify_api as mft_module
    monkeypatch.setattr(mft_module, 'get_db_session', lambda: fake_session)
    return modify_flask_client


@pytest.fixture
def auth_admin_headers():
    """Real Bearer JWT for an admin user."""
    token = generate_token('admin', 'admin@example.com', [ADMIN_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def auth_editor_headers():
    """Real Bearer JWT for an editor user (allowed to modify)."""
    token = generate_token('editor', 'editor@example.com', [EDITOR_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def auth_viewer_headers():
    """Real Bearer JWT for a viewer user (read-only)."""
    token = generate_token('viewer', 'viewer@example.com', [VIEWER_ROLE])
    return {'Authorization': f'Bearer {token}'}


def _active_view_row(**overrides):
    """Row carrying every attribute ActivePartsFullView exposes to the modify service."""
    defaults = {
        'part_id': 'PRT_1',
        'part_number': '09120006',
        'version_number': 1,
        'part_name': 'BOLT M8',
        'part_weight_kg': Decimal('1.50'),
        'supplier_id': 'SUP_1',
        'original_part_id': None,
        'created_at': datetime(2026, 1, 1),
        'part_deactivated_by_breakpoint_id': None,
        'supplier_name': 'NINGBO MINDA',
        'localization': 'yes',
        'city': None, 'street': None, 'building': None,
        'box_id': 'BOX_1',
        'box_type': 'returnable',
        'box_number': None,
        'box_length_mm': 400, 'box_width_mm': 300, 'box_height_mm': 200,
        'box_weight_kg': Decimal('2.0'),
        'box_vol_m3': None, 'box_area_m2': None, 'box_stacking': 5,
        'part_per_box': 100,
        'pallet_id': 'PLT_1',
        'pallet_type': 'non-returnable',
        'pallet_number': None,
        'pallet_length_mm': 1140, 'pallet_width_mm': 1480, 'pallet_height_mm': 620,
        'pallet_weight_kg': Decimal('15.0'),
        'pallet_vol_m3': None, 'pallet_area_m2': None, 'pallet_stacking': 3,
        'box_per_pallet': 20,
        'line_id': 'LNE_1',
        'line_code': 'HAA102',
        'line_name': 'ASSEMBLY 1',
        'workshop_id': 'WSP_1',
        'workshop_code': 'as',
        'workshop_name': None,
        'model_id': 'MDL_1',
        'model_code': 'jolion',
        'model_name': None,
        'is_active': True,
        'deactivated_at': None,
        'part_per_vehicle': 4,
        'model_deactivated_by_breakpoint_id': None,
        'configuration_id': 'CFG_1',
        'configuration': 'comfort',
        'latest_breakpoint_id': None,
        'latest_breakpoint_number': None,
        'latest_breakpoint_date': None,
        'latest_change_domain': None,
        'latest_change_nature': None,
        'latest_breakpoint_status': None,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _history_view_row(**overrides):
    """Row for PartHistoryView used by GET /parts/<pn>/history."""
    defaults = {
        'version_number': 1,
        'part_name': 'BOLT M8',
        'part_weight_kg': Decimal('1.50'),
        'supplier_name': 'NINGBO MINDA',
        'model_code': 'jolion',
        'configuration': 'comfort',
        'is_active': True,
        'breakpoint_number': 'BP001',
        'breakpoint_date': datetime(2026, 1, 15),
        'change_source': 'automatic',
        'change_domain': 'supplier',
        'change_nature': 'business',
        'change_action_type': 'UPDATE',
        'created_at': datetime(2026, 1, 1, 9, 0, 0),
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# PUBLIC ENDPOINTS
# ============================================================================

def test_documentation_endpoint_returns_200(modify_flask_client):
    response = modify_flask_client.get('/api/mft/modify/')
    assert response.status_code == 200
    body = response.get_json()
    assert body['name'] == 'MFT Modify API'
    assert '/api/mft/modify/parts/{part_number}/modify' in body['endpoints']


def test_health_endpoint_returns_503_when_db_down(modify_flask_client):
    """
    check_connection is stubbed to return False and get_engine() returns
    None, so health reports 'degraded' with HTTP 503.
    """
    response = modify_flask_client.get('/api/mft/modify/health')
    assert response.status_code == 503
    body = response.get_json()
    assert body['status'] == 'degraded'
    assert body['service'] == 'MFT Modify API'
    assert body['database'] == 'unhealthy'


def test_auth_token_endpoint_returns_200(modify_flask_client):
    response = modify_flask_client.post(
        '/api/mft/modify/auth/token',
        json={'username': 'testuser', 'email': 'test@example.com', 'roles': ['admin']},
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert 'token' in body
    assert body['user']['username'] == 'testuser'
    assert body['user']['roles'] == ['admin']


# ============================================================================
# AUTH GUARDS — 401 for missing token, 403 for insufficient role
# ============================================================================

def test_modify_without_token_returns_401(modify_flask_client):
    response = modify_flask_client.post(
        '/api/mft/modify/parts/09120006/modify',
        json={'model_code': 'jolion', 'changes': {'part_name': 'X'},
              'change_reason': 'reason text'},
    )
    assert response.status_code == 401


def test_modify_with_viewer_role_returns_403(
    patched_modify_client, auth_viewer_headers
):
    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/modify',
        headers=auth_viewer_headers,
        json={'model_code': 'jolion', 'changes': {'part_name': 'X'},
              'change_reason': 'reason text'},
    )
    assert response.status_code == 403
    body = response.get_json()
    assert 'Insufficient permissions' in body['error']


def test_history_without_token_returns_401(modify_flask_client):
    response = modify_flask_client.get('/api/mft/modify/parts/09120006/history')
    assert response.status_code == 401


def test_versions_without_token_returns_401(modify_flask_client):
    response = modify_flask_client.get('/api/mft/modify/parts/09120006/versions')
    assert response.status_code == 401


def test_rollback_without_token_returns_401(modify_flask_client):
    response = modify_flask_client.post(
        '/api/mft/modify/parts/09120006/versions/1/rollback',
        json={'model_code': 'jolion'},
    )
    assert response.status_code == 401


def test_rollback_with_viewer_role_returns_403(
    patched_modify_client, auth_viewer_headers
):
    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/versions/1/rollback',
        headers=auth_viewer_headers,
        json={'model_code': 'jolion'},
    )
    assert response.status_code == 403


# ============================================================================
# POST /parts/<pn>/modify
# ============================================================================

def test_modify_with_bad_payload_returns_400(
    patched_modify_client, auth_editor_headers
):
    """
    Regression: modify_part wraps schema.load() in try/except
    ValidationError, mirroring rollback_part_version. Before the fix
    a bad payload produced 500 (via handle_api_response's generic
    `except Exception`); now it must return 400 with error details.
    """
    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/modify',
        headers=auth_editor_headers,
        json={
            'model_code': 'unknown_model',
            'changes': {'x': 1},
            'change_reason': 'reason text',
        },
    )
    assert response.status_code == 400
    body = response.get_json()
    assert body['success'] is False
    assert body['error'] == 'Validation error'
    assert 'model_code' in body['details']
    assert body['details']['model_code'] == ['Invalid model_code']


def test_modify_missing_part_returns_404(
    patched_modify_client, auth_editor_headers, fake_session
):
    """No active version -> service returns status_code=404."""
    fake_session.set_rows(ActivePartsFullView, [])  # no active version

    response = patched_modify_client.post(
        '/api/mft/modify/parts/MISSING/modify',
        headers=auth_editor_headers,
        json={
            'model_code': 'jolion',
            'changes': {'part_name': 'NEW NAME'},
            'change_reason': 'Some reason',
        },
    )
    assert response.status_code == 404
    body = response.get_json()
    assert body['success'] is False
    assert 'not found' in body['error']


def test_modify_no_actual_changes_returns_200(
    patched_modify_client, auth_editor_headers, fake_session, monkeypatch
):
    """
    When new values match current ones, apply_changes returns
    is_new_version=False. Endpoint still returns 200.

    Mock classifier + create_virtual_breakpoint to keep this test focused
    on the endpoint layer (service internals are covered in
    test_mft_modify_api.py and test_base_modify_api.py).
    """
    monkeypatch.setattr(
        'endpoints.modify.mft_modify_api.ChangeClassifier.classify',
        lambda changes, attrs: ('supplier', 'business'),
    )
    monkeypatch.setattr(
        'endpoints.modify.mft_modify_api.ManualChangeService.create_virtual_breakpoint',
        lambda self, **kwargs: SimpleNamespace(
            breakpoint_id='BPT_MANUAL_001',
            breakpoint_number='MAN2600001',
        ),
    )
    fake_session.set_rows(ActivePartsFullView, [_active_view_row(part_name="BOLT M8")])

    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/modify',
        headers=auth_editor_headers,
        json={
            'model_code': 'jolion',
            'changes': {'part_name': 'BOLT M8'},  # same as current
            'change_reason': 'Same value',
        },
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['message'] == 'Part modified successfully'
    assert body['old_version'] == body['new_version']  # no new version
    assert body['changes_applied'] == {}
    assert body['breakpoint_number'] == 'MAN2600001'
    assert body['change_domain'] == 'supplier'
    assert body['change_nature'] == 'business'
    assert fake_session.commit_calls == 1
    assert fake_session.closed is True


def test_modify_with_actual_change_returns_200(
    patched_modify_client, auth_editor_headers, fake_session, monkeypatch
):
    """
    Full happy path with an actual change -> new version v1 -> v2.
    Exercises the real ManualChangeService.apply_changes path; only
    create_virtual_breakpoint and ChangeClassifier are mocked.
    """
    monkeypatch.setattr(
        'endpoints.modify.mft_modify_api.ChangeClassifier.classify',
        lambda changes, attrs: ('supplier', 'business'),
    )
    monkeypatch.setattr(
        'endpoints.modify.mft_modify_api.ManualChangeService.create_virtual_breakpoint',
        lambda self, **kwargs: SimpleNamespace(
            breakpoint_id='BPT_MANUAL_001',
            breakpoint_number='MAN2600001',
        ),
    )
    # Old part version returned by session.get(PartData, 'PRT_1')
    old_part = SimpleNamespace(
        part_id='PRT_1',
        part_number='09120006',
        version_number=1,
        part_name_ru='BOLT M8',
        part_weight_kg=Decimal('1.50'),
        supplier_id='SUP_1',
        original_part_id=None,
    )
    fake_session.set_get_result(PartData, 'PRT_1', old_part)
    fake_session.set_rows(ModelData, [SimpleNamespace(model_id="MDL_1")])
    fake_session.set_rows(LineData, [SimpleNamespace(line_id='LNE_1')])
    fake_session.set_rows(ConfigurationData, [SimpleNamespace(configuration_id='CFG_1')])
    fake_session.set_rows(ActivePartsFullView, [_active_view_row()])
    # MAX(version_number)+1 -> 2 (create_virtual_breakpoint is mocked,
    # so this scalar is consumed by _create_new_version, not by COUNT(*))
    fake_session.set_execute_scalar(2)

    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/modify',
        headers=auth_editor_headers,
        json={
            'model_code': 'jolion',
            'changes': {'part_name': 'NEW NAME'},
            'change_reason': 'Supplier name changed to NEW',
        },
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['old_version'] == 1
    assert body['new_version'] == 2
    assert body['changes_applied'] == {'part_name': 'NEW NAME'}
    assert body['breakpoint_number'] == 'MAN2600001'
    # Session lifecycle
    assert fake_session.commit_calls == 1
    assert fake_session.closed is True
    # New PartData registered with the actual change
    new_parts = [o for o in fake_session.added if isinstance(o, PartData)]
    assert len(new_parts) == 1
    assert new_parts[0].part_name_ru == 'NEW NAME'
    assert new_parts[0].version_number == 2
    assert new_parts[0].original_part_id == 'PRT_1'
    # PartToModel row added (activate)
    assert any(isinstance(o, PartToModel) for o in fake_session.added)


# ============================================================================
# GET /parts/<pn>/history
# ============================================================================

def test_history_with_valid_token_returns_200(
    patched_modify_client, auth_admin_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [
        _history_view_row(version_number=2),
        _history_view_row(version_number=1, is_active=False),
    ])

    response = patched_modify_client.get(
        '/api/mft/modify/parts/09120006/history',
        headers=auth_admin_headers,
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['part_number'] == '09120006'
    assert body['total_versions'] == 2
    assert len(body['history']) == 2
    # created_at preserved (AUDIT_FIELDS fix in base_display_api)
    assert body['history'][0]['created_at'] == '2026-01-01T09:00:00'


def test_history_not_found_returns_404(
    patched_modify_client, auth_admin_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [])
    response = patched_modify_client.get(
        '/api/mft/modify/parts/MISSING/history',
        headers=auth_admin_headers,
    )
    assert response.status_code == 404
    body = response.get_json()
    assert body['success'] is False
    assert 'not found' in body['error']


def test_history_viewer_can_read(
    patched_modify_client, auth_viewer_headers, fake_session
):
    """History is open to viewer, editor, admin."""
    fake_session.set_rows(PartHistoryView, [_history_view_row()])
    response = patched_modify_client.get(
        '/api/mft/modify/parts/09120006/history',
        headers=auth_viewer_headers,
    )
    assert response.status_code == 200


# ============================================================================
# GET /parts/<pn>/versions
# ============================================================================

def test_versions_with_valid_token_returns_200(
    patched_modify_client, auth_admin_headers, fake_session
):
    fake_session.set_execute_rows([
        _FakeRow(
            part_id='PRT_1',
            version_number=2,
            part_name='BOLT M8',
            part_weight_kg=Decimal('1.5'),
            created_at=datetime(2026, 1, 1, 9, 0, 0),
            supplier_name='NINGBO MINDA',
            is_active=True,
            deactivated_at=None,
        ),
    ])

    response = patched_modify_client.get(
        '/api/mft/modify/parts/09120006/versions',
        headers=auth_admin_headers,
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['total_versions'] == 1
    assert body['versions'][0]['version_number'] == 2
    # datetime -> ISO conversion in the endpoint
    assert body['versions'][0]['created_at'] == '2026-01-01T09:00:00'


# ============================================================================
# POST /parts/<pn>/versions/<v>/rollback
# ============================================================================

def test_rollback_bad_payload_returns_400(
    patched_modify_client, auth_editor_headers
):
    """Rollback handles ValidationError correctly (contrast with modify)."""
    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/versions/2/rollback',
        headers=auth_editor_headers,
        json={'model_code': 'unknown_model'},
    )
    assert response.status_code == 400
    body = response.get_json()
    assert body['success'] is False
    assert body['error'] == 'Validation error'
    assert 'model_code' in body['details']


def test_rollback_version_not_found_returns_404(
    patched_modify_client, auth_editor_headers, fake_session
):
    """Target version not in PartData -> 404."""
    fake_session.set_rows(PartData, [])  # no matching (part_number, version)

    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/versions/99/rollback',
        headers=auth_editor_headers,
        json={'model_code': 'jolion'},
    )
    assert response.status_code == 404
    body = response.get_json()
    assert body['success'] is False
    assert 'Version 99 not found' in body['error']


def test_rollback_no_active_version_returns_404(
    patched_modify_client, auth_editor_headers, fake_session
):
    """Target version found but no active version on the model -> 404."""
    target = SimpleNamespace(
        part_id='PRT_OLD',
        part_number='09120006',
        version_number=1,
    )
    fake_session.set_rows(PartData, [target])
    fake_session.set_rows(ActivePartsFullView, [])

    response = patched_modify_client.post(
        '/api/mft/modify/parts/09120006/versions/1/rollback',
        headers=auth_editor_headers,
        json={'model_code': 'jolion'},
    )
    assert response.status_code == 404
    body = response.get_json()
    assert 'No active version' in body['error']
