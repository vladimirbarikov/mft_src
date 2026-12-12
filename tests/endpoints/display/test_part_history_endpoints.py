"""
Unit tests for the Part History API Flask endpoints.

Exercises the Flask layer end-to-end (routing, JWT auth, status -> HTTP
mapping) without touching a real PostgreSQL. Business logic is covered
separately in test_part_history_api.py.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-09
Last Modified: 2026-12-09
License: MIT
Status: Development
"""
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

from database.views import PartHistoryView, PartChangeSummaryView
from endpoints.auth import generate_token, ADMIN_ROLE, VIEWER_ROLE


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture(scope='module')
def part_flask_app():
    """Reuse the module-level flask_app built at import time by create_app()."""
    from endpoints.display.part_history_api import flask_app as app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def part_flask_client(part_flask_app):
    """Fresh test client, rate-limit storage cleared each test."""
    from endpoints.display.part_history_api import limiter
    limiter.reset()
    return part_flask_app.test_client()


@pytest.fixture
def auth_headers():
    """Real Bearer JWT for an admin user."""
    token = generate_token('testuser', 'test@example.com', [ADMIN_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def viewer_auth_headers():
    """Real Bearer JWT for a viewer user — used for created_at regression."""
    token = generate_token('viewer', 'viewer@example.com', [VIEWER_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def patched_part_client(part_flask_client, monkeypatch, make_display_api):
    """
    Flask test client with get_part_history_api patched to a FakeSession-
    backed PartHistoryAPI.
    """
    import endpoints.display.part_history_api as part_module
    from endpoints.display.part_history_api import PartHistoryAPI
    api = make_display_api(PartHistoryAPI)
    monkeypatch.setattr(part_module, 'get_part_history_api', lambda: api)
    return part_flask_client


def _history_row(**overrides):
    """Same shape as the helper in test_part_history_api.py."""
    defaults = dict(
        part_id="PRT_1",
        part_number="09120006",
        version_number=2,
        part_name="BOLT M8",
        part_weight_kg=Decimal("1.50"),
        created_at=datetime(2026, 1, 1, 9, 0, 0),
        supplier_name="NINGBO MINDA",
        localization="YES",
        model_code="CC7150BA24C",
        configuration="COMFORT",
        is_active=True,
        deactivated_at=None,
        breakpoint_id="BPT_1",
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        breakpoint_status="approved",
        description="Supplier change",
        solution="Switch supplier",
        batch_plan="PLAN01",
        batch_fact="FACT01",
        change_source="automatic",
        change_domain="supplier",
        change_nature="business",
        change_action_type="UPDATE",
        transition_new_part_id="PRT_1",
        transition_old_part_id="PRT_1",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _summary_row(**overrides):
    """Same shape as the helper in test_part_history_api.py."""
    defaults = dict(
        part_number="09120006",
        total_changes=3,
        manual_changes=1,
        automatic_changes=2,
        latest_change_date=datetime(2026, 1, 15),
        latest_breakpoint_number="BP001",
        domains_affected="supplier, packaging",
        total_versions=2,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# PUBLIC ENDPOINTS
# ============================================================================

def test_documentation_endpoint_returns_200(part_flask_client):
    response = part_flask_client.get('/api/part/history/')
    assert response.status_code == 200
    body = response.get_json()
    assert body['name'] == 'Part History API'
    assert '/api/part/history/{part_number}/history' in body['endpoints']


def test_health_endpoint_returns_200(part_flask_client):
    response = part_flask_client.get('/api/part/history/health')
    assert response.status_code == 200
    body = response.get_json()
    assert body['service'] == 'Part History API'
    assert body['status'] in {'healthy', 'degraded'}


# ============================================================================
# AUTH GUARD (jwt_required short-circuits before the API class)
# ============================================================================

def test_history_without_token_returns_401(part_flask_client):
    response = part_flask_client.get('/api/part/history/09120006/history')
    assert response.status_code == 401


def test_versions_without_token_returns_401(part_flask_client):
    response = part_flask_client.get('/api/part/history/09120006/versions')
    assert response.status_code == 401


def test_timeline_without_token_returns_401(part_flask_client):
    response = part_flask_client.get('/api/part/history/09120006/timeline')
    assert response.status_code == 401


def test_changes_without_token_returns_401(part_flask_client):
    response = part_flask_client.get('/api/part/history/09120006/changes')
    assert response.status_code == 401


# ============================================================================
# HISTORY
# ============================================================================

def test_history_with_valid_token_returns_200(
    patched_part_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [_history_row()])
    fake_session.set_rows(PartChangeSummaryView, [_summary_row()])

    response = patched_part_client.get(
        '/api/part/history/09120006/history',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['part_number'] == '09120006'
    assert body['total_versions'] == 2
    assert len(body['history']) == 1


def test_history_not_found_returns_404(
    patched_part_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [])

    response = patched_part_client.get(
        '/api/part/history/MISSING/history',
        headers=auth_headers,
    )

    assert response.status_code == 404
    assert response.get_json()['status'] == 'not_found'


def test_history_created_at_visible_to_viewer(
    patched_part_client, viewer_auth_headers, fake_session
):
    """
    Regression for the AUDIT_FIELDS fix: created_at must reach viewer users
    end-to-end through the Flask layer.
    """
    fake_session.set_rows(PartHistoryView, [_history_row()])
    fake_session.set_rows(PartChangeSummaryView, [_summary_row()])

    response = patched_part_client.get(
        '/api/part/history/09120006/history',
        headers=viewer_auth_headers,
    )

    assert response.status_code == 200
    entry = response.get_json()['history'][0]
    assert entry['created_at'] == '2026-01-01T09:00:00'


# ============================================================================
# VERSIONS
# ============================================================================

def test_versions_with_valid_token_returns_200(
    patched_part_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [_history_row()])

    response = patched_part_client.get(
        '/api/part/history/09120006/versions',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['total_versions'] == 1
    assert len(body['versions']) == 1


def test_versions_not_found_returns_404(
    patched_part_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [])

    response = patched_part_client.get(
        '/api/part/history/MISSING/versions',
        headers=auth_headers,
    )

    assert response.status_code == 404


# ============================================================================
# TIMELINE
# ============================================================================

def test_timeline_with_valid_token_returns_200(
    patched_part_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [_history_row()])

    response = patched_part_client.get(
        '/api/part/history/09120006/timeline',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['total_events'] == 1
    assert body['timeline'][0]['date'] == '2026-01-15T00:00:00'


# ============================================================================
# CHANGES BY BREAKPOINT
# ============================================================================

def test_changes_with_valid_token_returns_200(
    patched_part_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [_history_row()])

    response = patched_part_client.get(
        '/api/part/history/09120006/changes',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['total_breakpoints'] == 1
    assert body['breakpoints'][0]['breakpoint_number'] == 'BP001'
