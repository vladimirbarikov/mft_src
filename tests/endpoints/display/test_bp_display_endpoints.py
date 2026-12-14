"""
Unit tests for the BP Display API Flask endpoints.

Exercises the Flask layer end-to-end (routing, JWT auth, status -> HTTP
mapping) without touching a real PostgreSQL. Business logic is covered
separately in test_bp_display_api.py.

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

from database.views import (
    BreakpointDetailsView,
    PartsByBreakpointView,
    BreakpointSummaryView,
    BreakpointChangesSummaryView,
)
from endpoints.auth import generate_token, ADMIN_ROLE


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture(scope='module')
def bp_flask_app():
    """
    Reuse the module-level `flask_app` built at import time by create_app().

    Building a second app via create_app() would re-run limiter.init_app()
    on the already-bound singleton. create_app() is safe here:
    connect_to_database() was stubbed to return None in pytest_configure.
    """
    from endpoints.display.bp_display_api import flask_app as app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def bp_flask_client(bp_flask_app):
    """Fresh test client per test, rate-limit storage cleared each time."""
    from endpoints.display.bp_display_api import limiter
    limiter.reset()
    return bp_flask_app.test_client()


@pytest.fixture
def auth_headers():
    """Real Bearer JWT for an admin user, signed with FLASK_SECRET_KEY."""
    token = generate_token('testuser', 'test@example.com', [ADMIN_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def patched_bp_client(bp_flask_client, monkeypatch, make_display_api):
    """
    Flask test client with get_bp_api patched to a FakeSession-backed
    BPDisplayAPI. Without this, every protected endpoint would
    short-circuit to 503 because connect_to_database() is stubbed to None.
    """
    import endpoints.display.bp_display_api as bp_module
    from endpoints.display.bp_display_api import BPDisplayAPI
    api = make_display_api(BPDisplayAPI)
    monkeypatch.setattr(bp_module, 'get_bp_api', lambda: api)
    return bp_flask_client


def _bp_details_row(**overrides):
    """Same shape as the helper in test_bp_display_api.py."""
    defaults = dict(
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        breakpoint_status="approved",
        change_domain="supplier",
        change_nature="business",
        description="Supplier change",
        solution="Switch to new supplier",
        source="automatic",
        batch_plan="PLAN01",
        batch_fact="FACT01",
        created_at=datetime(2026, 1, 1, 9, 0, 0),
        new_parts_count=1,
        old_parts_count=1,
        models_affected_count=2,
        models_affected="CC7150BA24C, CC6450BA26B",
        add_count=1,
        delete_count=0,
        update_count=0,
        replace_count=1,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _parts_by_bp_row(**overrides):
    """Same shape as the helper in test_bp_display_api.py."""
    defaults = dict(
        breakpoint_number="BP001",
        action_type="REPLACE",
        model_code="CC7150BA24C",
        model_name="JOLION",
        old_part_id="PRT_OLD",
        old_part_number="09120006",
        old_part_name="BOLT M8",
        old_version_number=1,
        old_supplier_name="NINGBO MINDA",
        old_part_weight_kg=Decimal("1.50"),
        new_part_id="PRT_NEW",
        new_part_number="1000100XKN04A",
        new_part_name="BOLT M10",
        new_version_number=2,
        new_supplier_name="NOBO AUTOMOTIVE",
        new_part_weight_kg=Decimal("2.00"),
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _summary_row(**overrides):
    """Same shape as the helper in test_bp_display_api.py."""
    defaults = dict(
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        breakpoint_status="approved",
        change_domain="supplier",
        change_nature="business",
        source="automatic",
        description="Supplier change",
        new_parts_count=1,
        old_parts_count=1,
        add_count=1,
        delete_count=0,
        update_count=0,
        replace_count=1,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# PUBLIC ENDPOINTS
# ============================================================================

def test_documentation_endpoint_returns_200(bp_flask_client):
    response = bp_flask_client.get('/api/bp/display/')
    assert response.status_code == 200
    body = response.get_json()
    assert body['name'] == 'BP Display API'
    assert '/api/bp/display/search' in body['endpoints']


def test_health_endpoint_returns_200(bp_flask_client):
    response = bp_flask_client.get('/api/bp/display/health')
    assert response.status_code == 200
    body = response.get_json()
    assert body['service'] == 'BP Display API'
    assert body['status'] in {'healthy', 'degraded'}


# ============================================================================
# AUTH GUARD (jwt_required short-circuits before the API class)
# ============================================================================

def test_history_without_token_returns_401(bp_flask_client):
    response = bp_flask_client.get('/api/bp/display/BP001/history')
    assert response.status_code == 401
    assert response.get_json()['success'] is False


def test_search_without_token_returns_401(bp_flask_client):
    response = bp_flask_client.get('/api/bp/display/search')
    assert response.status_code == 401


def test_stats_without_token_returns_401(bp_flask_client):
    response = bp_flask_client.get('/api/bp/display/stats')
    assert response.status_code == 401


def test_details_without_token_returns_401(bp_flask_client):
    response = bp_flask_client.get('/api/bp/display/BP001/details')
    assert response.status_code == 401


# ============================================================================
# HISTORY
# ============================================================================

def test_history_with_valid_token_returns_200(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])
    fake_session.set_rows(PartsByBreakpointView, [_parts_by_bp_row()])

    response = patched_bp_client.get(
        '/api/bp/display/BP001/history',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['breakpoint']['number'] == 'BP001'
    assert body['total_parts_affected'] == 1


def test_history_not_found_returns_404(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointDetailsView, [])

    response = patched_bp_client.get(
        '/api/bp/display/MISSING/history',
        headers=auth_headers,
    )

    assert response.status_code == 404
    assert response.get_json()['status'] == 'not_found'


# ============================================================================
# SEARCH
# ============================================================================

def test_search_get_with_valid_token_returns_200(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])

    response = patched_bp_client.get(
        '/api/bp/display/search?breakpoint_number=BP',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['found'] is True
    assert body['total_records'] == 1


def test_search_post_with_json_body_returns_200(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])

    response = patched_bp_client.post(
        '/api/bp/display/search',
        headers=auth_headers,
        json={'breakpoint_number': 'BP'},
    )

    assert response.status_code == 200
    assert response.get_json()['found'] is True


def test_search_no_matches_returns_200_with_found_false(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointDetailsView, [])

    response = patched_bp_client.get(
        '/api/bp/display/search?breakpoint_number=ZZZ',
        headers=auth_headers,
    )

    assert response.status_code == 200
    assert response.get_json()['found'] is False


# ============================================================================
# STATISTICS
# ============================================================================

def test_stats_with_valid_token_returns_200(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointSummaryView, [_summary_row()])
    fake_session.set_rows(BreakpointChangesSummaryView, [])

    response = patched_bp_client.get(
        '/api/bp/display/stats',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['statistics']['total_breakpoints'] == 1
    assert body['monthly_trend'] == []


# ============================================================================
# DETAILS
# ============================================================================

def test_details_with_valid_token_returns_200(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointDetailsView, [_bp_details_row()])

    response = patched_bp_client.get(
        '/api/bp/display/BP001/details',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['data']['breakpoint_number'] == 'BP001'


def test_details_not_found_returns_404(
    patched_bp_client, auth_headers, fake_session
):
    fake_session.set_rows(BreakpointDetailsView, [])

    response = patched_bp_client.get(
        '/api/bp/display/MISSING/details',
        headers=auth_headers,
    )

    assert response.status_code == 404
