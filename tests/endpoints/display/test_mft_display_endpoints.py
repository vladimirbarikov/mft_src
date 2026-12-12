"""
Unit tests for the MFT Display API Flask endpoints.

Exercises the Flask layer end-to-end (routing, JWT auth, status -> HTTP
mapping) without touching a real PostgreSQL. Business logic is already
covered in test_mft_display_api.py; here we verify:
  - public endpoints (/, /health, /info/columns) return 200
  - protected endpoints reject requests without a valid Bearer token (401)
  - protected endpoints return canned data when a valid JWT is supplied
  - handle_api_response maps `status` to HTTP codes (404 for missing parts)
  - rate limiting is reset between tests so the 10/min limit never trips

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-08
Last Modified: 2026-12-08
License: MIT
Status: Development
"""
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

from database.views import ActivePartsFullView, PartHistoryView
from endpoints.auth import generate_token, ADMIN_ROLE, VIEWER_ROLE


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture(scope='module')
def flask_app():
    """
    Reuse the module-level `flask_app` built at import time by create_app().

    Building a second app via create_app() would re-run limiter.init_app()
    on the already-bound singleton, so we grab the existing one. create_app()
    itself is safe here: connect_to_database() was stubbed to return None
    in pytest_configure, so no real PostgreSQL is contacted.
    """
    from endpoints.display.mft_display_api import flask_app as app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def flask_client(flask_app):
    """Fresh test client per test, rate-limit storage cleared each time."""
    from endpoints.display.mft_display_api import limiter
    limiter.reset()
    return flask_app.test_client()


@pytest.fixture
def patched_client(flask_client, monkeypatch, make_display_api):
    """
    Flask test client with get_mft_api patched to a FakeSession-backed
    MFTDisplayAPI. Without this, every protected endpoint would
    short-circuit to 503 because connect_to_database() is stubbed to None.
    """
    import endpoints.display.mft_display_api as mft_module
    api = make_display_api()
    monkeypatch.setattr(mft_module, 'get_mft_api', lambda: api)
    return flask_client


@pytest.fixture
def auth_headers():
    """Real Bearer JWT for an admin user, signed with FLASK_SECRET_KEY."""
    token = generate_token('testuser', 'test@example.com', [ADMIN_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def viewer_auth_headers():
    """Real Bearer JWT for a viewer user — used to check created_at visibility."""
    token = generate_token('viewer', 'viewer@example.com', [VIEWER_ROLE])
    return {'Authorization': f'Bearer {token}'}


def _active_part_row(**overrides):
    """Same shape as the helper in test_mft_display_api.py."""
    defaults = dict(
        part_number="09120006",
        part_name="BOLT M8",
        part_weight_kg=Decimal("1.50"),
        version_number=1,
        is_active=True,
        supplier_name="NINGBO MINDA",
        localization="YES",
        city="NINGBO",
        street="INDUSTRIAL ROAD",
        model_code="CC7150BA24C",
        model_name="JOLION",
        configuration="COMFORT",
        part_per_vehicle=4,
        line_code="HAA102",
        line_name="ASSEMBLY LINE 1",
        workshop_code="AS",
        workshop_name="ASSEMBLY",
        box_type="RETURNABLE",
        box_weight_kg=Decimal("2.00"),
        box_length_mm=400,
        box_width_mm=300,
        box_height_mm=200,
        box_vol_m3=Decimal("0.0240"),
        box_area_m2=Decimal("0.1200"),
        box_stacking=5,
        part_per_box=100,
        pallet_type="NON-RETURNABLE",
        pallet_weight_kg=Decimal("15.00"),
        pallet_length_mm=1140,
        pallet_width_mm=1480,
        pallet_height_mm=620,
        pallet_vol_m3=Decimal("1.0460"),
        pallet_area_m2=Decimal("1.6872"),
        pallet_stacking=3,
        box_per_pallet=20,
        latest_breakpoint_number="BP001",
        latest_breakpoint_date=datetime(2026, 1, 15),
        latest_change_domain="supplier",
        latest_change_nature="business",
        latest_breakpoint_status="approved",
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _history_row(**overrides):
    """Same shape as the helper in test_mft_display_api.py."""
    defaults = dict(
        version_number=2,
        part_name="BOLT M8",
        supplier_name="NINGBO MINDA",
        model_code="CC7150BA24C",
        configuration="COMFORT",
        is_active=True,
        breakpoint_number="BP001",
        breakpoint_date=datetime(2026, 1, 15),
        change_source="automatic",
        change_domain="supplier",
        change_nature="business",
        change_action_type="UPDATE",
        created_at=datetime(2026, 1, 1, 9, 0, 0),
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# PUBLIC ENDPOINTS (no auth, no API call)
# ============================================================================

def test_documentation_endpoint_returns_200(flask_client):
    response = flask_client.get('/api/mft/display/')
    assert response.status_code == 200
    body = response.get_json()
    assert body['name'] == 'MFT Display API'
    assert '/api/mft/display/search' in body['endpoints']


def test_health_endpoint_returns_200(flask_client):
    """connect_to_database is stubbed to None -> degraded, but HTTP is still 200."""
    response = flask_client.get('/api/mft/display/health')
    assert response.status_code == 200
    body = response.get_json()
    assert body['service'] == 'MFT Display API'
    assert body['status'] in {'healthy', 'degraded'}


def test_info_columns_endpoint_returns_200(flask_client):
    response = flask_client.get('/api/mft/display/info/columns')
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert 'part' in body['columns']
    assert 'range' in body['columns']['part']


# ============================================================================
# AUTH GUARD (jwt_required short-circuits before the API class)
# ============================================================================

def test_search_without_token_returns_401(flask_client):
    response = flask_client.get('/api/mft/display/search')
    assert response.status_code == 401
    body = response.get_json()
    assert body['success'] is False
    assert 'Missing Authorization header' in body['error']


def test_search_with_malformed_header_returns_401(flask_client):
    response = flask_client.get(
        '/api/mft/display/search',
        headers={'Authorization': 'not-a-bearer-token'},
    )
    assert response.status_code == 401
    body = response.get_json()
    assert 'Invalid Authorization header format' in body['error']


def test_search_with_invalid_token_returns_401(flask_client):
    response = flask_client.get(
        '/api/mft/display/search',
        headers={'Authorization': 'Bearer totally.invalid.token'},
    )
    assert response.status_code == 401
    assert response.get_json()['success'] is False


def test_part_history_without_token_returns_401(flask_client):
    response = flask_client.get('/api/mft/display/parts/09120006/history')
    assert response.status_code == 401


# ============================================================================
# SEARCH (happy path + POST)
# ============================================================================

def test_search_get_with_valid_token_returns_200(
    patched_client, auth_headers, fake_session
):
    fake_session.set_rows(ActivePartsFullView, [_active_part_row()])

    response = patched_client.get(
        '/api/mft/display/search?part_number=0912',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['found'] is True
    assert body['total_records'] == 1
    assert body['data'][0]['PART_NUMBER'] == '09120006'


def test_search_post_with_json_body_returns_200(
    patched_client, auth_headers, fake_session
):
    fake_session.set_rows(ActivePartsFullView, [_active_part_row()])

    response = patched_client.post(
        '/api/mft/display/search',
        headers=auth_headers,
        json={'part_number': '0912'},
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['found'] is True


def test_search_no_matches_returns_200_with_found_false(
    patched_client, auth_headers, fake_session
):
    fake_session.set_rows(ActivePartsFullView, [])

    response = patched_client.get(
        '/api/mft/display/search?part_number=does-not-exist',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['found'] is False


# ============================================================================
# PART HISTORY & DETAILS (status -> HTTP mapping)
# ============================================================================

def test_part_history_with_valid_token_returns_200(
    patched_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [
        _history_row(version_number=2),
        _history_row(version_number=1, is_active=False),
    ])

    response = patched_client.get(
        '/api/mft/display/parts/09120006/history',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['total_versions'] == 2
    assert [h['version'] for h in body['history']] == [2, 1]


def test_part_history_not_found_returns_404(
    patched_client, auth_headers, fake_session
):
    fake_session.set_rows(PartHistoryView, [])

    response = patched_client.get(
        '/api/mft/display/parts/MISSING/history',
        headers=auth_headers,
    )

    assert response.status_code == 404
    assert response.get_json()['status'] == 'not_found'


def test_part_history_created_at_visible_to_viewer(
    patched_client, viewer_auth_headers, fake_session
):
    """
    Regression for the AUDIT_FIELDS fix: created_at must reach viewer users
    end-to-end through the Flask layer, not only the API class.
    """
    fake_session.set_rows(PartHistoryView, [_history_row()])

    response = patched_client.get(
        '/api/mft/display/parts/09120006/history',
        headers=viewer_auth_headers,
    )

    assert response.status_code == 200
    entry = response.get_json()['history'][0]
    assert entry['created_at'] == '2026-01-01T09:00:00'


def test_part_details_with_valid_token_returns_200(
    patched_client, auth_headers, fake_session
):
    fake_session.set_rows(ActivePartsFullView, [_active_part_row()])

    response = patched_client.get(
        '/api/mft/display/parts/09120006/details',
        headers=auth_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert body['data']['part_number'] == '09120006'


def test_part_details_not_found_returns_404(
    patched_client, auth_headers, fake_session
):
    fake_session.set_rows(ActivePartsFullView, [])

    response = patched_client.get(
        '/api/mft/display/parts/MISSING/details',
        headers=auth_headers,
    )

    assert response.status_code == 404
    assert response.get_json()['status'] == 'not_found'


# ============================================================================
# EXPORT — guard only (full Excel round-trip is out of scope here)
# ============================================================================

def test_export_without_filters_returns_400(
    patched_client, auth_headers
):
    response = patched_client.post(
        '/api/mft/display/export',
        headers=auth_headers,
        json={},
    )
    assert response.status_code == 400
    assert response.get_json()['status'] == 'bad_request'
