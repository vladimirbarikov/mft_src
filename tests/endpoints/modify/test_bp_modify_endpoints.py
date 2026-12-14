"""
Unit tests for the BP Modify API Flask endpoints.

Exercises the Flask layer end-to-end (routing, JWT auth, role guards,
status -> HTTP mapping) without touching a real PostgreSQL. Business
logic is covered separately in test_bp_modify_api.py.

THREE EXPECTED FAILURES in this file before the fix:
  - test_modify_breakpoint_with_bad_payload_returns_400
  - test_status_with_bad_payload_returns_400
  - test_create_notification_with_bad_payload_returns_400
All three expose the same bug: schema.load() is called outside any
try/except in bp_modify_api.py, so ValidationError propagates to
handle_api_response's generic `except Exception` -> HTTP 500 instead
of 400. Same pattern as the mft_modify_api.py bug fixed earlier.

Version: 1.0.1
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-11
Last Modified: 2026-12-14
License: MIT
Status: Development
"""
from datetime import datetime
from types import SimpleNamespace

import pytest

from database.database import (
    BreakpointData,
    NotificationData,
    PartToBreakpoint,
)
from endpoints.auth import (
    generate_token,
    ADMIN_ROLE,
    EDITOR_ROLE,
    VIEWER_ROLE,
)


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture(scope='module')
def bp_modify_flask_app():
    """Reuse the module-level flask_app built at import time by create_modify_app()."""
    from endpoints.modify.bp_modify_api import flask_app as app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def bp_modify_flask_client(bp_modify_flask_app):
    """Fresh test client per test, rate-limit storage cleared each time."""
    from endpoints.modify.base_modify_api import limiter
    limiter.reset()
    return bp_modify_flask_app.test_client()


@pytest.fixture
def patched_bp_modify_client(bp_modify_flask_client, monkeypatch, fake_session):
    """Flask test client with get_db_session patched to the shared FakeSession."""
    import endpoints.modify.bp_modify_api as bp_module
    monkeypatch.setattr(bp_module, 'get_db_session', lambda: fake_session)
    return bp_modify_flask_client


@pytest.fixture
def auth_admin_headers():
    token = generate_token('admin', 'admin@example.com', [ADMIN_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def auth_editor_headers():
    token = generate_token('editor', 'editor@example.com', [EDITOR_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def auth_viewer_headers():
    token = generate_token('viewer', 'viewer@example.com', [VIEWER_ROLE])
    return {'Authorization': f'Bearer {token}'}


def _make_bp(**overrides):
    defaults = dict(
        breakpoint_id='BPT_1',
        breakpoint_number='BP001',
        breakpoint_date_fact=None,
        breakpoint_date_plan=None,
        breakpoint_date_feedback=None,
        breakpoint_status='approved',
        batch_plan=None, batch_fact=None, batch_feedback=None,
        description_ru=None, description_ch=None,
        solution_ru=None, solution_ch=None,
        comments=None, change_domain=None, change_nature=None,
        created_by_user_id=None, updated_by_user_id=None,
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _make_notification(**overrides):
    defaults = dict(
        notification_id='NTF_1',
        breakpoint_id='BPT_1',
        notification_date=datetime(2026, 1, 20).date(),
        unproduced_batches_note=None,
        source_file=None, approved_file=None, feedback_file=None,
        created_at=datetime(2026, 1, 20, 9, 0, 0),
    )
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ============================================================================
# PUBLIC ENDPOINTS
# ============================================================================

def test_documentation_endpoint_returns_200(bp_modify_flask_client):
    response = bp_modify_flask_client.get('/api/bp/modify/')
    assert response.status_code == 200
    body = response.get_json()
    assert body['name'] == 'BP Modify API'
    assert '/api/bp/modify/breakpoints/{breakpoint_number}' in body['endpoints']


def test_health_endpoint_returns_503_when_db_down(bp_modify_flask_client):
    """check_connection stubbed to False + get_engine() -> None -> 503."""
    response = bp_modify_flask_client.get('/api/bp/modify/health')
    assert response.status_code == 503
    body = response.get_json()
    assert body['status'] == 'degraded'
    assert body['service'] == 'BP Modify API'


def test_auth_token_endpoint_returns_200(bp_modify_flask_client):
    response = bp_modify_flask_client.post(
        '/api/bp/modify/auth/token',
        json={'username': 'u', 'email': 'u@x', 'roles': ['viewer']},
    )
    assert response.status_code == 200
    body = response.get_json()
    assert body['success'] is True
    assert 'token' in body


# ============================================================================
# AUTH GUARDS
# ============================================================================

def test_get_layout_without_token_returns_401(bp_modify_flask_client):
    r = bp_modify_flask_client.get('/api/bp/modify/breakpoints/BP001')
    assert r.status_code == 401


def test_search_without_token_returns_401(bp_modify_flask_client):
    r = bp_modify_flask_client.get('/api/bp/modify/breakpoints/search')
    assert r.status_code == 401


def test_modify_without_token_returns_401(bp_modify_flask_client):
    r = bp_modify_flask_client.post(
        '/api/bp/modify/breakpoints/BP001/modify',
        json={'changes': {'description_ru': 'x'}, 'change_reason': 'reason text'},
    )
    assert r.status_code == 401


def test_status_without_token_returns_401(bp_modify_flask_client):
    r = bp_modify_flask_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        json={'target_status': 'published'},
    )
    assert r.status_code == 401


def test_create_notification_without_token_returns_401(bp_modify_flask_client):
    r = bp_modify_flask_client.post(
        '/api/bp/modify/breakpoints/BP001/notification',
        json={'notification_date': '2026-01-20'},
    )
    assert r.status_code == 401


def test_get_notification_without_token_returns_401(bp_modify_flask_client):
    r = bp_modify_flask_client.get('/api/bp/modify/breakpoints/BP001/notification')
    assert r.status_code == 401


def test_modify_with_viewer_role_returns_403(
    patched_bp_modify_client, auth_viewer_headers
):
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/modify',
        headers=auth_viewer_headers,
        json={'changes': {'description_ru': 'x'}, 'change_reason': 'reason text'},
    )
    assert r.status_code == 403


def test_status_with_viewer_role_returns_403(
    patched_bp_modify_client, auth_viewer_headers
):
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        headers=auth_viewer_headers,
        json={'target_status': 'published'},
    )
    assert r.status_code == 403


def test_create_notification_with_viewer_role_returns_403(
    patched_bp_modify_client, auth_viewer_headers
):
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/notification',
        headers=auth_viewer_headers,
        json={'notification_date': '2026-01-20'},
    )
    assert r.status_code == 403


# ============================================================================
# GET /breakpoints/<bpno>  (layout)
# ============================================================================

def test_get_layout_returns_200(
    patched_bp_modify_client, auth_viewer_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp()])
    fake_session.set_rows(PartToBreakpoint, [])

    r = patched_bp_modify_client.get(
        '/api/bp/modify/breakpoints/BP001',
        headers=auth_viewer_headers,
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert body['breakpoint_number'] == 'BP001'
    assert body['total_rows'] == 0


def test_get_layout_not_found_returns_404(
    patched_bp_modify_client, auth_viewer_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [])
    r = patched_bp_modify_client.get(
        '/api/bp/modify/breakpoints/MISSING',
        headers=auth_viewer_headers,
    )
    assert r.status_code == 404


# ============================================================================
# GET /breakpoints/search
# ============================================================================

def test_search_returns_200(
    patched_bp_modify_client, auth_viewer_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [])
    r = patched_bp_modify_client.get(
        '/api/bp/modify/breakpoints/search',
        headers=auth_viewer_headers,
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert body['total_rows'] == 0
    assert body['limit'] == 100
    assert body['offset'] == 0


def test_search_bad_filter_returns_400(
    patched_bp_modify_client, auth_viewer_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [])
    r = patched_bp_modify_client.get(
        '/api/bp/modify/breakpoints/search?bogus_filter=x',
        headers=auth_viewer_headers,
    )
    assert r.status_code == 400
    body = r.get_json()
    assert 'Unknown filter' in body['error']


# ============================================================================
# POST /breakpoints/<bpno>/modify — BUG: expects 400, currently gets 500
# ============================================================================

def test_modify_breakpoint_with_bad_payload_returns_400(
    patched_bp_modify_client, auth_editor_headers
):
    """
    BUG: modify_breakpoint calls schema.load(request.json) outside any
    try/except ValidationError. Marshmallow raises on missing 'changes'
    or 'change_reason', which propagates to handle_api_response's
    generic `except Exception` -> 500. Expected: 400 with details.
    """
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/modify',
        headers=auth_editor_headers,
        json={},  # missing required 'changes' and 'change_reason'
    )
    assert r.status_code == 400, (
        f"BUG: expected 400 for ValidationError, got {r.status_code}. "
        f"Body: {r.get_json()}. "
        f"Fix: wrap schema.load() in try/except ValidationError "
        f"inside modify_breakpoint."
    )
    body = r.get_json()
    assert body['success'] is False
    assert body.get('error') == 'Validation error'


def test_modify_breakpoint_not_found_returns_404(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [])
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/MISSING/modify',
        headers=auth_editor_headers,
        json={'changes': {'description_ru': 'x'}, 'change_reason': 'reason text'},
    )
    assert r.status_code == 404


def test_modify_breakpoint_no_actual_change_returns_200(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp(description_ru='Same')])
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/modify',
        headers=auth_editor_headers,
        json={
            'changes': {'description_ru': 'Same'},
            'change_reason': 'Same value, no change',
        },
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert body['changes_applied'] == {}


def test_modify_breakpoint_happy_path_returns_200(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp(description_ru='Old')])
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/modify',
        headers=auth_editor_headers,
        json={
            'changes': {'description_ru': 'New'},
            'change_reason': 'Corrected typo',
        },
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert body['changes_applied']['description_ru'] == {
        'old': 'Old', 'new': 'New'
    }
    assert fake_session.commit_calls == 1
    assert fake_session.closed is True


# ============================================================================
# POST /breakpoints/<bpno>/status
# ============================================================================

def test_status_with_bad_payload_returns_400(
    patched_bp_modify_client, auth_editor_headers
):
    """
    BUG: change_breakpoint_status calls schema.load(request.json or {})
    outside try/except. ValidationError -> 500.
    """
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        headers=auth_editor_headers,
        json={'target_status': 'invalid'},
    )
    assert r.status_code == 400, (
        f"BUG: expected 400 for ValidationError, got {r.status_code}. "
        f"Body: {r.get_json()}. "
        f"Fix: wrap schema.load() in try/except ValidationError "
        f"inside change_breakpoint_status."
    )


def test_status_wrong_transition_returns_400(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    """published -> published is rejected (must be approved -> published)."""
    fake_session.set_rows(BreakpointData, [_make_bp(breakpoint_status='published')])
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        headers=auth_editor_headers,
        json={'target_status': 'published'},
    )
    assert r.status_code == 400
    body = r.get_json()
    assert "Transition approved -> published only" in body['error']


def test_status_published_without_notification_returns_400(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp(breakpoint_status='approved')])
    fake_session.set_rows(NotificationData, [])

    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        headers=auth_editor_headers,
        json={'target_status': 'published'},
    )
    assert r.status_code == 400
    assert 'Switch notification is required' in r.get_json()['error']


def test_status_published_happy_path_returns_200(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp(breakpoint_status='approved')])
    fake_session.set_rows(NotificationData, [_make_notification()])

    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        headers=auth_editor_headers,
        json={'target_status': 'published'},
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['old_status'] == 'approved'
    assert body['new_status'] == 'published'
    assert body['notification_id'] == 'NTF_1'


def test_status_closed_without_confirm_feedback_returns_400(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp(breakpoint_status='published')])
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        headers=auth_editor_headers,
        json={'target_status': 'closed'},  # no confirm_feedback
    )
    assert r.status_code == 400
    assert 'confirm_feedback=true is required' in r.get_json()['error']


def test_status_closed_happy_path_returns_200(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp(breakpoint_status='published')])
    fake_session.set_rows(PartToBreakpoint, [])  # no ptb rows -> empty summary
    fake_session.set_execute_rowcount(0)

    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/status',
        headers=auth_editor_headers,
        json={'target_status': 'closed', 'confirm_feedback': True},
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['old_status'] == 'published'
    assert body['new_status'] == 'closed'
    assert body['apply_summary']['transitions_processed'] == 0


# ============================================================================
# POST /breakpoints/<bpno>/notification
# ============================================================================

def test_create_notification_with_bad_payload_returns_400(
    patched_bp_modify_client, auth_editor_headers
):
    """
    BUG: create_notification calls schema.load(request.json or {}) outside
    try/except. Missing required 'notification_date' -> 500.
    """
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/notification',
        headers=auth_editor_headers,
        json={},  # missing notification_date
    )
    assert r.status_code == 400, (
        f"BUG: expected 400 for ValidationError, got {r.status_code}. "
        f"Body: {r.get_json()}. "
        f"Fix: wrap schema.load() in try/except ValidationError "
        f"inside create_notification."
    )


def test_create_notification_not_found_returns_404(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [])
    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/MISSING/notification',
        headers=auth_editor_headers,
        json={'notification_date': '2026-01-20'},
    )
    assert r.status_code == 404


def test_create_notification_duplicate_returns_409(
    patched_bp_modify_client, auth_editor_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp()])
    fake_session.set_rows(NotificationData, [_make_notification()])

    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/notification',
        headers=auth_editor_headers,
        json={'notification_date': '2026-01-20'},
    )
    assert r.status_code == 409
    assert 'already exists' in r.get_json()['error']


def test_create_notification_returns_201(
    patched_bp_modify_client, auth_editor_headers, fake_session, monkeypatch
):
    import endpoints.modify.bp_modify_api as bp_module

    class _FakeNotification:
        """
        Replaces NotificationData so we can set a stable ID without a DB.

        `breakpoint_id` is declared at class level because
        BPModifyService.get_notification() builds a WHERE clause via
        `NotificationData.breakpoint_id == bp_id` — SQLAlchemy's
        Column.__eq__ is invoked on the class attribute, not on an
        instance. Real NotificationData provides it as a Column;
        the fake must mirror that access pattern.
        """
        breakpoint_id = None   # class-level: SQL-style column access

        def __init__(self):
            self.notification_id = 'NTF_TEST_001'
            self.breakpoint_id = None
            self.notification_date = None
            self.unproduced_batches_note = None
            self.source_file = None
            self.approved_file = None
            self.feedback_file = None
            self.created_at = None
            self.updated_at = None

    monkeypatch.setattr(bp_module, 'NotificationData', _FakeNotification)
    fake_session.set_rows(BreakpointData, [_make_bp()])
    fake_session.set_rows(NotificationData, [])

    r = patched_bp_modify_client.post(
        '/api/bp/modify/breakpoints/BP001/notification',
        headers=auth_editor_headers,
        json={'notification_date': '2026-01-20',
              'unproduced_batches_note': 'note'},
    )
    assert r.status_code == 201
    body = r.get_json()
    assert body['success'] is True
    assert body['notification_id'] == 'NTF_TEST_001'
    assert body['notification_date'] == '2026-01-20'
    added = [o for o in fake_session.added if isinstance(o, _FakeNotification)]
    assert len(added) == 1
    assert added[0].breakpoint_id == 'BPT_1'
    assert added[0].unproduced_batches_note == 'note'


# ============================================================================
# GET /breakpoints/<bpno>/notification
# ============================================================================

def test_get_notification_returns_200(
    patched_bp_modify_client, auth_viewer_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp()])
    fake_session.set_rows(NotificationData, [_make_notification()])

    r = patched_bp_modify_client.get(
        '/api/bp/modify/breakpoints/BP001/notification',
        headers=auth_viewer_headers,
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['notification']['notification_id'] == 'NTF_1'
    assert body['notification']['has_source_file'] is False
    assert body['notification']['has_approved_file'] is False
    assert body['notification']['has_feedback_file'] is False


def test_get_notification_missing_returns_404(
    patched_bp_modify_client, auth_viewer_headers, fake_session
):
    fake_session.set_rows(BreakpointData, [_make_bp()])
    fake_session.set_rows(NotificationData, [])

    r = patched_bp_modify_client.get(
        '/api/bp/modify/breakpoints/BP001/notification',
        headers=auth_viewer_headers,
    )
    assert r.status_code == 404
    assert 'No notification' in r.get_json()['error']
