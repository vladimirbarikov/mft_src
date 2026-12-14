"""
Unit tests for user_manager_api.py (Flask endpoints).

Standalone Flask app (no blueprint, no handle_api_response decorator,
no rate limiting) — unlike other API modules. Two DB layers:
  - admin PG connection (create_engine, used for pg_roles queries)
  - application DB session (get_db_session, used for UserData)

Both are monkeypatched. DatabaseAdmin/Editor/Viewer (from
database.user_roles) are also patched because create_db_user() talks
to a real PostgreSQL. generate_password_hash runs for real (fast,
deterministic enough for assertions).

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+
Maintainer: PLD Engineering Center
Created: 2026-12-12
Last Modified: 2026-12-11
License: MIT
Status: Development
"""
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError

from database.database import UserData, UserRoleData, DepartmentData
from endpoints.auth import (
    generate_token,
    ADMIN_ROLE,
    EDITOR_ROLE,
    VIEWER_ROLE,
)


# ============================================================================
# FAKE ENGINE / CONNECTION / CURSOR
# ============================================================================

class _FakeCursor:
    """Minimal stand-in for a SQLAlchemy CursorResult."""

    def __init__(self, rows=None, one=None):
        self._rows = rows or []
        # `one` overrides fetchone(); default -> first row or None
        self._one = one if one is not None else (
            self._rows[0] if self._rows else None
        )

    def fetchone(self):
        return self._one

    def fetchall(self):
        return list(self._rows)

    def __iter__(self):
        return iter(self._rows)


class _FakeConnection:
    def __init__(self, engine):
        self._engine = engine

    def execute(self, query, params=None):
        return self._engine._next_result(str(query), params)  # pylint: disable=protected-access

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class _FakeEngine:
    """Scripted engine: responses are returned in order per execute() call."""

    def __init__(self, responses=None):
        self._responses = list(responses or [])
        self._idx = 0
        self.disposed = False
        self.executed_queries = []

    def connect(self):
        return _FakeConnection(self)

    def dispose(self):
        self.disposed = True

    def _next_result(self, query_str, params):
        self.executed_queries.append((query_str, params))
        if self._idx < len(self._responses):
            result = self._responses[self._idx]
            self._idx += 1
            return result
        return _FakeCursor()


def _raising_create_engine(*_a, **_kw):
    """Stand-in for create_engine that fails at connection time."""
    raise OperationalError('create_engine', params=None, orig=Exception('boom'))


def _fake_db_user_class():
    """Factory for DatabaseAdmin/Editor/Viewer replacement."""
    class _FakeDBUser:
        def __init__(self, username, password, description=''):
            self.username = username
            self.password = password
            self.description = description

        def create_db_user(self):
            return True

        def get_connection_string(self):
            return f"postgresql://{self.username}:***@host:5432/db"
    return _FakeDBUser


def _fake_db_user_class_that_fails():
    class _FakeDBUserFail:
        def __init__(self, username, password, description=''):
            self.username = username

        def create_db_user(self):
            return False

        def get_connection_string(self):
            return ''
    return _FakeDBUserFail


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture(scope='module')
def user_manager_app():
    """Module-level Flask app from user_manager_api."""
    from endpoints.auth.user_manager_api import app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def user_manager_client(user_manager_app):
    return user_manager_app.test_client()


@pytest.fixture
def auth_admin_headers():
    token = generate_token('admin', 'a@x', [ADMIN_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def auth_editor_headers():
    token = generate_token('editor', 'e@x', [EDITOR_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def auth_viewer_headers():
    token = generate_token('viewer', 'v@x', [VIEWER_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def patch_pg_users(monkeypatch):
    """Patch DatabaseAdmin/Editor/Viewer with a working fake."""
    import endpoints.auth.user_manager_api as um_module
    fake_cls = _fake_db_user_class()
    monkeypatch.setattr(um_module, 'DatabaseAdmin', fake_cls)
    monkeypatch.setattr(um_module, 'DatabaseEditor', fake_cls)
    monkeypatch.setattr(um_module, 'DatabaseViewer', fake_cls)
    return fake_cls


# ============================================================================
# AUTH GUARDS
# ============================================================================

def test_create_without_token_returns_401(user_manager_client):
    r = user_manager_client.post('/api/users/create', json={})
    assert r.status_code == 401


def test_create_with_editor_returns_403(
    user_manager_client, auth_editor_headers
):
    r = user_manager_client.post(
        '/api/users/create', headers=auth_editor_headers, json={}
    )
    assert r.status_code == 403


def test_test_connection_without_token_returns_401(user_manager_client):
    r = user_manager_client.get('/api/users/test-connection/u')
    assert r.status_code == 401


def test_list_without_token_returns_401(user_manager_client):
    r = user_manager_client.get('/api/users/list')
    assert r.status_code == 401


def test_delete_without_token_returns_401(user_manager_client):
    r = user_manager_client.delete('/api/users/delete/u')
    assert r.status_code == 401


# ============================================================================
# POST /api/users/create
# ============================================================================

def test_create_non_json_returns_415(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        data='not-json',
        content_type='text/plain',
    )
    assert r.status_code == 415
    assert 'application/json' in r.get_json()['error']


def test_create_empty_body_returns_400(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.post(
        '/api/users/create', headers=auth_admin_headers, json={}
    )
    assert r.status_code == 400


def test_create_missing_email_returns_400(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'u', 'password': 'p', 'role': 'admin'},
    )
    assert r.status_code == 400
    assert 'email' in r.get_json()['error']


def test_create_invalid_role_returns_400(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'u', 'password': 'p', 'role': 'god',
              'email': 'e@x'},
    )
    assert r.status_code == 400
    assert 'Invalid role' in r.get_json()['error']


def test_create_too_long_username_returns_400(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'x' * 51, 'password': 'p', 'role': 'admin',
              'email': 'e@x'},
    )
    assert r.status_code == 400


def test_create_empty_password_returns_400(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'u', 'password': '', 'role': 'admin',
              'email': 'e@x'},
    )
    assert r.status_code == 400


def test_create_pg_failure_returns_500(
    user_manager_client, auth_admin_headers, monkeypatch
):
    """DatabaseAdmin.create_db_user() returns False -> 500."""
    import endpoints.auth.user_manager_api as um_module
    fake_cls = _fake_db_user_class_that_fails()
    monkeypatch.setattr(um_module, 'DatabaseAdmin', fake_cls)
    monkeypatch.setattr(um_module, 'DatabaseEditor', fake_cls)
    monkeypatch.setattr(um_module, 'DatabaseViewer', fake_cls)

    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'u', 'password': 'p', 'role': 'admin',
              'email': 'e@x'},
    )
    assert r.status_code == 500
    assert 'Failed to create PG user' in r.get_json()['error']


def test_create_user_exists_in_app_db_returns_409(
    user_manager_client, auth_admin_headers, patch_pg_users,
    fake_session, monkeypatch,
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'get_db_session', lambda: fake_session)
    fake_session.set_rows(UserData, [SimpleNamespace(username='u')])

    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'u', 'password': 'p', 'role': 'admin',
              'email': 'e@x'},
    )
    assert r.status_code == 409
    assert 'already exists' in r.get_json()['error']


def test_create_role_not_in_db_returns_500(
    user_manager_client, auth_admin_headers, patch_pg_users,
    fake_session, monkeypatch,
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'get_db_session', lambda: fake_session)
    fake_session.set_rows(UserData, [])
    fake_session.set_rows(UserRoleData, [])  # role missing

    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'u', 'password': 'p', 'role': 'admin',
              'email': 'e@x'},
    )
    assert r.status_code == 500
    assert 'user_role_data' in r.get_json()['error']


def test_create_happy_path_returns_201(
    user_manager_client, auth_admin_headers, patch_pg_users,
    fake_session, monkeypatch,
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'get_db_session', lambda: fake_session)
    fake_session.set_rows(UserData, [])
    fake_session.set_rows(UserRoleData, [
        SimpleNamespace(role_id='ROL_1')
    ])
    fake_session.set_rows(DepartmentData, [])

    r = user_manager_client.post(
        '/api/users/create',
        headers=auth_admin_headers,
        json={'username': 'newuser', 'password': 'p@ss',
              'role': 'admin', 'email': 'new@x',
              'description': 'Test user'},
    )
    assert r.status_code == 201
    body = r.get_json()
    assert body['success'] is True
    assert body['user']['username'] == 'newuser'
    assert body['user']['role'] == 'admin'
    assert body['user']['email'] == 'new@x'
    # Session lifecycle
    assert fake_session.commit_calls == 1
    assert fake_session.closed is True
    # New UserData registered
    added = [o for o in fake_session.added if isinstance(o, UserData)]
    assert len(added) == 1
    assert added[0].username == 'newuser'
    assert added[0].email == 'new@x'
    assert added[0].is_active is True
    assert added[0].role_id == 'ROL_1'


# ============================================================================
# GET /api/users/test-connection/<username>
# ============================================================================

def test_test_connection_empty_username_returns_400(
    user_manager_client, auth_admin_headers
):
    # The route won't match an empty segment, so use whitespace
    r = user_manager_client.get(
        '/api/users/test-connection/%20', headers=auth_admin_headers
    )
    assert r.status_code == 400
    assert 'Username is required' in r.get_json()['error']


def test_test_connection_user_not_found_returns_404(
    user_manager_client, auth_admin_headers, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    fake_engine = _FakeEngine([_FakeCursor(one=None)])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.get(
        '/api/users/test-connection/ghost', headers=auth_admin_headers
    )
    assert r.status_code == 404
    assert 'not found' in r.get_json()['error'].lower()
    assert fake_engine.disposed is True


def test_test_connection_happy_path_returns_200(
    user_manager_client, auth_admin_headers, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    # (rolname, rolsuper, rolcanlogin, rolcreatedb, rolcreaterole)
    fake_engine = _FakeEngine([
        _FakeCursor(one=('testuser', False, True, False, False))
    ])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.get(
        '/api/users/test-connection/testuser', headers=auth_admin_headers
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert body['user_info']['username'] == 'testuser'
    assert body['user_info']['can_login'] is True
    assert body['user_info']['is_superuser'] is False


def test_test_connection_no_login_permission_returns_400(
    user_manager_client, auth_admin_headers, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    fake_engine = _FakeEngine([
        _FakeCursor(one=('nologin', False, False, False, False))
    ])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.get(
        '/api/users/test-connection/nologin', headers=auth_admin_headers
    )
    assert r.status_code == 400
    assert 'does not have login permission' in r.get_json()['error']


def test_test_connection_engine_failure_returns_500(
    user_manager_client, auth_admin_headers, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'create_engine', _raising_create_engine)

    r = user_manager_client.get(
        '/api/users/test-connection/u', headers=auth_admin_headers
    )
    assert r.status_code == 500
    assert 'connect to database' in r.get_json()['error']


# ============================================================================
# GET /api/users/list
# ============================================================================

def test_list_empty_returns_200(
    user_manager_client, auth_admin_headers, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    fake_engine = _FakeEngine([_FakeCursor(rows=[])])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.get(
        '/api/users/list', headers=auth_admin_headers
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert body['users'] == []
    assert body['count'] == 0


def test_list_with_users_returns_200(
    user_manager_client, auth_admin_headers, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    fake_engine = _FakeEngine([
        _FakeCursor(rows=[
            ('admin1', True, True, True, True, -1, None),
            ('viewer1', False, True, False, False, -1, None),
        ])
    ])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.get(
        '/api/users/list', headers=auth_admin_headers
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['count'] == 2
    assert body['users'][0]['username'] == 'admin1'
    assert body['users'][1]['username'] == 'viewer1'


# ============================================================================
# DELETE /api/users/delete/<username>
# ============================================================================

def test_delete_empty_username_returns_400(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.delete(
        '/api/users/delete/%20', headers=auth_admin_headers
    )
    assert r.status_code == 400


def test_delete_protected_user_returns_400(
    user_manager_client, auth_admin_headers
):
    r = user_manager_client.delete(
        '/api/users/delete/postgres', headers=auth_admin_headers
    )
    assert r.status_code == 400
    assert 'system user' in r.get_json()['error']


def test_delete_user_not_in_pg_returns_200(
    user_manager_client, auth_admin_headers,
    fake_session, monkeypatch,
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'get_db_session', lambda: fake_session)
    fake_session.set_rows(UserData, [])
    # First SELECT 1 returns None -> not found in PG
    fake_engine = _FakeEngine([_FakeCursor(one=None)])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.delete(
        '/api/users/delete/ghost', headers=auth_admin_headers
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert 'not found in PostgreSQL' in body['message']


def test_delete_happy_path_returns_200(
    user_manager_client, auth_admin_headers,
    fake_session, monkeypatch,
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'get_db_session', lambda: fake_session)
    # App user exists in user_data → soft delete path
    fake_session.set_rows(UserData, [SimpleNamespace(is_active=True)])
    # Engine responses: SELECT 1 (exists), REVOKE, DROP
    fake_engine = _FakeEngine([
        _FakeCursor(one=(1,)),
        _FakeCursor(),
        _FakeCursor(),
    ])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.delete(
        '/api/users/delete/olduser', headers=auth_admin_headers
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert 'successfully deleted' in body['message']
    # Soft delete committed
    assert fake_session.commit_calls == 1
    assert fake_session.closed is True   # outer finally closes the session
    # REVOKE + DROP were issued
    executed = [q for q, _ in fake_engine.executed_queries]
    assert any('REVOKE ALL PRIVILEGES' in q for q in executed)
    assert any('DROP ROLE' in q for q in executed)


def test_delete_engine_failure_returns_500(
    user_manager_client, auth_admin_headers,
    fake_session, monkeypatch,
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'get_db_session', lambda: fake_session)
    fake_session.set_rows(UserData, [])
    monkeypatch.setattr(um_module, 'create_engine', _raising_create_engine)

    r = user_manager_client.delete(
        '/api/users/delete/u', headers=auth_admin_headers
    )
    assert r.status_code == 500


def test_delete_when_app_db_down_but_pg_up_still_drops_role(
    user_manager_client, auth_admin_headers, monkeypatch
):
    """
    Regression for the UnboundLocalError bug: even if the app DB is
    unreachable (RuntimeError from get_db_session), the PG role must
    still be dropped. This is the intended "best-effort soft delete"
    behavior. Before the fix, UnboundLocalError in `finally` prevented
    the PG cleanup from even running.
    """
    import endpoints.auth.user_manager_api as um_module

    def _raising_get_db_session():
        raise RuntimeError('App DB is down')

    monkeypatch.setattr(um_module, 'get_db_session', _raising_get_db_session)
    fake_engine = _FakeEngine([
        _FakeCursor(one=(1,)),  # user exists in PG
        _FakeCursor(),          # REVOKE
        _FakeCursor(),          # DROP
    ])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.delete(
        '/api/users/delete/u', headers=auth_admin_headers
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['success'] is True
    assert 'successfully deleted' in body['message']
    executed = [q for q, _ in fake_engine.executed_queries]
    assert any('REVOKE ALL PRIVILEGES' in q for q in executed)
    assert any('DROP ROLE' in q for q in executed)


def test_delete_when_both_dbs_down_returns_500_from_pg(
    user_manager_client, auth_admin_headers, monkeypatch
):
    """
    After the UnboundLocalError fix: app DB down + PG down -> 500
    with 'Failed to connect to database' (from get_admin_engine
    returning None). No uncaught exception; the response is a clean
    JSON 500, not an HTML error page.
    """
    import endpoints.auth.user_manager_api as um_module

    def _raising_get_db_session():
        raise RuntimeError('App DB is down')

    monkeypatch.setattr(um_module, 'get_db_session', _raising_get_db_session)
    monkeypatch.setattr(um_module, 'create_engine', _raising_create_engine)

    r = user_manager_client.delete(
        '/api/users/delete/u', headers=auth_admin_headers
    )
    assert r.status_code == 500
    body = r.get_json()
    assert body['success'] is False
    assert body['error'] == 'Failed to connect to database'


# ============================================================================
# GET /api/health
# ============================================================================

def test_health_happy_path_returns_200(
    user_manager_client, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    fake_engine = _FakeEngine([
        _FakeCursor(one=('PostgreSQL 13.0', '2026-12-11', 'mft_db'))
    ])
    monkeypatch.setattr(
        um_module, 'create_engine', lambda *_a, **_kw: fake_engine
    )

    r = user_manager_client.get('/api/health')
    assert r.status_code == 200
    body = r.get_json()
    assert body['status'] == 'healthy'
    assert body['database']['available'] is True
    assert body['database']['name'] == 'mft_db'


def test_health_engine_failure_returns_500(
    user_manager_client, monkeypatch
):
    import endpoints.auth.user_manager_api as um_module
    monkeypatch.setattr(um_module, 'create_engine', _raising_create_engine)

    r = user_manager_client.get('/api/health')
    assert r.status_code == 500
    body = r.get_json()
    assert body['status'] == 'degraded'
    assert body['database']['available'] is False


# ============================================================================
# ERROR HANDLERS
# ============================================================================

def test_404_returns_json(user_manager_client):
    r = user_manager_client.get('/api/nonexistent')
    assert r.status_code == 404
    body = r.get_json()
    assert body['success'] is False
    assert 'not found' in body['error'].lower()


def test_405_returns_json(user_manager_client):
    r = user_manager_client.post('/api/users/list')  # GET-only route
    assert r.status_code == 405
    body = r.get_json()
    assert body['success'] is False
    assert 'Method not allowed' in body['error']
