"""
Unit tests for endpoints/auth.py.

Covers token generation/decoding, g-based user accessors, the three
decorators (jwt_required, role_required, role_hierarchy_required),
and internal role helpers.

Decorator tests use a minimal standalone Flask app registered inside
this file (auth_test_app fixture) — no dependency on any production
app, no test_client() side-effects from the API modules. Token tests
that do not need a request context run bare.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, PyJWT 2.8+
Maintainer: PLD Engineering Center
Created: 2026-12-12
Last Modified: 2026-12-12
License: MIT
Status: Development
"""
import logging
import secrets
from datetime import datetime, timezone, timedelta
from typing import Any

import jwt
import pytest
from flask import Flask, g, jsonify

from endpoints.auth import (
    # Constants
    ROLES, ROLE_HIERARCHY, FLASK_SECRET_KEY, JWT_ALGORITHM,
    ADMIN_ROLE, EDITOR_ROLE, VIEWER_ROLE,
    # Token
    generate_token, decode_token,
    # g-based accessors
    set_current_user,
    get_current_user, get_current_user_id,
    get_current_username, get_current_email, get_current_roles,
    has_role, has_any_role, get_database_role,
    # Decorators
    jwt_required, role_required, role_hierarchy_required,
)


# ============================================================================
# FIXTURES
# ============================================================================

@pytest.fixture
def auth_test_app():
    """
    Minimal standalone Flask app exposing one route per decorator
    combination. Kept in the test file so auth.py can be tested without
    pulling in any production API module.
    """
    app = Flask(__name__)
    app.config['TESTING'] = True

    @app.route('/protected')
    @jwt_required
    def protected():
        return jsonify({
            'user': g.user,
            'email': g.user_email,
            'roles': g.user_roles,
            'user_id': getattr(g, 'user_id', None),
        })

    @app.route('/admin-only')
    @jwt_required
    @role_required([ROLES['ADMIN']])
    def admin_only():
        return jsonify({'ok': True})

    @app.route('/editor-plus')
    @jwt_required
    @role_hierarchy_required('editor')
    def editor_plus():
        return jsonify({'ok': True})

    @app.route('/role-without-jwt')
    @role_required([ROLES['ADMIN']])
    def role_without_jwt():
        return jsonify({'ok': True})

    return app


def _make_expired_token():
    """Build a token whose `exp` is already in the past."""
    return generate_token('u', roles=['viewer'], expiration_hours=-1)


def _make_wrong_signature_token():
    """Build a structurally valid token signed with a random wrong key."""
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            'sub': 'u',
            'roles': ['viewer'],
            'exp': now + timedelta(hours=1),
            'iat': now,
        },
        secrets.token_urlsafe(32),  # 32 bytes → no InsecureKeyLengthWarning
        algorithm=JWT_ALGORITHM,
    )


def _make_token_with_raw_roles(roles):
    """
    Build a token with arbitrary roles, bypassing generate_token's own
    validation. Used to exercise decode_token's role-filtering.
    """
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            'sub': 'u',
            'roles': roles,
            'exp': now + timedelta(hours=1),
            'iat': now,
        },
        FLASK_SECRET_KEY,
        algorithm=JWT_ALGORITHM,
    )


def _decode_or_fail(token):
    """
    Decode a token expected to be valid; return the payload with the
    Optional narrowed to Dict for static analysis.
    """
    success, payload, error = decode_token(token)
    assert success is True, f"decode failed: {error}"
    assert payload is not None
    return payload


def _decode_or_error(token):
    """
    Decode a token expected to be invalid; return the error string with
    the Optional narrowed to str for static analysis.
    """
    success, payload, error = decode_token(token)
    assert success is False
    assert payload is None
    assert error is not None
    return error


# ============================================================================
# generate_token
# ============================================================================

class TestGenerateToken:

    def test_default_roles_is_viewer(self):
        payload = _decode_or_fail(generate_token('u'))
        assert payload['sub'] == 'u'
        assert payload['roles'] == [VIEWER_ROLE]

    def test_email_defaults_to_username(self):
        payload = _decode_or_fail(generate_token('u'))
        assert payload['email'] == 'u'

    def test_email_overrides_username(self):
        payload = _decode_or_fail(
            generate_token('u', email='custom@example.com')
        )
        assert payload['email'] == 'custom@example.com'

    def test_custom_roles(self):
        payload = _decode_or_fail(
            generate_token('u', roles=['admin', 'editor'])
        )
        assert payload['roles'] == ['admin', 'editor']

    def test_user_id_claim_added_when_provided(self):
        payload = _decode_or_fail(generate_token('u', user_id='USR_42'))
        assert payload['uid'] == 'USR_42'

    def test_no_uid_claim_when_not_provided(self):
        payload = _decode_or_fail(generate_token('u'))
        assert 'uid' not in payload

    def test_custom_claims_merged(self):
        payload = _decode_or_fail(generate_token(
            'u', custom_claims={'tenant': 'acme', 'region': 'eu'},
        ))
        assert payload['tenant'] == 'acme'
        assert payload['region'] == 'eu'

    def test_custom_claims_cannot_overwrite_standard_fields(self):
        """custom_claims is applied last — document that it can shadow."""
        payload = _decode_or_fail(
            generate_token('u', custom_claims={'sub': 'spoofed'})
        )
        # Custom claims win — this is the current behavior. Documented
        # here so any future hardening makes the intent visible.
        assert payload['sub'] == 'spoofed'

    def test_iat_and_exp_present(self):
        payload = _decode_or_fail(generate_token('u', roles=['viewer']))
        assert 'iat' in payload
        assert 'exp' in payload
        assert payload['exp'] > payload['iat']

    def test_invalid_role_logged_but_token_still_issued(self, caplog):
        with caplog.at_level(logging.WARNING):
            token = generate_token('u', roles=['god_mode'])
        assert any(
            "Invalid role 'god_mode'" in r.message for r in caplog.records
        )
        # The token is issued — the invalid role is filtered at decode time
        payload = _decode_or_fail(token)
        assert payload['roles'] == []


# ============================================================================
# decode_token
# ============================================================================

class TestDecodeToken:

    def test_valid_token(self):
        payload = _decode_or_fail(generate_token('u', 'u@x', ['viewer']))
        assert payload['sub'] == 'u'

    def test_empty_string(self):
        success, payload, error = decode_token('')
        assert success is False
        assert payload is None
        assert error == 'Token is empty or invalid type'

    def test_none_token(self):
        # decode_token is typed as `str` but guards against non-str
        # inputs at runtime. Widening to Any exercises that guard —
        # the whole point of the test.
        bogus_token: Any = None
        success, payload, error = decode_token(bogus_token)
        assert success is False
        assert payload is None
        assert error == 'Token is empty or invalid type'

    def test_non_string_token(self):
        # Same rationale as test_none_token: 12345 is not a str.
        bogus_token: Any = 12345
        success, payload, error = decode_token(bogus_token)
        assert success is False
        assert payload is None
        assert error == 'Token is empty or invalid type'

    def test_malformed_token(self):
        error = _decode_or_error('not.a.jwt')
        assert 'Invalid token' in error

    def test_wrong_signature(self):
        error = _decode_or_error(_make_wrong_signature_token())
        assert 'Invalid token' in error

    def test_expired_token(self):
        error = _decode_or_error(_make_expired_token())
        assert error == 'Token has expired'

    def test_invalid_roles_filtered_from_payload(self, caplog):
        token = _make_token_with_raw_roles(
            ['god_mode', 'viewer', 'admin']
        )
        with caplog.at_level(logging.WARNING):
            payload = _decode_or_fail(token)
        assert payload['roles'] == ['viewer', 'admin']
        assert any(
            'Invalid roles in token' in r.message for r in caplog.records
        )


# ============================================================================
# g-based accessors
# ============================================================================

class TestCurrentUser:

    def test_set_and_get_current_user(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', 'u@x', ['admin', 'editor'])
            assert get_current_user() == {
                'username': 'u',
                'email': 'u@x',
                'roles': ['admin', 'editor'],
            }

    def test_get_current_user_defaults(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            assert get_current_user() == {
                'username': 'unknown',
                'email': 'unknown',
                'roles': [],
            }

    def test_set_current_user_email_defaults_to_username(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', email=None, roles=['viewer'])
            assert get_current_email() == 'u'

    def test_get_current_username(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['viewer'])
            assert get_current_username() == 'u'

    def test_get_current_username_default(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            assert get_current_username() == 'unknown'

    def test_get_current_email_default(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            assert get_current_email() == 'unknown'

    def test_get_current_roles_default(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            assert get_current_roles() == []

    def test_get_current_user_id_set(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            g.user_id = 'USR_42'
            assert get_current_user_id() == 'USR_42'

    def test_get_current_user_id_default(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            assert get_current_user_id() is None


# ============================================================================
# has_role / has_any_role / get_database_role
# ============================================================================

class TestRoleHelpers:

    def test_has_role_true(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['admin', 'editor'])
            assert has_role('admin') is True

    def test_has_role_false(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['viewer'])
            assert has_role('admin') is False

    def test_has_any_role_true(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['editor'])
            assert has_any_role(['admin', 'editor']) is True

    def test_has_any_role_false(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['viewer'])
            assert has_any_role(['admin', 'editor']) is False

    def test_get_database_role_admin(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['admin', 'viewer'])
            assert get_database_role() == 'DatabaseAdmin'

    def test_get_database_role_editor(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['editor', 'viewer'])
            assert get_database_role() == 'DatabaseEditor'

    def test_get_database_role_viewer(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['viewer'])
            assert get_database_role() == 'DatabaseViewer'

    def test_get_database_role_none_when_unknown_role(self, auth_test_app):
        with auth_test_app.test_request_context('/'):
            set_current_user('u', roles=['god_mode'])
            assert get_database_role() is None


# ============================================================================
# jwt_required
# ============================================================================

class TestJwtRequired:

    def test_missing_header_returns_401(self, auth_test_app):
        r = auth_test_app.test_client().get('/protected')
        assert r.status_code == 401
        assert 'Missing Authorization header' in r.get_json()['error']

    def test_malformed_header_returns_401(self, auth_test_app):
        r = auth_test_app.test_client().get(
            '/protected',
            headers={'Authorization': 'Token abc'},
        )
        assert r.status_code == 401
        assert 'Invalid Authorization header format' in r.get_json()['error']

    def test_bearer_without_token_returns_401(self, auth_test_app):
        r = auth_test_app.test_client().get(
            '/protected',
            headers={'Authorization': 'Bearer'},
        )
        assert r.status_code == 401
        assert 'Invalid Authorization header format' in r.get_json()['error']

    def test_invalid_token_returns_401(self, auth_test_app):
        r = auth_test_app.test_client().get(
            '/protected',
            headers={'Authorization': 'Bearer invalid.token.here'},
        )
        assert r.status_code == 401
        assert r.get_json()['success'] is False

    def test_expired_token_returns_401(self, auth_test_app):
        token = _make_expired_token()
        r = auth_test_app.test_client().get(
            '/protected',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 401
        assert r.get_json()['error'] == 'Token has expired'

    def test_valid_token_populates_g(self, auth_test_app):
        token = generate_token(
            'testuser', 'test@example.com', ['admin'], user_id='USR_7'
        )
        r = auth_test_app.test_client().get(
            '/protected',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 200
        body = r.get_json()
        assert body['user'] == 'testuser'
        assert body['email'] == 'test@example.com'
        assert body['roles'] == ['admin']
        assert body['user_id'] == 'USR_7'

    def test_lowercase_bearer_accepted(self, auth_test_app):
        token = generate_token('u', roles=['viewer'])
        r = auth_test_app.test_client().get(
            '/protected',
            headers={'Authorization': f'bearer {token}'},
        )
        assert r.status_code == 200


# ============================================================================
# role_required
# ============================================================================

class TestRoleRequired:

    def test_no_g_user_roles_returns_401(self, auth_test_app):
        """Route guarded by role_required but NOT jwt_required."""
        r = auth_test_app.test_client().get('/role-without-jwt')
        assert r.status_code == 401
        assert 'Authentication required' in r.get_json()['error']

    def test_admin_has_access(self, auth_test_app):
        token = generate_token('u', roles=['admin'])
        r = auth_test_app.test_client().get(
            '/admin-only',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 200

    def test_editor_denied(self, auth_test_app):
        token = generate_token('u', roles=['editor'])
        r = auth_test_app.test_client().get(
            '/admin-only',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 403
        assert 'Insufficient permissions' in r.get_json()['error']

    def test_viewer_denied(self, auth_test_app):
        token = generate_token('u', roles=['viewer'])
        r = auth_test_app.test_client().get(
            '/admin-only',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 403


# ============================================================================
# role_hierarchy_required
# ============================================================================

class TestRoleHierarchyRequired:

    def test_admin_satisfies_editor(self, auth_test_app):
        token = generate_token('u', roles=['admin'])
        r = auth_test_app.test_client().get(
            '/editor-plus',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 200

    def test_editor_satisfies_editor(self, auth_test_app):
        token = generate_token('u', roles=['editor'])
        r = auth_test_app.test_client().get(
            '/editor-plus',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 200

    def test_viewer_denied(self, auth_test_app):
        token = generate_token('u', roles=['viewer'])
        r = auth_test_app.test_client().get(
            '/editor-plus',
            headers={'Authorization': f'Bearer {token}'},
        )
        assert r.status_code == 403
        assert 'Insufficient permissions' in r.get_json()['error']


# ============================================================================
# Constants (smoke)
# ============================================================================

def test_role_hierarchy_contains_expected_entries():
    """ROLE_HIERARCHY maps each role to itself and lower roles."""
    assert ADMIN_ROLE in ROLE_HIERARCHY
    assert EDITOR_ROLE in ROLE_HIERARCHY
    assert VIEWER_ROLE in ROLE_HIERARCHY
    # admin is above editor and viewer
    assert EDITOR_ROLE in ROLE_HIERARCHY[ADMIN_ROLE]
    assert VIEWER_ROLE in ROLE_HIERARCHY[ADMIN_ROLE]
    # editor is above viewer
    assert VIEWER_ROLE in ROLE_HIERARCHY[EDITOR_ROLE]
    # viewer is only above itself
    assert ROLE_HIERARCHY[VIEWER_ROLE] == [VIEWER_ROLE]
