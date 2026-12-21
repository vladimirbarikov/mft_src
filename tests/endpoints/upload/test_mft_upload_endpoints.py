"""
Unit tests for the MFT Upload API Flask endpoints.

Exercises the Flask layer end-to-end (routing, JWT auth, role guards,
multipart file handling, status mapping) without touching real Airflow
or ClamAV. Business logic is covered in test_base_upload_api.py.

The module-level `upload_api` singleton is monkeypatched to a fresh
MFTUploadAPI per test — otherwise the metadata_store leaks state
between tests.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, openpyxl 3.1+
Maintainer: PLD Engineering Center
Created: 2026-12-11
Last Modified: 2026-12-11
License: MIT
Status: Development
"""
import io
from unittest.mock import Mock

import openpyxl
import pytest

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
def upload_flask_app():
    """Reuse the module-level Flask app built at import time."""
    from endpoints.upload.mft_upload_api import app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def upload_client(upload_flask_app):
    """Fresh test client, rate-limit storage cleared each time."""
    from endpoints.upload.mft_upload_api import limiter
    limiter.reset()
    return upload_flask_app.test_client()


@pytest.fixture
def fresh_upload_api(monkeypatch):
    """
    Replace the module-level upload_api singleton with a fresh instance
    so metadata_store does not leak between tests.
    """
    from endpoints.upload.mft_upload_api import MFTUploadAPI
    import endpoints.upload.mft_upload_api as mft_module
    fresh = MFTUploadAPI()
    monkeypatch.setattr(mft_module, 'upload_api', fresh)
    return fresh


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


def _make_xlsx_bytes(sheet_name='mft', rows=3, cols=3):
    """Build an in-memory .xlsx with a single sheet."""
    wb = openpyxl.Workbook()
    ws = wb.active
    # openpyxl always creates one sheet in a fresh workbook, but the
    # type stubs declare ws as Optional[Worksheet]. Assert to narrow.
    assert ws is not None
    ws.title = sheet_name
    for r in range(rows):
        ws.append([f'c{c}_{r}' for c in range(cols)])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _fake_response(status_code, json_body=None, text=''):
    resp = Mock()
    resp.status_code = status_code
    resp.json = lambda: json_body if json_body is not None else {}
    resp.text = text
    return resp


def _setup_happy_mocks(monkeypatch, dag_success=True):
    """ClamAV clean + Airflow token + DAG response."""
    monkeypatch.setattr(
        'endpoints.base_upload_api.clamav_scanner.is_available',
        lambda: True,
    )
    monkeypatch.setattr(
        'endpoints.base_upload_api.clamav_scanner.scan_stream',
        lambda *_a, **_kw: (True, 'clean'),
    )

    token_resp = _fake_response(200, {'access_token': 'JWT'})
    if dag_success:
        dag_resp = _fake_response(201, {'dag_run_id': 'run_1'})
    else:
        dag_resp = _fake_response(500, text='boom')

    def fake_post(url, **_kwargs):
        return token_resp if 'auth/token' in url else dag_resp

    monkeypatch.setattr(
        'endpoints.base_upload_api.requests.post', fake_post
    )


def _post_xlsx(client, headers, content=None, filename='data.xlsx'):
    if content is None:
        content = _make_xlsx_bytes()
    return client.post(
        '/api/mft/upload/upload-mft-excel',
        headers=headers,
        data={'file': (io.BytesIO(content), filename)},
        content_type='multipart/form-data',
    )


# ============================================================================
# PUBLIC ENDPOINTS
# ============================================================================

def test_health_returns_200(upload_client):
    r = upload_client.get('/api/mft/upload/health')
    assert r.status_code == 200
    body = r.get_json()
    assert body['status'] == 'healthy'
    assert body['service'] == 'MFT Upload API'
    assert body['streaming_mode'] is True


# ============================================================================
# AUTH GUARDS
# ============================================================================

def test_upload_without_token_returns_401(upload_client):
    r = upload_client.post('/api/mft/upload/upload-mft-excel')
    assert r.status_code == 401


def test_upload_with_viewer_role_returns_403(
    upload_client, auth_viewer_headers
):
    r = _post_xlsx(upload_client, auth_viewer_headers)
    assert r.status_code == 403


def test_file_info_without_token_returns_401(upload_client):
    r = upload_client.get('/api/mft/upload/file/some-id')
    assert r.status_code == 401


def test_file_status_without_token_returns_401(upload_client):
    r = upload_client.get('/api/mft/upload/file/some-id/status')
    assert r.status_code == 401


# ============================================================================
# POST /upload-mft-excel
# ============================================================================

def test_upload_happy_path(
    upload_client, auth_editor_headers, fresh_upload_api, monkeypatch
):
    del fresh_upload_api
    _setup_happy_mocks(monkeypatch, dag_success=True)
    r = _post_xlsx(upload_client, auth_editor_headers)
    assert r.status_code == 200
    body = r.get_json()
    assert body['dag_triggered'] is True
    assert body['file']['format'] == 'xlsx'
    assert body['file']['total_rows'] == 3
    assert body['file']['original_filename'] == 'data.xlsx'


def test_upload_dag_failure_returns_207(
    upload_client, auth_editor_headers, fresh_upload_api, monkeypatch
):
    del fresh_upload_api
    _setup_happy_mocks(monkeypatch, dag_success=False)
    r = _post_xlsx(upload_client, auth_editor_headers)
    assert r.status_code == 207
    body = r.get_json()
    assert body['dag_triggered'] is False
    assert 'warning' in body


def test_upload_wrong_sheet_name_returns_400(
    upload_client, auth_editor_headers, fresh_upload_api, monkeypatch
):
    del fresh_upload_api
    _setup_happy_mocks(monkeypatch)
    r = _post_xlsx(
        upload_client, auth_editor_headers,
        content=_make_xlsx_bytes(sheet_name='wrong_sheet'),
    )
    assert r.status_code == 400
    assert "Required sheet 'mft' not found" in r.get_json()['error']


def test_upload_no_file_field_returns_400(
    upload_client, auth_editor_headers, fresh_upload_api
):
    """POST with auth but no multipart file -> 'No file provided'."""
    del fresh_upload_api
    r = upload_client.post(
        '/api/mft/upload/upload-mft-excel',
        headers=auth_editor_headers,
        json={},  # JSON, not multipart -> no 'file' in request.files
    )
    assert r.status_code == 400
    assert 'No file provided' in r.get_json()['error']


# ============================================================================
# GET /file/<id> and /file/<id>/status
# ============================================================================

def test_get_file_info_found(
    upload_client, auth_admin_headers, fresh_upload_api
):
    fresh_upload_api.metadata_store.add('f1', {'name': 'data.xlsx'})
    r = upload_client.get(
        '/api/mft/upload/file/f1',
        headers=auth_admin_headers,
    )
    assert r.status_code == 200
    assert r.get_json()['file']['name'] == 'data.xlsx'


def test_get_file_info_not_found(
    upload_client, auth_admin_headers, fresh_upload_api
):
    del fresh_upload_api
    r = upload_client.get(
        '/api/mft/upload/file/nonexistent',
        headers=auth_admin_headers,
    )
    assert r.status_code == 404


def test_get_file_status_found(
    upload_client, auth_admin_headers, fresh_upload_api
):
    fresh_upload_api.metadata_store.add('f1', {'name': 'data.xlsx'})
    r = upload_client.get(
        '/api/mft/upload/file/f1/status',
        headers=auth_admin_headers,
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['exists'] is True
    assert body['file_id'] == 'f1'


def test_get_file_status_not_found(
    upload_client, auth_admin_headers, fresh_upload_api
):
    del fresh_upload_api
    r = upload_client.get(
        '/api/mft/upload/file/nonexistent/status',
        headers=auth_admin_headers,
    )
    assert r.status_code == 404
