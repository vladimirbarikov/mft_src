"""
Unit tests for the BP Upload API Flask endpoints.

Exercises the Flask layer end-to-end (routing, JWT auth, role guards,
multipart file handling, status mapping) without touching real Airflow
or ClamAV.

BPUploadAPI extends BaseUploadAPI with asynchronous DAG status retrieval
and BP-specific result formatting. Shared Airflow/XCom transport is covered
in test_base_upload_api.py; this module verifies the Flask contract and
user-facing breakpoint groups.

The module-level `upload_api` singleton in endpoints.upload.bp_upload_api is
monkeypatched to a fresh BPUploadAPI per test — otherwise the
metadata_store leaks state between tests. Tests that only need the
side-effect (isolation) use @pytest.mark.usefixtures; tests that also
interact with the store take the fixture as a parameter.

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, openpyxl 3.1+
Maintainer: PLD Engineering Center
Created: 2026-12-11
Last Modified: 2026-12-17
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
def bp_upload_flask_app():
    """Reuse the module-level Flask app built at import time."""
    from endpoints.upload.bp_upload_api import app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def bp_upload_client(bp_upload_flask_app):
    """Fresh test client, rate-limit storage cleared each time."""
    from endpoints.upload.bp_upload_api import limiter
    limiter.reset()
    return bp_upload_flask_app.test_client()


@pytest.fixture
def fresh_bp_upload_api(monkeypatch):
    """
    Replace the module-level upload_api singleton with a fresh BPUploadAPI
    so metadata_store does not leak between tests.
    """
    from endpoints.upload.bp_upload_api import BPUploadAPI
    import endpoints.upload.bp_upload_api as bp_module
    fresh = BPUploadAPI()
    monkeypatch.setattr(bp_module, 'upload_api', fresh)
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


def _make_xlsx_bytes(sheet_name='breakpoint', rows=3, cols=3):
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
        'endpoints.upload.base_upload_api.clamav_scanner.is_available',
        lambda: True,
    )
    monkeypatch.setattr(
        'endpoints.upload.base_upload_api.clamav_scanner.scan_stream',
        lambda *_a, **_kw: (True, 'clean'),
    )

    token_resp = _fake_response(200, {'access_token': 'JWT'})
    if dag_success:
        dag_resp = _fake_response(201, {'dag_run_id': 'run_1'})
    else:
        dag_resp = _fake_response(500, text='boom')

    # requests.post is called as post(url, json=..., headers=..., timeout=...)
    # url is positional; everything else is keyword — **_kwargs absorbs them.
    def fake_post(url, **_kwargs):
        return token_resp if 'auth/token' in url else dag_resp

    monkeypatch.setattr(
        'endpoints.upload.base_upload_api.requests.post', fake_post
    )


def _post_xlsx(client, headers, content=None, filename='bp_data.xlsx'):
    if content is None:
        content = _make_xlsx_bytes()
    return client.post(
        '/api/bp/upload/upload-bp-excel',
        headers=headers,
        data={'file': (io.BytesIO(content), filename)},
        content_type='multipart/form-data',
    )


# ============================================================================
# PUBLIC ENDPOINTS
# ============================================================================

def test_health_returns_200(bp_upload_client):
    r = bp_upload_client.get('/api/bp/upload/health')
    assert r.status_code == 200
    body = r.get_json()
    assert body['status'] == 'healthy'
    assert body['service'] == 'BP Upload API'
    assert body['streaming_mode'] is True
    assert body['dag_id'] == 'bp_etl_pipeline'


# ============================================================================
# AUTH GUARDS
# ============================================================================

def test_upload_without_token_returns_401(bp_upload_client):
    r = bp_upload_client.post('/api/bp/upload/upload-bp-excel')
    assert r.status_code == 401


def test_upload_with_viewer_role_returns_403(
    bp_upload_client, auth_viewer_headers
):
    r = _post_xlsx(bp_upload_client, auth_viewer_headers)
    assert r.status_code == 403


def test_file_info_without_token_returns_401(bp_upload_client):
    r = bp_upload_client.get('/api/bp/upload/file/some-id')
    assert r.status_code == 401


def test_file_status_without_token_returns_401(bp_upload_client):
    r = bp_upload_client.get('/api/bp/upload/file/some-id/status')
    assert r.status_code == 401


# ============================================================================
# POST /upload-bp-excel
# ============================================================================

@pytest.mark.usefixtures("fresh_bp_upload_api")
def test_upload_happy_path(
    bp_upload_client, auth_editor_headers, monkeypatch
):
    _setup_happy_mocks(monkeypatch, dag_success=True)
    r = _post_xlsx(bp_upload_client, auth_editor_headers)
    assert r.status_code == 200
    body = r.get_json()
    assert body['dag_triggered'] is True
    assert body['file']['format'] == 'xlsx'
    assert body['file']['total_rows'] == 3
    assert body['file']['original_filename'] == 'bp_data.xlsx'
    assert body['processing_status'] == 'running'
    assert 'status_url' in body
    assert body['status_url'].endswith('/status')
    assert 'bp_etl_pipeline запущен' in body['message']


@pytest.mark.usefixtures("fresh_bp_upload_api")
def test_upload_dag_failure_returns_207(
    bp_upload_client, auth_editor_headers, monkeypatch
):
    _setup_happy_mocks(monkeypatch, dag_success=False)
    r = _post_xlsx(bp_upload_client, auth_editor_headers)
    assert r.status_code == 207
    body = r.get_json()
    assert body['dag_triggered'] is False
    assert 'warning' in body


@pytest.mark.usefixtures("fresh_bp_upload_api")
def test_upload_wrong_sheet_name_returns_400(
    bp_upload_client, auth_editor_headers, monkeypatch
):
    _setup_happy_mocks(monkeypatch)
    r = _post_xlsx(
        bp_upload_client, auth_editor_headers,
        content=_make_xlsx_bytes(sheet_name='wrong_sheet'),
    )
    assert r.status_code == 400
    assert "Required sheet 'breakpoint' not found" in r.get_json()['error']


@pytest.mark.usefixtures("fresh_bp_upload_api")
def test_upload_mft_sheet_returns_400(
    bp_upload_client, auth_editor_headers, monkeypatch
):
    """
    Regression: the BP upload requires the 'breakpoint' sheet. An
    MFT-shaped workbook (sheet 'mft') must be rejected — prevents
    accidentally sending MFT data to the BP pipeline.
    """
    _setup_happy_mocks(monkeypatch)
    r = _post_xlsx(
        bp_upload_client, auth_editor_headers,
        content=_make_xlsx_bytes(sheet_name='mft'),
    )
    assert r.status_code == 400
    assert "Required sheet 'breakpoint' not found" in r.get_json()['error']


@pytest.mark.usefixtures("fresh_bp_upload_api")
def test_upload_no_file_field_returns_400(bp_upload_client, auth_editor_headers):
    r = bp_upload_client.post(
        '/api/bp/upload/upload-bp-excel',
        headers=auth_editor_headers,
        json={},  # JSON, not multipart -> no 'file' in request.files
    )
    assert r.status_code == 400
    assert 'No file provided' in r.get_json()['error']


# ============================================================================
# GET /file/<id> and /file/<id>/status
# ============================================================================

def test_get_file_info_found(
    bp_upload_client, auth_admin_headers, fresh_bp_upload_api
):
    fresh_bp_upload_api.metadata_store.add('f1', {'name': 'bp_data.xlsx'})
    r = bp_upload_client.get(
        '/api/bp/upload/file/f1',
        headers=auth_admin_headers,
    )
    assert r.status_code == 200
    assert r.get_json()['file']['name'] == 'bp_data.xlsx'


@pytest.mark.usefixtures("fresh_bp_upload_api")
def test_get_file_info_not_found(bp_upload_client, auth_admin_headers):
    r = bp_upload_client.get(
        '/api/bp/upload/file/nonexistent',
        headers=auth_admin_headers,
    )
    assert r.status_code == 404


def test_get_file_status_found(
    bp_upload_client, auth_admin_headers, fresh_bp_upload_api
):
    fresh_bp_upload_api.metadata_store.add('f1', {'name': 'bp_data.xlsx'})
    r = bp_upload_client.get(
        '/api/bp/upload/file/f1/status',
        headers=auth_admin_headers,
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body['exists'] is True
    assert body['file_id'] == 'f1'


@pytest.mark.usefixtures("fresh_bp_upload_api")
def test_get_file_status_not_found(bp_upload_client, auth_admin_headers):
    r = bp_upload_client.get(
        '/api/bp/upload/file/nonexistent/status',
        headers=auth_admin_headers,
    )
    assert r.status_code == 404


def test_get_file_status_while_dag_is_running(
    bp_upload_client,
    auth_admin_headers,
    fresh_bp_upload_api,
    monkeypatch,
):
    fresh_bp_upload_api.metadata_store.add('f1', {
        'name': 'bp_data.xlsx',
        'dag_run_id': 'run_1',
    })
    monkeypatch.setattr(
        fresh_bp_upload_api,
        'get_airflow_task_result',
        lambda dag_run_id, task_id: ({'state': 'running'}, None),
    )

    response = bp_upload_client.get(
        '/api/bp/upload/file/f1/status',
        headers=auth_admin_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['processing_status'] == 'running'
    assert body['result_available'] is False
    assert 'обрабатывается' in body['message']


def test_get_file_status_returns_breakpoint_application_report(
    bp_upload_client,
    auth_admin_headers,
    fresh_bp_upload_api,
    monkeypatch,
):
    fresh_bp_upload_api.metadata_store.add('f1', {
        'name': 'bp_data.xlsx',
        'dag_run_id': 'run_1',
    })

    load_results = {
        'breakpoint_results': {
            'BP26001293': {
                'success': True,
                'status': 'closed',
                'applied': True,
                'error': None,
            },
            'BP26000175': {
                'success': True,
                'status': 'approved',
                'applied': False,
                'error': None,
            },
            'BP26002105': {
                'success': True,
                'status': 'published',
                'applied': False,
                'error': None,
            },
            'BP26009999': {
                'success': False,
                'status': 'closed',
                'applied': False,
                'error': 'Part not found',
            },
        },
    }

    monkeypatch.setattr(
        fresh_bp_upload_api,
        'get_airflow_task_result',
        lambda dag_run_id, task_id: (
            {'state': 'failed'},
            load_results,
        ),
    )

    response = bp_upload_client.get(
        '/api/bp/upload/file/f1/status',
        headers=auth_admin_headers,
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['result_available'] is True
    assert body['processing_status'] == 'completed_with_errors'
    assert body['summary'] == {
        'applied': 1,
        'loaded_not_applied': 2,
        'failed': 1,
    }

    assert [
        item['bp_no'] for item in body['applied_breakpoints']
    ] == ['BP26001293']
    assert [
        item['bp_no']
        for item in body['loaded_not_applied_breakpoints']
    ] == ['BP26000175', 'BP26002105']
    assert [
        item['bp_no'] for item in body['failed_breakpoints']
    ] == ['BP26009999']

    assert 'применены в базе' in (
        body['applied_breakpoints'][0]['message']
    )
    assert 'статус Approved' in (
        body['loaded_not_applied_breakpoints'][0]['message']
    )
    assert 'статус Published' in (
        body['loaded_not_applied_breakpoints'][1]['message']
    )
    assert 'Part not found' in body['failed_breakpoints'][0]['message']
