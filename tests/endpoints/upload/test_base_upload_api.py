"""
Unit tests for BaseUploadAPI business logic.

Covers FileMetadataStore, validate_file, generate_unique_filename,
validate_excel_content_from_bytes (xlsx only), trigger_airflow_dag,
process_upload, and helper methods. No real Airflow, ClamAV, or
PostgreSQL is contacted — requests.post, requests.get and clamav_scanner
are monkeypatched per test.

.xls (legacy) format is NOT covered: xlrd cannot write .xls, and
oletools requires a real file on disk. The .xlsx path exercises the
full validation pipeline and is the primary format for both MFT and
BP uploads. If .xls coverage becomes necessary, real fixture files
can be added later.

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, openpyxl 3.1+
Maintainer: PLD Engineering Center
Created: 2026-12-11
Last Modified: 2026-12-17
License: MIT
Status: Development
"""
import io
import time
from types import SimpleNamespace
from unittest.mock import Mock

import openpyxl
import pytest

from endpoints.upload.base_upload_api import FileMetadataStore
from endpoints.upload.mft_upload_api import MFTUploadAPI


# ========================================================================
# FIXTURES
# ========================================================================

@pytest.fixture
def fresh_api():
    """
    Fresh MFTUploadAPI per test — avoids the module-level singleton's
    metadata_store leaking state between tests.
    """
    return MFTUploadAPI()


@pytest.fixture
def empty_request_context():
    """Flask request context with no 'file' field in request.files."""
    from endpoints.upload.mft_upload_api import app
    return app.test_request_context('/')


@pytest.fixture
def file_request_context():
    """Factory: build a POST request context with a .xlsx file upload."""
    from endpoints.upload.mft_upload_api import app

    def _make(content=None, filename='data.xlsx'):
        if content is None:
            content = _make_xlsx_bytes()
        return app.test_request_context(
            '/', method='POST',
            data={'file': (io.BytesIO(content), filename)},
            content_type='multipart/form-data',
        )

    return _make


# ========================================================================
# Helpers
# ========================================================================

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


def _make_mock_file(filename='data.xlsx', content=None, content_length=None):
    """Mock werkzeug FileStorage for validate_file tests."""
    if content is None:
        content = _make_xlsx_bytes()
    f = SimpleNamespace()
    f.filename = filename
    f.content_length = (
        content_length if content_length is not None else len(content)
    )
    f.read = lambda: content
    return f


def _fake_response(status_code, json_body=None, text=''):
    """Minimal requests.Response stand-in."""
    resp = Mock()
    resp.status_code = status_code
    resp.json = lambda: json_body if json_body is not None else {}
    resp.text = text
    return resp


# ========================================================================
# FileMetadataStore
# ========================================================================

class TestFileMetadataStore:
    """Thread-safe metadata store with TTL."""

    def test_add_then_get(self):
        store = FileMetadataStore(retention_hours=24)
        store.add('f1', {'name': 'data.xlsx', 'size': 1024})
        meta = store.get('f1')
        assert meta is not None
        assert meta['name'] == 'data.xlsx'
        assert meta['file_id'] == 'f1'
        assert 'timestamp' in meta

    def test_get_missing_returns_none(self):
        store = FileMetadataStore()
        assert store.get('nonexistent') is None

    def test_get_expired_returns_none(self):
        store = FileMetadataStore(retention_hours=0)
        store.add('f1', {'name': 'data.xlsx'})
        time.sleep(0.01)  # ensure monotonic time delta > 0
        assert store.get('f1') is None

    def test_cleanup_expired_counts_removed(self):
        store = FileMetadataStore(retention_hours=0)
        store.add('f1', {'name': 'a'})
        store.add('f2', {'name': 'b'})
        time.sleep(0.01)
        assert store.cleanup_expired() == 2
        assert store.cleanup_expired() == 0


# ========================================================================
# MFTUploadAPI class config
# ========================================================================

def test_mft_api_class_attributes():
    """Heir overrides the base class service config."""
    assert MFTUploadAPI.API_NAME == 'mft'
    assert MFTUploadAPI.SERVICE_NAME == 'MFT Upload API'
    assert MFTUploadAPI.DAG_ID_ENV_VAR == 'MFT_DAG_ID'
    assert MFTUploadAPI.DEFAULT_DAG_ID == 'mft_etl_pipeline'
    assert MFTUploadAPI.DEFAULT_FIXED_SHEET_NAME == 'mft'


# ========================================================================
# validate_file
# ========================================================================

class TestValidateFile:

    def test_no_file(self, fresh_api):
        is_valid, err, info, status = fresh_api.validate_file(None)
        assert is_valid is False
        assert err == 'No file provided'
        assert info is None
        assert status == 400

    def test_empty_filename(self, fresh_api):
        f = SimpleNamespace(filename='', content_length=0)
        is_valid, _, _, status = fresh_api.validate_file(f)
        assert is_valid is False
        assert status == 400

    def test_wrong_extension(self, fresh_api):
        f = SimpleNamespace(filename='data.txt', content_length=100)
        is_valid, err, _, status = fresh_api.validate_file(f)
        assert is_valid is False
        assert '.xlsx' in err
        assert status == 400

    def test_too_large(self, fresh_api):
        # Don't rely on the .env MAX_FILE_SIZE_MB — compute one byte over
        # the actual limit so the test holds regardless of environment.
        too_large = fresh_api.max_file_size + 1
        f = SimpleNamespace(
            filename='data.xlsx',
            content_length=too_large,
        )
        is_valid, err, _, status = fresh_api.validate_file(f)
        assert is_valid is False
        assert 'too large' in err.lower()
        assert status == 413

    def test_valid(self, fresh_api):
        f = SimpleNamespace(filename='data.xlsx', content_length=1024)
        is_valid, err, info, status = fresh_api.validate_file(f)
        assert is_valid is True
        assert err == ''
        assert info['extension'] == '.xlsx'
        assert info['original_filename'] == 'data.xlsx'
        assert status == 200


# ========================================================================
# generate_unique_filename
# ========================================================================

class TestGenerateUniqueFilename:

    def test_sanitizes_special_chars(self, fresh_api):
        safe, ts, uid = fresh_api.generate_unique_filename('my file@2.xlsx')
        assert safe.endswith('.xlsx')
        assert '@' not in safe
        assert '2' in safe
        assert len(uid) == 8
        assert len(ts) == len('YYYYMMDD_HHMMSS')

    def test_empty_base_falls_back_to_file(self, fresh_api):
        safe, _, _ = fresh_api.generate_unique_filename('!!!.xlsx')
        assert safe.startswith('file_')
        assert safe.endswith('.xlsx')

    def test_preserves_extension(self, fresh_api):
        safe, _, _ = fresh_api.generate_unique_filename('data.xls')
        assert safe.endswith('.xls')


# ========================================================================
# validate_excel_content_from_bytes (.xlsx path)
# ========================================================================

class TestValidateExcelContentFromBytes:

    def test_valid_xlsx(self, fresh_api):
        content = _make_xlsx_bytes(sheet_name='mft', rows=3, cols=3)
        is_valid, err, info = fresh_api.validate_excel_content_from_bytes(content)
        assert is_valid is True
        assert err == ''
        assert info['format'] == 'xlsx'
        assert info['total_rows'] == 3
        assert info['total_cols'] == 3
        assert info['file_hash'] is not None
        assert len(info['sheets']) == 1
        assert info['sheets'][0]['name'] == 'mft'

    def test_wrong_sheet_name(self, fresh_api):
        content = _make_xlsx_bytes(sheet_name='other', rows=3, cols=3)
        is_valid, err, info = fresh_api.validate_excel_content_from_bytes(content)
        assert is_valid is False
        assert "Required sheet 'mft' not found" in err
        assert info is None

    def test_too_many_rows(self, fresh_api, monkeypatch):
        monkeypatch.setattr(fresh_api, 'max_excel_rows', 1)
        content = _make_xlsx_bytes(rows=5, cols=3)
        is_valid, err, _ = fresh_api.validate_excel_content_from_bytes(content)
        assert is_valid is False
        assert 'exceeds maximum rows' in err

    def test_empty_bytes(self, fresh_api):
        is_valid, err, _ = fresh_api.validate_excel_content_from_bytes(b'')
        assert is_valid is False
        assert 'too small' in err.lower()

    def test_unsupported_signature(self, fresh_api):
        is_valid, err, _ = fresh_api.validate_excel_content_from_bytes(
            b'XXXX' + b'\x00' * 100
        )
        assert is_valid is False
        assert 'Unsupported or invalid' in err


# ========================================================================
# trigger_airflow_dag
# ========================================================================

class TestTriggerAirflowDag:

    def _file_info(self):
        return {
            'safe_filename': 'data_TS_ID.xlsx',
            'original_filename': 'data.xlsx',
        }

    def test_happy_path(self, fresh_api, monkeypatch):
        token_resp = _fake_response(200, {'access_token': 'JWT123'})
        dag_resp = _fake_response(201, {
            'dag_run_id': 'run_1', 'dag_id': 'mft_etl_pipeline', 'state': 'running',
        })
        calls = []

        def fake_post(url, **_kwargs):
            calls.append(url)
            return token_resp if 'auth/token' in url else dag_resp

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post', fake_post
        )

        ok, resp = fresh_api.trigger_airflow_dag(self._file_info(), 'BASE64')
        assert ok is True
        assert resp['dag_run_id'] == 'run_1'
        assert len(calls) == 2

    def test_token_endpoint_failure(self, fresh_api, monkeypatch):
        token_resp = _fake_response(401, text='Unauthorized')
        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post',
            lambda *a, **kw: token_resp,
        )

        ok, resp = fresh_api.trigger_airflow_dag(self._file_info(), 'BASE64')
        assert ok is False
        assert 'JWT token generation failed' in resp['error']
        assert resp['status_code'] == 401

    def test_missing_access_token(self, fresh_api, monkeypatch):
        token_resp = _fake_response(200, {'foo': 'bar'})
        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post',
            lambda *a, **kw: token_resp,
        )

        ok, resp = fresh_api.trigger_airflow_dag(self._file_info(), 'BASE64')
        assert ok is False
        assert 'No access_token' in resp['error']

    def test_dag_trigger_failure(self, fresh_api, monkeypatch):
        token_resp = _fake_response(200, {'access_token': 'JWT'})
        dag_resp = _fake_response(500, text='Internal error')

        def fake_post(url, **_kwargs):
            return token_resp if 'auth/token' in url else dag_resp

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post', fake_post
        )

        ok, resp = fresh_api.trigger_airflow_dag(self._file_info(), 'BASE64')
        assert ok is False
        assert 'DAG trigger failed with status 500' in resp['error']

    def test_timeout(self, fresh_api, monkeypatch):
        import requests as _requests

        def fake_post(*a, **kw):
            raise _requests.exceptions.Timeout('timed out')

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post', fake_post
        )

        ok, resp = fresh_api.trigger_airflow_dag(self._file_info(), 'BASE64')
        assert ok is False
        assert 'Timeout' in resp['error']

    def test_connection_error(self, fresh_api, monkeypatch):
        import requests as _requests

        def fake_post(*a, **kw):
            raise _requests.exceptions.ConnectionError('refused')

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post', fake_post
        )

        ok, resp = fresh_api.trigger_airflow_dag(self._file_info(), 'BASE64')
        assert ok is False
        assert 'Connection error' in resp['error']


# ========================================================================
# process_upload (needs Flask request context)
# ========================================================================


class TestGetAirflowTaskResult:
    """Tests for DAG Run status and task XCom retrieval."""

    def test_returns_state_and_decoded_xcom_value(
        self, fresh_api, monkeypatch
    ):
        token_resp = _fake_response(200, {'access_token': 'JWT'})
        dag_resp = _fake_response(200, {
            'dag_run_id': 'run_1',
            'state': 'success',
        })
        xcom_resp = _fake_response(200, {
            'key': 'return_value',
            'value': {
                'successful': 1,
                'failed': 0,
                'breakpoint_results': {},
            },
        })

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post',
            lambda *_args, **_kwargs: token_resp,
        )

        get_calls = []

        def fake_get(url, **_kwargs):
            get_calls.append(url)
            if url.endswith('/xcomEntries/return_value'):
                return xcom_resp
            return dag_resp

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.get',
            fake_get,
        )

        dag_run, result = fresh_api.get_airflow_task_result(
            'run_1', 'load_bp_data'
        )

        assert dag_run['state'] == 'success'
        assert result['successful'] == 1
        assert len(get_calls) == 2
        assert '/dagRuns/run_1' in get_calls[0]
        assert '/taskInstances/load_bp_data/' in get_calls[1]

    def test_xcom_not_available_while_task_is_running(
        self, fresh_api, monkeypatch
    ):
        token_resp = _fake_response(200, {'access_token': 'JWT'})
        dag_resp = _fake_response(200, {'state': 'running'})
        xcom_resp = _fake_response(404, text='Not found')

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post',
            lambda *_args, **_kwargs: token_resp,
        )
        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.get',
            lambda url, **_kwargs: (
                xcom_resp
                if url.endswith('/xcomEntries/return_value')
                else dag_resp
            ),
        )

        dag_run, result = fresh_api.get_airflow_task_result(
            'run_1', 'load_bp_data'
        )

        assert dag_run['state'] == 'running'
        assert result is None


class TestProcessUpload:

    def _setup_happy_mocks(self, monkeypatch, dag_success=True):
        """ClamAV clean + Airflow 2-step mocked."""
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

        def fake_post(url, **_kwargs):
            return token_resp if 'auth/token' in url else dag_resp

        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.requests.post', fake_post
        )

    def test_no_file_in_request(self, fresh_api, empty_request_context):
        with empty_request_context:
            resp, status = fresh_api.process_upload()
        assert status == 400
        assert resp['error'] == 'No file provided'

    def test_happy_path(self, fresh_api, file_request_context, monkeypatch):
        self._setup_happy_mocks(monkeypatch, dag_success=True)
        with file_request_context():
            resp, status = fresh_api.process_upload()
        assert status == 200
        assert resp['dag_triggered'] is True
        assert resp['file']['format'] == 'xlsx'
        assert resp['file']['total_rows'] == 3
        metadata = fresh_api.metadata_store.get(resp['file']['unique_id'])
        assert metadata is not None
        assert metadata['dag_run_id'] == 'run_1'
        assert metadata['dag_id'] == 'mft_etl_pipeline'

    def test_dag_failure_returns_207(
        self, fresh_api, file_request_context, monkeypatch
    ):
        self._setup_happy_mocks(monkeypatch, dag_success=False)
        with file_request_context():
            resp, status = fresh_api.process_upload()
        assert status == 207
        assert resp['dag_triggered'] is False
        assert 'warning' in resp

    def test_virus_detected(self, fresh_api, file_request_context, monkeypatch):
        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.clamav_scanner.is_available',
            lambda: True,
        )
        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.clamav_scanner.scan_stream',
            lambda *_a, **_kw: (False, 'EICAR-Test-Signature'),
        )
        with file_request_context():
            resp, status = fresh_api.process_upload()
        assert status == 400
        assert 'virus detected' in resp['error']

    def test_invalid_excel_content(
        self, fresh_api, file_request_context, monkeypatch
    ):
        monkeypatch.setattr(
            'endpoints.upload.base_upload_api.clamav_scanner.is_available',
            lambda: False,
        )
        with file_request_context(content=b'XXXX' + b'\x00' * 100):
            resp, status = fresh_api.process_upload()
        assert status == 400
        assert 'Unsupported or invalid' in resp['error']


# ========================================================================
# Health and metadata helpers
# ========================================================================

class TestHelpers:

    def test_health_data(self, fresh_api):
        h = fresh_api.get_health_data()
        assert h['status'] == 'healthy'
        assert h['service'] == 'MFT Upload API'
        assert h['streaming_mode'] is True
        assert h['dag_id'] == 'mft_etl_pipeline'
        assert 'clamav_available' in h

    def test_get_file_metadata_found(self, fresh_api):
        fresh_api.metadata_store.add('f1', {'name': 'data.xlsx'})
        resp, status = fresh_api.get_file_metadata('f1')
        assert status == 200
        assert resp['file']['name'] == 'data.xlsx'

    def test_get_file_metadata_not_found(self, fresh_api):
        resp, status = fresh_api.get_file_metadata('nonexistent')
        assert status == 404
        assert 'not found' in resp['error'].lower()

    def test_get_file_status_data_found(self, fresh_api):
        fresh_api.metadata_store.add('f1', {'name': 'data.xlsx'})
        resp, status = fresh_api.get_file_status_data('f1')
        assert status == 200
        assert resp['exists'] is True
        assert resp['file_id'] == 'f1'

    def test_get_file_status_data_not_found(self, fresh_api):
        _, status = fresh_api.get_file_status_data('nonexistent')
        assert status == 404
