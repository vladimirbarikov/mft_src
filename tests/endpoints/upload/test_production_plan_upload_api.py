# pylint: disable=missing-function-docstring
# pylint: disable=too-many-lines
# pylint: disable=protected-access
# pylint: disable=too-many-arguments
# pylint: disable=too-many-positional-arguments
# pylint: disable=too-few-public-methods
# pylint: disable=too-many-instance-attributes
# pylint: disable=redefined-outer-name
# pylint: disable=unused-argument
# pylint: disable=unnecessary-lambda
"""
Unit and Flask endpoint tests for production_plan_upload_api.

Uses real ORM instances with a fake session and mocked parser results. No
PostgreSQL, Airflow or ClamAV service is contacted.

Version: 1.0.1
Compatibility: Python 3.14.4+, pytest, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-18
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
import copy
from datetime import date
import io
from types import SimpleNamespace
import zipfile

import openpyxl
import pytest
from sqlalchemy.exc import SQLAlchemyError

from database.database import (
    ConfigurationData,
    EngineData,
    ModelData,
    ProductionPlanData,
    ProductionPlanDayData,
    TransmissionData,
    WorkshopData,
)
from endpoints.auth import (
    ADMIN_ROLE,
    EDITOR_ROLE,
    VIEWER_ROLE,
    generate_token,
)
from endpoints.modify.base_modify_api import limiter
import endpoints.upload.production_plan_upload_api as api_module
from endpoints.upload.production_plan_upload_api import (
    ProductionPlanService,
    ProductionPlanUploadAPI,
)


class FakeQuery:
    """Return reference rows without applying filters."""

    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return list(self._rows)


class FakeResult:
    """Minimal ScalarResult replacement."""

    def __init__(self, rows, on_unique=None):
        self._rows = rows
        self._on_unique = on_unique

    def unique(self):
        if self._on_unique is not None:
            self._on_unique()
        return self

    def scalars(self):
        return self

    def all(self):
        return list(self._rows)


class FakeSession:
    """Session double supporting the service's query/execute patterns."""

    def __init__(self, references, current=None, fail_on_flush=None):
        self.references = references
        self.current = list(current or [])
        self.fail_on_flush = fail_on_flush
        self.added = []
        self.flush_count = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.close_count = 0
        self.for_update_used = False
        self.for_update_of = None
        self.unique_models = set()
        self._next_plan_id = 1000

    def query(self, model):
        return FakeQuery(self.references.get(model, []))

    def execute(self, statement):
        model = statement.column_descriptions[0]['entity']
        if model is ProductionPlanData:
            for_update_arg = statement._for_update_arg
            self.for_update_used = for_update_arg is not None
            self.for_update_of = (
                for_update_arg.of if for_update_arg is not None else None
            )
            return FakeResult(
                self.current,
                lambda: self.unique_models.add(model),
            )
        if model is WorkshopData:
            return FakeResult(
                self.references.get(model, []),
                lambda: self.unique_models.add(model),
            )
        return FakeResult(self.references.get(model, []))

    def add(self, instance):
        self.added.append(instance)

    def flush(self):
        self.flush_count += 1
        if self.fail_on_flush == self.flush_count:
            raise SQLAlchemyError('simulated flush failure')
        for instance in self.added:
            if not isinstance(instance, ProductionPlanData):
                continue
            if instance.plan_id is None:
                self._next_plan_id += 1
                instance.plan_id = f'PLN_{self._next_plan_id}'
            if instance.plan_group_id is None:
                instance.plan_group_id = f'group-{instance.plan_id}'

    def commit(self):
        self.commit_count += 1

    def rollback(self):
        self.rollback_count += 1

    def close(self):
        self.close_count += 1


def _references():
    workshops = [
        SimpleNamespace(
            workshop_id=f'W_{code}',
            workshop_code=code,
            workshop_name=name,
        )
        for code, name in (
            ('weld', 'welding'), ('paint', 'painting'), ('as', 'assembly')
        )
    ]
    model = SimpleNamespace(
        model_id='MDL_1',
        model_code='CC7150BA24C',
        bom_product_code='a01g-r-bom',
    )
    configuration = SimpleNamespace(
        configuration_id='CFG_1',
        configuration='comfort',
    )
    engine = SimpleNamespace(
        engine_id='ENG_1',
        engine_code='GW4B15L',
        is_active=True,
    )
    transmission = SimpleNamespace(
        transmission_id='TRN_1',
        transmission='4x2',
        is_active=True,
    )
    return {
        WorkshopData: workshops,
        ModelData: [model],
        ConfigurationData: [configuration],
        EngineData: [engine],
        TransmissionData: [transmission],
    }


def _parsed_row():
    batch_date = date(date.today().year, 11, 1)
    return {
        'sheet': 'WELD_in_A',
        'row': 9,
        'source': {
            'batch': 'RAP2471',
            'batch_date': batch_date,
            'model_alias': 'A01',
            'model_code': 'CC7150BA24C',
            'engine_code': 'GW4B15L',
            'transmission': '4x2',
            'configuration_raw': 'comfort',
            'quantity': 120,
            'comments': 'test batch',
            'days': {2: 87, 3: 7},
            'Total': 94,
        },
        'errors': [],
        'warnings': [],
        'workshop_code': 'weld',
        'workshop_name': 'welding',
        'flow_direction': 'in',
        'line_group': 'A',
        'days': [
            {
                'plan_date': date(date.today().year, 11, 2),
                'planned_quantity': 87,
            },
            {
                'plan_date': date(date.today().year, 11, 3),
                'planned_quantity': 7,
            },
        ],
        'computed_total': 94,
        'normalized': {
            'batch': 'RAP2471',
            'batch_date': batch_date,
            'model_alias': 'A01',
            'model_code': 'CC7150BA24C',
            'engine_code': 'GW4B15L',
            'transmission': '4x2',
            'configuration': 'comfort',
            'quantity': 120,
            'comments': 'test batch',
        },
    }


def _payload(rows=None, errors=None, warnings=None):
    selected_rows = rows if rows is not None else [_parsed_row()]
    return {
        'rows': selected_rows,
        'errors': errors or [],
        'warnings': warnings or [],
        'period': (date.today().year, 11),
    }


def _existing_plan():
    plan = ProductionPlanData()
    plan.plan_id = 'PLN_OLD'
    plan.plan_group_id = 'group-old'
    plan.batch = 'RAP2471'
    plan.batch_date = date(date.today().year, 11, 1)
    plan.workshop_id = 'W_weld'
    plan.flow_direction = 'in'
    plan.line_group = 'A'
    plan.model_id = 'MDL_1'
    plan.configuration_id = 'CFG_1'
    plan.engine_id = 'ENG_1'
    plan.transmission_id = 'TRN_1'
    plan.quantity = 100
    plan.comments = None
    plan.version_number = 3
    plan.is_current = True
    plan.superseded_by_plan_id = None
    plan.superseded_reason = None
    return plan


def _issue(code='required_value', severity='error'):
    return {
        'severity': severity,
        'code': code,
        'sheet': 'WELD_in_A',
        'row': 9,
        'column': 'Batch',
        'value': None,
        'message': 'test issue',
    }


def _xlsx_bytes():
    workbook = openpyxl.Workbook()
    stream = io.BytesIO()
    workbook.save(stream)
    return stream.getvalue()


def _install_backend(monkeypatch, session, payload):
    monkeypatch.setattr(api_module, 'get_db_session', lambda: session)
    monkeypatch.setattr(
        api_module.ProductionPlanParser,
        'parse',
        lambda _self, _content: copy.deepcopy(payload),
    )


@pytest.fixture
def flask_client():
    api_module.flask_app.config['TESTING'] = True
    limiter.reset()
    return api_module.flask_app.test_client()


@pytest.fixture
def fresh_api(monkeypatch):
    fresh = ProductionPlanUploadAPI()
    monkeypatch.setattr(api_module, 'upload_api', fresh)
    monkeypatch.setattr(
        api_module.clamav_scanner, 'is_available', lambda: False
    )
    return fresh


@pytest.fixture
def admin_headers():
    token = generate_token('admin', 'admin@example.test', [ADMIN_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def editor_headers():
    token = generate_token('editor', 'editor@example.test', [EDITOR_ROLE])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def viewer_headers():
    token = generate_token('viewer', 'viewer@example.test', [VIEWER_ROLE])
    return {'Authorization': f'Bearer {token}'}


def _post_file(client, url, headers, content=None, filename='plan.xlsx', **form):
    if content is None:
        content = _xlsx_bytes()
    data = {'file': (io.BytesIO(content), filename), **form}
    return client.post(
        url,
        headers=headers,
        data=data,
        content_type='multipart/form-data',
    )


def test_prepare_and_store_insert_plan_and_days():
    rows = [_parsed_row()]
    session = FakeSession(_references())
    service = ProductionPlanService(session)

    service.prepare(rows, for_update=True)
    days_loaded = service.store(rows)

    assert not service.errors
    assert session.for_update_used is True
    assert [
        table.name for table in session.for_update_of or []
    ] == [ProductionPlanData.__tablename__]
    assert ProductionPlanData in session.unique_models
    assert rows[0]['upload']['action'] == 'insert'
    assert rows[0]['status'] == 'loaded'
    assert days_loaded == 2
    plans = [item for item in session.added if isinstance(item, ProductionPlanData)]
    days = [
        item for item in session.added
        if isinstance(item, ProductionPlanDayData)
    ]
    assert len(plans) == 1
    assert len(days) == 2
    assert plans[0].version_number == 1
    assert plans[0].is_current is True
    assert plans[0].line_group == 'A'
    assert all(day.plan_id == plans[0].plan_id for day in days)


def test_prepare_uses_unique_for_joined_workshop_lines():
    session = FakeSession(_references())
    service = ProductionPlanService(session)

    service.prepare([_parsed_row()])

    assert WorkshopData in session.unique_models


def test_reupload_creates_next_version_and_supersedes_current():
    rows = [_parsed_row()]
    current = _existing_plan()
    session = FakeSession(_references(), current=[current])
    service = ProductionPlanService(session)

    service.prepare(rows)
    service.store(rows)

    new_plan = next(
        item for item in session.added if isinstance(item, ProductionPlanData)
    )
    assert rows[0]['upload']['action'] == 'new_version'
    assert new_plan.version_number == 4
    assert new_plan.plan_group_id == 'group-old'
    assert current.is_current is False
    assert current.superseded_by_plan_id == new_plan.plan_id
    assert current.superseded_reason == 'Replaced by production plan Excel upload'


def test_duplicate_logical_line_blocks_second_row():
    first = _parsed_row()
    second = copy.deepcopy(first)
    second['row'] = 10
    session = FakeSession(_references())
    service = ProductionPlanService(session)

    service.prepare([first, second])

    assert first['status'] == 'ready'
    assert second['status'] == 'error'
    assert service.errors[-1]['code'] == 'duplicate_logical_line'


@pytest.mark.parametrize(
    ('model', 'expected_code'),
    [
        (WorkshopData, 'workshop_not_found'),
        (ModelData, 'model_not_found'),
        (ConfigurationData, 'configuration_not_found'),
        (EngineData, 'engine_not_found'),
        (TransmissionData, 'transmission_not_found'),
    ],
)
def test_missing_reference_blocks_row(model, expected_code):
    references = _references()
    references[model] = []
    row = _parsed_row()
    service = ProductionPlanService(FakeSession(references))

    service.prepare([row])

    assert row['status'] == 'error'
    assert expected_code in {issue['code'] for issue in service.errors}
    assert 'upload' not in row


@pytest.mark.parametrize(
    ('model', 'expected_code'),
    [(EngineData, 'engine_inactive'),
     (TransmissionData, 'transmission_inactive')],
)
def test_inactive_reference_blocks_row(model, expected_code):
    references = _references()
    references[model][0].is_active = False
    row = _parsed_row()
    service = ProductionPlanService(FakeSession(references))

    service.prepare([row])

    assert row['status'] == 'error'
    assert expected_code in {issue['code'] for issue in service.errors}


def test_model_bom_and_workshop_name_mismatches_are_reported():
    references = _references()
    references[ModelData][0].bom_product_code = 'b02-r-bom'
    references[WorkshopData][0].workshop_name = 'wrong'
    row = _parsed_row()
    service = ProductionPlanService(FakeSession(references))

    service.prepare([row])

    codes = {issue['code'] for issue in service.errors}
    assert 'model_bom_mismatch' in codes
    assert 'workshop_name_mismatch' in codes


def test_health_returns_service_and_database_status(flask_client, fresh_api, monkeypatch):
    monkeypatch.setattr(api_module, 'get_engine', lambda: object())
    monkeypatch.setattr(api_module, 'check_connection', lambda _engine: True)

    response = flask_client.get('/api/production-plan/upload/health')

    assert response.status_code == 200
    body = response.get_json()
    assert body['status'] == 'healthy'
    assert body['service'] == 'Production Plan Upload API'
    assert body['version'] == '1.0.1'
    assert body['dag_used'] is False


def test_health_returns_503_when_database_is_unhealthy(
    flask_client, fresh_api, monkeypatch
):
    monkeypatch.setattr(api_module, 'get_engine', lambda: object())
    monkeypatch.setattr(api_module, 'check_connection', lambda _engine: False)

    response = flask_client.get('/api/production-plan/upload/health')

    assert response.status_code == 503
    assert response.get_json()['status'] == 'degraded'


def test_preview_requires_jwt(flask_client):
    response = flask_client.post('/api/production-plan/upload/preview')
    assert response.status_code == 401


def test_upload_rejects_viewer_role(flask_client, viewer_headers):
    response = _post_file(
        flask_client, '/api/production-plan/upload/upload', viewer_headers
    )
    assert response.status_code == 403


def test_preview_returns_full_report_without_database_writes(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    session = FakeSession(_references())
    _install_backend(monkeypatch, session, _payload())

    response = _post_file(
        flask_client, '/api/production-plan/upload/preview', editor_headers
    )

    assert response.status_code == 200
    body = response.get_json()
    assert body['processing_status'] == 'preview'
    assert body['summary']['source_rows'] == 1
    assert body['summary']['ready_rows'] == 1
    assert body['summary']['inserts'] == 1
    assert body['summary']['day_records_ready'] == 2
    assert body['rows'][0]['source']['days']['2'] == 87
    assert '_current' not in body['rows'][0]['upload']
    assert not session.added
    assert session.commit_count == 0
    assert session.close_count == 1
    stored = fresh_api.metadata_store.get(body['file']['unique_id'])
    assert stored['processing_status'] == 'preview'


def test_upload_returns_201_and_commits_all_rows(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    session = FakeSession(_references())
    _install_backend(monkeypatch, session, _payload())

    response = _post_file(
        flask_client, '/api/production-plan/upload/upload', editor_headers
    )

    assert response.status_code == 201
    body = response.get_json()
    assert body['processing_status'] == 'loaded'
    assert body['summary']['day_records_loaded'] == 2
    assert body['rows'][0]['status'] == 'loaded'
    assert session.commit_count == 1
    assert session.rollback_count == 0
    assert session.close_count == 1


def test_outdated_dates_require_confirmation(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    row = _parsed_row()
    warning = _issue('outdated_batch_date', 'warning')
    row['warnings'] = [warning]
    payload = _payload(rows=[row], warnings=[warning])
    session = FakeSession(_references())
    _install_backend(monkeypatch, session, payload)

    response = _post_file(
        flask_client, '/api/production-plan/upload/upload', editor_headers
    )

    assert response.status_code == 409
    assert response.get_json()['processing_status'] == 'confirmation_required'
    assert not session.added
    assert session.commit_count == 0


def test_outdated_dates_upload_after_confirmation(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    row = _parsed_row()
    warning = _issue('outdated_batch_date', 'warning')
    row['warnings'] = [warning]
    payload = _payload(rows=[row], warnings=[warning])
    session = FakeSession(_references())
    _install_backend(monkeypatch, session, payload)

    response = _post_file(
        flask_client,
        '/api/production-plan/upload/upload',
        editor_headers,
        accept_outdated_batch_dates='true',
    )

    assert response.status_code == 201
    assert session.commit_count == 1


def test_validation_errors_return_422_without_commit(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    row = _parsed_row()
    error = _issue()
    row['errors'] = [error]
    payload = _payload(rows=[row], errors=[error])
    session = FakeSession(_references())
    _install_backend(monkeypatch, session, payload)

    response = _post_file(
        flask_client, '/api/production-plan/upload/upload', editor_headers
    )

    assert response.status_code == 422
    assert response.get_json()['processing_status'] == 'failed'
    assert not session.added
    assert session.commit_count == 0
    assert session.close_count == 1


def test_database_error_rolls_back_and_returns_500(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    session = FakeSession(_references(), fail_on_flush=1)
    _install_backend(monkeypatch, session, _payload())

    response = _post_file(
        flask_client, '/api/production-plan/upload/upload', editor_headers
    )

    assert response.status_code == 500
    assert 'откачены' in response.get_json()['error']
    assert session.rollback_count == 1
    assert session.commit_count == 0
    assert session.close_count == 1


def test_parser_failure_returns_400(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    def fail_parse(_self, _content):
        raise ValueError('Invalid or corrupted .xlsx workbook')

    monkeypatch.setattr(api_module.ProductionPlanParser, 'parse', fail_parse)
    response = _post_file(
        flask_client, '/api/production-plan/upload/preview', editor_headers
    )

    assert response.status_code == 400
    assert 'Invalid or corrupted' in response.get_json()['error']


def test_missing_file_and_wrong_extension_return_400(
    flask_client, fresh_api, editor_headers
):
    missing = flask_client.post(
        '/api/production-plan/upload/preview',
        headers=editor_headers,
        data={},
        content_type='multipart/form-data',
    )
    wrong = _post_file(
        flask_client,
        '/api/production-plan/upload/preview',
        editor_headers,
        filename='plan.xls',
    )

    assert missing.status_code == 400
    assert wrong.status_code == 400


def test_invalid_signature_returns_400(flask_client, fresh_api, editor_headers):
    response = _post_file(
        flask_client,
        '/api/production-plan/upload/preview',
        editor_headers,
        content=b'not-a-zip-file',
    )

    assert response.status_code == 400
    assert 'valid .xlsx' in response.get_json()['error']


def test_vba_project_is_rejected(flask_client, fresh_api, editor_headers):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, 'w') as archive:
        archive.writestr('[Content_Types].xml', '<Types/>')
        archive.writestr('xl/vbaProject.bin', b'macro')

    response = _post_file(
        flask_client,
        '/api/production-plan/upload/preview',
        editor_headers,
        content=stream.getvalue(),
    )

    assert response.status_code == 400
    assert 'macros' in response.get_json()['error']


def test_infected_file_is_rejected(
    flask_client, fresh_api, editor_headers, monkeypatch
):
    monkeypatch.setattr(
        api_module.clamav_scanner, 'is_available', lambda: True
    )
    monkeypatch.setattr(
        api_module.clamav_scanner,
        'scan_stream',
        lambda *_args: (False, 'EICAR-Test-Signature'),
    )

    response = _post_file(
        flask_client, '/api/production-plan/upload/preview', editor_headers
    )

    assert response.status_code == 400
    assert 'EICAR-Test-Signature' in response.get_json()['error']


def test_file_metadata_endpoints(
    flask_client, fresh_api, admin_headers
):
    fresh_api.metadata_store.add('file-1', {'name': 'plan.xlsx'})

    info = flask_client.get(
        '/api/production-plan/upload/file/file-1', headers=admin_headers
    )
    status = flask_client.get(
        '/api/production-plan/upload/file/file-1/status', headers=admin_headers
    )
    missing = flask_client.get(
        '/api/production-plan/upload/file/missing', headers=admin_headers
    )

    assert info.status_code == 200
    assert status.status_code == 200
    assert status.get_json()['exists'] is True
    assert missing.status_code == 404
