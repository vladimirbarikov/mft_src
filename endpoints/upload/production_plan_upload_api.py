# pylint: disable=too-many-arguments
# pylint: disable=too-many-positional-arguments
# pylint: disable=too-many-locals
# pylint: disable=too-many-branches
# pylint: disable=too-many-statements
# pylint: disable=too-many-return-statements
# pylint: disable=wrong-import-position
"""
Production Plan Upload API for Material Flow Table Database.

Synchronously uploads one monthly production-plan Excel workbook directly to
PostgreSQL without Apache Airflow. Excel parsing is delegated to
production_plan_parser.py. This service resolves master-data references,
returns a row-level preview report and creates new plan versions in one
transaction.

Endpoints (prefix /api/production-plan/upload):
    POST /preview              Validate a workbook without writing to the DB
    POST /upload               Validate and upload a workbook
    GET  /file/<file_id>       Return upload metadata
    GET  /file/<file_id>/status Return the stored processing report
    GET  /health               Service and DB health

Upload confirmation:
    If batch_date.year < date.today().year - 1, the row receives a warning.
    /upload returns HTTP 409 until the same file is sent with form field
    accept_outdated_batch_dates=true. Invalid/unreadable dates are errors.

Versioning:
    A logical line is identified by PRODUCTION_PLAN_LOGICAL_KEY_FIELDS.
    Re-upload creates the next version in the same plan_group_id and supersedes
    the previous current version. quantity, comments and daily values may change.

Version: 1.0.1
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-18
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from datetime import date, datetime
import io
import os
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Tuple
import zipfile

from dotenv import load_dotenv
from flask import Blueprint, jsonify, request
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

try:
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
except NameError:
    PROJECT_ROOT = Path('/app')

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(dotenv_path=PROJECT_ROOT / '.env')

from config import get_logger
from config.clamav_service import clamav_scanner
from config.columns_config import (
    PRODUCTION_PLAN_BOM_PRODUCT_CODES,
    PRODUCTION_PLAN_EXPECTED_SHEETS,
    PRODUCTION_PLAN_LOGICAL_KEY_FIELDS,
    PRODUCTION_PLAN_WORKSHOPS,
)
from dags.common.connector import check_connection
from database.database import (
    ConfigurationData,
    EngineData,
    ModelData,
    ProductionPlanData,
    ProductionPlanDayData,
    TransmissionData,
    WorkshopData,
)
from endpoints.auth import jwt_required, role_required, ROLES
from endpoints.modify.base_modify_api import (
    BaseModifyService,
    FLASK_ENV,
    MOSCOW_TZ,
    create_modify_app,
    get_db_session,
    get_engine,
    limiter,
    rate_limit,
)
from endpoints.upload.base_upload_api import BaseUploadAPI
from endpoints.upload.production_plan_parser import (
    ProductionPlanParser,
    bounded_options,
    build_issue,
    clean_text,
    normalize_key,
)

logger = get_logger(__name__)

FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
FLASK_PORT = int(os.getenv('PRODUCTION_PLAN_UPLOAD_API_PORT', '5008'))
FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'

production_plan_upload_bp = Blueprint(
    'production_plan_upload',
    __name__,
    url_prefix='/api/production-plan/upload',
)


def _json_safe(value: Any) -> Any:
    """Recursively convert dates and tuples to JSON-compatible values."""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, dict):
        return {
            str(key): _json_safe(item)
            for key, item in value.items()
            if not isinstance(key, str) or not key.startswith('_')
        }
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    return value


class ProductionPlanService(BaseModifyService):
    """Resolve master data, prepare versions and persist validated plans."""

    def __init__(self, session: Any) -> None:
        super().__init__(session)
        self.errors: List[Dict[str, Any]] = []

    def _error(self, item: Dict[str, Any], code: str, column: str,
               value: Any, message: str,
               suggestions: Optional[List[str]] = None) -> None:
        issue = build_issue(
            code=code,
            sheet=item['sheet'],
            row=item['row'],
            column=column,
            value=value,
            message=message,
            suggestions=suggestions,
        )
        item['errors'].append(issue)
        self.errors.append(issue)

    @staticmethod
    def _logical_key(plan: Any, fields: Optional[Dict[str, Any]] = None) -> Tuple:
        source = fields or plan
        return tuple(source[field] for field in PRODUCTION_PLAN_LOGICAL_KEY_FIELDS)

    def prepare(self, rows: List[Dict[str, Any]],
                for_update: bool = False) -> None:
        """Resolve IDs and existing current versions for every valid row."""
        workshop_codes = [pair[0] for pair in PRODUCTION_PLAN_WORKSHOPS.values()]
        workshops = self.session.execute(
            select(WorkshopData).where(
                WorkshopData.workshop_code.in_(workshop_codes)
            )
        ).unique().scalars().all()
        workshop_map = {item.workshop_code: item for item in workshops}
        model_map = {
            item.model_code.upper(): item
            for item in self.session.query(ModelData).all()
        }
        configuration_map = {
            item.configuration: item
            for item in self.session.query(ConfigurationData).all()
        }
        engine_map = {
            item.engine_code.upper(): item
            for item in self.session.query(EngineData).all()
        }
        transmission_map = {
            normalize_key(item.transmission): item
            for item in self.session.query(TransmissionData).all()
        }

        for item in rows:
            if item['errors']:
                item['status'] = 'error'
                continue
            self._resolve_row(
                item,
                workshop_map,
                model_map,
                configuration_map,
                engine_map,
                transmission_map,
            )

        seen: Dict[Tuple, Dict[str, Any]] = {}
        for item in rows:
            if item['errors']:
                continue
            key = self._logical_key(item['resolved'])
            if key in seen:
                first = seen[key]
                self._error(
                    item,
                    'duplicate_logical_line',
                    'Batch',
                    item['resolved']['batch'],
                    'Та же логическая строка уже встречается в файле: '
                    f"{first['sheet']}, строка {first['row']}.",
                )
                item['status'] = 'error'
            else:
                seen[key] = item

        workshop_ids = {item.workshop_id for item in workshops}
        statement = select(ProductionPlanData).where(
            ProductionPlanData.is_current.is_(True),
            ProductionPlanData.workshop_id.in_(workshop_ids),
        )
        if for_update:
            statement = statement.with_for_update(of=ProductionPlanData)
        current_plans = self.session.execute(
            statement
        ).unique().scalars().all()
        current_map = {
            self._logical_key({
                'batch': plan.batch,
                'batch_date': plan.batch_date,
                'workshop_id': plan.workshop_id,
                'flow_direction': plan.flow_direction,
                'line_group': plan.line_group,
                'model_id': plan.model_id,
                'configuration_id': plan.configuration_id,
                'engine_id': plan.engine_id,
                'transmission_id': plan.transmission_id,
            }): plan
            for plan in current_plans
        }

        for item in rows:
            if item['errors']:
                item['status'] = 'error'
                continue
            key = self._logical_key(item['resolved'])
            current = current_map.get(key)
            if current is None:
                item['upload'] = {
                    'action': 'insert',
                    'version_number': 1,
                    'plan_group_id': None,
                    'previous_plan_id': None,
                    '_current': None,
                }
            else:
                item['upload'] = {
                    'action': 'new_version',
                    'version_number': current.version_number + 1,
                    'plan_group_id': current.plan_group_id,
                    'previous_plan_id': current.plan_id,
                    '_current': current,
                }
            item['status'] = 'ready'

    def _resolve_row(self, item: Dict[str, Any], workshop_map: Dict[str, Any],
                     model_map: Dict[str, Any], configuration_map: Dict[str, Any],
                     engine_map: Dict[str, Any],
                     transmission_map: Dict[str, Any]) -> None:
        """Resolve one normalized Excel row to database identifiers."""
        normalized = item['normalized']
        workshop = workshop_map.get(item['workshop_code'])
        if workshop is None:
            self._error(item, 'workshop_not_found', 'Sheet', item['sheet'],
                        'Цех отсутствует в workshop_data.',
                        bounded_options(workshop_map))
            return
        if workshop.workshop_name != item['workshop_name']:
            self._error(item, 'workshop_name_mismatch', 'Sheet', item['sheet'],
                        'Код и название цеха не совпадают с workshop_data.',
                        [workshop.workshop_name])

        model = model_map.get(normalized['model_code'])
        if model is None:
            self._error(item, 'model_not_found', 'Model Code',
                        normalized['model_code'],
                        'Model Code отсутствует в model_data.',
                        bounded_options(model_map))
        else:
            expected_bom = PRODUCTION_PLAN_BOM_PRODUCT_CODES.get(
                normalized['model_alias']
            )
            if expected_bom and model.bom_product_code != expected_bom:
                self._error(
                    item,
                    'model_bom_mismatch',
                    'Model',
                    normalized['model_alias'],
                    'Model не соответствует BOM найденного Model Code.',
                    [model.bom_product_code],
                )

        configuration = configuration_map.get(normalized['configuration'])
        if configuration is None:
            self._error(item, 'configuration_not_found', 'Configuration',
                        normalized['configuration'],
                        'Конфигурация отсутствует в configuration_data.',
                        bounded_options(configuration_map))

        engine = engine_map.get(normalized['engine_code'])
        if engine is None:
            self._error(item, 'engine_not_found', 'Engine',
                        normalized['engine_code'],
                        'Двигатель отсутствует в engine_data.',
                        bounded_options(engine_map))
        elif not engine.is_active:
            self._error(item, 'engine_inactive', 'Engine',
                        normalized['engine_code'], 'Двигатель неактивен.')

        transmission = transmission_map.get(normalize_key(normalized['transmission']))
        if transmission is None:
            self._error(item, 'transmission_not_found', 'Transmission',
                        normalized['transmission'],
                        'Трансмиссия отсутствует в transmission_data.',
                        bounded_options(item.transmission for item in transmission_map.values()))
        elif not transmission.is_active:
            self._error(item, 'transmission_inactive', 'Transmission',
                        normalized['transmission'], 'Трансмиссия неактивна.')

        if (
            item['errors']
            or model is None
            or configuration is None
            or engine is None
            or transmission is None
        ):
            item['status'] = 'error'
            return
        item['resolved'] = {
            'batch': normalized['batch'],
            'batch_date': normalized['batch_date'],
            'workshop_id': workshop.workshop_id,
            'flow_direction': item['flow_direction'],
            'line_group': item['line_group'],
            'model_id': model.model_id,
            'configuration_id': configuration.configuration_id,
            'engine_id': engine.engine_id,
            'transmission_id': transmission.transmission_id,
            'quantity': normalized['quantity'],
            'comments': normalized['comments'],
        }
        item['display'] = {
            'model_code': model.model_code,
            'bom_product_code': model.bom_product_code,
            'configuration': configuration.configuration,
            'engine_code': engine.engine_code,
            'transmission': transmission.transmission,
        }

    def store(self, rows: List[Dict[str, Any]]) -> int:
        """Insert all plans and day rows; caller owns commit/rollback."""
        day_count = 0
        for item in rows:
            upload = item['upload']
            current = upload['_current']
            if current is not None:
                current.is_current = False
                current.superseded_reason = (
                    'Replaced by production plan Excel upload'
                )
                self.apply_audit_fields(current, is_update=True)
                self.session.flush()

            plan = ProductionPlanData()
            for field, value in item['resolved'].items():
                setattr(plan, field, value)
            plan.version_number = upload['version_number']
            plan.is_current = True
            if upload['plan_group_id']:
                plan.plan_group_id = upload['plan_group_id']
            self.apply_audit_fields(plan)
            self.session.add(plan)
            self.session.flush()

            if current is not None:
                current.superseded_by_plan_id = plan.plan_id
                self.session.flush()

            for day_data in item['days']:
                day = ProductionPlanDayData()
                day.plan_id = plan.plan_id
                day.plan_date = day_data['plan_date']
                day.planned_quantity = day_data['planned_quantity']
                self.apply_audit_fields(day)
                self.session.add(day)
                day_count += 1

            item.update({
                'status': 'loaded',
                'plan_id': plan.plan_id,
                'plan_group_id': plan.plan_group_id,
                'version_number': plan.version_number,
                'days_loaded': len(item['days']),
            })
        self.session.flush()
        return day_count


class ProductionPlanUploadAPI(BaseUploadAPI):
    """File pipeline with synchronous parsing and optional DB persistence."""

    API_NAME = 'production_plan'
    SERVICE_NAME = 'Production Plan Upload API'
    DEFAULT_FIXED_SHEET_NAME = ''

    def __init__(self) -> None:
        """Initialize shared validation and restrict uploads to .xlsx."""
        super().__init__()
        self.allowed_excel_extensions = {'.xlsx'}

    def get_health_data(self) -> Dict[str, Any]:
        """Return service health without any Airflow dependency."""
        healthy = check_connection(get_engine())
        return {
            'status': 'healthy' if healthy else 'degraded',
            'service': self.SERVICE_NAME,
            'version': '1.0.1',
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'environment': FLASK_ENV,
            'database': 'healthy' if healthy else 'unhealthy',
            'dag_used': False,
            'clamav_available': clamav_scanner.is_available(),
        }

    @staticmethod
    def _validate_xlsx_signature(content: bytes) -> None:
        """Check ZIP/XLSX signature and reject embedded VBA macros."""
        if not content.startswith(b'PK\x03\x04'):
            raise ValueError('Only valid .xlsx files are supported')
        try:
            with zipfile.ZipFile(io.BytesIO(content)) as archive:
                if any(name.endswith('vbaProject.bin')
                       for name in archive.namelist()):
                    raise ValueError('Excel files with macros are not allowed')
        except zipfile.BadZipFile as exc:
            raise ValueError('Invalid or corrupted .xlsx file') from exc

    def _read_file(self) -> Tuple[bytes, Dict[str, Any]]:
        """Read, size-check, macro-check and virus-scan the request file."""
        file = request.files.get('file')
        valid, message, _info, status = self.validate_file(file)
        if not valid or file is None or not file.filename:
            raise ValueError(f'{status}:{message}')
        filename = file.filename
        content = file.read()
        if not content:
            raise ValueError('400:Empty file')
        if len(content) > self.max_file_size:
            raise ValueError(
                f'413:File too large. Max: {self.max_file_size_mb} MB'
            )
        self._validate_xlsx_signature(content)
        if clamav_scanner.is_available():
            clean, scan_result = clamav_scanner.scan_stream(
                content, filename
            )
            if not clean:
                raise ValueError(f'400:File rejected: {scan_result}')
        safe_name, timestamp, unique_id = self.generate_unique_filename(
            filename
        )
        return content, {
            'safe_filename': safe_name,
            'original_filename': filename,
            'file_size': len(content),
            'upload_time': timestamp,
            'unique_id': unique_id,
        }

    @staticmethod
    def _report(file_info: Dict[str, Any], parsed: Dict[str, Any],
                service: ProductionPlanService, preview: bool) -> Dict[str, Any]:
        """Build the complete user-facing validation/upload report."""
        rows = parsed['rows']
        errors = parsed['errors'] + service.errors
        warnings = parsed['warnings']
        ready = [item for item in rows if item['status'] == 'ready']
        error_rows = [item for item in rows if item['status'] == 'error']
        return {
            'success': not errors,
            'processing_status': (
                'preview' if preview else ('failed' if errors else 'validated')
            ),
            'file': file_info,
            'period': parsed['period'],
            'summary': {
                'sheets': len(PRODUCTION_PLAN_EXPECTED_SHEETS),
                'source_rows': len(rows),
                'ready_rows': len(ready),
                'error_rows': len(error_rows),
                'errors': len(errors),
                'warnings': len(warnings),
                'inserts': sum(
                    item.get('upload', {}).get('action') == 'insert'
                    for item in ready
                ),
                'new_versions': sum(
                    item.get('upload', {}).get('action') == 'new_version'
                    for item in ready
                ),
                'day_records_ready': sum(len(item['days']) for item in ready),
            },
            'errors': errors,
            'warnings': warnings,
            'requires_confirmation': bool(warnings),
            'can_upload': not errors,
            'rows': rows,
        }

    def process_upload(self, preview: bool = False) -> Tuple[Dict[str, Any], int]:
        """Validate the workbook; persist it only when preview is False."""
        try:
            content, file_info = self._read_file()
        except ValueError as exc:
            message = str(exc)
            prefix, _, text = message.partition(':')
            status = int(prefix) if prefix.isdigit() else 400
            return {'success': False, 'error': text or message}, status

        try:
            parsed = ProductionPlanParser().parse(content)
        except ValueError as exc:
            return {'success': False, 'error': str(exc)}, 400

        session = get_db_session()
        try:
            service = ProductionPlanService(session)
            service.prepare(parsed['rows'], for_update=not preview)
            report = self._report(file_info, parsed, service, preview)

            if preview:
                self.metadata_store.add(file_info['unique_id'], {
                    **file_info,
                    'processing_status': 'preview',
                    'report': _json_safe(report),
                })
                return _json_safe(report), 200

            if report['errors']:
                report['processing_status'] = 'failed'
                self.metadata_store.add(file_info['unique_id'], {
                    **file_info,
                    'processing_status': 'failed',
                    'report': _json_safe(report),
                })
                return _json_safe(report), 422

            accepted = clean_text(request.form.get(
                'accept_outdated_batch_dates'
            )).casefold() in {'1', 'true', 'yes', 'on'}
            if report['warnings'] and not accepted:
                report['success'] = False
                report['processing_status'] = 'confirmation_required'
                report['message'] = (
                    'Подтвердите старые даты партий полем '
                    'accept_outdated_batch_dates=true или исправьте Excel.'
                )
                return _json_safe(report), 409

            days_loaded = service.store(parsed['rows'])
            session.commit()
            report['processing_status'] = 'loaded'
            report['message'] = 'Производственный план успешно загружен.'
            report['summary']['day_records_loaded'] = days_loaded
            self.metadata_store.add(file_info['unique_id'], {
                **file_info,
                'processing_status': 'loaded',
                'report': _json_safe(report),
            })
            return _json_safe(report), 201

        except SQLAlchemyError:
            session.rollback()
            logger.error('Production plan database error', exc_info=True)
            return {
                'success': False,
                'processing_status': 'failed',
                'error': 'Ошибка базы данных. Все изменения откачены.',
                'file': file_info,
            }, 500
        except Exception:  # pylint: disable=broad-exception-caught
            session.rollback()
            logger.error('Production plan upload failed', exc_info=True)
            return {
                'success': False,
                'processing_status': 'failed',
                'error': 'Внутренняя ошибка обработки файла.',
                'file': file_info,
            }, 500
        finally:
            session.close()


upload_api = ProductionPlanUploadAPI()


@production_plan_upload_bp.route('/preview', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
def preview_production_plan():
    """Validate the complete workbook without writing to the database."""
    response_data, status_code = upload_api.process_upload(preview=True)
    return jsonify(response_data), status_code


@production_plan_upload_bp.route('/upload', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
def upload_production_plan():
    """Create plan versions synchronously after successful validation."""
    response_data, status_code = upload_api.process_upload(preview=False)
    return jsonify(response_data), status_code


@production_plan_upload_bp.route('/file/<file_id>', methods=['GET'])
@jwt_required
def get_file_info(file_id: str):
    """Return metadata for a previously processed workbook."""
    response_data, status_code = upload_api.get_file_metadata(file_id)
    return jsonify(response_data), status_code


@production_plan_upload_bp.route('/file/<file_id>/status', methods=['GET'])
@jwt_required
def get_file_status(file_id: str):
    """Return the stored preview or upload report."""
    response_data, status_code = upload_api.get_file_status_data(file_id)
    return jsonify(response_data), status_code


@production_plan_upload_bp.route('/health', methods=['GET'])
@limiter.exempt
def health_check():
    """Return service, database and ClamAV health."""
    try:
        payload = upload_api.get_health_data()
        return jsonify(payload), 200 if payload['status'] == 'healthy' else 503
    except Exception:  # pylint: disable=broad-exception-caught
        logger.error('Production plan health check failed', exc_info=True)
        return jsonify({
            'status': 'unhealthy',
            'service': upload_api.SERVICE_NAME,
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
        }), 503


flask_app = create_modify_app(
    production_plan_upload_bp,
    'Production Plan Upload API',
)

if __name__ == '__main__':
    logger.info('Starting Production Plan Upload API on %s:%d',
                FLASK_HOST, FLASK_PORT)
    flask_app.run(
        host=FLASK_HOST,
        port=FLASK_PORT,
        debug=FLASK_DEBUG,
        threaded=True,
    )
