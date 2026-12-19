# pylint: disable=wrong-import-position
# pylint: disable=too-many-return-statements
"""
Production Plan Display API for Material Flow Table Database.

Read-only monthly and yearly production-plan views grouped into the twelve
original Excel sheets. Data is read from v_production_plan_display; the period
is determined by plan_date, not by the batch date. Version "current" selects
the current row of every plan
group; a positive integer selects that version independently in every plan group.
A yearly view starts with December of the previous year, then contains all
twelve months of the requested year, and permits current versions only.

Endpoints (prefix /api/production-plan/display):
    GET  /plans       Return a monthly plan or a current-version yearly plan
    POST /export      Export the same selection as a flat XLSX table
    POST /auth/token  Generate a development JWT
    GET  /health      Service and database health
    GET  /            API documentation

Only business plan rows are returned. FACT (MES), PLAN, CORRECTION and TOTAL
statistics, as well as actual_quantity, belong to another module.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from calendar import monthrange
from datetime import date, datetime, timedelta
import os
from pathlib import Path
import sys
from typing import Any, Dict, List, Tuple, Union

from dotenv import load_dotenv
from flask import Blueprint, jsonify, request, send_file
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
from config.columns_config import (
    PRODUCTION_PLAN_MONTH_ALIASES,
    PRODUCTION_PLAN_MONTH_NAMES,
    PRODUCTION_PLAN_MONTH_NAMES_RU,
    PRODUCTION_PLAN_SHEET_DEFINITIONS,
    PRODUCTION_PLAN_YEAR_PERIOD_ALIASES,
)
from dags.common.connector import check_connection
from database.views import ProductionPlanDisplayView
from endpoints.auth import generate_token, jwt_required
from endpoints.display.base_display_api import BaseDisplayAPI
from endpoints.modify.base_modify_api import (
    FLASK_ENV,
    MOSCOW_TZ,
    create_modify_app,
    get_db_session,
    get_engine,
    limiter,
    rate_limit,
)

logger = get_logger(__name__)

API_NAME = 'Production Plan Display API'
API_VERSION = '1.0.0'
FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
FLASK_PORT = int(os.getenv('PRODUCTION_PLAN_DISPLAY_API_PORT', '5010'))
FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'

production_plan_display_bp = Blueprint(
    'production_plan_display',
    __name__,
    url_prefix='/api/production-plan/display',
)

VersionFilter = Union[str, int]


def parse_month(value: Any) -> int:
    """Accept a month number or a Russian/English month name."""
    if isinstance(value, bool) or value is None:
        raise ValueError('Month is required.')
    normalized = str(value).strip().casefold()
    if normalized.isdigit():
        month = int(normalized)
        if 1 <= month <= 12:
            return month
    if normalized in PRODUCTION_PLAN_MONTH_ALIASES:
        return PRODUCTION_PLAN_MONTH_ALIASES[normalized]
    raise ValueError(
        'Month must be a number from 1 to 12 or a Russian/English month name.'
    )


def parse_year(value: Any) -> int:
    """Accept a four-digit year supported by Python and PostgreSQL dates."""
    if isinstance(value, bool) or value is None:
        raise ValueError('Year is required.')
    normalized = str(value).strip()
    if not normalized.isdigit() or len(normalized) != 4:
        raise ValueError('Year must be a four-digit integer.')
    year = int(normalized)
    if not 1 <= year <= 9999:
        raise ValueError('Year must be between 0001 and 9999.')
    return year


def parse_version(value: Any) -> VersionFilter:
    """Accept "current"/"действующая" or a positive version number."""
    if isinstance(value, bool) or value is None:
        raise ValueError('Version is required.')
    normalized = str(value).strip().casefold()
    if normalized in {'current', 'actual', 'действующая', 'текущая'}:
        return 'current'
    if normalized.isdigit() and int(normalized) >= 1:
        return int(normalized)
    raise ValueError(
        'Version must be "current"/"действующая" or a positive integer.'
    )


def parse_filters(month: Any, year: Any, version: Any) -> Dict[str, Any]:
    """Validate public filters and calculate the half-open date interval."""
    month_number = parse_month(month)
    year_number = parse_year(year)
    version_filter = parse_version(version)
    start = date(year_number, month_number, 1)
    if month_number == 12:
        if year_number == 9999:
            raise ValueError('December 9999 cannot be used as a complete month.')
        end = date(year_number + 1, 1, 1)
    else:
        end = date(year_number, month_number + 1, 1)
    return {
        'month': month_number,
        'year': year_number,
        'version': version_filter,
        'start': start,
        'end': end,
    }


def parse_year_filters(year: Any, version: Any) -> Dict[str, Any]:
    """Validate a full-year request; historical versions are month-only."""
    year_number = parse_year(year)
    version_filter = parse_version(version)
    if version_filter != 'current':
        raise ValueError('A full-year view supports only the current version.')
    if year_number in {1, 9999}:
        raise ValueError(
            'A full-year view requires a previous December and a following year.'
        )
    return {
        'year': year_number,
        'version': 'current',
        'start': date(year_number - 1, 12, 1),
        'end': date(year_number + 1, 1, 1),
    }


class ProductionPlanDisplayService:
    """Select monthly plan versions and rebuild Excel-shaped business rows."""

    def __init__(self, session: Any) -> None:
        self.session = session

    @staticmethod
    def _select_plans(filters: Dict[str, Any]):
        """Build one daily-row query against the specialized display view."""
        statement = select(ProductionPlanDisplayView).where(
            ProductionPlanDisplayView.plan_date >= filters['start'],
            ProductionPlanDisplayView.plan_date < filters['end'],
        )
        if filters['version'] == 'current':
            statement = statement.where(
                ProductionPlanDisplayView.is_current.is_(True)
            )
        else:
            statement = statement.where(
                ProductionPlanDisplayView.version_number == filters['version']
            )
        return statement.order_by(
            ProductionPlanDisplayView.plan_id,
            ProductionPlanDisplayView.plan_date,
        )

    def get_plans(self, filters: Dict[str, Any]) -> List[Any]:
        """Return view rows whose plan_date belongs to the requested period."""
        statement = self._select_plans(filters)
        return list(self.session.execute(statement).scalars().all())

    @staticmethod
    def _sheet_key(row: Any) -> str:
        workshop_code = row.workshop_code.upper() if row.workshop_code else ''
        return f'{workshop_code}_{row.flow_direction}_{row.line_group}'

    @staticmethod
    def serialize_plan(rows: List[Any], start: date, end: date) -> Dict[str, Any]:
        """Serialize one plan and sum only its days inside the requested month."""
        plan = rows[0]
        selected_days = sorted(
            (row for row in rows if start <= row.plan_date < end),
            key=lambda row: row.plan_date,
        )
        return {
            'plan_id': plan.plan_id,
            'plan_group_id': plan.plan_group_id,
            'version_number': plan.version_number,
            'is_current': plan.is_current,
            'batch': plan.batch,
            'batch_date': plan.batch_date.isoformat(),
            'model': plan.bom_product_code,
            'model_code': plan.model_code,
            'engine': plan.engine_code,
            'transmission': plan.transmission,
            'configuration': plan.configuration,
            'quantity': plan.quantity,
            'comments': plan.comments,
            'days': {
                str(row.plan_date.day): row.planned_quantity
                for row in selected_days
            },
            'total': sum(row.planned_quantity for row in selected_days),
        }

    @staticmethod
    def _empty_sheets() -> Dict[str, Dict[str, Any]]:
        return {
            name: {
                'sheet': name,
                'workshop_code': workshop,
                'flow_direction': flow,
                'line_group': line,
                'total_records': 0,
                'rows': [],
            }
            for name, workshop, flow, line in PRODUCTION_PLAN_SHEET_DEFINITIONS
        }

    def _group_plans(self, plan_days: List[Any], start: date,
                     end: date) -> Tuple[List[Dict[str, Any]], int]:
        """Group daily view rows into plans, then into the twelve sheets."""
        sheets = self._empty_sheets()
        plans: Dict[str, List[Any]] = {}
        for plan_day in plan_days:
            plans.setdefault(plan_day.plan_id, []).append(plan_day)

        for rows in plans.values():
            key = self._sheet_key(rows[0])
            if key not in sheets:
                logger.warning('Plan %s has unsupported sheet key %s',
                               rows[0].plan_id, key)
                continue
            row = self.serialize_plan(rows, start, end)
            if row['days']:
                sheets[key]['rows'].append(row)

        for sheet in sheets.values():
            sheet['rows'].sort(key=lambda row: (
                row['batch_date'], row['batch'], row['model_code'] or '',
                row['plan_id'],
            ))
            sheet['total_records'] = len(sheet['rows'])
        total_records = sum(sheet['total_records'] for sheet in sheets.values())
        return list(sheets.values()), total_records

    @staticmethod
    def _period_metadata(filters: Dict[str, Any]) -> Dict[str, Any]:
        """Return JSON-safe metadata for one calendar month."""
        return {
            'month': filters['month'],
            'month_name': PRODUCTION_PLAN_MONTH_NAMES[filters['month'] - 1],
            'month_name_ru': PRODUCTION_PLAN_MONTH_NAMES_RU[filters['month'] - 1],
            'year': filters['year'],
            'start_date': filters['start'].isoformat(),
            'end_date': (filters['end'] - timedelta(days=1)).isoformat(),
            'days_in_month': monthrange(
                filters['year'], filters['month']
            )[1],
        }

    def build_response(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Return one month with all twelve sheets, including empty sheets."""
        sheets, total_records = self._group_plans(
            self.get_plans(filters), filters['start'], filters['end']
        )
        response = {
            'success': True,
            'found': total_records > 0,
            'period': self._period_metadata(filters),
            'version': filters['version'],
            'total_records': total_records,
            'sheets': sheets,
        }
        if not total_records:
            response['message'] = 'No production plans found for these filters.'
        return response

    def build_year_response(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Return previous December plus twelve months in one DB query."""
        plan_days = self.get_plans(filters)
        months = []
        month_periods = [(12, filters['year'] - 1)]
        month_periods.extend((month, filters['year']) for month in range(1, 13))
        for month, year in month_periods:
            month_filters = parse_filters(month, year, 'current')
            sheets, total_records = self._group_plans(
                plan_days, month_filters['start'], month_filters['end']
            )
            months.append({
                'period': self._period_metadata(month_filters),
                'total_records': total_records,
                'sheets': sheets,
            })

        total_records = sum(month['total_records'] for month in months)
        response = {
            'success': True,
            'found': total_records > 0,
            'period': {
                'year': filters['year'],
                'start_date': filters['start'].isoformat(),
                'end_date': (filters['end'] - timedelta(days=1)).isoformat(),
                'days_in_year': (
                    date(filters['year'] + 1, 1, 1)
                    - date(filters['year'], 1, 1)
                ).days,
            },
            'version': 'current',
            'total_records': total_records,
            'months': months,
        }
        if not total_records:
            response['message'] = 'No production plans found for this year.'
        return response

    @staticmethod
    def flatten_for_export(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Flatten monthly/yearly JSON into one filter-friendly Excel table."""
        months = payload.get('months', [{
            'period': payload['period'],
            'sheets': payload.get('sheets', []),
        }])
        rows = []
        for month in months:
            for sheet in month['sheets']:
                for plan in sheet['rows']:
                    exported = {
                        'Year': month['period']['year'],
                        'Month': month['period']['month_name'],
                        'Sheet': sheet['sheet'],
                        'Batch': plan['batch'],
                        'Date': plan['batch_date'],
                        'Model': plan['model'],
                        'Model Code': plan['model_code'],
                        'Engine': plan['engine'],
                        'Transmission': plan['transmission'],
                        'Configuration': plan['configuration'],
                        'Quantity': plan['quantity'],
                        'Comment': plan['comments'],
                        'Version': plan['version_number'],
                        'Is Current': plan['is_current'],
                        'Plan ID': plan['plan_id'],
                        'Plan Group ID': plan['plan_group_id'],
                    }
                    exported.update({
                        str(day): plan['days'].get(str(day))
                        for day in range(1, 32)
                    })
                    exported['Total'] = plan['total']
                    rows.append(exported)
        return rows


def resolve_filters(month: Any, year: Any, version: Any) -> Dict[str, Any]:
    """Resolve either monthly filters or a full-year current-version request."""
    if month is None or str(month).strip().casefold() in PRODUCTION_PLAN_YEAR_PERIOD_ALIASES:
        return parse_year_filters(year, version)
    return parse_filters(month, year, version)


def build_selected_response(service: ProductionPlanDisplayService,
                            filters: Dict[str, Any]) -> Dict[str, Any]:
    """Build the monthly or yearly representation for resolved filters."""
    if 'month' in filters:
        return service.build_response(filters)
    return service.build_year_response(filters)


def public_filters(filters: Dict[str, Any]) -> Dict[str, Any]:
    """Return JSON-safe export metadata without internal date boundaries."""
    result = {
        'year': filters['year'],
        'version': filters['version'],
    }
    if 'month' in filters:
        result['month'] = filters['month']
    return result


def _read_filters() -> Dict[str, Any]:
    """Read monthly filters or recognize a full-year request."""
    return resolve_filters(
        request.args.get('month'),
        request.args.get('year'),
        request.args.get('version', 'current'),
    )


@production_plan_display_bp.route('/plans', methods=['GET'])
@rate_limit()
@jwt_required
def display_production_plans():
    """Return a monthly plan or a current-version plan for the whole year."""
    try:
        filters = _read_filters()
    except ValueError as exc:
        return jsonify({'success': False, 'error': str(exc)}), 400

    session = get_db_session()
    try:
        service = ProductionPlanDisplayService(session)
        result = build_selected_response(service, filters)
        return jsonify(result), 200
    except SQLAlchemyError:
        session.rollback()
        logger.error('Production plan display query failed', exc_info=True)
        return jsonify({
            'success': False,
            'error': 'Failed to read production plans.',
        }), 500
    finally:
        session.close()


@production_plan_display_bp.route('/export', methods=['POST'])
@rate_limit()
@jwt_required
def export_production_plans():
    """Export a monthly or yearly selection as one flat XLSX table."""
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify({
            'success': False,
            'error': 'A JSON object with year and optional month/version is required.',
        }), 400
    try:
        filters = resolve_filters(
            payload.get('month'),
            payload.get('year'),
            payload.get('version', 'current'),
        )
    except ValueError as exc:
        return jsonify({'success': False, 'error': str(exc)}), 400

    session = get_db_session()
    try:
        service = ProductionPlanDisplayService(session)
        result = build_selected_response(service, filters)
        if not result['found']:
            return jsonify({
                'success': False,
                'status': 'no_data',
                'error': 'No production plans found for export.',
            }), 404

        rows = service.flatten_for_export(result)
        export_result = BaseDisplayAPI(get_engine()).export_to_excel(
            data=rows,
            filters=public_filters(filters),
            prefix='production_plan',
        )
        if not export_result['success']:
            logger.error('Production plan Excel export failed: %s',
                         export_result.get('error'))
            return jsonify({
                'success': False,
                'error': 'Failed to export production plans.',
            }), 500
        return send_file(
            export_result['file_path'],
            as_attachment=True,
            download_name=export_result['filename'],
            mimetype=(
                'application/vnd.openxmlformats-officedocument.'
                'spreadsheetml.sheet'
            ),
        )
    except SQLAlchemyError:
        session.rollback()
        logger.error('Production plan export query failed', exc_info=True)
        return jsonify({
            'success': False,
            'error': 'Failed to read production plans for export.',
        }), 500
    except (ValueError, RuntimeError):
        logger.error('Production plan export service unavailable', exc_info=True)
        return jsonify({
            'success': False,
            'error': 'Excel export service is unavailable.',
        }), 503
    except Exception:  # pylint: disable=broad-exception-caught
        session.rollback()
        logger.error('Unexpected production plan export failure', exc_info=True)
        return jsonify({
            'success': False,
            'error': 'Failed to export production plans.',
        }), 500
    finally:
        session.close()


@production_plan_display_bp.route('/auth/token', methods=['POST'])
@rate_limit()
def generate_auth_token():
    """Generate a JWT for development and integration testing."""
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({
            'success': False,
            'error': 'A JSON object is required.',
        }), 400
    username = data.get('username', 'test_user')
    email = data.get('email', 'test@company.com')
    roles = data.get('roles', ['viewer'])
    token = generate_token(username, email, roles)
    return jsonify({
        'success': True,
        'token': token,
        'expires_in': 8 * 3600,
        'user': {'username': username, 'email': email, 'roles': roles},
    }), 200


@production_plan_display_bp.route('/health', methods=['GET'])
@limiter.exempt
def health_check():
    """Return service and database health without consuming rate limits."""
    try:
        healthy = check_connection(get_engine())
        return jsonify({
            'status': 'healthy' if healthy else 'degraded',
            'service': API_NAME,
            'version': API_VERSION,
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'environment': FLASK_ENV,
            'database': 'healthy' if healthy else 'unhealthy',
            'dag_used': False,
        }), 200 if healthy else 503
    except Exception:  # pylint: disable=broad-exception-caught
        logger.error('Production plan display health check failed', exc_info=True)
        return jsonify({
            'status': 'unhealthy',
            'service': API_NAME,
            'version': API_VERSION,
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'database': 'unhealthy',
            'dag_used': False,
        }), 503


@production_plan_display_bp.route('/', methods=['GET'])
def api_documentation():
    """Return the public API contract."""
    return jsonify({
        'name': API_NAME,
        'version': API_VERSION,
        'description': 'Read-only monthly and yearly production-plan display',
        'endpoints': {
            '/api/production-plan/display/plans': {
                'methods': ['GET'],
                'auth': ['viewer', 'editor', 'admin'],
                'query': {
                    'month': '1..12, month name, all/year/год; omit for a year',
                    'year': 'Four-digit year (required)',
                    'version': 'Monthly: current or positive integer. '
                               'Yearly: current only. Default current.',
                },
            },
            '/api/production-plan/display/export': {
                'methods': ['POST'],
                'auth': ['viewer', 'editor', 'admin'],
                'body': 'Same filters as /plans; returns one flat XLSX table',
            },
            '/api/production-plan/display/health': {
                'methods': ['GET'],
                'auth': 'none',
            },
        },
        'statistics_included': False,
    }), 200


flask_app = create_modify_app(production_plan_display_bp, API_NAME)

if __name__ == '__main__':
    logger.info('Starting %s on %s:%d', API_NAME, FLASK_HOST, FLASK_PORT)
    flask_app.run(
        host=FLASK_HOST,
        port=FLASK_PORT,
        debug=FLASK_DEBUG,
        threaded=True,
    )
