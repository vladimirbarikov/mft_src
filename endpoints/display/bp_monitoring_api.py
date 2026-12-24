# pylint: disable=wrong-import-position
"""
Breakpoint Monitoring API for Material Flow Table Database.

Read-only monthly and yearly monitoring of breakpoints on the current
out-flow production plan. The response contains six sheets: WELD/PAINT/AS
multiplied by line groups A/B. Breakpoints are shown on every production day
of their planned batch and include their business status.

Warnings cover missing planned batches, invalid planned/actual batches,
workshops that cannot be mapped to monitoring, and batch-sequence violations.
Each violation lists lower-sequence batches produced after its first
violating production date.

Endpoints (prefix /api/bp/monitoring):
    GET  /plans       Return monthly or yearly breakpoint monitoring
    POST /export      Export monitoring and warnings as a multi-sheet XLSX
    POST /auth/token  Generate a development JWT
    GET  /health      Service and database health
    GET  /            API documentation

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-23
Last Modified: 2026-12-24
License: MIT
Status: Development
"""
from calendar import monthrange
from datetime import date, datetime, timedelta
import os
from pathlib import Path
import re
import sys
import tempfile
from typing import Any, Dict, Iterable, List, Optional, Tuple
import uuid

from dotenv import load_dotenv
from flask import Blueprint, jsonify, request, send_file
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
import xlsxwriter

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
    PRODUCTION_PLAN_YEAR_PERIOD_ALIASES,
)
from dags.common.connector import check_connection
from database.database import (
    BreakpointData,
    LineData,
    PartToBreakpoint,
    PartToLine,
    ProductionPlanData,
    WorkshopData,
)
from database.views import BreakpointMonitoringView
from endpoints.auth import generate_token, jwt_required
from endpoints.base_modify_api import (
    FLASK_ENV,
    MOSCOW_TZ,
    create_modify_app,
    get_db_session,
    get_engine,
    limiter,
    rate_limit,
)

logger = get_logger(__name__)

API_NAME = 'Breakpoint Monitoring API'
API_VERSION = '1.1.0'
FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
FLASK_PORT = int(os.getenv('BP_MONITORING_API_PORT', '5014'))
FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'

bp_monitoring_bp = Blueprint(
    'bp_monitoring',
    __name__,
    url_prefix='/api/bp/monitoring',
)

MONITORING_SHEETS = tuple(
    f'{workshop}_out_{line_group.lower()}'
    for workshop in ('weld', 'paint', 'as')
    for line_group in ('A', 'B')
)

BP_WORKSHOP_GROUPS = {
    'as': {'as', 'comp', 'en', 'nb', 'tr', 'ch'},
    'weld': {'weld', 'stamp'},
    'paint': {'paint'},
}

BATCH_PATTERN = re.compile(r'^([A-Z]{3})(\d{4})$')
MISSING_BATCH_VALUES = {'', 'no data'}


def normalize_batch(value: Any) -> str:
    """Normalize a batch code for comparison and grouping."""
    if value is None:
        return ''
    return str(value).strip().upper()


def is_missing_batch(value: Any) -> bool:
    """Return whether a planned or actual batch value is absent."""
    return normalize_batch(value).casefold() in MISSING_BATCH_VALUES


def parse_batch(value: Any) -> Optional[Tuple[str, int]]:
    """Parse AAA0001 into its alphabetic prefix and numeric sequence."""
    match = BATCH_PATTERN.fullmatch(normalize_batch(value))
    if not match:
        return None
    return match.group(1), int(match.group(2))


def parse_month(value: Any) -> int:
    """Accept a month number or a Russian/English month name."""
    if isinstance(value, bool) or value is None:
        raise ValueError('Month is required.')
    normalized = str(value).strip().casefold()
    if normalized.isdigit() and 1 <= int(normalized) <= 12:
        return int(normalized)
    if normalized in PRODUCTION_PLAN_MONTH_ALIASES:
        return PRODUCTION_PLAN_MONTH_ALIASES[normalized]
    raise ValueError(
        'Month must be a number from 1 to 12 or a Russian/English month name.'
    )


def parse_year(value: Any) -> int:
    """Accept a four-digit year supported by Python and PostgreSQL."""
    if isinstance(value, bool) or value is None:
        raise ValueError('Year is required.')
    normalized = str(value).strip()
    if not normalized.isdigit() or len(normalized) != 4:
        raise ValueError('Year must be a four-digit integer.')
    year = int(normalized)
    if not 1 <= year <= 9999:
        raise ValueError('Year must be between 0001 and 9999.')
    return year


def parse_filters(month: Any, year: Any) -> Dict[str, Any]:
    """Validate monthly filters and calculate a half-open date interval."""
    month_number = parse_month(month)
    year_number = parse_year(year)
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
        'start': start,
        'end': end,
    }


def parse_year_filters(year: Any) -> Dict[str, Any]:
    """Build the previous-December plus requested-year interval."""
    year_number = parse_year(year)
    if year_number in {1, 9999}:
        raise ValueError(
            'A full-year view requires a previous December and a following year.'
        )
    return {
        'year': year_number,
        'start': date(year_number - 1, 12, 1),
        'end': date(year_number + 1, 1, 1),
    }


def resolve_filters(month: Any, year: Any) -> Dict[str, Any]:
    """Resolve either a monthly or a full-year request."""
    if (
        month is None
        or str(month).strip().casefold() in PRODUCTION_PLAN_YEAR_PERIOD_ALIASES
    ):
        return parse_year_filters(year)
    return parse_filters(month, year)


def period_metadata(filters: Dict[str, Any]) -> Dict[str, Any]:
    """Return JSON-safe metadata for a monthly or yearly period."""
    if 'month' not in filters:
        return {
            'year': filters['year'],
            'start_date': filters['start'].isoformat(),
            'end_date': (filters['end'] - timedelta(days=1)).isoformat(),
            'days_in_year': (
                date(filters['year'] + 1, 1, 1)
                - date(filters['year'], 1, 1)
            ).days,
        }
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


def sheet_key(row: Any) -> str:
    """Return one of the six stable frontend sheet keys."""
    return (
        f'{row.workshop_code.lower()}_out_{row.line_group.lower()}'
    )


def empty_sheets() -> Dict[str, Dict[str, Any]]:
    """Create all six sheets, including sheets without plan records."""
    return {
        name: {
            'sheet': name,
            'workshop_code': name.split('_')[0],
            'flow_direction': 'out',
            'line_group': name[-1].upper(),
            'total_records': 0,
            'rows': [],
        }
        for name in MONITORING_SHEETS
    }


class BreakpointMonitoringService:
    """Read monitoring rows and calculate breakpoint data-quality warnings."""

    def __init__(self, session: Any) -> None:
        self.session = session
        self._breakpoints: Optional[List[Dict[str, Any]]] = None
        self._workshops: Optional[Dict[str, set]] = None
        self._all_current_batches: Optional[set] = None

    def get_plan_days(self, filters: Dict[str, Any]) -> List[Any]:
        """Read current monitoring days whose plan_date is in the period."""
        statement = (
            select(BreakpointMonitoringView)
            .where(
                BreakpointMonitoringView.plan_date >= filters['start'],
                BreakpointMonitoringView.plan_date < filters['end'],
            )
            .order_by(
                BreakpointMonitoringView.plan_id,
                BreakpointMonitoringView.plan_date,
            )
        )
        return list(self.session.execute(statement).scalars().all())

    @staticmethod
    def serialize_plan(rows: List[Any]) -> Dict[str, Any]:
        """Serialize one plan row and retain every positive production day."""
        plan = rows[0]
        days = {}
        for row in sorted(rows, key=lambda item: item.plan_date):
            if row.planned_quantity <= 0:
                continue
            days[str(row.plan_date.day)] = {
                'planned_quantity': row.planned_quantity,
                'breakpoints': row.breakpoints or [],
            }
        return {
            'plan_id': plan.plan_id,
            'batch': plan.batch,
            'batch_date': plan.batch_date.isoformat(),
            'model': plan.bom_product_code,
            'model_code': plan.model_code,
            'engine': plan.engine_code,
            'transmission': plan.transmission,
            'configuration': plan.configuration,
            'quantity': plan.quantity,
            'comments': plan.comments,
            'days': days,
        }

    def group_plans(
        self,
        plan_days: Iterable[Any],
        start: date,
        end: date,
    ) -> Tuple[List[Dict[str, Any]], int]:
        """Group selected daily rows into plans and six monitoring sheets."""
        sheets = empty_sheets()
        plans: Dict[str, List[Any]] = {}
        for row in plan_days:
            if start <= row.plan_date < end:
                plans.setdefault(row.plan_id, []).append(row)

        for rows in plans.values():
            serialized = self.serialize_plan(rows)
            if serialized['days']:
                sheets[sheet_key(rows[0])]['rows'].append(serialized)

        for sheet in sheets.values():
            sheet['rows'].sort(key=lambda row: (
                row['batch'], row['model_code'] or '', row['plan_id']
            ))
            sheet['total_records'] = len(sheet['rows'])
        total_records = sum(sheet['total_records'] for sheet in sheets.values())
        return list(sheets.values()), total_records

    def get_breakpoints(self) -> List[Dict[str, Any]]:
        """Read breakpoint fields needed by all warning algorithms once."""
        if self._breakpoints is not None:
            return self._breakpoints
        statement = select(
            BreakpointData.breakpoint_id,
            BreakpointData.breakpoint_number,
            BreakpointData.breakpoint_status,
            BreakpointData.breakpoint_date_plan,
            BreakpointData.batch_plan,
            BreakpointData.batch_fact,
            BreakpointData.comments,
        ).order_by(BreakpointData.breakpoint_number)
        self._breakpoints = [
            dict(row)
            for row in self.session.execute(statement).mappings().all()
        ]
        return self._breakpoints

    def get_breakpoint_workshops(self) -> Dict[str, set]:
        """Resolve BP workshops from direct, new-part and old-part lines."""
        if self._workshops is not None:
            return self._workshops

        direct = (
            select(
                PartToBreakpoint.breakpoint_id,
                WorkshopData.workshop_code,
            )
            .join(LineData, LineData.line_id == PartToBreakpoint.line_id)
            .join(WorkshopData, WorkshopData.workshop_id == LineData.workshop_id)
        )
        new_parts = (
            select(
                PartToBreakpoint.breakpoint_id,
                WorkshopData.workshop_code,
            )
            .join(
                PartToLine,
                PartToLine.part_id == PartToBreakpoint.new_part_id,
            )
            .join(LineData, LineData.line_id == PartToLine.line_id)
            .join(WorkshopData, WorkshopData.workshop_id == LineData.workshop_id)
        )
        old_parts = (
            select(
                PartToBreakpoint.breakpoint_id,
                WorkshopData.workshop_code,
            )
            .join(
                PartToLine,
                PartToLine.part_id == PartToBreakpoint.old_part_id,
            )
            .join(LineData, LineData.line_id == PartToLine.line_id)
            .join(WorkshopData, WorkshopData.workshop_id == LineData.workshop_id)
        )

        result: Dict[str, set] = {}
        for statement in (direct, new_parts, old_parts):
            for breakpoint_id, workshop_code in self.session.execute(statement):
                result.setdefault(breakpoint_id, set()).add(workshop_code)
        self._workshops = result
        return result

    def monitoring_workshops(self, breakpoint_id: str) -> set:
        """Map source workshop codes to the three monitoring groups."""
        source_codes = self.get_breakpoint_workshops().get(breakpoint_id, set())
        return {
            monitoring_code
            for monitoring_code, source_group in BP_WORKSHOP_GROUPS.items()
            if source_codes.intersection(source_group)
        }

    def get_all_current_batches(self) -> set:
        """Return every batch in the six current out-flow plan scopes."""
        if self._all_current_batches is not None:
            return self._all_current_batches
        statement = (
            select(ProductionPlanData.batch)
            .join(
                WorkshopData,
                WorkshopData.workshop_id == ProductionPlanData.workshop_id,
            )
            .where(
                ProductionPlanData.is_current.is_(True),
                ProductionPlanData.flow_direction == 'out',
                ProductionPlanData.line_group.in_(('A', 'B')),
                WorkshopData.workshop_code.in_(('weld', 'paint', 'as')),
            )
            .distinct()
        )
        self._all_current_batches = {
            normalize_batch(value)
            for value in self.session.execute(statement).scalars()
            if not is_missing_batch(value)
        }
        return self._all_current_batches

    def without_batch(self) -> List[Dict[str, Any]]:
        """Return breakpoints whose planned batch is absent."""
        return [
            self.breakpoint_warning(bp)
            for bp in self.get_breakpoints()
            if is_missing_batch(bp['batch_plan'])
        ]

    def with_wrong_batch(self) -> List[Dict[str, Any]]:
        """Return invalid or unknown non-empty planned and actual batches."""
        valid_batches = self.get_all_current_batches()
        warnings = []
        for bp in self.get_breakpoints():
            for field in ('batch_plan', 'batch_fact'):
                value = bp[field]
                if is_missing_batch(value):
                    continue
                normalized = normalize_batch(value)
                if parse_batch(normalized) is None:
                    reason = 'invalid_format'
                elif normalized not in valid_batches:
                    reason = 'not_found_in_current_plan'
                else:
                    continue
                warning = self.breakpoint_warning(bp)
                warning.update({
                    'field': field,
                    'value': value,
                    'reason': reason,
                })
                warnings.append(warning)
        return warnings

    def without_workshop(self) -> List[Dict[str, Any]]:
        """Return breakpoints that cannot be assigned to a monitoring tab."""
        warnings = []
        for bp in self.get_breakpoints():
            source_codes = sorted(
                self.get_breakpoint_workshops().get(bp['breakpoint_id'], set())
            )
            if not self.monitoring_workshops(bp['breakpoint_id']):
                warning = self.breakpoint_warning(bp)
                warning['source_workshop_codes'] = source_codes
                warnings.append(warning)
        return warnings

    @staticmethod
    def breakpoint_warning(bp: Dict[str, Any]) -> Dict[str, Any]:
        """Serialize common breakpoint warning fields."""
        planned_date = bp['breakpoint_date_plan']
        return {
            'breakpoint_id': bp['breakpoint_id'],
            'breakpoint_number': bp['breakpoint_number'],
            'breakpoint_status': bp['breakpoint_status'],
            'breakpoint_date_plan': (
                planned_date.isoformat() if planned_date else None
            ),
            'batch_plan': bp['batch_plan'],
            'batch_fact': bp['batch_fact'],
            'comments': bp['comments'],
        }

    @staticmethod
    def batch_calendar(plan_days: Iterable[Any]) -> Dict[str, Dict[str, set]]:
        """Collect all positive production dates by sheet and batch."""
        calendar: Dict[str, Dict[str, set]] = {}
        for row in plan_days:
            if row.planned_quantity <= 0:
                continue
            calendar.setdefault(sheet_key(row), {}).setdefault(
                normalize_batch(row.batch), set()
            ).add(row.plan_date)
        return calendar

    @staticmethod
    def _candidate_sequence_violation(
        candidate_code: str,
        candidate_dates: List[date],
        planned_prefix: str,
        planned_sequence: int,
        planned_dates: List[date],
    ) -> Optional[Dict[str, Any]]:
        """Build one candidate violation when its dates precede planned dates."""
        parsed_candidate = parse_batch(candidate_code)
        if not parsed_candidate:
            return None

        candidate_prefix, candidate_sequence = parsed_candidate
        if (
            candidate_prefix != planned_prefix
            or candidate_sequence <= planned_sequence
        ):
            return None

        date_pairs = [
            {
                'planned_production_date': planned_date.isoformat(),
                'violating_production_date': candidate_date.isoformat(),
            }
            for planned_date in planned_dates
            for candidate_date in candidate_dates
            if candidate_date < planned_date
        ]
        if not date_pairs:
            return None

        return {
            'batch': candidate_code,
            'production_dates': [
                value.isoformat() for value in candidate_dates
            ],
            'date_pairs': date_pairs,
        }

    @staticmethod
    def _unproduced_batches(
        batches: Dict[str, set],
        planned_prefix: str,
        planned_sequence: int,
        violation_date: date,
    ) -> List[Dict[str, Any]]:
        """Find lower-sequence batches produced after the violation date."""
        unproduced = []
        for batch_code, production_dates in batches.items():
            parsed_batch = parse_batch(batch_code)
            if not parsed_batch:
                continue

            prefix, sequence = parsed_batch
            if (
                prefix != planned_prefix
                or sequence >= planned_sequence
            ):
                continue

            dates_after_violation = sorted(
                production_date
                for production_date in production_dates
                if production_date > violation_date
            )
            if dates_after_violation:
                unproduced.append({
                    'batch': batch_code,
                    'production_dates_after_violation': [
                        value.isoformat()
                        for value in dates_after_violation
                    ],
                })

        return sorted(unproduced, key=lambda item: item['batch'])

    @classmethod
    def _sheet_sequence_violations(
        cls,
        batches: Dict[str, set],
        planned_code: str,
        planned_prefix: str,
        planned_sequence: int,
    ) -> Tuple[List[date], List[Dict[str, Any]]]:
        """Find all later batches produced earlier within one sheet."""
        planned_dates = sorted(batches.get(planned_code, set()))
        if not planned_dates:
            return [], []

        violations = []
        for candidate_code, candidate_date_set in batches.items():
            candidate_violation = cls._candidate_sequence_violation(
                candidate_code=candidate_code,
                candidate_dates=sorted(candidate_date_set),
                planned_prefix=planned_prefix,
                planned_sequence=planned_sequence,
                planned_dates=planned_dates,
            )
            if candidate_violation:
                candidate_violation['unproduced_batches'] = (
                    cls._unproduced_batches(
                        batches=batches,
                        planned_prefix=planned_prefix,
                        planned_sequence=planned_sequence,
                        violation_date=min(candidate_date_set),
                    )
                )
                violations.append(candidate_violation)

        return planned_dates, sorted(
            violations, key=lambda item: item['batch']
        )

    def sequence_violations(
        self,
        plan_days: Iterable[Any],
    ) -> List[Dict[str, Any]]:
        """Compare every production date within each applicable sheet."""
        calendar = self.batch_calendar(plan_days)
        violations = []

        for bp in self.get_breakpoints():
            planned_code = normalize_batch(bp['batch_plan'])
            planned_prefix, planned_sequence = (
                parse_batch(planned_code) or (None, None)
            )
            if planned_prefix is None or planned_sequence is None:
                continue

            workshops = sorted(
                self.monitoring_workshops(bp['breakpoint_id'])
            )
            for workshop in workshops:
                for line_group in ('a', 'b'):
                    sheet = f'{workshop}_out_{line_group}'
                    planned_dates, found = self._sheet_sequence_violations(
                        batches=calendar.get(sheet, {}),
                        planned_code=planned_code,
                        planned_prefix=planned_prefix,
                        planned_sequence=planned_sequence,
                    )
                    if not found:
                        continue

                    warning = self.breakpoint_warning(bp)
                    warning.update({
                        'sheet': sheet,
                        'planned_batch': planned_code,
                        'planned_production_dates': [
                            value.isoformat() for value in planned_dates
                        ],
                        'violations': found,
                    })
                    violations.append(warning)

        return violations

    def warnings(self, plan_days: Iterable[Any]) -> Dict[str, Any]:
        """Build all four independently consumable warning collections."""
        return {
            'bp_without_batch': self.without_batch(),
            'bp_with_wrong_batch': self.with_wrong_batch(),
            'bp_without_workshop': self.without_workshop(),
            'bp_sequence_violation': self.sequence_violations(plan_days),
        }

    def build_response(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Build one monthly response."""
        plan_days = self.get_plan_days(filters)
        sheets, total_records = self.group_plans(
            plan_days, filters['start'], filters['end']
        )
        response = {
            'success': True,
            'found': total_records > 0,
            'period': period_metadata(filters),
            'version': 'current',
            'total_records': total_records,
            'sheets': sheets,
            'warnings': self.warnings(plan_days),
        }
        if not total_records:
            response['message'] = (
                'No production plans found for these filters.'
            )
        return response

    def build_year_response(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Build previous December plus twelve months from one plan query."""
        plan_days = self.get_plan_days(filters)
        months = []
        periods = [(12, filters['year'] - 1)]
        periods.extend((month, filters['year']) for month in range(1, 13))
        for month, year in periods:
            month_filters = parse_filters(month, year)
            sheets, total_records = self.group_plans(
                plan_days, month_filters['start'], month_filters['end']
            )
            months.append({
                'period': period_metadata(month_filters),
                'total_records': total_records,
                'sheets': sheets,
            })

        total_records = sum(month['total_records'] for month in months)
        response = {
            'success': True,
            'found': total_records > 0,
            'period': period_metadata(filters),
            'version': 'current',
            'total_records': total_records,
            'months': months,
            'warnings': self.warnings(plan_days),
        }
        if not total_records:
            response['message'] = (
                'No production plans found for this year.'
            )
        return response


def build_selected_response(
    service: BreakpointMonitoringService,
    filters: Dict[str, Any],
) -> Dict[str, Any]:
    """Build the representation corresponding to resolved filters."""
    if 'month' in filters:
        return service.build_response(filters)
    return service.build_year_response(filters)


def flatten_monitoring(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Flatten all selected months into one export table."""
    months = payload.get('months', [{
        'period': payload['period'],
        'sheets': payload.get('sheets', []),
    }])
    exported_rows = []
    for month in months:
        period = month['period']
        for sheet in month['sheets']:
            for plan in sheet['rows']:
                row = {
                    'Year': period['year'],
                    'Month': period['month_name'],
                    'Sheet': sheet['sheet'],
                    'Batch': plan['batch'],
                    'Batch Date': plan['batch_date'],
                    'Model': plan['model'],
                    'Model Code': plan['model_code'],
                    'Engine': plan['engine'],
                    'Transmission': plan['transmission'],
                    'Configuration': plan['configuration'],
                }
                for day in range(1, 32):
                    cell = plan['days'].get(str(day))
                    if not cell:
                        value = None
                    elif cell['breakpoints']:
                        value = '; '.join(
                            f"{bp['number']} [{bp['status']}]"
                            for bp in cell['breakpoints']
                        )
                    else:
                        value = '✓'
                    row[str(day)] = value
                exported_rows.append(row)
    return exported_rows


def flatten_wrong_batches(warnings: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Select and rename wrong-batch columns for Excel."""
    return [{
        'Breakpoint': item['breakpoint_number'],
        'Status': item['breakpoint_status'],
        'Field': item['field'],
        'Value': item['value'],
        'Reason': item['reason'],
        'Batch Plan': item['batch_plan'],
        'Batch Fact': item['batch_fact'],
        'Comments': item['comments'],
    } for item in warnings]


def flatten_without_workshop(
    warnings: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Flatten unresolved workshop codes for Excel."""
    return [{
        'Breakpoint': item['breakpoint_number'],
        'Status': item['breakpoint_status'],
        'Batch Plan': item['batch_plan'],
        'Batch Fact': item['batch_fact'],
        'Source Workshops': ', '.join(item['source_workshop_codes']),
        'Comments': item['comments'],
    } for item in warnings]


def format_unproduced_batches(batches: List[Dict[str, Any]]) -> str:
    """Format unproduced batches and their later dates for one Excel cell."""
    return '\n'.join(
        f"{item['batch']}: "
        f"{', '.join(item['production_dates_after_violation'])}"
        for item in batches
    )


def flatten_sequence_violations(
    warnings: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Return one export row per violating pair of production dates."""
    rows = []
    for item in warnings:
        for violation in item['violations']:
            for pair in violation['date_pairs']:
                rows.append({
                    'Sheet': item['sheet'],
                    'Breakpoint': item['breakpoint_number'],
                    'Status': item['breakpoint_status'],
                    'Planned Batch': item['planned_batch'],
                    'Planned Production Date': (
                        pair['planned_production_date']
                    ),
                    'Violating Batch': violation['batch'],
                    'Violating Production Date': (
                        pair['violating_production_date']
                    ),
                    'Unproduced batches': format_unproduced_batches(
                        violation.get('unproduced_batches', [])
                    ),
                })
    return rows


def write_excel_sheet(
    workbook: Any,
    name: str,
    rows: List[Dict[str, Any]],
    headers: Optional[List[str]] = None,
) -> None:
    """Write one flat worksheet with stable headers and readable widths."""
    worksheet = workbook.add_worksheet(name)
    if headers is None:
        headers = list(rows[0]) if rows else ['Message']
    header_format = workbook.add_format({
        'bold': True,
        'bg_color': '#D9EAF7',
        'border': 1,
    })
    wrap_format = workbook.add_format({
        'text_wrap': True,
        'valign': 'top',
    })
    for column, header in enumerate(headers):
        worksheet.write(0, column, header, header_format)
    for row_number, row in enumerate(rows, start=1):
        for column, header in enumerate(headers):
            cell_format = (
                wrap_format if header == 'Unproduced batches' else None
            )
            worksheet.write(
                row_number,
                column,
                row.get(header),
                cell_format,
            )
    worksheet.freeze_panes(1, 0)
    worksheet.autofilter(0, 0, max(len(rows), 1), len(headers) - 1)
    for column, header in enumerate(headers):
        width = min(max(len(str(header)) + 2, 12), 45)
        if header == 'Unproduced batches':
            width = 55
        worksheet.set_column(column, column, width)


def export_monitoring(payload: Dict[str, Any]) -> Dict[str, str]:
    """Create one multi-sheet XLSX for the selected period."""
    period = payload['period']
    suffix = (
        f"{period['year']}-{period['month']:02d}"
        if 'month' in period
        else str(period['year'])
    )
    timestamp = datetime.now(MOSCOW_TZ).strftime('%Y-%m-%d')
    filename = (
        f'{timestamp}_bp_monitoring_{suffix}_'
        f'{uuid.uuid4().hex[:8]}.xlsx'
    )
    export_dir = Path(tempfile.gettempdir()) / 'mft_exports'
    export_dir.mkdir(parents=True, exist_ok=True)
    file_path = export_dir / filename

    warnings = payload['warnings']
    workbook = xlsxwriter.Workbook(str(file_path))
    try:
        write_excel_sheet(
            workbook, 'bp_monitoring', flatten_monitoring(payload)
        )
        write_excel_sheet(
            workbook,
            'bp_without_batch',
            warnings['bp_without_batch'],
            [
                'breakpoint_number', 'breakpoint_status',
                'breakpoint_date_plan', 'batch_plan', 'batch_fact', 'comments',
            ],
        )
        write_excel_sheet(
            workbook,
            'bp_with_wrong_batch',
            flatten_wrong_batches(warnings['bp_with_wrong_batch']),
        )
        write_excel_sheet(
            workbook,
            'bp_sequence_violation',
            flatten_sequence_violations(
                warnings['bp_sequence_violation']
            ),
            [
                'Sheet', 'Breakpoint', 'Status', 'Planned Batch',
                'Planned Production Date', 'Violating Batch',
                'Violating Production Date', 'Unproduced batches',
            ],
        )
        write_excel_sheet(
            workbook,
            'bp_without_workshop',
            flatten_without_workshop(warnings['bp_without_workshop']),
        )
    finally:
        workbook.close()
    return {'file_path': str(file_path), 'filename': filename}


@bp_monitoring_bp.route('/plans', methods=['GET'])
@rate_limit()
@jwt_required
def display_breakpoint_monitoring():
    """Return monthly or yearly current-plan breakpoint monitoring."""
    try:
        filters = resolve_filters(
            request.args.get('month'), request.args.get('year')
        )
    except ValueError as exc:
        return jsonify({'success': False, 'error': str(exc)}), 400

    session = get_db_session()
    try:
        result = build_selected_response(
            BreakpointMonitoringService(session), filters
        )
        return jsonify(result), 200
    except SQLAlchemyError:
        session.rollback()
        logger.error('Breakpoint monitoring query failed', exc_info=True)
        return jsonify({
            'success': False,
            'error': 'Failed to read breakpoint monitoring.',
        }), 500
    finally:
        session.close()


@bp_monitoring_bp.route('/export', methods=['POST'])
@rate_limit()
@jwt_required
def export_breakpoint_monitoring():
    """Export the selected period and all warnings as one XLSX file."""
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify({
            'success': False,
            'error': 'A JSON object with year and optional month is required.',
        }), 400
    try:
        filters = resolve_filters(payload.get('month'), payload.get('year'))
    except ValueError as exc:
        return jsonify({'success': False, 'error': str(exc)}), 400

    session = get_db_session()
    try:
        result = build_selected_response(
            BreakpointMonitoringService(session), filters
        )
        if not result['found']:
            return jsonify({
                'success': False,
                'status': 'no_data',
                'error': 'No production plans found for export.',
            }), 404
        exported = export_monitoring(result)
        return send_file(
            exported['file_path'],
            as_attachment=True,
            download_name=exported['filename'],
            mimetype=(
                'application/vnd.openxmlformats-officedocument.'
                'spreadsheetml.sheet'
            ),
        )
    except SQLAlchemyError:
        session.rollback()
        logger.error('Breakpoint monitoring export query failed', exc_info=True)
        return jsonify({
            'success': False,
            'error': 'Failed to read breakpoint monitoring for export.',
        }), 500
    except (OSError, ValueError, TypeError):
        logger.error('Breakpoint monitoring XLSX export failed', exc_info=True)
        return jsonify({
            'success': False,
            'error': 'Failed to export breakpoint monitoring.',
        }), 500
    finally:
        session.close()


@bp_monitoring_bp.route('/auth/token', methods=['POST'])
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


@bp_monitoring_bp.route('/health', methods=['GET'])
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
        logger.error('Breakpoint monitoring health check failed', exc_info=True)
        return jsonify({
            'status': 'unhealthy',
            'service': API_NAME,
            'version': API_VERSION,
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'database': 'unhealthy',
            'dag_used': False,
        }), 503


@bp_monitoring_bp.route('/', methods=['GET'])
def api_documentation():
    """Return the public API contract."""
    return jsonify({
        'name': API_NAME,
        'version': API_VERSION,
        'description': (
            'Read-only current-plan breakpoint monitoring and diagnostics'
        ),
        'endpoints': {
            '/api/bp/monitoring/plans': {
                'methods': ['GET'],
                'auth': ['viewer', 'editor', 'admin'],
                'query': {
                    'month': '1..12 or month name; omit for a full year',
                    'year': 'Four-digit year (required)',
                },
            },
            '/api/bp/monitoring/export': {
                'methods': ['POST'],
                'auth': ['viewer', 'editor', 'admin'],
                'body': 'Same filters as /plans; returns multi-sheet XLSX',
            },
            '/api/bp/monitoring/health': {
                'methods': ['GET'],
                'auth': 'none',
            },
        },
        'version_filter': 'current only',
        'sheets': MONITORING_SHEETS,
    }), 200


flask_app = create_modify_app(bp_monitoring_bp, API_NAME)

if __name__ == '__main__':
    logger.info('Starting %s on %s:%d', API_NAME, FLASK_HOST, FLASK_PORT)
    flask_app.run(
        host=FLASK_HOST,
        port=FLASK_PORT,
        debug=FLASK_DEBUG,
        threaded=True,
    )
