# pylint: disable=too-many-arguments
# pylint: disable=too-many-positional-arguments
# pylint: disable=too-many-locals
# pylint: disable=too-many-branches
# pylint: disable=too-many-statements
"""
Excel parser for the monthly Production Plan upload.

Reads one workbook with twelve workshop/flow/line-group sheets and returns
normalized detail rows together with cell-level errors and warnings. This
module deliberately has no Flask or database-session dependency: master-data
resolution, versioning and persistence belong to production_plan_upload_api.py.

Version: 1.0.0
Compatibility: Python 3.14.4+, openpyxl 3.1+
Maintainer: PLD Engineering Center
Created: 2026-12-18
Last Modified: 2026-12-18
License: MIT
Status: Development
"""
from datetime import date, datetime
import io
import re
import zipfile
from typing import Any, Dict, List, Optional, Tuple

import openpyxl
from openpyxl.utils.exceptions import InvalidFileException

from config.columns_config import (
    PRODUCTION_PLAN_BOM_PRODUCT_CODES,
    PRODUCTION_PLAN_CONFIGURATION_ALIASES,
    PRODUCTION_PLAN_EXPECTED_SHEETS,
    PRODUCTION_PLAN_FIRST_DATA_ROW,
    PRODUCTION_PLAN_FIRST_DAY_COLUMN,
    PRODUCTION_PLAN_FIXED_COLUMNS,
    PRODUCTION_PLAN_HEADER_ROW,
    PRODUCTION_PLAN_LAST_DAY_COLUMN,
    PRODUCTION_PLAN_MONTHS,
    PRODUCTION_PLAN_PERIOD_ROW,
    PRODUCTION_PLAN_TOTAL_COLUMN,
    PRODUCTION_PLAN_TOTAL_HEADER,
    PRODUCTION_PLAN_TRANSMISSION_ALIASES,
    PRODUCTION_PLAN_WORKSHOPS,
)
from database.database import CONFIGURATION_ENUM

_SHEET_NAME_RE = re.compile(
    r'^(WELD|PAINT|AS)_(in|out)_(A|B)$',
    re.IGNORECASE,
)
_MAX_SUGGESTIONS = 20


def clean_text(value: Any) -> str:
    """Return a trimmed string; empty cells become an empty string."""
    if value is None:
        return ''
    return str(value).strip()


def normalize_key(value: Any) -> str:
    """Normalize an alias key for case-insensitive matching."""
    return ' '.join(clean_text(value).split()).casefold()


def bounded_options(values: Any) -> List[str]:
    """Return a bounded, sorted list of user-facing allowed values."""
    return sorted(str(value) for value in values)[:_MAX_SUGGESTIONS]



def build_issue(
    code: str,
    message: str,
    sheet: Optional[str] = None,
    row: Optional[int] = None,
    column: Optional[str] = None,
    value: Any = None,
    suggestions: Optional[List[str]] = None,
    severity: str = 'error',
) -> Dict[str, Any]:
    """Build one structured validation error or warning."""
    result = {
        'severity': severity,
        'code': code,
        'sheet': sheet,
        'row': row,
        'column': column,
        'value': clean_text(value) if value is not None else None,
        'message': message,
    }
    if suggestions:
        result['suggestions'] = suggestions
    return result


def _nonnegative_int(value: Any) -> Optional[int]:
    """Convert an integral, non-negative Excel value to int or return None."""
    if isinstance(value, bool) or value is None or clean_text(value) == '':
        return None
    try:
        number = float(str(value).strip().replace(',', '.'))
    except (TypeError, ValueError):
        return None
    if number < 0 or not number.is_integer():
        return None
    return int(number)


def _parse_excel_date(value: Any) -> Optional[date]:
    """Parse a datetime/date or an ISO yyyy-mm-dd cell value."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(clean_text(value))
    except ValueError:
        return None


def _is_outdated(batch_date: date) -> bool:
    """Return True for years older than the previous calendar year."""
    return batch_date.year < date.today().year - 1


class ProductionPlanParser:  # pylint: disable=too-few-public-methods
    """Parse and validate workbook structure and scalar Excel values."""

    def __init__(self) -> None:
        self.rows: List[Dict[str, Any]] = []
        self.errors: List[Dict[str, Any]] = []
        self.warnings: List[Dict[str, Any]] = []
        self.periods: set = set()
        self._current_rows: Dict[str, List[Tuple[Any, ...]]] = {}

    def _error(self, item: Optional[Dict[str, Any]], **kwargs: Any) -> None:
        issue = build_issue(**kwargs)
        self.errors.append(issue)
        if item is not None:
            item['errors'].append(issue)

    def _warning(self, item: Dict[str, Any], **kwargs: Any) -> None:
        kwargs['severity'] = 'warning'
        issue = build_issue(**kwargs)
        self.warnings.append(issue)
        item['warnings'].append(issue)

    def parse(self, content: bytes) -> Dict[str, Any]:
        """Parse all expected sheets; never returns ORM objects."""
        try:
            workbook = openpyxl.load_workbook(
                io.BytesIO(content),
                read_only=True,
                data_only=True,
            )
        except (InvalidFileException, ValueError, zipfile.BadZipFile) as exc:
            raise ValueError('Invalid or corrupted .xlsx workbook') from exc

        try:
            expected = set(PRODUCTION_PLAN_EXPECTED_SHEETS)
            actual = set(workbook.sheetnames)
            for name in sorted(expected - actual):
                self._error(
                    None,
                    code='missing_sheet',
                    sheet=name,
                    message=f'Отсутствует обязательный лист {name}.',
                )
            for name in sorted(actual - expected):
                self._error(
                    None,
                    code='unexpected_sheet',
                    sheet=name,
                    message=f'Лист {name} не относится к шаблону плана.',
                    suggestions=bounded_options(expected),
                )
            for name in PRODUCTION_PLAN_EXPECTED_SHEETS:
                if name in workbook.sheetnames:
                    self._parse_sheet(workbook[name])
        finally:
            workbook.close()

        if len(self.periods) > 1:
            self._error(
                None,
                code='multiple_periods',
                message=(
                    'Файл должен содержать один месяц на всех листах: '
                    + ', '.join(
                        f'{year}-{month:02d}'
                        for year, month in sorted(self.periods)
                    )
                ),
            )
        period = next(iter(self.periods)) if len(self.periods) == 1 else None
        if not self.rows:
            self._error(
                None,
                code='empty_production_plan',
                message='В файле нет детальных строк производственного плана.',
            )
        return {
            'rows': self.rows,
            'errors': self.errors,
            'warnings': self.warnings,
            'period': period,
        }

    @staticmethod
    def _cell(rows: List[Tuple[Any, ...]], row: int, column: int) -> Any:
        """Return a 1-based cell from a materialized worksheet."""
        if row > len(rows) or column > len(rows[row - 1]):
            return None
        return rows[row - 1][column - 1]

    def _validate_headers(
        self,
        sheet_name: str,
        rows: List[Tuple[Any, ...]],
    ) -> None:
        for column, header in enumerate(PRODUCTION_PLAN_FIXED_COLUMNS, start=1):
            actual = clean_text(self._cell(rows, PRODUCTION_PLAN_HEADER_ROW, column))
            if actual != header:
                self._error(
                    None,
                    code='invalid_header',
                    sheet=sheet_name,
                    row=PRODUCTION_PLAN_HEADER_ROW,
                    column=header,
                    value=actual,
                    message=f'Ожидался заголовок {header!r}, получено {actual!r}.',
                )
        for offset in range(31):
            column = PRODUCTION_PLAN_FIRST_DAY_COLUMN + offset
            actual = _nonnegative_int(
                self._cell(rows, PRODUCTION_PLAN_HEADER_ROW, column)
            )
            if actual != offset + 1:
                self._error(
                    None,
                    code='invalid_day_header',
                    sheet=sheet_name,
                    row=PRODUCTION_PLAN_HEADER_ROW,
                    column=f'Excel column {column}',
                    value=actual,
                    message=f'Ожидался номер дня {offset + 1}.',
                )
        total = clean_text(self._cell(
            rows, PRODUCTION_PLAN_HEADER_ROW, PRODUCTION_PLAN_TOTAL_COLUMN
        ))
        if total != PRODUCTION_PLAN_TOTAL_HEADER:
            self._error(
                None,
                code='invalid_total_header',
                sheet=sheet_name,
                row=PRODUCTION_PLAN_HEADER_ROW,
                column=PRODUCTION_PLAN_TOTAL_HEADER,
                value=total,
                message='Последняя колонка должна называться Total.',
            )

    def _parse_period(
        self,
        sheet_name: str,
        rows: List[Tuple[Any, ...]],
    ) -> Optional[Tuple[int, int]]:
        raw = clean_text(self._cell(rows, PRODUCTION_PLAN_PERIOD_ROW, 1))
        parts = raw.split()
        period = None
        if len(parts) == 2 and parts[0].casefold() in PRODUCTION_PLAN_MONTHS:
            try:
                year = int(parts[1])
                month = PRODUCTION_PLAN_MONTHS[parts[0].casefold()]
                period = (year, month)
            except ValueError:
                pass
        if period is None:
            self._error(
                None,
                code='invalid_period',
                sheet=sheet_name,
                row=PRODUCTION_PLAN_PERIOD_ROW,
                column='A4',
                value=raw,
                message='Ожидается месяц и год, например November 2026.',
            )
        else:
            self.periods.add(period)
        return period

    def _parse_detail_row(
        self,
        item: Dict[str, Any],
        period: Optional[Tuple[int, int]],
    ) -> None:
        """Normalize fixed values and validate required fields."""
        sheet = item['sheet']
        row_number = item['row']
        source = item['source']

        def error(code: str, column: str, value: Any, message: str,
                  suggestions: Optional[List[str]] = None) -> None:
            self._error(
                item,
                code=code,
                sheet=sheet,
                row=row_number,
                column=column,
                value=value,
                message=message,
                suggestions=suggestions,
            )

        required = (
            ('Batch', 'batch'),
            ('Date', 'batch_date'),
            ('Model', 'model_alias'),
            ('Model Code', 'model_code'),
            ('Engine', 'engine_code'),
            ('Transmission', 'transmission'),
            ('Configuration', 'configuration_raw'),
            ('Quantity', 'quantity'),
        )
        for header, key in required:
            if clean_text(source[key]) == '':
                error('required_value', header, source[key],
                      f'Пустая обязательная колонка {header}.')

        batch_date = _parse_excel_date(source['batch_date'])
        if clean_text(source['batch_date']) and batch_date is None:
            error('invalid_date', 'Date', source['batch_date'],
                  'Дата должна иметь формат YYYY-MM-DD или быть датой Excel.')
        elif batch_date is not None and _is_outdated(batch_date):
            current_year = date.today().year
            self._warning(
                item,
                code='outdated_batch_date',
                sheet=sheet,
                row=row_number,
                column='Date',
                value=batch_date,
                message=(
                    f'Год даты партии {batch_date.year} меньше '
                    f'{current_year - 1}. Исправьте Excel или подтвердите '
                    'сохранение исходного значения.'
                ),
            )

        model_alias = clean_text(source['model_alias']).upper()
        if model_alias and model_alias not in PRODUCTION_PLAN_BOM_PRODUCT_CODES:
            error('invalid_model_alias', 'Model', source['model_alias'],
                  'Неизвестное сокращение BOM Product.',
                  bounded_options(PRODUCTION_PLAN_BOM_PRODUCT_CODES))

        configuration_key = normalize_key(source['configuration_raw'])
        configuration = PRODUCTION_PLAN_CONFIGURATION_ALIASES.get(
            configuration_key
        )
        if configuration_key and configuration is None:
            error(
                'invalid_configuration',
                'Configuration',
                source['configuration_raw'],
                'Неизвестная конфигурация. В БД сохраняются только ENUM.',
                list(CONFIGURATION_ENUM.enums),
            )

        transmission_key = normalize_key(source['transmission'])
        transmission = PRODUCTION_PLAN_TRANSMISSION_ALIASES.get(
            transmission_key
        )
        if transmission_key and transmission is None:
            error(
                'invalid_transmission',
                'Transmission',
                source['transmission'],
                'Неизвестное обозначение трансмиссии.',
                bounded_options(set(PRODUCTION_PLAN_TRANSMISSION_ALIASES.values())),
            )

        quantity = _nonnegative_int(source['quantity'])
        if clean_text(source['quantity']) and quantity is None:
            error('invalid_quantity', 'Quantity', source['quantity'],
                  'Quantity должно быть целым числом не меньше нуля.')

        item['normalized'] = {
            'batch': clean_text(source['batch']).upper(),
            'batch_date': batch_date,
            'model_alias': model_alias,
            'model_code': clean_text(source['model_code']).upper(),
            'engine_code': clean_text(source['engine_code']).upper(),
            'transmission': transmission,
            'configuration': configuration,
            'quantity': quantity,
            'comments': clean_text(source['comments']) or None,
        }
        self._parse_days(item, period, error)

    def _parse_days(self, item: Dict[str, Any], period: Optional[Tuple[int, int]],
                    error: Any) -> None:
        """Create daily rows and reconcile the Excel Total formula value."""
        if period is None:
            return
        year, month = period
        raw_days = {}
        for column in range(
            PRODUCTION_PLAN_FIRST_DAY_COLUMN,
            PRODUCTION_PLAN_LAST_DAY_COLUMN + 1,
        ):
            day_number = column - PRODUCTION_PLAN_FIRST_DAY_COLUMN + 1
            # Day values are not part of the fixed source mapping.
            raw = self._cell(
                self._current_rows[item['sheet']], item['row'], column
            )
            if not clean_text(raw):
                continue
            raw_days[day_number] = raw
            quantity = _nonnegative_int(raw)
            if quantity is None:
                error('invalid_day_quantity', str(day_number), raw,
                      'Дневное количество должно быть целым и неотрицательным.')
                continue
            try:
                plan_date = date(year, month, day_number)
            except ValueError:
                error('invalid_month_day', str(day_number), raw,
                      f'В месяце {year}-{month:02d} нет дня {day_number}.')
                continue
            item['days'].append({
                'plan_date': plan_date,
                'planned_quantity': quantity,
            })
        item['source']['days'] = raw_days
        if not item['days']:
            error('empty_daily_plan', '1..31', None,
                  'В строке нет ни одного корректного дневного значения.')

        total_raw = self._cell(
            self._current_rows[item['sheet']],
            item['row'],
            PRODUCTION_PLAN_TOTAL_COLUMN,
        )
        item['source']['Total'] = total_raw
        total = _nonnegative_int(total_raw)
        expected_total = sum(day['planned_quantity'] for day in item['days'])
        item['computed_total'] = expected_total
        if clean_text(total_raw) and total is None:
            error('invalid_total', 'Total', total_raw,
                  'Total должен быть целым неотрицательным числом.')
        elif total is not None and total != expected_total:
            error(
                'total_mismatch',
                'Total',
                total_raw,
                f'Total не равен сумме дней: {expected_total}.',
                [str(expected_total)],
            )

    def _parse_sheet(self, worksheet: Any) -> None:
        """Parse one workshop/flow/line-group worksheet."""
        sheet_name = worksheet.title
        match = _SHEET_NAME_RE.fullmatch(sheet_name)
        if match is None:
            return
        workshop_alias, flow_direction, line_group = match.groups()
        workshop_code, workshop_name = PRODUCTION_PLAN_WORKSHOPS[
            workshop_alias.upper()
        ]
        rows = list(worksheet.iter_rows(values_only=True))
        self._current_rows[sheet_name] = rows
        self._validate_headers(sheet_name, rows)
        period = self._parse_period(sheet_name, rows)

        for row_number in range(PRODUCTION_PLAN_FIRST_DATA_ROW, len(rows) + 1):
            values = rows[row_number - 1]
            if not any(clean_text(value) for value in values):
                continue
            source = {
                key: self._cell(rows, row_number, column)
                for column, key in zip(
                    range(1, len(PRODUCTION_PLAN_FIXED_COLUMNS) + 1),
                    PRODUCTION_PLAN_FIXED_COLUMNS.values(),
                )
            }
            item: Dict[str, Any] = {
                'sheet': sheet_name,
                'row': row_number,
                'source': source,
                'errors': [],
                'warnings': [],
                'workshop_code': workshop_code,
                'workshop_name': workshop_name,
                'flow_direction': flow_direction.lower(),
                'line_group': line_group.upper(),
                'days': [],
            }
            self.rows.append(item)
            self._parse_detail_row(item, period)
