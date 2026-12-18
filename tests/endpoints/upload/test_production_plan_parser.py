# pylint: disable=missing-function-docstring
# pylint: disable=too-many-arguments
# pylint: disable=too-many-positional-arguments
"""
Unit tests for endpoints.upload.production_plan_parser.

Builds real XLSX workbooks in memory. No database, Flask application or
project fixture files are required.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest, openpyxl 3.1+
Maintainer: PLD Engineering Center
Created: 2026-12-18
Last Modified: 2026-12-18
License: MIT
Status: Development
"""
from datetime import date
import io

import openpyxl
import pytest

from config.columns_config import (
    PRODUCTION_PLAN_EXPECTED_SHEETS,
    PRODUCTION_PLAN_FIXED_COLUMNS,
)
from endpoints.upload.production_plan_parser import ProductionPlanParser


def _save_workbook(workbook):
    stream = io.BytesIO()
    workbook.save(stream)
    return stream.getvalue()


def _default_detail_row():
    return {
        'Batch': 'RAP2471',
        'Date': date(date.today().year, 11, 1),
        'Model': 'A01',
        'Model Code': 'CC7150BA24C',
        'Engine': 'GW4B15L',
        'Transmission': '4x2',
        'Configuration': 'comfort',
        'Quantity': 120,
        'Comment': 'test batch',
        'days': {2: 87, 3: 7, 4: 1},
        'Total': 95,
    }


def _build_workbook(period='November {year}'):
    workbook = openpyxl.Workbook()
    active_sheet = workbook.active
    assert active_sheet is not None
    workbook.remove(active_sheet)
    detail = _default_detail_row()
    resolved_period = period.format(year=date.today().year)

    for sheet_name in PRODUCTION_PLAN_EXPECTED_SHEETS:
        sheet = workbook.create_sheet(sheet_name)
        for column, header in enumerate(PRODUCTION_PLAN_FIXED_COLUMNS, start=1):
            sheet.cell(3, column, header)
        for day in range(1, 32):
            sheet.cell(3, day + 9, day)
        sheet.cell(3, 41, 'Total')
        sheet.cell(4, 1, resolved_period)
        for row, label in enumerate(
            ('FACT (MES)', 'PLAN', 'CORRECTION', 'TOTAL'), start=5
        ):
            sheet.cell(row, 1, label)
            sheet.cell(row, 10, 999999)
        for column, header in enumerate(PRODUCTION_PLAN_FIXED_COLUMNS, start=1):
            sheet.cell(9, column, detail[header])
        for day, quantity in detail['days'].items():
            sheet.cell(9, day + 9, quantity)
        sheet.cell(9, 41, detail['Total'])
    return _save_workbook(workbook)


def _edit_workbook(content):
    return openpyxl.load_workbook(io.BytesIO(content))


def _codes(issues):
    return {issue['code'] for issue in issues}


def test_valid_workbook_parses_all_twelve_sheets():
    result = ProductionPlanParser().parse(_build_workbook())

    assert not result['errors']
    assert not result['warnings']
    assert result['period'] == (date.today().year, 11)
    assert len(result['rows']) == 12
    first = result['rows'][0]
    assert first['sheet'] == 'WELD_in_A'
    assert first['workshop_code'] == 'weld'
    assert first['workshop_name'] == 'welding'
    assert first['flow_direction'] == 'in'
    assert first['line_group'] == 'A'
    assert first['computed_total'] == 95
    assert len(first['days']) == 3
    assert first['days'][0] == {
        'plan_date': date(date.today().year, 11, 2),
        'planned_quantity': 87,
    }


def test_summary_rows_and_blank_detail_rows_are_ignored():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    sheet = workbook['WELD_in_A']
    sheet.delete_rows(9)
    sheet.cell(12, 1, None)

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert len(result['rows']) == 11
    assert all(item['row'] == 9 for item in result['rows'])
    assert not any(item['source']['batch'] == 'TOTAL' for item in result['rows'])


def test_bilingual_aliases_are_normalized():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    sheet = workbook['WELD_in_A']
    sheet['F9'] = '6mt两驱'
    sheet['G9'] = 'elite中配'

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    normalized = result['rows'][0]['normalized']
    assert normalized['transmission'] == '6MT'
    assert normalized['configuration'] == 'elite'


def test_missing_and_unexpected_sheets_are_reported():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    workbook.remove(workbook['WELD_in_A'])
    workbook.create_sheet('component_in_A')

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert 'missing_sheet' in _codes(result['errors'])
    assert 'unexpected_sheet' in _codes(result['errors'])


def test_invalid_headers_and_period_are_reported():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    sheet = workbook['WELD_in_A']
    sheet['A3'] = 'Wrong'
    sheet['J3'] = 32
    sheet['AO3'] = 'Sum'
    sheet['A4'] = 'not-a-period'

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert {
        'invalid_header',
        'invalid_day_header',
        'invalid_total_header',
        'invalid_period',
    } <= _codes(result['errors'])


def test_multiple_periods_are_rejected():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    workbook['WELD_in_A']['A4'] = 'December 2026'

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert 'multiple_periods' in _codes(result['errors'])
    assert result['period'] is None


def test_empty_detail_section_is_rejected():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    for sheet in workbook.worksheets:
        sheet.delete_rows(9)

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert not result['rows']
    assert 'empty_production_plan' in _codes(result['errors'])


def test_all_required_fixed_columns_are_validated():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    sheet = workbook['WELD_in_A']
    for column in range(1, 10):
        sheet.cell(9, column).value = None

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    required = [
        issue for issue in result['errors']
        if issue['code'] == 'required_value' and issue['sheet'] == 'WELD_in_A'
    ]
    assert len(required) == 8
    assert {issue['column'] for issue in required} == {
        'Batch', 'Date', 'Model', 'Model Code', 'Engine',
        'Transmission', 'Configuration', 'Quantity',
    }


@pytest.mark.parametrize(
    ('cell', 'value', 'expected_code'),
    [
        ('B9', 'bad-date', 'invalid_date'),
        ('C9', 'UNKNOWN', 'invalid_model_alias'),
        ('F9', 'UNKNOWN', 'invalid_transmission'),
        ('G9', 'UNKNOWN', 'invalid_configuration'),
        ('H9', -1, 'invalid_quantity'),
        ('H9', 1.5, 'invalid_quantity'),
    ],
)
def test_invalid_scalar_values(cell, value, expected_code):
    content = _build_workbook()
    workbook = _edit_workbook(content)
    workbook['WELD_in_A'][cell] = value

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert expected_code in _codes(result['errors'])


def test_invalid_day_quantity_and_month_day_are_reported():
    content = _build_workbook(period='February {year}')
    workbook = _edit_workbook(content)
    sheet = workbook['WELD_in_A']
    sheet['J9'] = 'bad'
    sheet.cell(9, 39, 5)  # Day 30 does not exist in February.

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert 'invalid_day_quantity' in _codes(result['errors'])
    assert 'invalid_month_day' in _codes(result['errors'])


def test_empty_daily_plan_is_rejected():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    sheet = workbook['WELD_in_A']
    for column in range(10, 41):
        sheet.cell(9, column).value = None
    sheet['AO9'] = 0

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert 'empty_daily_plan' in _codes(result['errors'])


def test_total_mismatch_is_rejected_with_expected_value():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    workbook['WELD_in_A']['AO9'] = 999

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    issue = next(
        issue for issue in result['errors']
        if issue['code'] == 'total_mismatch'
    )
    assert issue['sheet'] == 'WELD_in_A'
    assert issue['row'] == 9
    assert issue['suggestions'] == ['95']


def test_formula_total_without_cached_value_uses_computed_days():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    workbook['WELD_in_A']['AO9'] = '=SUM(J9:AN9)'

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert not result['errors']
    assert result['rows'][0]['computed_total'] == 95


def test_outdated_batch_date_is_warning_not_error():
    content = _build_workbook()
    workbook = _edit_workbook(content)
    workbook['WELD_in_A']['B9'] = date(date.today().year - 2, 1, 1)

    result = ProductionPlanParser().parse(_save_workbook(workbook))

    assert not result['errors']
    assert len(result['warnings']) == 1
    assert result['warnings'][0]['code'] == 'outdated_batch_date'
    assert result['warnings'][0]['severity'] == 'warning'


def test_invalid_xlsx_raises_value_error():
    with pytest.raises(ValueError, match='Invalid or corrupted'):
        ProductionPlanParser().parse(b'not-an-xlsx')
