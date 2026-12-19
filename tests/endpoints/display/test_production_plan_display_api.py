# pylint: disable=missing-function-docstring
# pylint: disable=protected-access
# pylint: disable=redefined-outer-name
# pylint: disable=too-few-public-methods
"""
Unit tests for ProductionPlanDisplayService and display filter parsing.

Uses simple view-shaped objects and a queued-result fake session. No PostgreSQL,
Flask request context, Airflow or external service is required.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from datetime import date
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import inspect

from config.columns_config import PRODUCTION_PLAN_MONTH_NAMES
from database.views import (
    VIEW_DEFINITIONS,
    VIEW_PRODUCTION_PLAN_DISPLAY_SQL,
    ProductionPlanDisplayView,
)
from endpoints.display.production_plan_display_api import (
    ProductionPlanDisplayService,
    parse_filters,
    parse_month,
    parse_version,
    parse_year,
    parse_year_filters,
)


class FakeResult:
    """Minimal scalars/all result chain."""

    def __init__(self, rows):
        self.rows = list(rows)
        self.unique_count = 0

    def unique(self):
        self.unique_count += 1
        return self

    def scalars(self):
        return self

    def all(self):
        return list(self.rows)


class FakeSession:
    """Serve one canned result and retain the generated SQL statement."""

    def __init__(self, rows=None):
        self.rows = list(rows or [])
        self.statement = None
        self.result = None

    def execute(self, statement):
        self.statement = statement
        self.result = FakeResult(self.rows)
        return self.result


def make_day(day, quantity, month=11, year=2026):
    return SimpleNamespace(
        plan_date=date(year, month, day), planned_quantity=quantity,
        actual_quantity=999,
    )


def make_plan(**overrides):
    values = {
        'plan_id': 'PLN_1',
        'plan_group_id': 'GROUP_1',
        'version_number': 2,
        'is_current': True,
        'batch': 'RAP2471',
        'batch_date': date(2026, 11, 3),
        'flow_direction': 'in',
        'line_group': 'A',
        'quantity': 94,
        'comments': 'paired batch',
        'workshop': SimpleNamespace(workshop_code='weld'),
        'model': SimpleNamespace(
            bom_product_code='a01g-r-bom', model_code='CC7150BA24C',
        ),
        'configuration': SimpleNamespace(configuration='comfort'),
        'engine': SimpleNamespace(engine_code='GW4B15L'),
        'transmission': SimpleNamespace(transmission='4x2'),
        'days': [make_day(2, 87), make_day(3, 7)],
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def as_view_rows(*plans):
    """Convert ORM-shaped fixtures into flat v_production_plan_display rows."""
    rows = []
    for plan in plans:
        for index, day in enumerate(plan.days, start=1):
            rows.append(SimpleNamespace(
                plan_day_id=f'PLD_{plan.plan_id}_{index}',
                plan_id=plan.plan_id,
                plan_group_id=plan.plan_group_id,
                version_number=plan.version_number,
                is_current=plan.is_current,
                batch=plan.batch,
                batch_date=plan.batch_date,
                workshop_code=(
                    plan.workshop.workshop_code if plan.workshop else None
                ),
                flow_direction=plan.flow_direction,
                line_group=plan.line_group,
                bom_product_code=(
                    plan.model.bom_product_code if plan.model else None
                ),
                model_code=plan.model.model_code if plan.model else None,
                configuration=(
                    plan.configuration.configuration
                    if plan.configuration else None
                ),
                engine_code=plan.engine.engine_code if plan.engine else None,
                transmission=(
                    plan.transmission.transmission
                    if plan.transmission else None
                ),
                quantity=plan.quantity,
                comments=plan.comments,
                plan_date=day.plan_date,
                planned_quantity=day.planned_quantity,
            ))
    return rows


def filters(version: Any = 'current'):
    return parse_filters('November', '2026', version)


# Filter parsing

@pytest.mark.parametrize('value,expected', [
    ('11', 11), (11, 11), ('November', 11), ('NOV', 11),
    ('Ноябрь', 11), ('ноября', 11), (' December ', 12), ('декабрь', 12),
])
def test_parse_month_accepts_numbers_and_names(value, expected):
    assert parse_month(value) == expected


@pytest.mark.parametrize('value', [None, True, 0, 13, '13', 'Noviembre', ''])
def test_parse_month_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        parse_month(value)


def test_parse_year_accepts_four_digit_string():
    assert parse_year('2026') == 2026


@pytest.mark.parametrize('value', [None, True, 26, '26', '202x', '10000'])
def test_parse_year_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        parse_year(value)


@pytest.mark.parametrize('value,expected', [
    ('current', 'current'), ('actual', 'current'),
    ('действующая', 'current'), ('Текущая', 'current'),
    ('1', 1), (12, 12), (' 3 ', 3),
])
def test_parse_version_accepts_current_and_positive_numbers(value, expected):
    assert parse_version(value) == expected


@pytest.mark.parametrize('value', [None, True, 0, -1, '0', '-2', 'v1', ''])
def test_parse_version_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        parse_version(value)


def test_parse_filters_builds_half_open_november_interval():
    result = filters()
    assert result['start'] == date(2026, 11, 1)
    assert result['end'] == date(2026, 12, 1)
    assert result['version'] == 'current'


def test_parse_filters_handles_december_and_leap_february():
    december = parse_filters('12', '2026', '1')
    february = parse_filters('2', '2028', 'current')
    assert december['end'] == date(2027, 1, 1)
    assert february['end'] == date(2028, 3, 1)


def test_parse_year_filters_allows_current_only():
    result = parse_year_filters('2026', 'действующая')
    assert result['start'] == date(2025, 12, 1)
    assert result['end'] == date(2027, 1, 1)
    assert result['version'] == 'current'
    with pytest.raises(ValueError, match='current version'):
        parse_year_filters('2026', 1)


# View definition, query and serialization

def test_production_plan_display_view_is_registered_with_natural_primary_key():
    assert VIEW_DEFINITIONS['v_production_plan_display'] == (
        VIEW_PRODUCTION_PLAN_DISPLAY_SQL
    )
    assert ProductionPlanDisplayView.__tablename__ == 'v_production_plan_display'
    mapper: Any = inspect(ProductionPlanDisplayView)
    assert [column.name for column in mapper.primary_key] == ['plan_day_id']


def test_production_plan_display_view_sql_joins_plan_and_reference_data():
    sql = VIEW_PRODUCTION_PLAN_DISPLAY_SQL
    for table_name in (
        'production_plan_day_data', 'production_plan_data', 'workshop_data',
        'model_data', 'configuration_data', 'engine_data', 'transmission_data',
    ):
        assert table_name in sql
    assert 'd.planned_quantity' in sql
    assert 'actual_quantity' not in sql


def test_get_plans_returns_daily_view_rows_without_unique():
    rows = as_view_rows(make_plan())
    session = FakeSession(rows)
    result = ProductionPlanDisplayService(session).get_plans(filters())
    assert result == rows
    assert session.result is not None
    assert session.result.unique_count == 0


def test_current_query_filters_current_flag_and_plan_dates():
    session = FakeSession()
    ProductionPlanDisplayService(session).get_plans(filters())
    sql = str(session.statement)
    assert 'v_production_plan_display.is_current IS true' in sql
    assert 'v_production_plan_display.plan_date >=' in sql
    assert 'v_production_plan_display.plan_date <' in sql


def test_historical_query_filters_requested_version_not_current_flag():
    session = FakeSession()
    ProductionPlanDisplayService(session).get_plans(filters(version=1))
    sql = str(session.statement)
    assert 'v_production_plan_display.version_number =' in sql
    assert session.statement is not None
    assert 'is_current' not in str(session.statement.whereclause)


def test_serialize_plan_returns_excel_business_fields_without_statistics():
    result = ProductionPlanDisplayService.serialize_plan(
        as_view_rows(make_plan()), date(2026, 11, 1), date(2026, 12, 1),
    )
    assert result['batch'] == 'RAP2471'
    assert result['model_code'] == 'CC7150BA24C'
    assert result['days'] == {'2': 87, '3': 7}
    assert result['total'] == 94
    assert 'actual_quantity' not in result
    assert not {'FACT (MES)', 'PLAN', 'CORRECTION', 'TOTAL'} & set(result)


def test_serialize_plan_excludes_days_outside_requested_month():
    plan = make_plan(days=[
        make_day(31, 10, month=10), make_day(1, 20), make_day(1, 30, month=12),
    ])
    result = ProductionPlanDisplayService.serialize_plan(
        as_view_rows(plan), date(2026, 11, 1), date(2026, 12, 1),
    )
    assert result['days'] == {'1': 20}
    assert result['total'] == 20


def test_serialize_plan_allows_missing_optional_relationships():
    plan = make_plan(
        workshop=None, model=None, configuration=None,
        engine=None, transmission=None, comments=None,
    )
    result = ProductionPlanDisplayService.serialize_plan(
        as_view_rows(plan), date(2026, 11, 1), date(2026, 12, 1),
    )
    assert result['model'] is None
    assert result['engine'] is None
    assert result['configuration'] is None


# Response grouping

def test_build_response_returns_twelve_sheets_and_groups_business_rows():
    current = make_plan()
    historical = make_plan(
        plan_id='PLN_OLD', version_number=1, is_current=False,
        flow_direction='out', line_group='B',
        workshop=SimpleNamespace(workshop_code='paint'),
    )
    result = ProductionPlanDisplayService(
        FakeSession(as_view_rows(historical, current))
    ).build_response(filters())
    assert result['success'] is True
    assert result['found'] is True
    assert result['total_records'] == 2
    assert len(result['sheets']) == 12
    by_name = {sheet['sheet']: sheet for sheet in result['sheets']}
    assert by_name['WELD_in_A']['rows'][0]['plan_id'] == 'PLN_1'
    assert by_name['PAINT_out_B']['rows'][0]['plan_id'] == 'PLN_OLD'
    assert by_name['AS_in_A']['rows'] == []
    assert result['period']['month_name_ru'] == 'Ноябрь'
    assert result['period']['days_in_month'] == 30
    assert result['period']['end_date'] == '2026-11-30'


def test_build_response_sorts_rows_deterministically():
    later = make_plan(plan_id='PLN_LATE', batch='ZZZ', batch_date=date(2026, 11, 4))
    earlier = make_plan(plan_id='PLN_EARLY', batch='AAA', batch_date=date(2026, 11, 1))
    result = ProductionPlanDisplayService(
        FakeSession(as_view_rows(later, earlier))
    ).build_response(filters())
    rows = result['sheets'][0]['rows']
    assert [row['plan_id'] for row in rows] == ['PLN_EARLY', 'PLN_LATE']


def test_build_response_empty_result_keeps_structure_and_returns_found_false():
    result = ProductionPlanDisplayService(FakeSession()).build_response(filters(9))
    assert result['success'] is True
    assert result['found'] is False
    assert result['version'] == 9
    assert result['total_records'] == 0
    assert len(result['sheets']) == 12
    assert all(sheet['rows'] == [] for sheet in result['sheets'])
    assert 'No production plans found' in result['message']


def test_response_does_not_contain_statistic_row_names():
    result = ProductionPlanDisplayService(
        FakeSession(as_view_rows(make_plan()))
    ).build_response(filters())
    assert result.get('statistics_included') is None
    for sheet in result['sheets']:
        assert set(sheet) == {
            'sheet', 'workshop_code', 'flow_direction', 'line_group',
            'total_records', 'rows',
        }
        for row in sheet['rows']:
            assert not {'FACT (MES)', 'PLAN', 'CORRECTION', 'TOTAL'} & set(row)


def test_year_response_splits_cross_month_plan_into_monthly_rows():
    plan = make_plan(days=[
        make_day(31, 10, month=10),
        make_day(1, 20, month=11),
        make_day(1, 30, month=12),
        make_day(1, 40, month=1, year=2027),
    ])
    result = ProductionPlanDisplayService(
        FakeSession(as_view_rows(plan))
    ).build_year_response(parse_year_filters('2026', 'current'))

    assert result['success'] is True
    assert result['found'] is True
    assert result['version'] == 'current'
    assert result['total_records'] == 3
    assert len(result['months']) == 13
    assert result['period']['days_in_year'] == 365
    october = result['months'][10]
    november = result['months'][11]
    december = result['months'][12]
    assert october['sheets'][0]['rows'][0]['days'] == {'31': 10}
    assert november['sheets'][0]['rows'][0]['days'] == {'1': 20}
    assert december['sheets'][0]['rows'][0]['days'] == {'1': 30}
    assert december['sheets'][0]['rows'][0]['total'] == 30
    assert all(month['total_records'] == 0 for month in result['months'][1:10])


def test_year_response_starts_with_previous_december_and_exports_actual_year():
    plan = make_plan(days=[
        make_day(15, 5, month=12, year=2025),
        make_day(10, 10, month=1, year=2026),
    ])
    service = ProductionPlanDisplayService(FakeSession(as_view_rows(plan)))
    result = service.build_year_response(parse_year_filters('2026', 'current'))

    assert result['total_records'] == 2
    assert result['period']['start_date'] == '2025-12-01'
    assert result['period']['end_date'] == '2026-12-31'
    assert result['months'][0]['period']['month_name'] == 'December'
    assert result['months'][0]['period']['year'] == 2025
    assert result['months'][0]['sheets'][0]['rows'][0]['total'] == 5
    assert result['months'][1]['period']['month_name'] == 'January'
    assert result['months'][1]['period']['year'] == 2026

    rows = service.flatten_for_export(result)
    assert [row['Year'] for row in rows] == [2025, 2026]
    assert [row['Month'] for row in rows] == ['December', 'January']
    assert [row['Total'] for row in rows] == [5, 10]


def test_year_response_uses_current_version_query():
    session = FakeSession()
    ProductionPlanDisplayService(session).build_year_response(
        parse_year_filters('2028', 'current')
    )
    assert session.statement is not None
    sql = str(session.statement.whereclause)
    assert 'v_production_plan_display.is_current IS true' in sql
    assert 'version_number' not in sql


def test_year_response_empty_year_keeps_thirteen_months_and_sheets():
    result = ProductionPlanDisplayService(
        FakeSession()
    ).build_year_response(parse_year_filters('2028', 'current'))
    assert result['found'] is False
    assert result['total_records'] == 0
    assert result['period']['days_in_year'] == 366
    assert len(result['months']) == 13
    assert result['months'][0]['period']['month_name_ru'] == 'Декабрь'
    assert result['months'][0]['period']['year'] == 2027
    assert result['months'][1]['period']['month_name_ru'] == 'Январь'
    assert result['months'][1]['period']['year'] == 2028
    assert all(len(month['sheets']) == 12 for month in result['months'])
    assert 'No production plans found for this year' in result['message']


def test_flatten_monthly_response_creates_excel_business_row():
    payload = ProductionPlanDisplayService(
        FakeSession(as_view_rows(make_plan()))
    ).build_response(filters())
    rows = ProductionPlanDisplayService.flatten_for_export(payload)
    assert len(rows) == 1
    row = rows[0]
    assert row['Year'] == 2026
    assert row['Month'] == 'November'
    assert row['Sheet'] == 'WELD_in_A'
    assert row['Batch'] == 'RAP2471'
    assert row['2'] == 87
    assert row['3'] == 7
    assert row['31'] is None
    assert row['Total'] == 94
    assert row['Is Current'] is True
    assert 'actual_quantity' not in row
    assert not {'FACT (MES)', 'PLAN', 'CORRECTION', 'TOTAL'} & set(row)


def test_flatten_year_response_preserves_month_for_cross_month_plan():
    plan = make_plan(days=[
        make_day(31, 10, month=10), make_day(1, 30, month=12),
    ])
    payload = ProductionPlanDisplayService(
        FakeSession(as_view_rows(plan))
    ).build_year_response(parse_year_filters('2026', 'current'))
    rows = ProductionPlanDisplayService.flatten_for_export(payload)
    assert len(rows) == 2
    assert [row['Month'] for row in rows] == ['October', 'December']
    assert [row['Total'] for row in rows] == [10, 30]
    assert all(row['Is Current'] is True for row in rows)


def test_flatten_empty_response_returns_no_rows():
    payload = ProductionPlanDisplayService(FakeSession()).build_response(filters())
    assert not ProductionPlanDisplayService.flatten_for_export(payload)


def test_month_names_cover_full_year():
    assert len(PRODUCTION_PLAN_MONTH_NAMES) == 12
    assert PRODUCTION_PLAN_MONTH_NAMES[10] == 'November'
