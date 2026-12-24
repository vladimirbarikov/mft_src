# pylint: disable=too-many-public-methods
"""
Unit tests for Breakpoint Monitoring API service and XLSX export.

Uses ORM-shaped lightweight objects and mocked database access. No PostgreSQL,
Docker, Flask request context or external service is required.

Version: 1.1.0
Compatibility: Python 3.14.4+, pytest 9.0+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-24
Last Modified: 2026-12-24
License: MIT
Status: Development
"""
from datetime import date, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

from openpyxl import load_workbook
import pytest

from endpoints.display import bp_monitoring_api as api


def make_plan_row(**overrides: Any) -> Any:
    """Return one monitoring-view-shaped daily plan row."""
    values = {
        'plan_day_id': 'PLD_1',
        'plan_id': 'PLN_1',
        'plan_group_id': 'GROUP_1',
        'version_number': 1,
        'is_current': True,
        'batch': 'RKY2001',
        'batch_date': date(2026, 10, 29),
        'workshop_code': 'weld',
        'flow_direction': 'out',
        'line_group': 'A',
        'bom_product_code': 'b06-r-bom',
        'model_code': 'CC6450BZ20G',
        'configuration': 'premium',
        'engine_code': 'GW4B15L',
        'transmission': '4x4',
        'quantity': 60,
        'comments': None,
        'plan_date': date(2026, 11, 3),
        'planned_quantity': 59,
        'breakpoints': [],
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def make_breakpoint(**overrides: Any) -> dict[str, Any]:
    """Return one breakpoint record with neutral warning defaults."""
    values = {
        'breakpoint_id': 'BPT_1',
        'breakpoint_number': 'BP26000001',
        'breakpoint_status': 'approved',
        'breakpoint_date_plan': datetime(2026, 11, 1, 12, 0),
        'batch_plan': 'RKY2001',
        'batch_fact': None,
        'comments': 'Test breakpoint',
    }
    values.update(overrides)
    return values


@pytest.fixture
def service() -> api.BreakpointMonitoringService:
    """Return a service whose session is never used by pure-logic tests."""
    return api.BreakpointMonitoringService(Mock())


class TestBatchHelpers:
    """Tests for normalization, missing values and strict batch parsing."""

    @pytest.mark.parametrize(
        ('value', 'expected'),
        [
            (' rky2001 ', 'RKY2001'),
            ('RKY2001', 'RKY2001'),
            (None, ''),
            (123, '123'),
        ],
    )
    def test_normalize_batch(self, value: Any, expected: str):
        assert api.normalize_batch(value) == expected

    @pytest.mark.parametrize('value', [None, '', '  ', 'no data', 'NO DATA'])
    def test_missing_batch_values(self, value: Any):
        assert api.is_missing_batch(value) is True

    @pytest.mark.parametrize('value', ['RKY2001', 'RKY0000', 0])
    def test_present_batch_values(self, value: Any):
        assert api.is_missing_batch(value) is False

    def test_parse_valid_batch(self):
        assert api.parse_batch(' rky2001 ') == ('RKY', 2001)

    @pytest.mark.parametrize(
        'value',
        [None, '', 'RKY201', 'RKY20011', 'RK2001', 'RKY20A1', 'no data'],
    )
    def test_parse_invalid_batch(self, value: Any):
        assert api.parse_batch(value) is None


class TestFilters:
    """Tests for monthly and thirteen-month period resolution."""

    @pytest.mark.parametrize(
        ('value', 'expected'),
        [(3, 3), ('03', 3), ('March', 3), ('март', 3)],
    )
    def test_parse_month(self, value: Any, expected: int):
        assert api.parse_month(value) == expected

    @pytest.mark.parametrize('value', [None, True, 0, 13, 'unknown'])
    def test_parse_month_rejects_invalid_values(self, value: Any):
        with pytest.raises(ValueError):
            api.parse_month(value)

    def test_parse_year(self):
        assert api.parse_year('2026') == 2026

    @pytest.mark.parametrize('value', [None, True, '26', 'year', '10000'])
    def test_parse_year_rejects_invalid_values(self, value: Any):
        with pytest.raises(ValueError):
            api.parse_year(value)

    def test_monthly_interval(self):
        filters = api.resolve_filters('11', '2026')

        assert filters['start'] == date(2026, 11, 1)
        assert filters['end'] == date(2026, 12, 1)
        assert filters['month'] == 11

    def test_december_interval(self):
        filters = api.parse_filters(12, 2026)

        assert filters['end'] == date(2027, 1, 1)

    @pytest.mark.parametrize('month', [None, 'all', 'year', 'год'])
    def test_yearly_interval(self, month: Any):
        filters = api.resolve_filters(month, '2026')

        assert filters['start'] == date(2025, 12, 1)
        assert filters['end'] == date(2027, 1, 1)
        assert 'month' not in filters

    def test_period_metadata(self):
        monthly = api.period_metadata(api.parse_filters(11, 2026))
        yearly = api.period_metadata(api.parse_year_filters(2024))

        assert monthly['days_in_month'] == 30
        assert monthly['month_name_ru'] == 'Ноябрь'
        assert yearly['days_in_year'] == 366
        assert yearly['start_date'] == '2023-12-01'


class TestPlanSerialization:
    """Tests for six sheets and preservation of every production day."""

    def test_empty_sheets_have_stable_order(self):
        sheets = api.empty_sheets()

        assert list(sheets) == list(api.MONITORING_SHEETS)
        assert all(sheet['rows'] == [] for sheet in sheets.values())

    def test_serialize_plan_keeps_all_positive_days_and_statuses(self):
        rows = [
            make_plan_row(
                breakpoints=[
                    {'number': 'BP26000001', 'status': 'approved'},
                    {'number': 'BP26000002', 'status': 'closed'},
                ],
            ),
            make_plan_row(
                plan_day_id='PLD_2',
                plan_date=date(2026, 11, 4),
                planned_quantity=1,
                breakpoints=[
                    {'number': 'BP26000001', 'status': 'approved'},
                ],
            ),
            make_plan_row(
                plan_day_id='PLD_3',
                plan_date=date(2026, 11, 5),
                planned_quantity=0,
            ),
        ]

        result = api.BreakpointMonitoringService.serialize_plan(rows)

        assert list(result['days']) == ['3', '4']
        assert result['days']['3']['planned_quantity'] == 59
        assert result['days']['3']['breakpoints'][1]['status'] == 'closed'
        assert result['days']['4']['planned_quantity'] == 1

    def test_group_plans_retains_production_without_bp(self, service):
        sheets, total = service.group_plans(
            [make_plan_row()], date(2026, 11, 1), date(2026, 12, 1)
        )

        weld = next(item for item in sheets if item['sheet'] == 'weld_out_a')
        assert total == 1
        assert weld['rows'][0]['days']['3']['breakpoints'] == []
        assert sum(item['total_records'] for item in sheets) == 1

    def test_group_plans_excludes_other_periods_and_zero_days(self, service):
        rows = [
            make_plan_row(plan_date=date(2026, 10, 31)),
            make_plan_row(planned_quantity=0),
        ]

        _, total = service.group_plans(
            rows, date(2026, 11, 1), date(2026, 12, 1)
        )

        assert total == 0

    def test_get_plan_days_uses_scalars(self, service):
        rows = [make_plan_row()]
        session = service.session
        session.execute.return_value.scalars.return_value.all.return_value = rows

        result = service.get_plan_days(api.parse_filters(11, 2026))

        assert result == rows
        session.execute.assert_called_once()


class TestBreakpointWarnings:
    """Tests for missing/invalid batches and unresolved workshops."""

    def test_without_batch(self, service, monkeypatch):
        breakpoints = [
            make_breakpoint(batch_plan=None),
            make_breakpoint(
                breakpoint_id='BPT_2',
                breakpoint_number='BP26000002',
                batch_plan='no data',
            ),
            make_breakpoint(
                breakpoint_id='BPT_3',
                breakpoint_number='BP26000003',
                batch_plan='RKY2001',
            ),
        ]
        monkeypatch.setattr(service, 'get_breakpoints', lambda: breakpoints)

        result = service.without_batch()

        assert [item['breakpoint_id'] for item in result] == ['BPT_1', 'BPT_2']
        assert result[0]['breakpoint_date_plan'] == '2026-11-01T12:00:00'

    def test_wrong_batch_covers_plan_and_fact(self, service, monkeypatch):
        breakpoints = [
            make_breakpoint(batch_plan='RKY201', batch_fact='RKY2999'),
            make_breakpoint(
                breakpoint_id='BPT_2',
                breakpoint_number='BP26000002',
                batch_plan='RKY2001',
                batch_fact='RKY2002',
            ),
            make_breakpoint(
                breakpoint_id='BPT_3',
                breakpoint_number='BP26000003',
                batch_plan='RKY2001',
                batch_fact='RKY2001',
            ),
        ]
        monkeypatch.setattr(service, 'get_breakpoints', lambda: breakpoints)
        monkeypatch.setattr(
            service, 'get_all_current_batches', lambda: {'RKY2001', 'RKY2002'}
        )

        result = service.with_wrong_batch()

        assert len(result) == 2
        assert result[0]['field'] == 'batch_plan'
        assert result[0]['reason'] == 'invalid_format'
        assert result[1]['field'] == 'batch_fact'
        assert result[1]['reason'] == 'not_found_in_current_plan'

    def test_workshop_mapping_includes_en_and_stamp(self, service, monkeypatch):
        monkeypatch.setattr(service, 'get_breakpoint_workshops', lambda: {
            'BPT_AS': {'comp', 'en'},
            'BPT_WELD': {'stamp'},
            'BPT_PAINT': {'paint'},
            'BPT_UNKNOWN': {'no data'},
        })

        assert service.monitoring_workshops('BPT_AS') == {'as'}
        assert service.monitoring_workshops('BPT_WELD') == {'weld'}
        assert service.monitoring_workshops('BPT_PAINT') == {'paint'}
        assert service.monitoring_workshops('BPT_UNKNOWN') == set()

    def test_without_workshop_preserves_source_codes(self, service, monkeypatch):
        bp = make_breakpoint()
        monkeypatch.setattr(service, 'get_breakpoints', lambda: [bp])
        monkeypatch.setattr(
            service, 'get_breakpoint_workshops', lambda: {'BPT_1': {'no data'}}
        )

        result = service.without_workshop()

        assert len(result) == 1
        assert result[0]['source_workshop_codes'] == ['no data']


class TestSequenceViolations:
    """Tests for prefix/sequence comparisons and every production date."""

    def test_batch_calendar_uses_positive_dates_only(self, service):
        rows = [
            make_plan_row(),
            make_plan_row(
                plan_day_id='PLD_2', plan_date=date(2026, 11, 4),
                planned_quantity=1,
            ),
            make_plan_row(
                plan_day_id='PLD_3', plan_date=date(2026, 11, 5),
                planned_quantity=0,
            ),
            make_plan_row(
                plan_day_id='PLD_4', batch='RKY2002',
                plan_date=date(2026, 11, 2),
            ),
        ]

        calendar = service.batch_calendar(rows)

        assert calendar['weld_out_a']['RKY2001'] == {
            date(2026, 11, 3), date(2026, 11, 4)
        }
        assert calendar['weld_out_a']['RKY2002'] == {date(2026, 11, 2)}

    def test_candidate_returns_all_violating_date_pairs(self):
        result = api.BreakpointMonitoringService._candidate_sequence_violation(
            candidate_code='RKY2011',
            candidate_dates=[date(2026, 11, 1), date(2026, 11, 2)],
            planned_prefix='RKY',
            planned_sequence=2001,
            planned_dates=[date(2026, 11, 3), date(2026, 11, 4)],
        )

        assert result is not None
        assert len(result['date_pairs']) == 4
        assert result['production_dates'] == ['2026-11-01', '2026-11-02']

    @pytest.mark.parametrize(
        ('candidate', 'sequence'),
        [('RBA2011', 2001), ('RKY2001', 2001), ('RKY2000', 2001)],
    )
    def test_candidate_rejects_other_prefix_or_not_later_sequence(
        self, candidate: str, sequence: int
    ):
        result = api.BreakpointMonitoringService._candidate_sequence_violation(
            candidate_code=candidate,
            candidate_dates=[date(2026, 11, 1)],
            planned_prefix='RKY',
            planned_sequence=sequence,
            planned_dates=[date(2026, 11, 3)],
        )

        assert result is None

    def test_candidate_rejects_later_production_date(self):
        result = api.BreakpointMonitoringService._candidate_sequence_violation(
            candidate_code='RKY2011',
            candidate_dates=[date(2026, 11, 5)],
            planned_prefix='RKY',
            planned_sequence=2001,
            planned_dates=[date(2026, 11, 3)],
        )

        assert result is None

    def test_sequence_is_calculated_only_in_detected_sheet(
        self, service, monkeypatch
    ):
        bp = make_breakpoint(batch_plan='RKY2001')
        rows = [
            make_plan_row(plan_date=date(2026, 11, 3)),
            make_plan_row(
                plan_day_id='PLD_2', batch='RKY2011',
                plan_date=date(2026, 11, 2),
            ),
            make_plan_row(
                plan_day_id='PLD_3', workshop_code='as',
                plan_date=date(2026, 11, 3),
            ),
            make_plan_row(
                plan_day_id='PLD_4', workshop_code='as', batch='RKY2011',
                plan_date=date(2026, 11, 1),
            ),
        ]
        monkeypatch.setattr(service, 'get_breakpoints', lambda: [bp])
        monkeypatch.setattr(
            service, 'monitoring_workshops', lambda _bp_id: {'weld', 'as'}
        )

        result = service.sequence_violations(rows)

        assert {item['sheet'] for item in result} == {'weld_out_a', 'as_out_a'}
        assert all(
            item['planned_production_dates'] == ['2026-11-03']
            for item in result
        )
        assert all(
            item['violations'][0]['batch'] == 'RKY2011'
            for item in result
        )

    def test_unproduced_batches_use_any_date_after_violation(self, service):
        batches = {
            'RKY2001': {date(2026, 11, 10)},
            'RKY2011': {
                date(2026, 11, 5),
                date(2026, 11, 6),
            },
            'RKY1999': {
                date(2026, 11, 5),
                date(2026, 11, 6),
            },
            'RKY1998': {date(2026, 11, 7)},
            'RKY1997': {date(2026, 11, 5)},
            'RKY1996': {date(2026, 11, 4)},
            'RBA1999': {date(2026, 11, 8)},
            'RKY2002': {date(2026, 11, 8)},
        }

        result = service._unproduced_batches(
            batches=batches,
            planned_prefix='RKY',
            planned_sequence=2001,
            violation_date=date(2026, 11, 5),
        )

        assert result == [
            {
                'batch': 'RKY1998',
                'production_dates_after_violation': ['2026-11-07'],
            },
            {
                'batch': 'RKY1999',
                'production_dates_after_violation': ['2026-11-06'],
            },
        ]

    def test_violation_contains_its_unproduced_batches(
        self, service, monkeypatch
    ):
        bp = make_breakpoint(batch_plan='RAM2467')
        rows = [
            make_plan_row(
                plan_day_id='PLD_PLANNED_1',
                batch='RAM2467',
                plan_date=date(2026, 11, 9),
            ),
            make_plan_row(
                plan_day_id='PLD_PLANNED_2',
                batch='RAM2467',
                plan_date=date(2026, 11, 10),
            ),
            make_plan_row(
                plan_day_id='PLD_VIOLATING_1',
                batch='RAM2472',
                plan_date=date(2026, 11, 6),
            ),
            make_plan_row(
                plan_day_id='PLD_VIOLATING_2',
                batch='RAM2472',
                plan_date=date(2026, 11, 9),
            ),
            make_plan_row(
                plan_day_id='PLD_UNPRODUCED_1',
                batch='RAM2466',
                plan_date=date(2026, 11, 9),
            ),
            make_plan_row(
                plan_day_id='PLD_UNPRODUCED_2',
                batch='RAM2466',
                plan_date=date(2026, 11, 10),
            ),
            make_plan_row(
                plan_day_id='PLD_SAME_DAY',
                batch='RAM2465',
                plan_date=date(2026, 11, 6),
            ),
            make_plan_row(
                plan_day_id='PLD_OTHER_PREFIX',
                batch='RBA2466',
                plan_date=date(2026, 11, 10),
            ),
            make_plan_row(
                plan_day_id='PLD_OTHER_SHEET',
                batch='RAM2464',
                workshop_code='as',
                plan_date=date(2026, 11, 10),
            ),
        ]
        monkeypatch.setattr(service, 'get_breakpoints', lambda: [bp])
        monkeypatch.setattr(
            service,
            'monitoring_workshops',
            lambda _bp_id: {'weld'},
        )

        result = service.sequence_violations(rows)

        assert len(result) == 1
        assert result[0]['sheet'] == 'weld_out_a'
        assert result[0]['planned_batch'] == 'RAM2467'
        assert len(result[0]['violations']) == 1
        violation = result[0]['violations'][0]
        assert violation['batch'] == 'RAM2472'
        assert violation['unproduced_batches'] == [{
            'batch': 'RAM2466',
            'production_dates_after_violation': [
                '2026-11-09',
                '2026-11-10',
            ],
        }]


class TestResponsesAndExport:
    """Tests for monthly/yearly responses and multi-sheet workbook output."""

    @staticmethod
    def response_payload() -> dict[str, Any]:
        """Return one compact monthly response suitable for flattening."""
        return {
            'period': {
                'year': 2026,
                'month': 11,
                'month_name': 'November',
            },
            'sheets': [{
                'sheet': 'weld_out_a',
                'rows': [{
                    'batch': 'RBV1302',
                    'batch_date': '2026-10-29',
                    'model': 'a08-r-bom',
                    'model_code': 'CC6450BZ20G',
                    'engine': 'GW4B15L',
                    'transmission': '4x4',
                    'configuration': 'tech plus',
                    'days': {
                        '3': {
                            'planned_quantity': 59,
                            'breakpoints': [{
                                'number': 'BP26000001', 'status': 'approved',
                            }],
                        },
                        '4': {
                            'planned_quantity': 1,
                            'breakpoints': [],
                        },
                    },
                }],
            }],
            'warnings': {
                'bp_without_batch': [],
                'bp_with_wrong_batch': [],
                'bp_without_workshop': [],
                'bp_sequence_violation': [],
            },
        }

    def test_flatten_monitoring_marks_bp_and_production_only(self):
        rows = api.flatten_monitoring(self.response_payload())

        assert len(rows) == 1
        assert rows[0]['3'] == 'BP26000001 [approved]'
        assert rows[0]['4'] == '✓'
        assert rows[0]['5'] is None

    def test_flatten_sequence_violations_uses_one_row_per_date_pair(self):
        warning = {
            'sheet': 'weld_out_a',
            'breakpoint_number': 'BP26000001',
            'breakpoint_status': 'approved',
            'planned_batch': 'RKY2001',
            'violations': [{
                'batch': 'RKY2011',
                'unproduced_batches': [{
                    'batch': 'RKY1999',
                    'production_dates_after_violation': [
                        '2026-11-03',
                        '2026-11-04',
                    ],
                }],
                'date_pairs': [
                    {
                        'planned_production_date': '2026-11-03',
                        'violating_production_date': '2026-11-01',
                    },
                    {
                        'planned_production_date': '2026-11-04',
                        'violating_production_date': '2026-11-01',
                    },
                ],
            }],
        }

        rows = api.flatten_sequence_violations([warning])

        assert len(rows) == 2
        assert rows[1]['Planned Production Date'] == '2026-11-04'
        assert rows[0]['Unproduced batches'] == (
            'RKY1999: 2026-11-03, 2026-11-04'
        )
        assert rows[1]['Unproduced batches'] == (
            'RKY1999: 2026-11-03, 2026-11-04'
        )

    def test_export_creates_five_sheets(self, tmp_path, monkeypatch):
        monkeypatch.setattr(
            api.tempfile, 'gettempdir', lambda: str(tmp_path)
        )

        result = api.export_monitoring(self.response_payload())

        workbook = load_workbook(result['file_path'], read_only=True)
        assert workbook.sheetnames == [
            'bp_monitoring',
            'bp_without_batch',
            'bp_with_wrong_batch',
            'bp_sequence_violation',
            'bp_without_workshop',
        ]
        assert workbook['bp_monitoring']['A2'].value == 2026
        assert result['filename'].endswith('.xlsx')
        assert workbook['bp_sequence_violation']['H1'].value == (
            'Unproduced batches'
        )
        workbook.close()

    def test_monthly_response(self, service, monkeypatch):
        rows = [make_plan_row()]
        monkeypatch.setattr(service, 'get_plan_days', lambda _filters: rows)
        monkeypatch.setattr(service, 'warnings', lambda _rows: {
            'bp_without_batch': [],
            'bp_with_wrong_batch': [],
            'bp_without_workshop': [],
            'bp_sequence_violation': [],
        })

        result = service.build_response(api.parse_filters(11, 2026))

        assert result['success'] is True
        assert result['found'] is True
        assert result['total_records'] == 1
        assert len(result['sheets']) == 6

    def test_yearly_response_has_thirteen_months(self, service, monkeypatch):
        monkeypatch.setattr(service, 'get_plan_days', lambda _filters: [])
        monkeypatch.setattr(service, 'warnings', lambda _rows: {})

        result = service.build_year_response(api.parse_year_filters(2026))

        assert result['found'] is False
        assert len(result['months']) == 13
        assert result['months'][0]['period']['year'] == 2025
        assert result['months'][-1]['period']['month'] == 12
