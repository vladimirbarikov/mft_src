# pylint: disable=too-many-lines,protected-access
# pylint: disable=missing-function-docstring,redefined-outer-name
# pylint: disable=too-many-instance-attributes
"""
Unit tests for BPChecklistAPI business logic.

The tests use lightweight fake sessions and in-memory ORM-shaped objects.
No PostgreSQL, Flask request, Docker, or external service is required.

Covered areas:
- breakpoint number, date, ENUM, and pagination validation;
- checklist payload validation and dependent-answer rules;
- stock snapshot resolution, replacement, and ambiguity protection;
- completion rules and serialization;
- create/update/complete/reopen transactions, audit IDs, and rollback.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest 9.0+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from config.columns_config import (
    BP_CHECKLIST_STOCK_FIELDS as STOCK_FIELDS,
)
from database.database import (
    BreakpointChecklistData,
    BreakpointData,
    PartToBreakpoint,
    BreakpointChecklistStockData,
)
from endpoints.base_bp_check_list import (
    ANSWER_FIELDS,
    ChecklistValidationError,
    normalize_breakpoint_number,
    parse_filter_date,
    parse_nonnegative_integer,
    parse_stock_quantity,
    serialize_value,
)
from endpoints.upload.bp_check_list_upload_api import BPChecklistAPI


@pytest.fixture
def api():
    """Return a service instance with a mock engine."""
    return BPChecklistAPI(Mock())


class FakeQuery:
    """Small SQLAlchemy Query stand-in returning preconfigured objects."""

    filter_history: list[Any] = []

    def __init__(self, rows):
        self.rows = list(rows)
        self.lock_target = None

    def filter(self, *args, **_kwargs):
        if args:
            FakeQuery.filter_history.append(args[0])
        return self

    def join(self, *_args, **_kwargs):
        return self

    def with_for_update(self, of=None):
        self.lock_target = of
        return self

    def order_by(self, *_args, **_kwargs):
        return self

    def first(self):
        return self.rows[0] if self.rows else None

    def all(self):
        return list(self.rows)


class FakeSession:
    """Session double with checklist versions and stock snapshots."""

    def __init__(
        self,
        breakpoint_row=None,
        checklist=None,
        part_rows=None,
        snapshots=None,
    ):
        self.breakpoint_row = breakpoint_row
        self.checklist = checklist
        self.part_rows = list(part_rows or [])
        self.snapshots = list(snapshots or [])
        self.added = []
        self.commits = 0
        self.rollbacks = 0
        self.flushes = 0
        self.closed = 0
        self.queries = []
        self.raise_on_query = False

    def query(self, model):
        self.queries.append(model)
        if self.raise_on_query:
            raise SQLAlchemyError("database unavailable")
        if model is BreakpointData:
            rows = [self.breakpoint_row] if self.breakpoint_row else []
        elif model is BreakpointChecklistData:
            rows = [self.checklist] if self.checklist else []
        elif model is PartToBreakpoint:
            rows = self.part_rows
        elif model is BreakpointChecklistStockData:
            rows = self.snapshots
        else:
            raise AssertionError(f"Unexpected query model: {model}")
        return FakeQuery(rows)

    def add(self, instance):
        self.added.append(instance)
        if isinstance(instance, BreakpointChecklistData):
            self.checklist = instance
        elif isinstance(instance, BreakpointChecklistStockData):
            instance.part_to_breakpoint = next(
                row
                for row in self.part_rows
                if row.part_to_breakpoint_id
                == instance.part_to_breakpoint_id
            )
            self.snapshots.append(instance)

    def flush(self):
        self.flushes += 1
        if self.checklist is not None and not self.checklist.checklist_id:
            self.checklist.checklist_id = "CHK_NEW"

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed += 1


def make_breakpoint():
    """Return the minimum breakpoint object needed by write operations."""
    return SimpleNamespace(
        breakpoint_id='BPT_00000000-0000-0000-0000-000000000001',
        breakpoint_number='BP26008255',
    )


def make_part_row(row_id='PTB_1', part_number='5701200XKJ24A', quantity=0):
    """Return an ORM-shaped part transition with all stock columns."""
    values: dict[str, Any] = {
        field: Decimal(str(quantity)) for field in STOCK_FIELDS
    }
    values.update({
        'part_to_breakpoint_id': row_id,
        'old_part': SimpleNamespace(
            part_number=part_number,
            part_name_ru='Old part',
            part_name_ch=None,
        ),
        'updated_by_user_id': None,
    })
    return SimpleNamespace(**values)


def make_checklist(**overrides):
    """Return a complete checklist-shaped object with neutral defaults."""
    values: dict[str, Any] = {field: None for field in ANSWER_FIELDS}
    for field in ANSWER_FIELDS:
        if field.endswith(('_confirmed', '_completed')):
            values[field] = False
    values.update({
        'checklist_id': 'CHK_1',
        'breakpoint_id': 'BPT_1',
        'checklist_status': 'in_progress',
        'checklist_completed_at': None,
        'checklist_completed_by_user_id': None,
        'created_by_user_id': None,
        'updated_by_user_id': None,
        "version_number": 1,
        "is_current": True,
        "superseded_by_checklist_id": None,
        "superseded_reason": None,
    })
    values.update(overrides)
    return SimpleNamespace(**values)


def make_completed_checklist(**overrides):
    """Return a valid completed checklist with part_number_changed=false."""
    values = {
        'part_number_changed': False,
        'package_size_changed': False,
        'package_capacity_changed': False,
        'station_changed': False,
        'staff_change_wl': 'No change',
        'staff_change_dl': 'No change',
        'equipment_change_wl': 'No change',
        'equipment_change_dl': 'No change',
        'checklist_status': 'completed',
        'checklist_completed_at': datetime(2026, 8, 24, 12, 0),
        'checklist_completed_by_user_id': 'USR_1',
    }
    values.update(overrides)
    return make_checklist(**values)


def make_snapshots(checklist_id="CHK_1", part_rows=None):
    """Return a complete stock snapshot for the supplied part rows."""
    rows = list(part_rows or [])
    return [
        SimpleNamespace(
            checklist_id=checklist_id,
            part_to_breakpoint_id=row.part_to_breakpoint_id,
            part_to_breakpoint=row,
            stock_location=stock_field,
            quantity=getattr(row, stock_field),
        )
        for row in rows
        for stock_field in STOCK_FIELDS
    ]


class TestPrimitiveValidators:
    """Tests for primitive request-value validators."""

    @pytest.mark.parametrize('raw', ['26008255', 'BP26008255', ' bp26008255 '])
    def test_normalize_breakpoint_number(self, raw):
        assert normalize_breakpoint_number(raw) == 'BP26008255'

    @pytest.mark.parametrize(
        'raw', ['', 'BP2600825', '260082550', 'MAN2600001', 'BPABCDEFGH']
    )
    def test_normalize_breakpoint_number_rejects_invalid_values(self, raw):
        with pytest.raises(ChecklistValidationError):
            normalize_breakpoint_number(raw)

    @pytest.mark.parametrize(
        ('raw', 'expected'),
        [
            ('24.08.2026', date(2026, 8, 24)),
            ('2026-08-24', date(2026, 8, 24)),
        ],
    )
    def test_parse_filter_date(self, raw, expected):
        assert parse_filter_date(raw, 'date_from') == expected

    @pytest.mark.parametrize('raw', ['24/08/2026', '2026-02-30', '', None])
    def test_parse_filter_date_rejects_invalid_values(self, raw):
        with pytest.raises(ChecklistValidationError):
            parse_filter_date(raw, 'date_from')

    def test_parse_nonnegative_integer_defaults_and_maximum(self):
        assert parse_nonnegative_integer(None, 'limit', 100, 500) == 100
        assert parse_nonnegative_integer('500', 'limit', 100, 500) == 500
        assert parse_nonnegative_integer('0', 'offset', 0) == 0

    @pytest.mark.parametrize('raw', [-1, '1.5', 'abc'])
    def test_parse_nonnegative_integer_rejects_invalid_values(self, raw):
        with pytest.raises(ChecklistValidationError):
            parse_nonnegative_integer(raw, 'offset', 0)

    def test_parse_nonnegative_integer_enforces_maximum(self):
        with pytest.raises(ChecklistValidationError):
            parse_nonnegative_integer(501, 'limit', 100, 500)

    @pytest.mark.parametrize(
        ('raw', 'expected'),
        [
            (0, Decimal('0')),
            ('37', Decimal('37')),
            ('37.125', Decimal('37.125')),
            ('999999999.999', Decimal('999999999.999')),
        ],
    )
    def test_parse_stock_quantity(self, raw, expected):
        assert parse_stock_quantity(raw) == expected

    @pytest.mark.parametrize(
        'raw', [None, True, -1, 'nan', 'inf', '1000000000', '0.0001', 'abc']
    )
    def test_parse_stock_quantity_rejects_invalid_values(self, raw):
        with pytest.raises(ChecklistValidationError):
            parse_stock_quantity(raw)

    def test_serialize_value_supports_decimal_and_temporal_values(self):
        assert serialize_value(Decimal('1.250')) == 1.25
        assert serialize_value(date(2026, 8, 24)) == '2026-08-24'
        assert serialize_value(datetime(2026, 8, 24, 10, 30)) == (
            '2026-08-24T10:30:00'
        )
        assert serialize_value(None) is None


class TestFilterValidation:
    """Tests for the six supported breakpoint filters."""

    def test_all_filters_are_normalized(self, api):
        result = api._prepare_filters({
            'breakpoint_number': '26008255',
            'breakpoint_status': 'APPROVED',
            'bom_product_code': 'A08-R-BOM',
            'workshop_code': 'WELD',
            'date_from': '01.08.2026',
            'date_to': '2026-08-31',
            'limit': '50',
            'offset': '10',
        })
        assert result['breakpoint_number'] == 'BP26008255'
        assert result['breakpoint_status'] == 'approved'
        assert result['bom_product_code'] == 'a08-r-bom'
        assert result['workshop_code'] == 'weld'
        assert result['date_from'] == date(2026, 8, 1)
        assert result['date_to'] == date(2026, 8, 31)
        assert result['limit'] == 50
        assert result['offset'] == 10

    def test_empty_filters_use_default_pagination(self, api):
        result = api._prepare_filters({})
        assert result['limit'] == 100
        assert result['offset'] == 0

    def test_unknown_filter_is_rejected(self, api):
        with pytest.raises(ChecklistValidationError, match="Unknown filters"):
            api._prepare_filters({"unknown_filter": "value"})

    @pytest.mark.parametrize(
        ('field', 'value'),
        [
            ('breakpoint_status', 'new'),
            ('bom_product_code', 'unknown'),
            ('workshop_code', 'unknown'),
        ],
    )
    def test_invalid_enum_filter_is_rejected(self, api, field, value):
        with pytest.raises(ChecklistValidationError, match=f'Invalid {field}'):
            api._prepare_filters({field: value})

    def test_reversed_date_range_is_rejected(self, api):
        with pytest.raises(ChecklistValidationError, match='date_from'):
            api._prepare_filters({
                'date_from': '25.08.2026',
                'date_to': '24.08.2026',
            })

    @pytest.mark.parametrize('limit', [0, 501])
    def test_invalid_limit_is_rejected(self, api, limit):
        with pytest.raises(ChecklistValidationError):
            api._prepare_filters({'limit': limit})

    def test_filter_options_include_frontend_values(self, api):
        result = api.get_filter_options()
        assert result['success'] is True
        assert 'approved' in result['data']['breakpoint_status']
        assert 'A08-R-BOM' in result['data']['bom_product_code']
        assert 'WELD' in result['data']['workshop_code']
        assert result['date_formats'] == ['DD.MM.YYYY', 'YYYY-MM-DD']

    def test_breakpoint_number_filter_is_case_insensitive(self, api):
        query = Mock()
        api._apply_search_filters(
            query, {'breakpoint_number': 'BP26008255'}
        )
        criterion = query.filter.call_args.args[0]
        assert 'upper' in str(criterion.left).lower()
        assert criterion.right.value == 'BP26008255'


class TestPayloadValidation:
    """Tests for answers/checklist and stock_data request contracts."""

    def test_valid_payload_is_converted(self, api):
        answers, stocks = api._validate_payload({
            'answers': {
                'part_number_changed': True,
                'staff_change_wl': '  No change  ',
            },
            'stock_data': {
                'stock_1002': [{
                    'part_to_breakpoint_id': 'PTB_1',
                    'quantity': '37.5',
                }],
            },
        })
        assert answers['part_number_changed'] is True
        assert answers['staff_change_wl'] == 'No change'
        assert stocks['stock_1002'][0]['quantity'] == Decimal('37.5')

    def test_checklist_alias_is_supported(self, api):
        answers, stocks = api._validate_payload({
            'checklist': {'station_changed': False}
        })
        assert answers == {'station_changed': False}
        assert stocks == {}

    def test_empty_payload_is_valid_for_draft_creation(self, api):
        assert api._validate_payload({}) == ({}, {})

    def test_answers_and_checklist_cannot_be_combined(self, api):
        with pytest.raises(ChecklistValidationError, match='not both'):
            api._validate_payload({'answers': {}, 'checklist': {}})

    @pytest.mark.parametrize('payload', [[], 'text', None])
    def test_non_object_payload_is_rejected(self, api, payload):
        with pytest.raises(ChecklistValidationError, match='JSON body'):
            api._validate_payload(payload)

    def test_unknown_top_level_field_is_rejected(self, api):
        with pytest.raises(ChecklistValidationError, match='Unknown request'):
            api._validate_payload({'status': 'completed'})

    def test_unknown_answer_field_is_rejected(self, api):
        with pytest.raises(ChecklistValidationError, match='Unknown checklist'):
            api._validate_payload({'answers': {'interchangeable': True}})

    @pytest.mark.parametrize('value', ['true', 1, 0])
    def test_non_boolean_answer_is_rejected(self, api, value):
        with pytest.raises(ChecklistValidationError, match='true, false, or null'):
            api._validate_payload({'answers': {'part_number_changed': value}})

    def test_nullable_boolean_and_text_are_supported(self, api):
        answers, _ = api._validate_payload({
            'answers': {'part_number_changed': None, 'staff_change_wl': None}
        })
        assert answers == {'part_number_changed': None, 'staff_change_wl': None}

    def test_unknown_stock_field_is_rejected(self, api):
        with pytest.raises(ChecklistValidationError, match='Unknown stock'):
            api._validate_payload({'stock_data': {'stock_9999': []}})

    def test_stock_value_must_be_a_list(self, api):
        with pytest.raises(ChecklistValidationError, match='must be a list'):
            api._validate_payload({'stock_data': {'stock_1002': {}}})

    def test_stock_entry_requires_identifier(self, api):
        with pytest.raises(ChecklistValidationError, match='requires'):
            api._validate_payload({
                'stock_data': {'stock_1002': [{'quantity': 1}]}
            })

    def test_stock_entry_requires_quantity(self, api):
        with pytest.raises(ChecklistValidationError, match='requires quantity'):
            api._validate_payload({
                'stock_data': {
                    'stock_1002': [{'part_to_breakpoint_id': 'PTB_1'}]
                }
            })

    def test_unknown_stock_entry_field_is_rejected(self, api):
        with pytest.raises(ChecklistValidationError, match='Unknown fields'):
            api._validate_payload({
                'stock_data': {
                    'stock_1002': [{
                        'part_to_breakpoint_id': 'PTB_1',
                        'quantity': 1,
                        'comment': 'not supported',
                    }]
                }
            })


class TestDependentAnswerRules:
    """Tests for the rules mirrored from bp_data_table.html."""

    def test_part_number_false_fills_dependent_answers(self, api):
        answers = {
            'part_number_changed': False,
            'bom_replaced_parts': False,
            'stock_1002_has_remains': True,
            'disposal_by_localization': True,
        }
        api._apply_main_answer_rules(answers)
        assert answers['bom_replaced_parts'] is True
        assert answers['bom_new_parts'] is True
        assert answers['bom_old_parts'] is True
        assert answers['stock_1002_has_remains'] is False
        assert answers['disposal_by_localization'] is False
        assert answers['checklist_interchangeable'] is True
        assert answers['require_disposal'] is False
        assert answers['impossible_disposal'] is False

    @pytest.mark.parametrize('prefix', ['package_size', 'package_capacity'])
    def test_package_false_clears_dependent_tasks(self, api, prefix):
        answers = {
            f'{prefix}_changed': False,
            f'{prefix}_storage_adjustment': True,
            f'{prefix}_storage_confirmed': True,
            f'{prefix}_delivery_comment': 'Old comment',
        }
        api._apply_main_answer_rules(answers)
        assert answers[f'{prefix}_storage_adjustment'] is None
        assert answers[f'{prefix}_storage_confirmed'] is False
        assert answers[f'{prefix}_delivery_comment'] is None

    def test_station_false_clears_delivery_task(self, api):
        answers = {
            'station_changed': False,
            'station_delivery_adjustment': True,
            'station_delivery_confirmed': True,
            'station_delivery_comment': 'Old comment',
        }
        api._apply_main_answer_rules(answers)
        assert answers['station_delivery_adjustment'] is None
        assert answers['station_delivery_confirmed'] is False
        assert answers['station_delivery_comment'] is None

    def test_localization_true_forces_disposal_rules(self, api):
        answers = {'disposal_by_localization': True}
        api._apply_main_answer_rules(answers)
        assert answers['checklist_interchangeable'] is False
        assert answers['require_disposal'] is True

    def test_interchangeable_false_forces_disposal(self, api):
        answers = {'checklist_interchangeable': False}
        api._apply_main_answer_rules(answers)
        assert answers['require_disposal'] is True

    def test_no_disposal_forces_impossible_disposal_false(self, api):
        answers = {
            'disposal_by_localization': False,
            'checklist_interchangeable': True,
            'require_disposal': False,
            'impossible_disposal': True,
        }
        api._apply_main_answer_rules(answers)
        assert answers['impossible_disposal'] is False


class TestStockData:
    """Tests for PartToBreakpoint stock snapshot handling."""

    def test_resolve_by_id(self, api):
        expected = make_part_row('PTB_1')
        result = api._resolve_stock_row(
            {'part_to_breakpoint_id': 'PTB_1'}, [expected], 'stock_1002'
        )
        assert result is expected

    def test_resolve_by_unique_part_number_is_case_insensitive(self, api):
        expected = make_part_row(part_number='5701200XKJ24A')
        result = api._resolve_stock_row(
            {'part_number': '5701200xkj24a'}, [expected], 'stock_1002'
        )
        assert result is expected

    def test_resolve_rejects_foreign_part(self, api):
        with pytest.raises(ChecklistValidationError, match='does not belong'):
            api._resolve_stock_row(
                {'part_to_breakpoint_id': 'PTB_FOREIGN'},
                [make_part_row()],
                'stock_1002',
            )

    def test_resolve_rejects_ambiguous_part_number(self, api):
        rows = [make_part_row('PTB_1'), make_part_row('PTB_2')]
        with pytest.raises(ChecklistValidationError, match='ambiguous'):
            api._resolve_stock_row(
                {'part_number': '5701200XKJ24A'}, rows, 'stock_1002'
            )

    def test_stock_location_replaces_full_snapshot(self, api):
        first = make_part_row('PTB_1', quantity=10)
        second = make_part_row('PTB_2', part_number='SECOND', quantity=20)
        answers = {}
        api._apply_stock_data(
            {
                'stock_1002': [{
                    'part_to_breakpoint_id': 'PTB_2',
                    'quantity': Decimal('7.5'),
                }]
            },
            [first, second],
            'USR_1',
            answers,
        )
        assert first.stock_1002 == Decimal('0')
        assert second.stock_1002 == Decimal('7.5')
        assert first.stock_1001 == Decimal('10')
        assert first.updated_by_user_id == 'USR_1'
        assert second.updated_by_user_id == 'USR_1'
        assert answers['stock_1002_has_remains'] is True

    def test_empty_stock_location_clears_quantities_and_has_remains(self, api):
        row = make_part_row(quantity=10)
        answers = {}
        api._apply_stock_data(
            {'stock_1002': []}, [row], None, answers
        )
        assert row.stock_1002 == Decimal('0')
        assert answers['stock_1002_has_remains'] is False
        assert row.updated_by_user_id is None

    def test_duplicate_stock_entry_is_rejected(self, api):
        row = make_part_row()
        with pytest.raises(ChecklistValidationError, match='duplicate'):
            api._apply_stock_data(
                {
                    'stock_1002': [
                        {'part_to_breakpoint_id': 'PTB_1', 'quantity': 1},
                        {'part_to_breakpoint_id': 'PTB_1', 'quantity': 2},
                    ]
                },
                [row],
                None,
                {},
            )

    def test_serialize_stock_data_omits_zero_and_null(self, api):
        row = make_part_row(quantity=0)
        row.stock_1002 = Decimal('37.5')
        row.stock_1003 = None
        result = api._serialize_stock_data([row])
        assert result['stock_1002'] == [{
            'part_to_breakpoint_id': 'PTB_1',
            'part_number': '5701200XKJ24A',
            'quantity': 37.5,
        }]
        assert result['stock_1003'] == []
        assert set(result) == set(STOCK_FIELDS)


class TestCompletionRules:
    """Tests for checklist completion preconditions."""

    def test_minimal_no_change_checklist_is_valid(self, api):
        checklist = make_completed_checklist()
        assert api._completion_errors(checklist, []) == []

    def test_main_answers_and_section_five_are_required(self, api):
        errors = api._completion_errors(make_checklist(), [])
        for field in (
            'part_number_changed',
            'package_size_changed',
            'package_capacity_changed',
            'station_changed',
            'staff_change_wl',
            'staff_change_dl',
            'equipment_change_wl',
            'equipment_change_dl',
        ):
            assert any(field in error for error in errors)

    def test_part_number_true_requires_bom_and_disposal_answers(self, api):
        checklist = make_completed_checklist(part_number_changed=True)
        for stock_field in STOCK_FIELDS:
            setattr(checklist, f'{stock_field}_has_remains', False)
        errors = api._completion_errors(checklist, [])
        for field in (
            'bom_replaced_parts',
            'bom_new_parts',
            'bom_old_parts',
            'disposal_by_localization',
            'checklist_interchangeable',
            'require_disposal',
            'impossible_disposal',
        ):
            assert any(field in error for error in errors)

    def test_unconfirmed_bom_task_blocks_completion(self, api):
        checklist = make_completed_checklist(
            part_number_changed=True,
            bom_replaced_parts=False,
            bom_new_parts=True,
            bom_old_parts=True,
            disposal_by_localization=False,
            checklist_interchangeable=True,
            require_disposal=False,
            impossible_disposal=False,
        )
        for stock_field in STOCK_FIELDS:
            setattr(checklist, f'{stock_field}_has_remains', False)
        errors = api._completion_errors(checklist, [])
        assert 'bom_replaced_parts_confirmed must be true' in errors

    def test_stock_has_remains_requires_quantity_and_completion(self, api):
        checklist = make_completed_checklist(part_number_changed=True)
        for stock_field in STOCK_FIELDS:
            setattr(checklist, f'{stock_field}_has_remains', False)
        checklist.stock_1002_has_remains = True
        checklist.stock_1002_completed = False
        errors = api._completion_errors(checklist, [make_part_row()])
        assert 'stock_1002: at least one positive quantity is required' in errors
        assert 'stock_1002_completed must be true' in errors

    def test_positive_quantity_contradicts_has_remains_false(self, api):
        checklist = make_completed_checklist(part_number_changed=True)
        for stock_field in STOCK_FIELDS:
            setattr(checklist, f'{stock_field}_has_remains', False)
        row = make_part_row()
        row.stock_1002 = Decimal('1')
        errors = api._completion_errors(checklist, [row])
        assert any('positive quantities contradict' in error for error in errors)

    @pytest.mark.parametrize('prefix', ['package_size', 'package_capacity'])
    def test_package_true_requires_adjustments_and_confirmations(
        self, api, prefix
    ):
        checklist = make_completed_checklist(**{f'{prefix}_changed': True})
        setattr(checklist, f'{prefix}_storage_adjustment', True)
        setattr(checklist, f'{prefix}_storage_confirmed', False)
        errors = api._completion_errors(checklist, [])
        assert f'{prefix}_storage_confirmed must be true' in errors
        assert f'{prefix}_delivery_adjustment is required' in errors

    def test_station_true_requires_delivery_confirmation(self, api):
        checklist = make_completed_checklist(
            station_changed=True,
            station_delivery_adjustment=True,
            station_delivery_confirmed=False,
        )
        errors = api._completion_errors(checklist, [])
        assert errors == ['station_delivery_confirmed must be true']


class TestSerialization:
    """Tests for JSON-safe response construction."""

    def test_blank_checklist_contains_neutral_defaults(self, api):
        result = api._serialize_checklist(None, 'BPT_1')
        assert result['exists'] is False
        assert result['checklist_status'] == 'not_started'
        assert result['part_number_changed'] is None
        assert result['stock_1002_completed'] is False

    def test_persisted_checklist_contains_no_audit_block(self, api):
        checklist = make_completed_checklist()
        result = api._serialize_checklist(checklist, 'BPT_1')
        assert result['exists'] is True
        assert result['checklist_completed_at'] == '2026-08-24T12:00:00'
        assert result['checklist_completed_by_user_id'] == 'USR_1'
        assert 'created_at' not in result
        assert 'updated_at' not in result
        assert 'created_by_user_id' not in result
        assert 'updated_by_user_id' not in result

    def test_search_row_uses_fallbacks_and_hides_audit_fields(self, api):
        breakpoint_row = SimpleNamespace(**{
            field: None for field in api.AUDIT_FIELDS
        })
        for field in (
            'breakpoint_id', 'breakpoint_number', 'breakpoint_status',
            'batch_plan', 'batch_fact', 'batch_feedback',
            'breakpoint_date_plan', 'breakpoint_date_fact',
            'breakpoint_date_feedback', 'description_ch', 'description_ru',
            'solution_ch', 'solution_ru', 'comments', 'change_domain',
            'change_nature',
        ):
            setattr(breakpoint_row, field, None)
        breakpoint_row.breakpoint_number = 'BP26008255'
        breakpoint_row.breakpoint_date_plan = datetime(2026, 8, 24)
        breakpoint_row.description_ch = '中文'
        part_change = make_part_row()
        for field in (
            'new_part_id', 'old_part_id', 'breakpoint_id', 'model_id',
            'configuration_id', 'interchangeable', 'production_part_disposal',
            'supplier_id', 'line_id',
        ):
            setattr(part_change, field, None)
        part_change.new_part = None
        row = (
            breakpoint_row,
            part_change,
            SimpleNamespace(
                bom_product_code='a08-r-bom', model_code='A08-R-1',
                model_name='jolion',
            ),
            SimpleNamespace(configuration='elite'),
            SimpleNamespace(
                line_code='LINE_1', line_name_en='Main Line', line_name_ch=None
            ),
            SimpleNamespace(workshop_code='weld', workshop_name='welding'),
            None,
        )
        result = api._serialize_search_row(row)
        assert result['breakpoint_date'] == '2026-08-24T00:00:00'
        assert result['description'] == '中文'
        assert result['line_name'] == 'Main Line'
        assert result['has_checklist'] is False
        assert result['checklist_status'] == 'not_started'
        assert not api.AUDIT_FIELDS.intersection(result)


class TestCreateChecklistTransactions:
    """Tests for creating the first active checklist version."""

    @staticmethod
    def service_with_session(session):
        api = BPChecklistAPI(Mock())
        api._get_session = Mock(return_value=session)
        return api

    def test_create_blank_checklist(self):
        part_row = make_part_row(quantity=0)
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            part_rows=[part_row],
        )
        api = self.service_with_session(session)

        result = api.create_checklist("26008255", {}, "USR_1")

        assert result["success"] is True
        assert result["created"] is True
        assert result["checklist"]["version_number"] == 1
        assert result["checklist"]["is_current"] is True
        assert result["checklist"]["checklist_status"] == "in_progress"
        created_checklist = session.checklist
        assert created_checklist is not None
        assert created_checklist.created_by_user_id == "USR_1"
        assert "created_by_user_id" not in result["checklist"]
        assert len(session.snapshots) == len(STOCK_FIELDS)
        assert all(
            snapshot.quantity == Decimal("0")
            for snapshot in session.snapshots
        )
        assert len(result["stock_data"]["stock_1001"]) == 1
        assert result["stock_data"]["stock_1001"][0]["quantity"] == 0.0
        assert session.commits == 1
        assert session.flushes == 2
        assert session.closed == 1

    def test_create_with_answers_sets_in_progress_and_clears_stock(self):
        part_row = make_part_row(quantity=10)
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            part_rows=[part_row],
        )
        api = self.service_with_session(session)

        result = api.create_checklist(
            "BP26008255",
            {"answers": {"part_number_changed": False}},
            "USR_1",
        )

        assert result["checklist"]["part_number_changed"] is False
        assert result["checklist"]["checklist_status"] == "in_progress"
        assert all(
            getattr(part_row, stock_field) == 0
            for stock_field in STOCK_FIELDS
        )
        assert part_row.updated_by_user_id == "USR_1"
        assert all(
            snapshot.quantity == 0
            for snapshot in session.snapshots
        )

    def test_create_captures_updated_stock_snapshot(self):
        part_row = make_part_row(quantity=0)
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            part_rows=[part_row],
        )
        api = self.service_with_session(session)

        result = api.create_checklist(
            "BP26008255",
            {
                "stock_data": {
                    "stock_1002": [{
                        "part_to_breakpoint_id": "PTB_1",
                        "quantity": Decimal("12.500"),
                    }],
                },
            },
            "USR_EDITOR",
        )

        assert part_row.stock_1002 == Decimal("12.500")
        assert result["stock_data"]["stock_1002"][0]["quantity"] == 12.5
        assert len(session.snapshots) == len(STOCK_FIELDS)
        assert all(
            snapshot.created_by_user_id == "USR_EDITOR"
            for snapshot in session.snapshots
        )

    def test_create_duplicate_returns_409_without_commit(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(),
        )
        api = self.service_with_session(session)

        result = api.create_checklist("BP26008255", {}, None)

        assert result["success"] is False
        assert result["status"] == "conflict"
        assert result["status_code"] == 409
        assert session.commits == 0
        assert not session.added
        assert session.closed == 1

    def test_create_missing_breakpoint_returns_404(self):
        session = FakeSession()
        api = self.service_with_session(session)

        result = api.create_checklist("BP26008255", {}, None)

        assert result["status"] == "not_found"
        assert result["status_code"] == 404
        assert session.commits == 0
        assert session.closed == 1

    @pytest.mark.parametrize(
        "payload",
        [
            {"expected_version": 1},
            {"confirm_complete": True},
            {"superseded_reason": "replacement"},
        ],
    )
    def test_create_rejects_control_fields_before_opening_session(
        self, payload
    ):
        api = BPChecklistAPI(Mock())
        api._get_session = Mock()

        with pytest.raises(
            ChecklistValidationError,
            match="does not accept control fields",
        ):
            api.create_checklist("BP26008255", payload, None)

        api._get_session.assert_not_called()

    def test_stock_data_rejected_when_part_number_not_changed(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            part_rows=[make_part_row()],
        )
        api = self.service_with_session(session)

        with pytest.raises(ChecklistValidationError, match="not allowed"):
            api.create_checklist(
                "BP26008255",
                {
                    "answers": {"part_number_changed": False},
                    "stock_data": {
                        "stock_1002": [{
                            "part_to_breakpoint_id": "PTB_1",
                            "quantity": 1,
                        }],
                    },
                },
                None,
            )

        assert session.rollbacks == 1
        assert session.commits == 0
        assert session.closed == 1

    def test_create_database_error_rolls_back_and_returns_500(self):
        session = FakeSession(breakpoint_row=make_breakpoint())
        session.raise_on_query = True
        api = self.service_with_session(session)

        result = api.create_checklist("BP26008255", {}, None)

        assert result["status"] == "database_error"
        assert result["status_code"] == 500
        assert session.rollbacks == 1
        assert session.closed == 1


class TestCompleteChecklistTransactions:
    """Tests for confirmed completion of the active version."""

    @staticmethod
    def service_with_session(session):
        api = BPChecklistAPI(Mock())
        api._get_session = Mock(return_value=session)
        return api

    def test_complete_requires_confirmation(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(),
        )
        api = self.service_with_session(session)

        result = api.complete_checklist("BP26008255", {}, None)

        assert result["status"] == "confirmation_required"
        assert result["status_code"] == 409
        assert result["details"]["confirm_complete"] is True
        assert result["details"]["version_number"] == 1
        assert session.commits == 0

    def test_complete_rejects_stale_expected_version(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(version_number=2),
        )
        api = self.service_with_session(session)

        result = api.complete_checklist(
            "BP26008255",
            {"expected_version": 1, "confirm_complete": True},
            None,
        )

        assert result["status"] == "version_conflict"
        assert result["status_code"] == 409
        assert result["details"]["actual_version"] == 2
        assert session.commits == 0

    def test_complete_invalid_checklist_returns_all_errors(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_checklist(),
        )
        api = self.service_with_session(session)

        result = api.complete_checklist(
            "BP26008255",
            {"expected_version": 1, "confirm_complete": True},
            None,
        )

        assert result["status"] == "completion_validation_error"
        assert result["status_code"] == 400
        assert "part_number_changed is required" in result["details"]
        assert session.commits == 0

    def test_complete_valid_checklist_uses_version_snapshots(self):
        part_row = make_part_row(quantity=0)
        checklist = make_completed_checklist(
            checklist_status="in_progress",
            part_number_changed=False,
        )
        snapshots = make_snapshots(part_rows=[part_row])
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=checklist,
            part_rows=[part_row],
            snapshots=snapshots,
        )
        api = self.service_with_session(session)

        result = api.complete_checklist(
            "BP26008255",
            {"expected_version": 1, "confirm_complete": True},
            "USR_EDITOR",
        )

        assert result["success"] is True
        assert result["checklist"]["checklist_status"] == "completed"
        assert result["checklist"]["version_number"] == 1
        assert result["checklist"]["is_current"] is True
        assert result["checklist"]["checklist_completed_by_user_id"] == (
            "USR_EDITOR"
        )
        assert checklist.updated_by_user_id == "USR_EDITOR"
        assert len(result["stock_data"]["stock_1001"]) == 1
        assert session.commits == 1
        assert len(session.added) == 0
        assert session.closed == 1

    def test_complete_completed_checklist_is_idempotent(self):
        session = FakeSession(
            breakpoint_row=make_breakpoint(),
            checklist=make_completed_checklist(),
        )
        api = self.service_with_session(session)

        result = api.complete_checklist(
            "BP26008255",
            {"confirm_complete": True},
            None,
        )

        assert result["success"] is True
        assert result["message"] == "Checklist is already completed"
        assert session.commits == 0

    @pytest.mark.parametrize(
        "payload",
        [
            {"answers": {"station_changed": False}},
            {"stock_data": {"stock_1002": []}},
            {"superseded_reason": "not allowed"},
        ],
    )
    def test_complete_rejects_modifications_before_opening_session(
        self, payload
    ):
        api = BPChecklistAPI(Mock())
        api._get_session = Mock()
        payload["confirm_complete"] = True

        with pytest.raises(
            ChecklistValidationError,
            match="Completion does not accept",
        ):
            api.complete_checklist("BP26008255", payload, None)

        api._get_session.assert_not_called()

    def test_complete_database_error_rolls_back_and_returns_500(self):
        session = FakeSession(breakpoint_row=make_breakpoint())
        session.raise_on_query = True
        api = self.service_with_session(session)

        result = api.complete_checklist(
            "BP26008255",
            {"confirm_complete": True},
            None,
        )

        assert result["status"] == "database_error"
        assert result["status_code"] == 500
        assert session.rollbacks == 1
        assert session.closed == 1
