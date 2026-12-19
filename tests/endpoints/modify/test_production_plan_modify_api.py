# pylint: disable=missing-function-docstring
# pylint: disable=protected-access
# pylint: disable=too-few-public-methods
# pylint: disable=redefined-outer-name
"""
Unit tests for ProductionPlanModifyService and request schemas.

Uses real ORM objects with a queued-result fake session. No PostgreSQL, Flask
request context, Airflow or external service is required.

Version: 1.0.0
Compatibility: Python 3.14.4+, pytest, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from datetime import date, datetime
from types import SimpleNamespace
from typing import Any, Dict, cast

import pytest
from marshmallow import ValidationError

from database.database import ProductionPlanData, ProductionPlanDayData
from endpoints.modify.production_plan_modify_api import (
    PlanChangeSchema,
    PlanConflictError,
    PlanNotFoundError,
    ProductionPlanModifyService,
    RollbackSchema,
)


class FakeResult:
    """Minimal unique/scalars/first/all result chain."""

    def __init__(self, rows, on_unique=None):
        self.rows = list(rows)
        self._on_unique = on_unique

    def unique(self):
        if self._on_unique is not None:
            self._on_unique()
        return self

    def scalars(self):
        return self

    def first(self):
        return self.rows[0] if self.rows else None

    def all(self):
        return list(self.rows)


class FakeSession:
    """Return queued query results and track version persistence."""

    def __init__(self, results=None):
        self.results = list(results or [])
        self.statements = []
        self.unique_count = 0
        self.added = []
        self.flush_count = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.close_count = 0

    def execute(self, statement):
        self.statements.append(statement)
        rows = self.results.pop(0) if self.results else []
        return FakeResult(rows, self._record_unique)

    def _record_unique(self):
        self.unique_count += 1

    def add(self, instance):
        self.added.append(instance)

    def flush(self):
        self.flush_count += 1
        for instance in self.added:
            if isinstance(instance, ProductionPlanData) and instance.plan_id is None:
                instance.plan_id = f'PLN_NEW_{self.flush_count}'
            if isinstance(instance, ProductionPlanDayData) and instance.plan_day_id is None:
                instance.plan_day_id = f'PLD_NEW_{self.flush_count}'

    def commit(self):
        self.commit_count += 1

    def rollback(self):
        self.rollback_count += 1

    def close(self):
        self.close_count += 1


@pytest.fixture
def current_plan():
    return make_plan()


def make_plan(**overrides):
    """Create a fully populated current ORM plan with two daily rows."""
    values = {
        'plan_id': 'PLN_CURRENT',
        'plan_group_id': 'GROUP_1',
        'version_number': 2,
        'is_current': True,
        'batch': 'RAP2471',
        'batch_date': date(2026, 11, 1),
        'workshop_id': 'WSP_WELD',
        'flow_direction': 'in',
        'line_group': 'A',
        'model_id': 'MDL_1',
        'configuration_id': 'CFG_1',
        'engine_id': 'ENG_1',
        'transmission_id': 'TRN_1',
        'quantity': 94,
        'comments': 'initial',
        'superseded_by_plan_id': None,
        'superseded_reason': None,
        'created_by_user_id': 'USR_1',
        'updated_by_user_id': None,
        'created_at': datetime(2026, 11, 1, 8, 0, 0),
        'updated_at': None,
        'workshop': SimpleNamespace(
            workshop_code='weld', workshop_name='welding'
        ),
        'model': SimpleNamespace(model_code='CC7150BA24C'),
        'configuration': SimpleNamespace(configuration='comfort'),
        'engine': SimpleNamespace(engine_code='GW4B15L'),
        'transmission': SimpleNamespace(transmission='4x2'),
    }
    values.update(overrides)
    plan = SimpleNamespace(**values)
    plan.days = [
        make_day('PLD_1', plan.plan_id, date(2026, 11, 2), 87),
        make_day('PLD_2', plan.plan_id, date(2026, 11, 3), 7),
    ]
    return plan


def make_day(plan_day_id, plan_id, plan_date, planned_quantity):
    """Create an ORM day without relying on SQLAlchemy constructor kwargs."""
    day = ProductionPlanDayData()
    day.plan_day_id = plan_day_id
    day.plan_id = plan_id
    day.plan_date = plan_date
    day.planned_quantity = planned_quantity
    return day


def load_dict(schema, payload) -> Dict[str, Any]:
    """Give Marshmallow's dynamic load result a concrete dictionary type."""
    return cast(Dict[str, Any], schema.load(payload))


def valid_changes(**overrides):
    changes = {'quantity': 100}
    changes.update(overrides)
    return changes


def valid_payload(**overrides):
    payload = {
        'changes': valid_changes(),
        'change_reason': 'Correct monthly quantity',
        'expected_version': 2,
    }
    payload.update(overrides)
    return payload


# Schemas

def test_change_schema_accepts_all_supported_fields():
    data = load_dict(PlanChangeSchema(), valid_payload(changes={
        'batch': 'rap2471',
        'batch_date': '2026-12-01',
        'workshop_code': 'as',
        'flow_direction': 'out',
        'line_group': 'B',
        'model_code': 'CC7150BA24C',
        'configuration': 'comfort',
        'engine_code': 'GW4B15L',
        'transmission': '4x2',
        'quantity': 0,
        'comments': None,
        'days': [{'plan_date': '2026-12-02', 'planned_quantity': 0}],
    }))
    assert data['changes']['quantity'] == 0
    assert data['expected_version'] == 2


@pytest.mark.parametrize('field,value', [
    ('batch', ''),
    ('batch', 'X' * 21),
    ('batch_date', '2026-02-30'),
    ('workshop_code', 'engine'),
    ('flow_direction', 'IN'),
    ('line_group', 'C'),
    ('quantity', -1),
    ('quantity', True),
    ('comments', 10),
    ('days', {}),
])
def test_change_schema_rejects_invalid_values(field, value):
    with pytest.raises(ValidationError):
        PlanChangeSchema().load(valid_payload(changes={field: value}))


def test_change_schema_rejects_unknown_and_empty_changes():
    with pytest.raises(ValidationError, match='Unknown fields'):
        PlanChangeSchema().load(valid_payload(changes={'plan_group_id': 'x'}))
    with pytest.raises(ValidationError):
        PlanChangeSchema().load(valid_payload(changes={}))


def test_change_schema_rejects_duplicate_days_and_bad_day_shape():
    days = [
        {'plan_date': '2026-12-01', 'planned_quantity': 1},
        {'plan_date': '2026-12-01', 'planned_quantity': 2},
    ]
    with pytest.raises(ValidationError, match='Duplicate plan_date'):
        PlanChangeSchema().load(valid_payload(changes={'days': days}))
    with pytest.raises(ValidationError):
        PlanChangeSchema().load(valid_payload(changes={
            'days': [{'plan_date': '2026-12-01'}]
        }))


def test_change_schema_accepts_empty_days_to_clear_breakdown():
    data = load_dict(PlanChangeSchema(), valid_payload(changes={'days': []}))
    assert data['changes']['days'] == []


@pytest.mark.parametrize('reason', ['abcd', '   x  ', 'X' * 501])
def test_change_schema_rejects_invalid_reason(reason):
    with pytest.raises(ValidationError):
        PlanChangeSchema().load(valid_payload(change_reason=reason))


def test_schemas_reject_invalid_expected_version():
    with pytest.raises(ValidationError):
        PlanChangeSchema().load(valid_payload(expected_version=0))
    with pytest.raises(ValidationError):
        RollbackSchema().load({'reason': 'Valid reason', 'expected_version': True})


def test_rollback_schema_accepts_valid_payload():
    data = load_dict(RollbackSchema(), {'reason': 'Restore approved plan'})
    assert data['reason'] == 'Restore approved plan'
    assert 'expected_version' not in data


# Reads

def test_get_plan_returns_row_and_uses_targeted_lock(current_plan):
    session = FakeSession([[current_plan]])
    service = ProductionPlanModifyService(session)
    result = service.get_plan(current_plan.plan_id, for_update=True)
    assert result is current_plan
    assert session.unique_count == 1
    for_update_arg = session.statements[0]._for_update_arg
    assert for_update_arg is not None
    assert [
        table.name for table in for_update_arg.of or []
    ] == [ProductionPlanData.__tablename__]


def test_get_plan_missing_raises_not_found():
    service = ProductionPlanModifyService(FakeSession([[]]))
    with pytest.raises(PlanNotFoundError, match='PLN_MISSING'):
        service.get_plan('PLN_MISSING')


def test_get_versions_returns_newest_first(current_plan):
    old = make_plan(plan_id='PLN_OLD', version_number=1, is_current=False)
    session = FakeSession([[current_plan], [current_plan, old]])
    source, versions = ProductionPlanModifyService(session).get_versions(
        current_plan.plan_id
    )
    assert source is current_plan
    assert versions == [current_plan, old]


# Modification

def test_modify_requires_current_version(current_plan):
    current_plan.is_current = False
    service = ProductionPlanModifyService(FakeSession([[current_plan]]))
    with pytest.raises(PlanConflictError, match='Only the current version'):
        service.modify(current_plan.plan_id, valid_payload())


def test_modify_detects_stale_expected_version(current_plan):
    service = ProductionPlanModifyService(FakeSession([[current_plan]]))
    with pytest.raises(PlanConflictError, match='Version conflict'):
        service.modify(current_plan.plan_id, valid_payload(expected_version=1))


def test_modify_noop_does_not_write(current_plan):
    session = FakeSession([[current_plan]])
    result = ProductionPlanModifyService(session).modify(
        current_plan.plan_id,
        valid_payload(changes={'quantity': current_plan.quantity}),
    )
    assert result['is_new_version'] is False
    assert result['plan'] is current_plan
    assert result['changes_applied'] == {}
    assert not session.added
    assert session.flush_count == 0


def test_modify_creates_next_version_and_copies_days(current_plan):
    session = FakeSession([[current_plan]])
    result = ProductionPlanModifyService(session).modify(
        current_plan.plan_id, valid_payload(changes={'quantity': 100})
    )
    new_plan = result['plan']
    assert result['is_new_version'] is True
    assert current_plan.is_current is False
    assert current_plan.superseded_by_plan_id == new_plan.plan_id
    assert current_plan.superseded_reason == 'Correct monthly quantity'
    assert new_plan.plan_group_id == current_plan.plan_group_id
    assert new_plan.version_number == 3
    assert new_plan.quantity == 100
    assert len(new_plan.days) == 2
    assert all(day.plan_id == new_plan.plan_id for day in new_plan.days)
    assert result['changes_applied'] == {'quantity': 100}


def test_modify_replaces_complete_days_and_allows_empty_list(current_plan):
    session = FakeSession([[current_plan]])
    result = ProductionPlanModifyService(session).modify(
        current_plan.plan_id,
        valid_payload(changes={'days': []}),
    )
    assert result['plan'].days == []
    assert result['changes_applied'] == {'days': {}}


def test_modify_ignores_identical_days(current_plan):
    days = [
        {'plan_date': day.plan_date.isoformat(),
         'planned_quantity': day.planned_quantity}
        for day in current_plan.days
    ]
    session = FakeSession([[current_plan]])
    result = ProductionPlanModifyService(session).modify(
        current_plan.plan_id, valid_payload(changes={'days': days})
    )
    assert result['is_new_version'] is False


def test_modify_resolves_all_reference_fields(current_plan):
    workshop = SimpleNamespace(workshop_id='WSP_AS')
    model = SimpleNamespace(model_id='MDL_2')
    configuration = SimpleNamespace(configuration_id='CFG_2')
    engine = SimpleNamespace(engine_id='ENG_2', is_active=True)
    transmission = SimpleNamespace(transmission_id='TRN_2', is_active=True)
    session = FakeSession([
        [current_plan], [workshop], [model], [configuration], [engine],
        [transmission],
    ])
    changes = {
        'workshop_code': 'as', 'model_code': 'cc7150ba24c',
        'configuration': 'COMFORT', 'engine_code': 'gw4b15l',
        'transmission': '4X2',
    }
    result = ProductionPlanModifyService(session).modify(
        current_plan.plan_id, valid_payload(changes=changes)
    )
    new_plan = result['plan']
    assert new_plan.workshop_id == 'WSP_AS'
    assert new_plan.model_id == 'MDL_2'
    assert new_plan.configuration_id == 'CFG_2'
    assert new_plan.engine_id == 'ENG_2'
    assert new_plan.transmission_id == 'TRN_2'


def test_modify_missing_reference_rolls_back_at_endpoint_boundary(current_plan):
    session = FakeSession([[current_plan], []])
    service = ProductionPlanModifyService(session)
    with pytest.raises(ValueError, match='Model .* not found'):
        service.modify(
            current_plan.plan_id,
            valid_payload(changes={'model_code': 'UNKNOWN'}),
        )
    assert current_plan.is_current is True
    assert not session.added


def test_modify_rejects_inactive_engine(current_plan):
    engine = SimpleNamespace(engine_id='ENG_2', is_active=False)
    session = FakeSession([[current_plan], [engine]])
    with pytest.raises(ValueError, match='inactive'):
        ProductionPlanModifyService(session).modify(
            current_plan.plan_id,
            valid_payload(changes={'engine_code': 'GW4B15L'}),
        )


def test_modify_normalizes_batch_and_blank_comment(current_plan):
    session = FakeSession([[current_plan]])
    result = ProductionPlanModifyService(session).modify(
        current_plan.plan_id,
        valid_payload(changes={'batch': ' rap9999 ', 'comments': '  '}),
    )
    assert result['plan'].batch == 'RAP9999'
    assert result['plan'].comments is None


# Rollback

def test_rollback_copies_target_as_new_version(current_plan):
    target = make_plan(
        plan_id='PLN_OLD', version_number=1, is_current=False,
        quantity=50, comments='old',
    )
    target.days = [
        make_day('PLD_OLD', target.plan_id, date(2026, 11, 1), 50)
    ]
    session = FakeSession([[current_plan], [target]])
    result = ProductionPlanModifyService(session).rollback(
        current_plan.plan_id, 1, {'reason': 'Restore old quantity'}
    )
    assert result['is_new_version'] is True
    assert result['plan'].version_number == 3
    assert result['plan'].quantity == 50
    assert result['plan'].comments == 'old'
    assert len(result['plan'].days) == 1
    assert current_plan.is_current is False


def test_rollback_to_current_is_noop(current_plan):
    session = FakeSession([[current_plan], [current_plan]])
    result = ProductionPlanModifyService(session).rollback(
        current_plan.plan_id, 2, {'reason': 'Already current plan'}
    )
    assert result['is_new_version'] is False
    assert not session.added


def test_rollback_missing_target_raises_not_found(current_plan):
    session = FakeSession([[current_plan], []])
    with pytest.raises(PlanNotFoundError, match='Version 9'):
        ProductionPlanModifyService(session).rollback(
            current_plan.plan_id, 9, {'reason': 'Restore missing version'}
        )


# Serialization

def test_serialize_returns_readable_references_and_json_safe_days(current_plan):
    result = ProductionPlanModifyService.serialize(current_plan)
    assert result['workshop_code'] == 'weld'
    assert result['model_code'] == 'CC7150BA24C'
    assert result['configuration'] == 'comfort'
    assert result['batch_date'] == '2026-11-01'
    assert result['days'][0]['plan_date'] == '2026-11-02'
    assert result['total_planned_quantity'] == 94


def test_serialize_versions_can_omit_days(current_plan):
    result = ProductionPlanModifyService.serialize(
        current_plan, include_days=False
    )
    assert 'days' not in result


def test_serialize_changes_converts_date_keys():
    result = ProductionPlanModifyService.serialize_changes({
        'batch_date': date(2026, 12, 1),
        'days': {date(2026, 12, 2): 10},
    })
    assert result == {
        'batch_date': '2026-12-01', 'days': {'2026-12-02': 10}
    }
