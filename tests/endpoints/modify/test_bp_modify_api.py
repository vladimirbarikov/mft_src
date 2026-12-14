# pylint: disable=protected-access  # white-box tests of service internals
"""
Unit tests for BP Modify API business logic (schemas, filter helpers, service).

The Flask layer is covered separately in test_bp_modify_endpoints.py.
No real PostgreSQL is touched: FakeSession serves canned rows and
tracks write operations (add / execute / commit / close).

Version: 1.0.1
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-11
Last Modified: 2026-12-14
License: MIT
Status: Development
"""
from datetime import datetime

import pytest
from marshmallow import ValidationError

from database.database import (
    BreakpointData,
    NotificationData,
    PartToBreakpoint,
    PartToModel,
)
from endpoints.modify.bp_modify_api import (
    BreakpointModifySchema,
    StatusChangeSchema,
    NotificationSchema,
    BPModifyService,
    _parse_filters,
    _row_matches,
    _parse_pagination,
)


# ========================================================================
# FIXTURES
# ========================================================================

@pytest.fixture(scope='module')
def bp_modify_flask_app():
    """
    Module-scoped Flask app, reused from the import-time create_modify_app().

    Only needed for the three _parse_pagination tests, which must run
    inside a request context (they read request.args).
    """
    from endpoints.modify.bp_modify_api import flask_app as app
    app.config['TESTING'] = True
    return app


@pytest.fixture
def bp_svc(make_modify_service):
    """BPModifyService backed by the fake session."""
    return make_modify_service(BPModifyService)


def _make_bp(**overrides) -> BreakpointData:
    """
    BreakpointData instance with the header fields the API reads/writes.

    Uses attribute assignment instead of kwargs because SQLAlchemy
    Declarative builds __init__ dynamically (invisible to static
    analysers); the same pattern used in test_mft_modify_api.py for
    PartData.
    """
    bp = BreakpointData()
    bp.breakpoint_id = 'BPT_1'
    bp.breakpoint_number = 'BP001'
    bp.breakpoint_date_plan = datetime(2026, 1, 15)
    bp.breakpoint_status = 'approved'
    bp.batch_plan = None
    bp.batch_fact = None
    bp.batch_feedback = None
    bp.description_ru = None
    bp.description_ch = None
    bp.solution_ru = None
    bp.solution_ch = None
    bp.comments = None
    bp.change_domain = None
    bp.change_nature = None
    bp.created_by_user_id = None
    bp.updated_by_user_id = None
    for key, value in overrides.items():
        setattr(bp, key, value)
    return bp


def _make_notification(**overrides) -> NotificationData:
    """NotificationData instance with all fields the API reads."""
    n = NotificationData()
    n.notification_id = 'NTF_1'
    n.breakpoint_id = 'BPT_1'
    n.notification_date = datetime(2026, 1, 20).date()
    n.unproduced_batches_note = None
    n.source_file = None
    n.approved_file = None
    n.feedback_file = None
    n.created_at = datetime(2026, 1, 20, 9, 0, 0)
    for key, value in overrides.items():
        setattr(n, key, value)
    return n


def _make_ptb(**overrides) -> PartToBreakpoint:
    """PartToBreakpoint instance with all leg / relationship attributes."""
    ptb = PartToBreakpoint()
    ptb.old_part_id = None
    ptb.new_part_id = None
    ptb.breakpoint_id = 'BPT_1'
    ptb.model_id = 'MDL_1'
    ptb.configuration_id = 'CFG_1'
    ptb.stock_3029 = None
    ptb.production_part_disposal = None
    ptb.interchangeable = None
    ptb.old_part = None
    ptb.new_part = None
    ptb.model = None
    ptb.configuration = None
    ptb.line = None
    ptb.supplier = None
    for key, value in overrides.items():
        setattr(ptb, key, value)
    return ptb


# ========================================================================
# BreakpointModifySchema
# ========================================================================

def test_modify_schema_accepts_valid_payload():
    schema = BreakpointModifySchema()
    data = schema.load({
        'changes': {'description_ru': 'New description'},
        'change_reason': 'Corrected typo',
    })
    assert isinstance(data, dict)
    assert data['changes'] == {'description_ru': 'New description'}
    assert data['change_reason'] == 'Corrected typo'


def test_modify_schema_rejects_empty_changes():
    schema = BreakpointModifySchema()
    with pytest.raises(ValidationError):
        schema.load({'changes': {}, 'change_reason': 'reason text'})


def test_modify_schema_rejects_short_reason():
    schema = BreakpointModifySchema()
    with pytest.raises(ValidationError):
        schema.load({'changes': {'description_ru': 'X'}, 'change_reason': 'abc'})


def test_modify_schema_validate_changes_rejects_unknown_field():
    """Direct call — see test below for why schema.load() doesn't invoke it."""
    with pytest.raises(ValidationError, match='Invalid fields'):
        BreakpointModifySchema.validate_changes(
            {'changes': {'breakpoint_number': 'HACKED'}}
        )


def test_modify_schema_validate_changes_accepts_null_clear():
    """NULL is allowed: it clears a nullable column."""
    BreakpointModifySchema.validate_changes({'changes': {'description_ru': None}})


def test_modify_schema_validate_changes_rejects_bad_date():
    with pytest.raises(ValidationError, match='ISO 8601'):
        BreakpointModifySchema.validate_changes(
            {'changes': {'breakpoint_date_plan': 'not-a-date'}}
        )


def test_modify_schema_load_does_not_validate_changes_field_names():
    """
    Documents current behavior: `validate_changes` is a plain
    staticmethod, NOT registered via @validates, so unknown field names
    inside `changes` slip through schema.load().
    """
    schema = BreakpointModifySchema()
    data = schema.load({
        'changes': {'bogus_field': 'x'},
        'change_reason': 'reason text',
    })
    assert isinstance(data, dict)
    assert data['changes'] == {'bogus_field': 'x'}


# ========================================================================
# StatusChangeSchema / NotificationSchema
# ========================================================================

def test_status_schema_accepts_published():
    schema = StatusChangeSchema()
    data = schema.load({'target_status': 'published'})
    assert isinstance(data, dict)
    assert data['target_status'] == 'published'


def test_status_schema_rejects_invalid_target():
    schema = StatusChangeSchema()
    with pytest.raises(ValidationError):
        schema.load({'target_status': 'approved'})


def test_notification_schema_accepts_valid():
    schema = NotificationSchema()
    data = schema.load({'notification_date': '2026-01-20'})
    assert isinstance(data, dict)
    assert data['notification_date'] == '2026-01-20'


def test_notification_schema_requires_date():
    schema = NotificationSchema()
    with pytest.raises(ValidationError):
        schema.load({})


# ========================================================================
# _parse_filters
# ========================================================================

def test_parse_filters_bp_level_text():
    bp_flt, row_flt = _parse_filters({'bp_no': 'BP001'})
    assert bp_flt == [
        {'key': 'bp_no', 'op': 'text', 'kind': 'text', 'value': 'BP001'}
    ]
    assert row_flt == []


def test_parse_filters_row_level_text():
    bp_flt, row_flt = _parse_filters({'part_no_before': '0912'})
    assert bp_flt == []
    assert row_flt == [
        {'key': 'part_no_before', 'op': 'text', 'kind': 'text', 'value': '0912'}
    ]


def test_parse_filters_enum():
    bp_flt, _ = _parse_filters({'status': 'approved'})
    assert bp_flt == [
        {'key': 'status', 'op': 'eq', 'kind': 'enum', 'value': 'approved'}
    ]


def test_parse_filters_numeric_range():
    _, row_flt = _parse_filters({'quantity_per_box_before_min': '10'})
    assert row_flt == [
        {'key': 'quantity_per_box_before', 'op': 'min',
         'kind': 'number', 'value': 10.0}
    ]


def test_parse_filters_date_range_pushed_to_bp():
    bp_flt, _ = _parse_filters({'change_date_min': '2026-01-01'})
    assert bp_flt == [
        {'key': 'change_date', 'op': 'min',
         'kind': 'date', 'value': '2026-01-01'}
    ]


def test_parse_filters_rejects_unknown_key():
    with pytest.raises(ValueError, match='Unknown filter'):
        _parse_filters({'bogus_filter': 'x'})


def test_parse_filters_rejects_bad_numeric():
    with pytest.raises(ValueError, match='must be numeric'):
        _parse_filters({'quantity_per_box_before_min': 'abc'})


def test_parse_filters_skips_pagination_keys():
    bp_flt, row_flt = _parse_filters({'limit': '50', 'offset': '10'})
    assert bp_flt == []
    assert row_flt == []


# ========================================================================
# _row_matches
# ========================================================================

def test_row_matches_text_substring():
    row = {'part_no_before': '09120006'}
    flt = [{'key': 'part_no_before', 'op': 'text', 'kind': 'text', 'value': '0912'}]
    assert _row_matches(row, flt) is True


def test_row_matches_enum_exact():
    row = {'status': 'approved'}
    flt = [{'key': 'status', 'op': 'eq', 'kind': 'enum', 'value': 'approved'}]
    assert _row_matches(row, flt) is True


def test_row_matches_none_fails():
    row = {'part_no_before': None}
    flt = [{'key': 'part_no_before', 'op': 'text', 'kind': 'text', 'value': 'x'}]
    assert _row_matches(row, flt) is False


def test_row_matches_numeric_range():
    row = {'quantity_per_box_before': 100}
    flt = [{'key': 'quantity_per_box_before', 'op': 'min',
            'kind': 'number', 'value': 50.0}]
    assert _row_matches(row, flt) is True


# ========================================================================
# _parse_pagination  (needs a Flask request context)
# ========================================================================

def test_parse_pagination_defaults(bp_modify_flask_app):
    with bp_modify_flask_app.test_request_context('/?x=1'):
        assert _parse_pagination() == (100, 0)


def test_parse_pagination_clamps_limit(bp_modify_flask_app):
    with bp_modify_flask_app.test_request_context('/?limit=9999'):
        assert _parse_pagination() == (500, 0)


def test_parse_pagination_negative_offset_clamped(bp_modify_flask_app):
    with bp_modify_flask_app.test_request_context('/?offset=-5'):
        assert _parse_pagination() == (100, 0)


# ========================================================================
# Lookup helpers
# ========================================================================

def test_get_breakpoint_found(bp_svc, fake_session):
    fake_session.set_rows(BreakpointData, [_make_bp()])
    bp = bp_svc.get_breakpoint('BP001')
    assert bp is not None
    assert bp.breakpoint_number == 'BP001'


def test_get_breakpoint_not_found(bp_svc, fake_session):
    fake_session.set_rows(BreakpointData, [])
    assert bp_svc.get_breakpoint('MISSING') is None


def test_get_ptb_rows_returns_all(bp_svc, fake_session):
    fake_session.set_rows(PartToBreakpoint, [
        _make_ptb(old_part_id='P1'),
        _make_ptb(old_part_id='P2'),
    ])
    rows = bp_svc.get_ptb_rows('BPT_1')
    assert len(rows) == 2


def test_get_notification_found(bp_svc, fake_session):
    fake_session.set_rows(NotificationData, [_make_notification()])
    n = bp_svc.get_notification('BPT_1')
    assert n is not None
    assert n.notification_id == 'NTF_1'


def test_get_notification_not_found(bp_svc, fake_session):
    fake_session.set_rows(NotificationData, [])
    assert bp_svc.get_notification('BPT_1') is None


# ========================================================================
# _change_type / _numeric
# ========================================================================

@pytest.mark.parametrize('old_id,new_id,expected', [
    (None, 'P1', 'ADD'),
    ('P1', None, 'DELETE'),
    ('P1', 'P1', 'UPDATE'),
    ('P1', 'P2', 'REPLACE'),
])
def test_change_type(old_id, new_id, expected):
    ptb = _make_ptb(old_part_id=old_id, new_part_id=new_id)
    assert BPModifyService._change_type(ptb) == expected


def test_numeric_conversion():
    assert BPModifyService._numeric(None) is None
    assert BPModifyService._numeric(10) == 10.0
    assert BPModifyService._numeric(10.5) == 10.5


# ========================================================================
# apply_header_changes
# ========================================================================

def test_apply_header_changes_updated():
    bp = _make_bp(description_ru='Old')
    applied = BPModifyService.apply_header_changes(bp, {'description_ru': 'New'})
    assert bp.description_ru == 'New'
    assert applied['description_ru'] == {'old': 'Old', 'new': 'New'}


def test_apply_header_changes_no_actual_change():
    bp = _make_bp(description_ru='Same')
    applied = BPModifyService.apply_header_changes(bp, {'description_ru': 'Same'})
    assert applied == {}
    assert bp.description_ru == 'Same'


def test_apply_header_changes_null_clear():
    bp = _make_bp(comments='Existing')
    applied = BPModifyService.apply_header_changes(bp, {'comments': None})
    assert bp.comments is None
    assert applied['comments'] == {'old': 'Existing', 'new': None}


def test_apply_header_changes_date_string():
    bp = _make_bp(breakpoint_date_plan=datetime(2026, 1, 1))
    applied = BPModifyService.apply_header_changes(
        bp, {'breakpoint_date_plan': '2026-02-01T00:00:00'}
    )
    assert bp.breakpoint_date_plan == datetime(2026, 2, 1)
    assert applied['breakpoint_date_plan']['old'] == '2026-01-01T00:00:00'
    assert applied['breakpoint_date_plan']['new'] == '2026-02-01T00:00:00'


# ========================================================================
# apply_breakpoint_changes
# ========================================================================

def test_apply_breakpoint_changes_deactivates_and_activates(bp_svc, fake_session):
    """
    REPLACE: ptb with old+new. Verifies deactivation, "mark part inactive"
    (count = 0), created link, and the summary tracks rowcounts.
    """
    fake_session.set_rows(PartToBreakpoint, [
        _make_ptb(old_part_id='PRT_OLD', new_part_id='PRT_NEW')
    ])
    fake_session.set_execute_rowcount(1)

    summary = bp_svc.apply_breakpoint_changes(_make_bp())

    assert summary['transitions_processed'] == 1
    assert summary['deactivated_links'] == 1
    assert summary['parts_marked_inactive'] == 1
    assert summary['created_links'] == 1
    assert summary['activated_links'] == 0
    # 3 raw UPDATEs: deactivate_ptm + mark_part_inactive + clear_part
    assert len(fake_session.executed) >= 3
    assert any(isinstance(o, PartToModel) for o in fake_session.added)


def test_apply_breakpoint_changes_add_only(bp_svc, fake_session):
    """ADD-only ptb (no old_part_id): no deactivation, one created link."""
    fake_session.set_rows(PartToBreakpoint, [
        _make_ptb(old_part_id=None, new_part_id='PRT_NEW')
    ])
    fake_session.set_execute_rowcount(0)

    summary = bp_svc.apply_breakpoint_changes(_make_bp())

    assert summary['transitions_processed'] == 1
    assert summary['deactivated_links'] == 0
    assert summary['created_links'] == 1
    # Only the "clear part deactivation" UPDATE runs for the new leg
    assert len(fake_session.executed) == 1


# ========================================================================
# build_layout_rows — column contract
# ========================================================================

def test_build_layout_rows_column_contract(bp_svc):
    """Verify the assembled row has the expected 90 columns."""
    bp = _make_bp()
    ptb = _make_ptb(old_part_id='PRT_OLD', new_part_id='PRT_NEW')

    rows = bp_svc.build_layout_rows(bp, [ptb])

    assert len(rows) == 1
    row = rows[0]
    # Exact key count — prevents accidental column drops/additions
    assert len(row) == 90
    # Spot-check the most important keys
    assert row['change_type'] == 'REPLACE'
    assert row['bp_no'] == 'BP001'
    assert row['status'] == 'approved'
    # Sub-blocks default to None when all entities are None
    assert row['part_no_before'] is None
    assert row['part_no_after'] is None
    assert row['box_type_before'] is None
    assert row['box_type_after'] is None
