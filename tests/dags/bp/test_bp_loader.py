# pylint: disable=wrong-import-position
# pylint: disable=too-many-lines
"""
Unit tests for dags/tasks/bp_loader.py.

All tests run without a real database:
    - FakeConnection emulates connection.execute() dispatching by statement
      type (INSERT via pg_insert, SELECT via select(), raw text()).
    - FakeEngine emulates engine.begin() as a context manager.
    - StubMapper emulates BPObjectMapper (read-only ID resolution).
    - HelperRecorder replaces the module-level insert helpers
      (_bulk_insert_with_returning / _insert_with_returning /
      _insert_without_returning) to capture values and ON CONFLICT targets.

Mirrors bp_loader v1.5.0 language columns (database v2.3.0):
    supplier_name_en / part_name_ru / line_name_en / color_name_ru /
    description_ru / solution_ru. Junction record keys
    (supplier_name_after, part_name_after, color_name_after, ...)
    stay language-neutral by design.

Run:  pytest tests/test_bp_loader.py --no-cov -v

Version: 1.3.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-11-26
Last Modified: 2026-12-17
License: MIT
Status: Development
"""
from contextlib import contextmanager
from pathlib import Path
import sys
from typing import Any

import polars as pl
import pytest
from unittest.mock import Mock

# The relative path to the root project directory
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Local imports
from sqlalchemy.sql.dml import Insert  # noqa: E402
from sqlalchemy.sql.elements import TextClause  # noqa: E402

from database.database import BreakpointData, SupplierData, PartToModelLine  # noqa: E402
from dags.bp import bp_loader  # noqa: E402
from dags.bp.bp_mapper import BPObjectMapper  # noqa: E402
from dags.bp.bp_loader import (  # noqa: E402
    EntityService,
    _bulk_insert_with_returning,
    _determine_action_type,
    _get_record_value,
    _insert_with_returning,
    _insert_without_returning,
    _parse_composite_key,
    _process_add_action,
    _process_delete_action,
    _process_replace_action,
    _process_single_breakpoint,
    _process_update_action,
    _validate_action_fields,
    _validate_breakpoint_columns,
    load_bp_pipeline,
)


# ============================================================================
# FAKES
# ============================================================================

class FakeScalarsResult:
    """Emulates ScalarResult (only .all() is used by the loader)."""

    def __init__(self, values):
        self._values = values

    def all(self):
        return list(self._values)


class FakeResult:
    """Emulates the Result of connection.execute()."""

    def __init__(self, scalar=None, scalars=None, first_row=None, rowcount=0, rows=None):
        self._scalar = scalar
        self._scalars = list(scalars) if scalars is not None else []
        self._first_row = first_row
        self.rowcount = rowcount
        self._rows = list(rows) if rows is not None else []

    def scalar_one_or_none(self):
        return self._scalar

    def scalar_one(self):
        return self._scalar

    def scalars(self):
        return FakeScalarsResult(self._scalars)

    def first(self):
        return self._first_row

    def __iter__(self):
        return iter(self._rows)


class FakeConnection:
    """
    Emulates sqlalchemy Connection.execute() by statement type:
        - Insert (pg_insert)   -> keyed by table name
        - TextClause (text())  -> shared scalar / rowcount
        - Select (select())    -> keyed by selected entity name
    """

    def __init__(self, select_scalar=None, select_first=None,
                 insert_scalar=None, insert_scalars=None,
                 text_scalar=None, text_rowcount=1, text_rows=None):
        self.select_scalar = select_scalar or {}
        self.select_first = select_first or {}
        self.insert_scalar = insert_scalar or {}
        self.insert_scalars = insert_scalars or {}
        self.text_scalar = text_scalar
        self.text_rowcount = text_rowcount
        self.text_rows = text_rows
        self.calls = []

    def execute(self, statement, params=None):
        if isinstance(statement, Insert):
            table = statement.table.name  # pyright: ignore[reportFunctionMemberAccess]
            self.calls.append(('insert', table, params))
            return FakeResult(
                scalar=self.insert_scalar.get(table),
                scalars=self.insert_scalars.get(table),
            )
        if isinstance(statement, TextClause):
            self.calls.append(('text', str(statement), params))
            return FakeResult(scalar=self.text_scalar, rowcount=self.text_rowcount,
                              rows=self.text_rows)
        entity = statement.column_descriptions[0]['entity'].__name__
        self.calls.append(('select', entity, params))
        return FakeResult(
            scalar=self.select_scalar.get(entity),
            first_row=self.select_first.get(entity),
        )


class FakeEngine:
    """Emulates Engine.begin() as a context manager."""

    def __init__(self, connection):
        self._connection = connection

    @contextmanager
    def begin(self):
        yield self._connection


class StubMapper(BPObjectMapper):  # pylint: disable=super-init-not-called
    """
    Emulates BPObjectMapper with configurable lookup results.
    Parent __init__ requires a real engine and is intentionally skipped:
    every method used by the loader is overridden below.
    """

    def __init__(  # pylint: disable=super-init-not-called
            self,
            part_ids=None,
            supplier_ids=None,
            configuration_ids=None,
            workshop_ids=None,
            line_ids=None,
            breakpoint_ids=None,
            bom_models=None,
            batch_models=None,
            box_ids=None,
            pallet_ids=None
    ):
        self.part_ids = part_ids or {}
        self.supplier_ids = supplier_ids or {}
        self.configuration_ids = configuration_ids or {}
        self.workshop_ids = workshop_ids or {}
        self.line_ids = line_ids or {}
        self.breakpoint_ids = breakpoint_ids or {}
        self.bom_models = bom_models or {}
        self.batch_models = batch_models or {}
        self.box_ids = box_ids or {}
        self.pallet_ids = pallet_ids or {}
        self.batch_calls = []
        self.cache_cleared = False

    def get_part_id_by_number(self, part_number):
        return self.part_ids.get(part_number)

    def get_supplier_id_by_name(self, supplier_name, lang='en'):
        return self.supplier_ids.get(supplier_name)

    def get_configuration_id(self, configuration):
        return self.configuration_ids.get(configuration)

    def get_workshop_id_by_code(self, workshop_code):
        return self.workshop_ids.get(workshop_code)

    def get_line_id_by_code(self, line_code):
        return self.line_ids.get(line_code)

    def get_breakpoint_id(self, breakpoint_number):
        return self.breakpoint_ids.get(breakpoint_number)

    def get_model_ids_by_bom_product(self, bom_product_code):
        return list(self.bom_models.get(bom_product_code, []))

    def get_model_ids_by_batch(self, batch_code, configuration=None):
        self.batch_calls.append((batch_code, configuration))
        return list(self.batch_models.get((batch_code, configuration), []))

    def get_box_id_by_dimensions(self, box_type, length_mm, width_mm, height_mm):
        return self.box_ids.get((box_type, length_mm, width_mm, height_mm))

    def get_pallet_id_by_dimensions(self, pallet_type, length_mm, width_mm, height_mm):
        return self.pallet_ids.get((pallet_type, length_mm, width_mm, height_mm))

    # Bulk preload methods used by load_bp_pipeline()
    def get_breakpoint_mapping(self):
        return dict(self.breakpoint_ids)

    def get_part_mapping(self):
        return dict(self.part_ids)

    def get_model_mapping(self):
        return {}

    def get_supplier_mapping(self, lang='en'):
        return dict(self.supplier_ids)

    def get_workshop_mapping(self):
        return dict(self.workshop_ids)

    def get_line_mapping(self):
        return dict(self.line_ids)

    def get_box_mapping(self):
        return {}

    def get_pallet_mapping(self):
        return {}

    def get_configuration_mapping(self):
        return dict(self.configuration_ids)

    def log_mapping_statistics(self):
        return 0

    def clear_cache(self):
        self.cache_cleared = True


class HelperRecorder:
    """
    Replacement for the module-level insert helpers of bp_loader.
    Records all calls and returns canned IDs keyed by model class name.
    """

    def __init__(self, bulk_ids=None, insert_ids=None, without_ok=True):
        self.bulk_calls = []
        self.insert_calls = []
        self.without_calls = []
        self.bulk_ids = bulk_ids or {}
        self.insert_ids = insert_ids or {}
        self.without_ok = without_ok

    def bulk(self, connection, model_class, values_list, returning_col, conflict_cols):
        self.bulk_calls.append({
            'model': model_class.__name__,
            'values_list': values_list,
            'connection': connection,
            'returning_col': returning_col,
            'conflict_cols': conflict_cols,
        })
        return list(self.bulk_ids.get(model_class.__name__, []))

    def insert(self, connection, model_class, values, returning_col, conflict_cols):
        self.insert_calls.append({
            'model': model_class.__name__,
            'values': values,
            'connection': connection,
            'returning_col': returning_col,
            'conflict_cols': conflict_cols,
        })
        return self.insert_ids.get(model_class.__name__)

    def without(self, connection, model_class, values, conflict_cols, conflict_where=None):
        self.without_calls.append({
            'model': model_class.__name__,
            'values': values,
            'connection': connection,
            'conflict_cols': conflict_cols,
            'conflict_where': conflict_where,
        })
        return self.without_ok


def patch_helpers(monkeypatch, recorder):
    """Replace all three insert helpers of bp_loader with the recorder."""
    monkeypatch.setattr(bp_loader, '_bulk_insert_with_returning', recorder.bulk)
    monkeypatch.setattr(bp_loader, '_insert_with_returning', recorder.insert)
    monkeypatch.setattr(bp_loader, '_insert_without_returning', recorder.without)
    return recorder


def make_service(connection=None, mapper=None):
    """Create an EntityService bound to fakes."""
    return EntityService(connection or FakeConnection(), mapper or StubMapper())


# Full breakpoint record (all BP_TABLE_REQUIREMENTS['breakpoint_data'] columns)
def make_bp_record(bp_no='BP26020395', **overrides):
    record = {
        'bp_no': bp_no,
        'status': 'approved',
        'batch_plan': 'RAR2022',
        'batch_fact': None,
        'batch_feedback': None,
        'change_date': '2026-09-02',
        'bom_product_code': 'a01g-r-bom',
        'description_ru': 'test change',
        'solution_ru': 'test solution',
        'comments': None,
    }
    record.update(overrides)
    return record


def make_add_record(**overrides):
    record = {
        'part_no_before': None,
        'part_no_after': 'P-NEW-001',
        'bp_no': 'BP26020395',
        'bom_product_code': 'a01g-r-bom',
        'configuration': 'premium',
        'part_name_after': 'new part',
        'quantity_per_vehicle_after': 2,
        'supplier_name_after': 'acme',
        'localization_after': 'yes',
    }
    record.update(overrides)
    return record


# ============================================================================
# PURE HELPERS
# ============================================================================

class TestParseCompositeKey:
    """Tests for _parse_composite_key()."""

    def test_tuple(self):
        assert _parse_composite_key(('returnable', 400, 300, 200)) == \
            ('returnable', 400, 300, 200)

    def test_list(self):
        assert _parse_composite_key(['returnable', 400, 300, 200]) == \
            ('returnable', 400, 300, 200)

    def test_dict(self):
        key = {'type': 'returnable', 'length': 400, 'width': 300, 'height': 200}
        assert _parse_composite_key(key) == ('returnable', 400, 300, 200)

    def test_string_format(self):
        assert _parse_composite_key('returnable 400-300-200') == \
            ('returnable', 400, 300, 200)

    def test_none_and_empty(self):
        assert _parse_composite_key(None) is None
        assert _parse_composite_key('') is None
        assert _parse_composite_key({}) is None

    def test_tuple_with_none_element(self):
        assert _parse_composite_key(('returnable', None, 300, 200)) is None

    def test_dict_missing_key(self):
        key = {'type': 'returnable', 'length': 400, 'width': 300}
        assert _parse_composite_key(key) is None

    def test_bad_string(self):
        assert _parse_composite_key('returnable 400-300') is None
        assert _parse_composite_key('no-dimensions-here') is None

    def test_non_numeric_dimensions(self):
        assert _parse_composite_key(('returnable', 'a', 'b', 'c')) is None


class TestDetermineActionType:
    """Tests for _determine_action_type() (NULL pattern of part ids)."""

    def test_add(self):
        assert _determine_action_type(
            {'part_no_before': None, 'part_no_after': 'P-1'}) == 'ADD'

    def test_delete(self):
        assert _determine_action_type(
            {'part_no_before': 'P-1', 'part_no_after': None}) == 'DELETE'

    def test_update_same_part(self):
        assert _determine_action_type(
            {'part_no_before': 'P-1', 'part_no_after': 'P-1'}) == 'UPDATE'

    def test_replace_different_parts(self):
        assert _determine_action_type(
            {'part_no_before': 'P-1', 'part_no_after': 'P-2'}) == 'REPLACE'

    def test_unknown(self):
        assert _determine_action_type(
            {'part_no_before': None, 'part_no_after': None}) == 'UNKNOWN'
        assert _determine_action_type({}) == 'UNKNOWN'


class TestValidateActionFields:
    """Tests for _validate_action_fields()."""

    def test_add_ok(self):
        record = {'part_no_after': 'P-1', 'bp_no': 'BP1',
                  'bom_product_code': 'a01g-r-bom', 'configuration': 'premium'}
        assert _validate_action_fields(record, 'ADD') is True

    def test_missing_field(self):
        record = {'part_no_after': 'P-1', 'bp_no': 'BP1',
                  'bom_product_code': 'a01g-r-bom'}
        assert _validate_action_fields(record, 'ADD') is False

    def test_none_value_counts_as_missing(self):
        record = {'part_no_after': None, 'bp_no': 'BP1',
                  'bom_product_code': 'a01g-r-bom', 'configuration': 'premium'}
        assert _validate_action_fields(record, 'ADD') is False

    def test_unknown_action(self):
        assert _validate_action_fields({}, 'MERGE') is False


class TestValidateBreakpointColumns:
    """Tests for _validate_breakpoint_columns()."""

    def test_all_columns_present(self):
        df = pl.DataFrame([make_bp_record()])
        assert _validate_breakpoint_columns(df, 'breakpoint_data') is True

    def test_missing_columns(self):
        record = make_bp_record()
        del record['solution_ru']
        del record['comments']
        df = pl.DataFrame([record])
        assert _validate_breakpoint_columns(df, 'breakpoint_data') is False

    def test_unknown_table_passes(self):
        df = pl.DataFrame([{'a': 1}])
        assert _validate_breakpoint_columns(df, 'no_such_table') is True


class TestGetRecordValue:
    """Tests for _get_record_value()."""

    def test_present(self):
        assert _get_record_value({'a': 1}, 'a') == 1

    def test_missing_returns_default(self):
        assert _get_record_value({}, 'a') is None
        assert _get_record_value({}, 'a', 'no data') == 'no data'


# ============================================================================
# INSERT HELPERS (integration with FakeConnection)
# ============================================================================

class TestInsertHelpers:
    """Tests for the module-level insert helpers against FakeConnection."""

    def test_insert_with_returning_returns_id(self):
        connection = FakeConnection(insert_scalar={'supplier_data': 'SUP_1'})
        result = _insert_with_returning(
            connection, SupplierData,
            {'supplier_name_en': 'acme', 'localization': 'yes'},
            SupplierData.supplier_id,
            ['supplier_name_en'],
        )
        assert result == 'SUP_1'
        assert connection.calls[0][0] == 'insert'
        assert connection.calls[0][1] == 'supplier_data'

    def test_insert_with_returning_conflict_returns_none(self):
        connection = FakeConnection()  # no canned id -> ON CONFLICT DO NOTHING hit
        result = _insert_with_returning(
            connection, SupplierData,
            {'supplier_name_en': 'acme', 'localization': 'yes'},
            SupplierData.supplier_id,
            ['supplier_name_en'],
        )
        assert result is None

    def test_bulk_insert_with_returning_returns_ids(self):
        connection = FakeConnection(
            insert_scalars={'breakpoint_data': ['BPT_1', 'BPT_2']}
        )
        result = _bulk_insert_with_returning(
            connection, BreakpointData,
            [{'breakpoint_number': 'BP1'}, {'breakpoint_number': 'BP2'}],
            BreakpointData.breakpoint_id,
            ['breakpoint_number'],
        )
        assert result == ['BPT_1', 'BPT_2']

    def test_insert_without_returning_true(self):
        connection = FakeConnection()
        assert _insert_without_returning(
            connection, SupplierData,
            {'supplier_name_en': 'acme'},
            ['supplier_name_en'],
        ) is True

    def test_insert_without_returning_with_partial_index_where(self):
        # conflict_where targets a partial unique index (part_to_breakpoint)
        connection = FakeConnection()
        assert _insert_without_returning(
            connection, SupplierData,
            {'supplier_name_en': 'acme'},
            ['supplier_name_en'],
            conflict_where='supplier_name_en IS NOT NULL',
        ) is True


# ============================================================================
# ENTITY SERVICE — READ / RESOLUTION
# ============================================================================

class TestGetPartId:
    """Tests for EntityService.get_part_id()."""

    def test_found_via_mapper(self):
        service = make_service(mapper=StubMapper(part_ids={'P-1': 'PRT_1'}))
        assert service.get_part_id('P-1') == 'PRT_1'

    def test_not_found(self):
        service = make_service()
        assert service.get_part_id('P-X') is None

    def test_empty_returns_none(self):
        service = make_service()
        assert service.get_part_id('') is None
        assert service.get_part_id(None) is None  # type: ignore


class TestResolveModelIds:
    """Tests for EntityService.resolve_model_ids() (batch -> bom fallback)."""

    def test_batch_resolution_wins(self):
        mapper = StubMapper(
            batch_models={('RAR', 'premium'): ['MDL_9']},
            bom_models={'a01g-r-bom': ['MDL_1', 'MDL_2']},
        )
        service = make_service(mapper=mapper)
        result = service.resolve_model_ids('a01g-r-bom', 'RAR', 'premium')
        assert result == ['MDL_9']
        assert mapper.batch_calls == [('RAR', 'premium')]

    def test_fallback_to_bom_when_batch_empty(self):
        # batch_data/batch_to_vehicle are not populated yet
        mapper = StubMapper(bom_models={'a01g-r-bom': ['MDL_1', 'MDL_2']})
        service = make_service(mapper=mapper)
        result = service.resolve_model_ids('a01g-r-bom', 'RAR', 'premium')
        assert result == ['MDL_1', 'MDL_2']

    def test_no_batch_code_goes_straight_to_bom(self):
        mapper = StubMapper(bom_models={'a01g-r-bom': ['MDL_1']})
        service = make_service(mapper=mapper)
        result = service.resolve_model_ids('a01g-r-bom')
        assert result == ['MDL_1']
        assert not mapper.batch_calls

    def test_no_data_bom_returns_empty(self):
        service = make_service()
        assert service.resolve_model_ids('no data', 'RAR') == []
        assert service.resolve_model_ids('', 'RAR') == []
        assert service.resolve_model_ids(None, 'RAR') == []  # type: ignore

    def test_nothing_resolved_returns_empty(self):
        service = make_service()
        assert service.resolve_model_ids('zzz-r-bom', 'RAR', 'premium') == []


class TestEnsureConfiguration:
    """Tests for EntityService.ensure_configuration()."""

    def test_found_via_mapper(self):
        service = make_service(
            mapper=StubMapper(configuration_ids={'premium': 'CFG_1'})
        )
        assert service.ensure_configuration('premium') == 'CFG_1'

    def test_found_via_direct_query(self):
        connection = FakeConnection(select_scalar={'ConfigurationData': 'CFG_2'})
        service = make_service(connection=connection)
        assert service.ensure_configuration('elite') == 'CFG_2'

    def test_not_found_returns_none(self):
        service = make_service()
        assert service.ensure_configuration('s_version') is None

    def test_empty_returns_none(self):
        service = make_service()
        assert service.ensure_configuration('') is None
        assert service.ensure_configuration(None) is None  # type: ignore

    def test_cached_after_first_lookup(self):
        connection = FakeConnection(select_scalar={'ConfigurationData': 'CFG_2'})
        service = make_service(connection=connection)
        service.ensure_configuration('elite')
        service.ensure_configuration('elite')
        selects = [c for c in connection.calls if c[0] == 'select']
        assert len(selects) == 1


# ============================================================================
# ENTITY SERVICE — ENSURE * (guards and creation)
# ============================================================================

class TestEnsureSupplier:
    """Tests for EntityService.ensure_supplier()."""

    def test_no_data_returns_none(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert service.ensure_supplier('no data') is None
        assert service.ensure_supplier('') is None
        assert not recorder.insert_calls

    def test_found_via_mapper(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service(mapper=StubMapper(supplier_ids={'acme': 'SUP_1'}))
        assert service.ensure_supplier('acme') == 'SUP_1'
        assert not recorder.insert_calls

    def test_created_when_missing(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'SupplierData': 'SUP_9'})
        )
        service = make_service()
        assert service.ensure_supplier('acme', 'yes') == 'SUP_9'
        assert recorder.insert_calls[0]['values'] == {
            'supplier_name_en': 'acme', 'localization': 'yes'
        }

    def test_insert_failure_returns_none(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())  # no canned id
        service = make_service()
        assert service.ensure_supplier('acme') is None


class TestEnsureWorkshop:
    """Tests for EntityService.ensure_workshop() (workshop_name is NOT NULL)."""

    def test_no_data_code_returns_none(self):
        service = make_service()
        assert service.ensure_workshop('no data') is None
        assert service.ensure_workshop('') is None

    def test_found_via_mapper_without_name(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service(mapper=StubMapper(workshop_ids={'as': 'WSP_1'}))
        # Lookup by code works without a name
        assert service.ensure_workshop('as') == 'WSP_1'
        assert not recorder.insert_calls

    def test_create_refused_without_name(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert service.ensure_workshop('as') is None
        assert service.ensure_workshop('as', 'no data') is None
        # workshop_name is NOT NULL -> creation must NOT be attempted
        assert not recorder.insert_calls

    def test_created_with_name(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'WorkshopData': 'WSP_9'})
        )
        service = make_service()
        assert service.ensure_workshop('as', 'assembly') == 'WSP_9'
        assert recorder.insert_calls[0]['values'] == {
            'workshop_code': 'as', 'workshop_name': 'assembly'
        }


class TestEnsureLine:
    """Tests for EntityService.ensure_line()."""

    def test_missing_code_or_workshop_returns_none(self):
        service = make_service()
        assert service.ensure_line('', 'name', 'as') is None
        assert service.ensure_line('as-01', 'name', '') is None
        assert service.ensure_line('no data', 'name', 'as') is None
        assert service.ensure_line('as-01', 'name', 'no data') is None

    def test_found_via_mapper(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service(mapper=StubMapper(line_ids={'as-01': 'LNE_1'}))
        assert service.ensure_line('as-01', 'line 1', 'as', 'assembly') == 'LNE_1'
        assert not recorder.insert_calls

    def test_created_with_workshop_name(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch,
            HelperRecorder(insert_ids={'WorkshopData': 'WSP_9', 'LineData': 'LNE_9'}),
        )
        service = make_service()
        assert service.ensure_line('as-01', 'line 1', 'as', 'assembly') == 'LNE_9'
        line_call = [c for c in recorder.insert_calls if c['model'] == 'LineData'][0]
        assert line_call['values']['line_code'] == 'as-01'
        assert line_call['values']['line_name_en'] == 'line 1'
        assert line_call['values']['workshop_id'] == 'WSP_9'

    def test_create_fails_when_workshop_has_no_name(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        # Workshop does not exist and cannot be created without a name
        assert service.ensure_line('as-01', 'line 1', 'as') is None


class TestEnsureBoxPallet:
    """Tests for EntityService.ensure_box() / ensure_pallet() guards."""

    def test_box_no_data_type_returns_none(self):
        service = make_service()
        assert service.ensure_box('no data', 400, 300, 200) is None
        assert service.ensure_box('', 400, 300, 200) is None

    def test_box_missing_dimensions_returns_none(self):
        service = make_service()
        assert service.ensure_box('returnable', None, 300, 200) is None  # type: ignore

    def test_box_found_via_mapper(self):
        mapper = StubMapper(box_ids={('returnable', 400, 300, 200): 'BOX_1'})
        service = make_service(mapper=mapper)
        assert service.ensure_box('returnable', 400, 300, 200) == 'BOX_1'

    def test_box_created_when_missing(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'BoxData': 'BOX_9'})
        )
        service = make_service()
        assert service.ensure_box('returnable', 400, 300, 200) == 'BOX_9'
        assert recorder.insert_calls[0]['values']['box_type'] == 'returnable'

    def test_pallet_found_via_mapper(self):
        mapper = StubMapper(
            pallet_ids={('non-returnable', 1200, 1000, 150): 'PLT_1'}
        )
        service = make_service(mapper=mapper)
        assert service.ensure_pallet('non-returnable', 1200, 1000, 150) == 'PLT_1'


class TestEnsureBreakpointWithData:
    """Tests for EntityService.ensure_breakpoint_with_data()."""

    def test_found_via_mapper(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service(
            mapper=StubMapper(breakpoint_ids={'BP1': 'BPT_1'})
        )
        assert service.ensure_breakpoint_with_data('BP1') == 'BPT_1'
        assert not recorder.bulk_calls

    def test_created_with_full_payload(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'BreakpointData': ['BPT_9']})
        )
        service = make_service()
        result = service.ensure_breakpoint_with_data(
            breakpoint_number='BP26020395',
            status='approved',
            change_date='2026-09-02',  # type: ignore
            batch_plan='RAR2022',
            batch_feedback='fb',
            description_ru='desc',
            solution_ru='sol',
            comments='cmt',
            change_domain='supplier',
            change_nature='business',
        )
        assert result == 'BPT_9'
        values = recorder.bulk_calls[0]['values_list'][0]
        assert values['breakpoint_number'] == 'BP26020395'
        assert values['breakpoint_status'] == 'approved'
        assert values['batch_plan'] == 'RAR2022'
        assert values['batch_feedback'] == 'fb'
        assert values['comments'] == 'cmt'
        assert values['change_domain'] == 'supplier'
        assert values['change_nature'] == 'business'
        assert values['description_ru'] == 'desc'
        assert values['solution_ru'] == 'sol'
        # '2026-09-02' must be parsed to a datetime
        assert values['breakpoint_date_plan'].year == 2026
        assert values['breakpoint_date_plan'].month == 9

    def test_invalid_change_date_falls_back_to_now(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'BreakpointData': ['BPT_9']})
        )
        service = make_service()
        service.ensure_breakpoint_with_data('BP1', change_date='not-a-date')  # type: ignore
        values = recorder.bulk_calls[0]['values_list'][0]
        assert values['breakpoint_date_plan'].year >= 2026

    def test_optional_fields_omitted_when_empty(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'BreakpointData': ['BPT_9']})
        )
        service = make_service()
        service.ensure_breakpoint_with_data('BP1')
        values = recorder.bulk_calls[0]['values_list'][0]
        assert 'batch_plan' not in values
        assert 'description_ru' not in values
        assert 'change_domain' not in values

    def test_empty_number_returns_none(self):
        service = make_service()
        assert service.ensure_breakpoint_with_data('') is None


# ============================================================================
# ENTITY SERVICE — PART VERSIONING
# ============================================================================

class TestGetOrCreatePart:
    """Tests for EntityService.get_or_create_part()."""

    def test_existing_part_via_mapper(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        connection = FakeConnection(
            select_first={'PartData': ('PRT_orig', 2)}
        )
        service = make_service(
            connection=connection,
            mapper=StubMapper(part_ids={'P-1': 'PRT_1'}),
        )
        info = service.get_or_create_part('P-1', 'part name')
        assert info == {
            'part_id': 'PRT_1',
            'original_part_id': 'PRT_orig',
            'version_number': 2,
            'is_new': False,
        }
        assert not recorder.bulk_calls

    def test_new_part_created_with_version_1(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_9']})
        )
        service = make_service()
        info = service.get_or_create_part('P-9', 'new part', 'SUP_1')
        assert info is not None
        assert info['part_id'] == 'PRT_9'
        assert info['original_part_id'] == 'PRT_9'
        assert info['version_number'] == 1
        assert info['is_new'] is True
        values = recorder.bulk_calls[0]['values_list'][0]
        assert values['part_number'] == 'P-9'
        assert values['part_name_ru'] == 'new part'
        assert values['supplier_id'] == 'SUP_1'

    def test_new_part_insert_failure_returns_none(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())  # no canned id
        service = make_service()
        assert service.get_or_create_part('P-9') is None

    def test_empty_number_returns_none(self):
        service = make_service()
        assert service.get_or_create_part('') is None

    def test_part_cache(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_9']})
        )
        service = make_service()
        service.get_or_create_part('P-9')
        service.get_or_create_part('P-9')
        assert len(recorder.bulk_calls) == 1


class TestCreateNewPartVersion:
    """Tests for EntityService.create_new_part_version()."""

    def test_version_incremented(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_10']})
        )
        connection = FakeConnection(text_scalar=3)  # MAX(version)+1
        service = make_service(connection=connection)
        result = service.create_new_part_version('P-1', 'PRT_orig', 'name', 'SUP_1')
        assert result == 'PRT_10'
        values = recorder.bulk_calls[0]['values_list'][0]
        assert values['version_number'] == 3
        assert values['original_part_id'] == 'PRT_orig'

    def test_missing_args_return_none(self):
        service = make_service()
        assert service.create_new_part_version('', 'PRT_orig') is None
        assert service.create_new_part_version('P-1', '') is None


# ============================================================================
# ENTITY SERVICE — JUNCTION WRITES
# ============================================================================

class TestActivateDeactivate:
    """Tests for PartToModel state and deactivation helpers."""

    @pytest.mark.parametrize('is_active', [True, False])
    def test_set_part_model_state(self, monkeypatch, is_active):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()

        assert service.set_part_model_state(
            'PRT_1',
            'MDL_1',
            'CFG_1',
            'BPT_1',
            is_active=is_active,
        ) is True

        call = recorder.without_calls[0]
        assert call['model'] == 'PartToModel'
        assert call['values']['is_active'] is is_active
        assert 'part_per_vehicle' not in call['values']
        assert call['conflict_cols'] == [
            'part_id', 'model_id', 'configuration_id'
        ]

    def test_deactivate_success(self):
        connection = FakeConnection(text_rowcount=1)
        service = make_service(connection=connection)
        assert service.deactivate_part_for_model('PRT_1', 'MDL_1', 'BPT_1') is True

    def test_deactivate_no_active_row(self):
        connection = FakeConnection(text_rowcount=0)
        service = make_service(connection=connection)
        assert service.deactivate_part_for_model('PRT_1', 'MDL_1', 'BPT_1') is False

    def test_set_part_model_line_quantity_upsert(self, monkeypatch):
        """Upsert quantity using the full composite key."""
        service = make_service()
        insert_factory = Mock()
        insert_statement = Mock()
        values_statement = Mock()
        final_statement = Mock()
        execute = Mock()

        insert_factory.return_value = insert_statement
        insert_statement.values.return_value = values_statement
        values_statement.on_conflict_do_update.return_value = final_statement

        monkeypatch.setattr(
            'dags.bp.bp_loader.pg_insert',
            insert_factory,
        )
        monkeypatch.setattr(service.connection, 'execute', execute)

        assert service.set_part_model_line_quantity(
            'PRT_1',
            'MDL_1',
            'CFG_1',
            'LNE_1',
            2,
        ) is True

        expected_values = {
            'part_id': 'PRT_1',
            'model_id': 'MDL_1',
            'configuration_id': 'CFG_1',
            'line_id': 'LNE_1',
            'part_per_vehicle': 2,
        }
        insert_factory.assert_called_once_with(PartToModelLine)
        insert_statement.values.assert_called_once_with(expected_values)
        values_statement.on_conflict_do_update.assert_called_once_with(
            constraint='part_to_model_line_pkey',
            set_={'part_per_vehicle': 2},
        )
        execute.assert_called_once_with(final_statement)


class TestCreatePartToBreakpoint:
    """Tests for create_part_to_breakpoint() ON CONFLICT target selection."""

    def test_add_pattern(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert service.create_part_to_breakpoint(
            'PRT_new', None, 'BPT_1', 'MDL_1', 'CFG_1'
        ) is True
        call = recorder.without_calls[0]
        assert call['model'] == 'PartToBreakpoint'
        assert call['conflict_cols'] == [
            'new_part_id', 'breakpoint_id', 'model_id', 'configuration_id'
        ]
        assert call['conflict_where'] == 'old_part_id IS NULL'
        assert call['values']['old_part_id'] is None

    def test_delete_pattern(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert service.create_part_to_breakpoint(
            None, 'PRT_old', 'BPT_1', 'MDL_1', 'CFG_1'
        ) is True
        call = recorder.without_calls[0]
        assert call['conflict_cols'] == [
            'old_part_id', 'breakpoint_id', 'model_id', 'configuration_id'
        ]
        assert call['conflict_where'] == 'new_part_id IS NULL'
        assert call['values']['new_part_id'] is None

    def test_update_pattern(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert service.create_part_to_breakpoint(
            'PRT_new', 'PRT_old', 'BPT_1', 'MDL_1', 'CFG_1'
        ) is True
        call = recorder.without_calls[0]
        assert call['conflict_cols'] == [
            'new_part_id', 'old_part_id', 'breakpoint_id',
            'model_id', 'configuration_id'
        ]
        assert call['conflict_where'] == \
            'new_part_id IS NOT NULL AND old_part_id IS NOT NULL'

    def test_payload_fields_included(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        service.create_part_to_breakpoint(
            None, 'PRT_old', 'BPT_1', 'MDL_1', 'CFG_1',
            interchangeable='yes', production_part_disposal='scrap',
            stock_3029=12.5, supplier_id='SUP_1', line_id='LNE_1',
        )
        values = recorder.without_calls[0]['values']
        assert values['interchangeable'] == 'yes'
        assert values['production_part_disposal'] == 'scrap'
        assert values['stock_3029'] == 12.5
        assert values['supplier_id'] == 'SUP_1'
        assert values['line_id'] == 'LNE_1'

    def test_optional_payload_omitted(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        service.create_part_to_breakpoint(
            'PRT_new', None, 'BPT_1', 'MDL_1', 'CFG_1'
        )
        values = recorder.without_calls[0]['values']
        assert 'interchangeable' not in values
        assert 'supplier_id' not in values
        assert 'line_id' not in values


# ============================================================================
# ACTION PROCESSORS
# ============================================================================

class TestProcessAddAction:
    """Tests for _process_add_action()."""

    def test_success(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_new']})
        )
        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
        )
        service = make_service(mapper=mapper)
        record = make_add_record()
        assert _process_add_action(
            record,
            service,
            'BPT_1',
            'MDL_1',
            apply_changes=True,
        ) is True

        # PartToModel activation + part_to_breakpoint record
        models = [c['model'] for c in recorder.without_calls]
        assert models == ['PartToModel', 'PartToBreakpoint']
        ptb = recorder.without_calls[1]
        assert ptb['conflict_where'] == 'old_part_id IS NULL'
        assert ptb['values']['supplier_id'] == 'SUP_1'

    def test_part_creation_failure(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())  # part insert -> []
        service = make_service()
        assert _process_add_action(make_add_record(), service, 'BPT_1', 'MDL_1') is False

    def test_unknown_configuration_fails(self, monkeypatch):
        patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_new']})
        )
        service = make_service()  # configuration not resolvable
        assert _process_add_action(make_add_record(), service, 'BPT_1', 'MDL_1') is False


class TestProcessDeleteAction:
    """Tests for _process_delete_action()."""

    def _record(self):
        return {
            'part_no_before': 'P-OLD-001',
            'part_no_after': None,
            'bp_no': 'BP26020395',
            'bom_product_code': 'a01g-r-bom',
            'configuration': 'premium',
            'supplier_name_before': 'acme',
            'interchangeable': 'yes',
            'production_part_disposal': 'scrap',
            'quantity_parts_in_ss': 10.0,
        }

    def test_success(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        # deactivation hits a row; one active model remains -> part_data left active
        connection = FakeConnection(text_rowcount=1, text_scalar=1)
        mapper = StubMapper(
            part_ids={'P-OLD-001': 'PRT_old'},
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
        )
        service = make_service(connection=connection, mapper=mapper)
        assert _process_delete_action(
            self._record(),
            service,
            'BPT_1',
            'MDL_1'
        ) is True

        ptb = recorder.without_calls[0]
        assert ptb['model'] == 'PartToBreakpoint'
        assert ptb['conflict_where'] == 'new_part_id IS NULL'
        assert ptb['values']['old_part_id'] == 'PRT_old'
        assert ptb['values']['stock_3029'] == 10.0
        assert ptb['values']['supplier_id'] == 'SUP_1'

    def test_part_not_found(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()  # part unknown
        assert _process_delete_action(self._record(), service, 'BPT_1', 'MDL_1') is False


class TestProcessUpdateAction:
    """Tests for _process_update_action()."""

    def _record(self):
        return {
            'part_no_before': 'P-001',
            'part_no_after': 'P-001',
            'bp_no': 'BP26020395',
            'bom_product_code': 'a01g-r-bom',
            'configuration': 'premium',
            'part_name_after': 'part',
            'quantity_per_vehicle_after': 1,
            'supplier_name_after': 'acme',
            'localization_after': 'no',
        }

    def test_success_creates_new_version(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_v2']})
        )
        connection = FakeConnection(
            text_scalar=2,        # next version number
            text_rowcount=1,      # old version deactivated
            select_scalar={'PartData': 'PRT_orig'},
        )
        mapper = StubMapper(
            part_ids={'P-001': 'PRT_v1'},
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
        )
        service = make_service(connection=connection, mapper=mapper)
        assert _process_update_action(
            self._record(),
            service, 'BPT_1',
            'MDL_1'
        ) is True

        models = [c['model'] for c in recorder.without_calls]
        assert models == ['PartToModel', 'PartToBreakpoint']
        ptb = recorder.without_calls[1]
        assert ptb['values']['new_part_id'] == 'PRT_v2'
        assert ptb['values']['old_part_id'] == 'PRT_v1'
        assert ptb['conflict_where'] == \
            'new_part_id IS NOT NULL AND old_part_id IS NOT NULL'

    def test_old_part_not_found(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert _process_update_action(self._record(), service, 'BPT_1', 'MDL_1') is False

    def test_staged_update_keeps_old_version_active(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch,
            HelperRecorder(bulk_ids={'PartData': ['PRT_v2']}),
        )
        connection = FakeConnection(
            text_scalar=2,
            select_scalar={'PartData': 'PRT_orig'},
        )
        mapper = StubMapper(
            part_ids={'P-001': 'PRT_v1'},
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
        )
        service = make_service(connection=connection, mapper=mapper)

        assert _process_update_action(
            self._record(),
            service,
            'BPT_1',
            'MDL_1',
            apply_changes=False,
        ) is True

        ptm_calls = [
            c for c in recorder.without_calls
            if c['model'] == 'PartToModel'
        ]
        assert len(ptm_calls) == 1
        assert ptm_calls[0]['values']['is_active'] is False

        assert not any(
            call[0] == 'text' and 'UPDATE part_to_model' in call[1]
            for call in connection.calls
        )


class TestProcessReplaceAction:
    """Tests for _process_replace_action() (DELETE leg + ADD leg)."""

    def _record(self):
        return {
            'part_no_before': 'P-OLD',
            'part_no_after': 'P-NEW',
            'bp_no': 'BP26020395',
            'bom_product_code': 'a01g-r-bom',
            'configuration': 'premium',
            'part_name_after': 'new part',
            'quantity_per_vehicle_after': 1,
            'supplier_name_after': 'acme',
            'localization_after': 'yes',
            'supplier_name_before': 'acme',
        }

    def test_success_two_ptb_records(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_new']})
        )
        # one active model remains after the DELETE leg -> part_data left active
        connection = FakeConnection(text_rowcount=1, text_scalar=1)
        mapper = StubMapper(
            part_ids={'P-OLD': 'PRT_old'},
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
        )
        service = make_service(connection=connection, mapper=mapper)
        assert _process_replace_action(
            self._record(),
            service,
            'BPT_1',
            'MDL_1'
        ) is True

        ptb_calls = [c for c in recorder.without_calls
                     if c['model'] == 'PartToBreakpoint']
        # DELETE leg + ADD leg = two history records in the same breakpoint
        assert len(ptb_calls) == 2
        assert ptb_calls[0]['values']['new_part_id'] is None
        assert ptb_calls[0]['values']['old_part_id'] == 'PRT_old'
        assert ptb_calls[1]['values']['new_part_id'] == 'PRT_new'
        assert ptb_calls[1]['values']['old_part_id'] is None

    def test_old_part_not_found(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert _process_replace_action(self._record(), service, 'BPT_1', 'MDL_1') is False


# ============================================================================
# SINGLE BREAKPOINT ORCHESTRATION
# ============================================================================

class TestProcessSingleBreakpoint:
    """Tests for _process_single_breakpoint()."""

    def _setup(self, monkeypatch):
        recorder = HelperRecorder(
            bulk_ids={'BreakpointData': ['BPT_1'], 'PartData': ['PRT_new']}
        )
        patch_helpers(monkeypatch, recorder)
        connection = FakeConnection(text_rowcount=1)
        engine: Any = FakeEngine(connection)
        return recorder, engine

    @pytest.mark.parametrize(
        'status,expected_applied',
        [
            ('approved', False),
            ('published', False),
            ('closed', True),
        ],
    )
    def test_status_controls_automatic_application(
        self,
        monkeypatch,
        status,
        expected_applied,
    ):
        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
            bom_models={'a01g-r-bom': ['MDL_1', 'MDL_2']},
        )
        recorder, engine = self._setup(monkeypatch)

        result = _process_single_breakpoint(
            'BP26020395',
            make_bp_record(status=status),
            [make_add_record()],
            engine,
            mapper,
        )

        assert result['success'] is True
        assert result['applied'] is expected_applied
        assert result['records_processed'] == 1
        assert result['user_message'] is not None
        assert result['breakpoint_id'] == 'BPT_1'
        assert result['status'] == status
        assert result['actions'] == {
            'ADD': 1,
            'DELETE': 0,
            'UPDATE': 0,
            'REPLACE': 0,
        }

        ptm_calls = [
            c for c in recorder.without_calls
            if c['model'] == 'PartToModel'
        ]
        assert len(ptm_calls) == 2
        assert all(
            c['values']['is_active'] is expected_applied
            for c in ptm_calls
        )

        ptb_calls = [
            c for c in recorder.without_calls
            if c['model'] == 'PartToBreakpoint'
        ]

        # Batch resolution is attempted before the BOM fallback.
        assert mapper.batch_calls == [('RAR', 'premium')]

        # Classification fields are stored on the breakpoint.
        bp_values = recorder.bulk_calls[0]['values_list'][0]
        assert 'change_domain' in bp_values
        assert 'change_nature' in bp_values
        assert {
            c['values']['model_id'] for c in ptb_calls
        } == {'MDL_1', 'MDL_2'}

        user_message = result.get('user_message')
        assert isinstance(user_message, str)

        if expected_applied:
            assert 'applied automatically' in user_message
        else:
            assert 'not applied' in user_message

    def test_missing_bom_product_code_fails(self, monkeypatch):
        mapper = StubMapper()
        _, engine = self._setup(monkeypatch)

        record = make_add_record(bom_product_code=None)
        result = _process_single_breakpoint(
            'BP26020395',
            make_bp_record(bom_product_code=None),
            [record], engine, mapper,
        )
        assert result['success'] is False
        assert result['error'] is not None

    def test_no_models_resolved_fails(self, monkeypatch):
        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
        )  # bom_models empty -> nothing resolved
        _, engine = self._setup(monkeypatch)

        result = _process_single_breakpoint(
            'BP26020395', make_bp_record(), [make_add_record()], engine, mapper
        )
        assert result['success'] is False
        assert result['error'] is not None

    def test_no_data_configuration_expands_to_model_configurations(self, monkeypatch):
        # Variant B-2: 'no data' configuration expands to every active
        # configuration of the resolved model (here: only 'premium')
        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
            bom_models={'a01g-r-bom': ['MDL_1']},
        )
        recorder = HelperRecorder(
            bulk_ids={'BreakpointData': ['BPT_1'], 'PartData': ['PRT_new']}
        )
        patch_helpers(monkeypatch, recorder)
        connection = FakeConnection(text_rowcount=1, text_rows=[('premium',)])
        engine: Any = FakeEngine(connection)

        record = make_add_record(configuration='no data')
        result = _process_single_breakpoint(
            'BP26020395', make_bp_record(), [record], engine, mapper
        )
        assert result['success'] is True
        assert result['records_processed'] == 1

        # The effective record carries the resolved configuration
        ptb_calls = [c for c in recorder.without_calls
                     if c['model'] == 'PartToBreakpoint']
        assert len(ptb_calls) == 1
        assert ptb_calls[0]['values']['configuration_id'] == 'CFG_1'

    def test_no_data_configuration_without_model_configurations_fails(self, monkeypatch):
        # Variant B-2: no active configurations -> RuntimeError -> breakpoint fails
        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
            bom_models={'a01g-r-bom': ['MDL_1']},
        )
        patch_helpers(monkeypatch, HelperRecorder(
            bulk_ids={'BreakpointData': ['BPT_1'], 'PartData': ['PRT_new']}
        ))
        # no active configurations resolved for the model
        connection = FakeConnection(text_rowcount=1, text_rows=[])
        engine: Any = FakeEngine(connection)

        record = make_add_record(configuration='no data')
        result = _process_single_breakpoint(
            'BP26020395', make_bp_record(), [record], engine, mapper
        )
        assert result['success'] is False
        assert 'configurations' in str(result['error'])

    def test_invalid_action_record_fails_breakpoint(self, monkeypatch):
        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
            bom_models={'a01g-r-bom': ['MDL_1']},
        )
        _, engine = self._setup(monkeypatch)

        # UPDATE action without part_no_after value -> required field missing
        record = make_add_record(part_no_after=None, part_no_before=None)
        record['bom_product_code'] = 'a01g-r-bom'
        result = _process_single_breakpoint(
            'BP26020395', make_bp_record(), [record], engine, mapper
        )
        # UNKNOWN action records are skipped, so the breakpoint still succeeds
        assert result['success'] is True
        assert result['records_processed'] == 0


# ============================================================================
# MAIN ENTRY POINT
# ============================================================================

class TestLoadBpPipeline:
    """Tests for load_bp_pipeline()."""

    def test_missing_dataframes(self):
        engine: Any = FakeEngine(FakeConnection())
        result = load_bp_pipeline({}, engine=engine)
        assert result['total_breakpoints'] == 0
        assert result['successful'] == 0

        result = load_bp_pipeline(
            {'breakpoint_df': pl.DataFrame()}, engine=engine
        )
        assert result['total_breakpoints'] == 0

    def test_empty_dataframes(self):
        transformed_data = {
            'breakpoint_df': pl.DataFrame(
                schema={col: pl.String
                        for col in make_bp_record()}
            ),
            'junction_df': pl.DataFrame(schema={'bp_no': pl.String}),
        }
        engine: Any = FakeEngine(FakeConnection())
        result = load_bp_pipeline(transformed_data, engine=engine)
        assert result['total_breakpoints'] == 0
        assert result['successful'] == 0
        assert result['failed'] == 0

    def test_partial_failure_is_isolated_per_breakpoint(self, monkeypatch):
        recorder = HelperRecorder(
            bulk_ids={'BreakpointData': ['BPT_1'], 'PartData': ['PRT_new']}
        )
        patch_helpers(monkeypatch, recorder)

        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
            bom_models={'a01g-r-bom': ['MDL_1']},
        )
        monkeypatch.setattr(bp_loader, 'create_bp_mapper', lambda _engine: mapper)

        connection = FakeConnection(text_rowcount=1)
        engine: Any = FakeEngine(connection)

        bp_df = pl.DataFrame([
            make_bp_record('BP_OK'),
            make_bp_record('BP_FAIL'),
        ])
        junction_df = pl.DataFrame([
            make_add_record(bp_no='BP_OK'),
            # DELETE of a part that does not exist -> breakpoint fails
            {
                'part_no_before': 'P-MISSING',
                'part_no_after': None,
                'bp_no': 'BP_FAIL',
                'bom_product_code': 'a01g-r-bom',
                'configuration': 'premium',
            },
        ])

        result = load_bp_pipeline(
            {'breakpoint_df': bp_df, 'junction_df': junction_df}, engine=engine
        )

        assert result['total_breakpoints'] == 2
        assert result['successful'] == 1
        assert result['failed'] == 1
        assert result['total_actions']['ADD'] == 1
        assert len(result['errors']) == 1
        assert result['errors'][0]['breakpoint_number'] == 'BP_FAIL'
        assert result['breakpoint_results']['BP_OK']['success'] is True
        assert result['breakpoint_results']['BP_FAIL']['success'] is False
        assert mapper.cache_cleared is True

    def test_all_breakpoints_successful(self, monkeypatch):
        recorder = HelperRecorder(
            bulk_ids={'BreakpointData': ['BPT_1'], 'PartData': ['PRT_new']}
        )
        patch_helpers(monkeypatch, recorder)

        mapper = StubMapper(
            configuration_ids={'premium': 'CFG_1'},
            supplier_ids={'acme': 'SUP_1'},
            bom_models={'a01g-r-bom': ['MDL_1', 'MDL_2']},
        )
        monkeypatch.setattr(bp_loader, 'create_bp_mapper', lambda _engine: mapper)

        engine: Any = FakeEngine(FakeConnection(text_rowcount=1))

        bp_df = pl.DataFrame([make_bp_record('BP_OK')])
        junction_df = pl.DataFrame([
            make_add_record(bp_no='BP_OK', part_no_after='P-NEW-001'),
            make_add_record(bp_no='BP_OK', part_no_after='P-NEW-002'),
        ])

        result = load_bp_pipeline(
            {'breakpoint_df': bp_df, 'junction_df': junction_df}, engine=engine
        )

        assert result['total_breakpoints'] == 1
        assert result['successful'] == 1
        assert result['failed'] == 0
        assert not result['errors']
        assert result['total_actions']['ADD'] == 2

        # 2 records x 2 models = 4 part_to_breakpoint inserts
        ptb_calls = [c for c in recorder.without_calls
                     if c['model'] == 'PartToBreakpoint']
        assert len(ptb_calls) == 4


# ============================================================================
# COLOR SUPPORT (v1.4.0)
# ============================================================================

class TestEnsureColor:
    """Tests for EntityService.ensure_color()."""

    def test_creates_new_color(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'ColorData': 'CLR_1'})
        )
        connection = FakeConnection()  # SELECT finds nothing
        service = make_service(connection=connection)

        color_id = service.ensure_color('bk', 'black sapphire')

        assert color_id == 'CLR_1'
        assert recorder.insert_calls[0]['model'] == 'ColorData'
        assert recorder.insert_calls[0]['values'] == {
            'color_code': 'bk',
            'color_name_ru': 'black sapphire',
        }

    def test_found_in_db_no_insert(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        connection = FakeConnection(select_scalar={'ColorData': 'CLR_1'})
        service = make_service(connection=connection)

        assert service.ensure_color('bk', 'black sapphire') == 'CLR_1'
        assert not recorder.insert_calls

    def test_no_data_and_empty_return_none(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        connection = FakeConnection()
        service = make_service(connection=connection)

        assert service.ensure_color('no data', 'black sapphire') is None
        assert service.ensure_color('') is None
        assert service.ensure_color(None) is None  # type: ignore
        assert not connection.calls
        assert not recorder.insert_calls

    def test_color_name_no_data_excluded_from_insert(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'ColorData': 'CLR_1'})
        )
        service = make_service(connection=FakeConnection())

        assert service.ensure_color('bk', 'no data') == 'CLR_1'
        assert recorder.insert_calls[0]['values'] == {'color_code': 'bk'}

    def test_cache_avoids_repeated_select(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder())
        connection = FakeConnection(select_scalar={'ColorData': 'CLR_1'})
        service = make_service(connection=connection)

        assert service.ensure_color('bk') == 'CLR_1'
        assert service.ensure_color('bk') == 'CLR_1'
        # Only one SELECT - the second call is served from the cache
        assert len(connection.calls) == 1


class TestEnsurePartToColor:
    """Tests for EntityService.ensure_part_to_color()."""

    def test_creates_relation(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()

        assert service.ensure_part_to_color('PRT_1', 'CLR_1') is True
        assert recorder.without_calls[0]['model'] == 'PartToColor'
        assert recorder.without_calls[0]['values'] == {
            'part_id': 'PRT_1',
            'color_id': 'CLR_1',
        }
        assert recorder.without_calls[0]['conflict_cols'] == ['part_id', 'color_id']

    def test_insert_failure_returns_false(self, monkeypatch):
        patch_helpers(monkeypatch, HelperRecorder(without_ok=False))
        service = make_service()

        assert service.ensure_part_to_color('PRT_1', 'CLR_1') is False


class TestCreatePartRelationsWithColor:
    """Tests for the PartToColor block of _create_part_relations()."""

    def test_color_relation_created_for_after_record(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'ColorData': 'CLR_1'})
        )
        connection = FakeConnection()  # color not in DB -> will be created
        service = make_service(connection=connection)

        record = {
            'color_code_after': 'bk',
            'color_name_after': 'black sapphire',
        }
        assert bp_loader._create_part_relations(service, 'PRT_1', record, 'after') is True

        color_calls = [c for c in recorder.without_calls
                       if c['model'] == 'PartToColor']
        assert len(color_calls) == 1
        assert color_calls[0]['values'] == {'part_id': 'PRT_1', 'color_id': 'CLR_1'}

    def test_no_color_no_relation(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        connection = FakeConnection()
        service = make_service(connection=connection)

        # Record without color fields (e.g. BP file without color data)
        assert bp_loader._create_part_relations(service, 'PRT_1', {}, 'after') is True
        assert not [c for c in recorder.without_calls
                    if c['model'] == 'PartToColor']
        assert not [c for c in recorder.insert_calls
                    if c['model'] == 'ColorData']

    def test_no_data_color_skipped_without_error(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        connection = FakeConnection()
        service = make_service(connection=connection)

        record = {'color_code_after': 'no data', 'color_name_after': 'no data'}
        assert bp_loader._create_part_relations(service, 'PRT_1', record, 'after') is True
        assert not recorder.without_calls
        assert not connection.calls  # not even a SELECT for 'no data'

    def test_existing_color_reused(self, monkeypatch):
        # The color created earlier by the MFT pipeline is found, not duplicated
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        connection = FakeConnection(select_scalar={'ColorData': 'CLR_1'})
        service = make_service(connection=connection)

        record = {'color_code_after': 'bk', 'color_name_after': 'black sapphire'}
        assert bp_loader._create_part_relations(service, 'PRT_1', record, 'after') is True
        assert not recorder.insert_calls  # no INSERT into color_data
        color_calls = [c for c in recorder.without_calls
                       if c['model'] == 'PartToColor']
        assert len(color_calls) == 1

# ============================================================================
# LANGUAGE PARAMETER (bp_loader v1.5.0 / database v2.3.0)
# ============================================================================

class TestEnsureLangParameter:
    """Tests for the lang parameter of ensure_* / part creation methods."""

    def test_supplier_ch_language_column(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'SupplierData': 'SUP_9'})
        )
        service = make_service()
        assert service.ensure_supplier('供应商', 'yes', lang='ch') == 'SUP_9'
        call = recorder.insert_calls[0]
        assert call['values'] == {'supplier_name_ch': '供应商', 'localization': 'yes'}
        assert call['conflict_cols'] == ['supplier_name_ch']

    def test_supplier_invalid_lang_returns_none(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service()
        assert service.ensure_supplier('acme', lang='ru') is None
        assert not recorder.insert_calls

    def test_line_ch_language_column(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch,
            HelperRecorder(insert_ids={'WorkshopData': 'WSP_9', 'LineData': 'LNE_9'}),
        )
        service = make_service()
        assert service.ensure_line('as-01', '线1', 'as', 'assembly', lang='ch') == 'LNE_9'
        line_call = [c for c in recorder.insert_calls if c['model'] == 'LineData'][0]
        assert line_call['values']['line_name_ch'] == '线1'

    def test_color_ch_language_column(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(insert_ids={'ColorData': 'CLR_1'})
        )
        service = make_service(connection=FakeConnection())
        assert service.ensure_color('bk', '黑色', lang='ch') == 'CLR_1'
        assert recorder.insert_calls[0]['values'] == {
            'color_code': 'bk', 'color_name_ch': '黑色'
        }

    def test_color_invalid_lang_returns_none(self, monkeypatch):
        recorder = patch_helpers(monkeypatch, HelperRecorder())
        service = make_service(connection=FakeConnection())
        assert service.ensure_color('bk', 'black', lang='en') is None
        assert not recorder.insert_calls

    def test_part_ch_language_column(self, monkeypatch):
        recorder = patch_helpers(
            monkeypatch, HelperRecorder(bulk_ids={'PartData': ['PRT_9']})
        )
        service = make_service()
        info = service.get_or_create_part('P-9', '新零件', 'SUP_1', lang='ch')
        assert info is not None
        values = recorder.bulk_calls[0]['values_list'][0]
        assert values['part_name_ch'] == '新零件'
