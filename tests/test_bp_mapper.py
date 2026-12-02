# pylint: disable=wrong-import-position
# pylint: disable=protected-access
"""
Unit tests for dags/tasks/bp_mapper.py.

All tests run without a real database: a FakeSession emulates the two
access patterns used by BPObjectMapper:
    - session.query(<cols>).all()          (standard + composite mappings)
    - session.execute(select(...))          (batch-based model resolution)
      .scalars().all()

Covers bp_mapper v1.2.0 supplier language columns (database v2.3.0):
    get_supplier_id_by_name() / get_supplier_mapping() take lang
    ('en' -> supplier_name_en, 'ch' -> supplier_name_ch).

Run:  pytest tests/test_bp_mapper.py --no-cov -v

Version: 1.1.0
Created: 2026-11-26
Last Modified: 2026-12-02
"""
from pathlib import Path
import sys

# The relative path to the root project directory
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Local imports
from dags.tasks.bp_mapper import BPObjectMapper  # noqa: E402


# ============================================================================
# FAKES
# ============================================================================

class FakeQuery:
    """Emulates sqlalchemy.orm.Query (only .all() is used by the mapper)."""

    def __init__(self, rows):
        self._rows = rows

    def all(self):
        return list(self._rows)


class FakeScalars:
    """Emulates ScalarResult (only .all() is used by the mapper)."""

    def __init__(self, values):
        self._values = values

    def all(self):
        return list(self._values)


class FakeExecuteResult:
    """Emulates the Result of session.execute(select(...))."""

    def __init__(self, values):
        self._values = values

    def scalars(self):
        return FakeScalars(self._values)


class FakeSession:
    """
    Emulates sqlalchemy.orm.Session for BPObjectMapper.

    query(*columns) dispatches by the entity of the first column and
    returns rows from query_rows[entity_name].

    execute(stmt) dispatches by the entity of the first selected column
    and returns scalar values from execute_values[entity_name].
    """

    def __init__(self, query_rows=None, execute_values=None):
        self.query_rows = query_rows or {}
        self.execute_values = execute_values or {}
        self.query_calls = 0
        self.execute_calls = 0

    def query(self, *columns):
        self.query_calls += 1
        entity = columns[0].class_.__name__
        return FakeQuery(self.query_rows.get(entity, []))

    def execute(self, statement):
        self.execute_calls += 1
        entity = statement.column_descriptions[0]['entity'].__name__
        return FakeExecuteResult(self.execute_values.get(entity, []))


def make_mapper(query_rows=None, execute_values=None):
    """Create a BPObjectMapper bound to a FakeSession."""
    session = FakeSession(query_rows=query_rows, execute_values=execute_values)
    return BPObjectMapper(session), session  # type: ignore


# ============================================================================
# STANDARD LOOKUPS (get_id)
# ============================================================================

class TestGetIdStandard:
    """Tests for get_id() with standard (non-composite) columns."""

    def test_found(self):
        mapper, _ = make_mapper(
            query_rows={'PartData': [('PART-001', 'PRT_1')]}
        )
        assert mapper.get_id('part_number', 'PART-001') == 'PRT_1'

    def test_not_found_returns_none(self):
        mapper, _ = make_mapper(
            query_rows={'PartData': [('PART-001', 'PRT_1')]}
        )
        assert mapper.get_id('part_number', 'UNKNOWN') is None

    def test_empty_value_returns_none(self):
        mapper, session = make_mapper(
            query_rows={'PartData': [('PART-001', 'PRT_1')]}
        )
        assert mapper.get_id('part_number', '') is None
        assert mapper.get_id('part_number', None) is None
        # Empty values must not trigger a database query
        assert session.query_calls == 0

    def test_unknown_column_returns_none(self):
        mapper, session = make_mapper()
        assert mapper.get_id('no_such_column', 'value') is None
        assert session.query_calls == 0

    def test_none_lookup_values_are_skipped(self):
        mapper, _ = make_mapper(
            query_rows={'PartData': [(None, 'PRT_1'), ('PART-001', 'PRT_2')]}
        )
        # Rows with NULL lookup values must not enter the mapping
        assert mapper.get_id('part_number', 'None') is None
        assert mapper.get_id('part_number', 'PART-001') == 'PRT_2'

    def test_mapping_is_cached(self):
        mapper, session = make_mapper(
            query_rows={'PartData': [('PART-001', 'PRT_1')]}
        )
        assert mapper.get_id('part_number', 'PART-001') == 'PRT_1'
        assert mapper.get_id('part_number', 'PART-001') == 'PRT_1'
        # The second lookup must be served from the cache
        assert session.query_calls == 1


# ============================================================================
# COMPOSITE KEYS (box / pallet)
# ============================================================================

BOX_ROWS = {'BoxData': [('returnable', 400, 300, 200, 'BOX_1')]}
PALLET_ROWS = {'PalletData': [('non-returnable', 1200, 1000, 150, 'PLT_1')]}


class TestGetIdComposite:
    """Tests for get_id() with composite packaging keys."""

    def test_tuple_key(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        assert mapper.get_id('box_composite', ('returnable', 400, 300, 200)) == 'BOX_1'

    def test_dict_equivalent_to_tuple(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        key = {'type': 'returnable', 'length': 400, 'width': 300, 'height': 200}
        assert mapper.get_id('box_composite', key) == 'BOX_1'

    def test_pallet_composite(self):
        mapper, _ = make_mapper(query_rows=PALLET_ROWS)
        key = ('non-returnable', 1200, 1000, 150)
        assert mapper.get_id('pallet_composite', key) == 'PLT_1'

    def test_type_is_normalized(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        # Uppercase + surrounding whitespace must be normalized
        assert mapper.get_id('box_composite', (' RETURNABLE ', 400, 300, 200)) == 'BOX_1'

    def test_float_string_dimensions(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        key = ('returnable', '400.0', '300.0', '200.0')
        assert mapper.get_id('box_composite', key) == 'BOX_1'

    def test_wrong_element_count_returns_none(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        assert mapper.get_id('box_composite', ('returnable', 400, 300)) is None

    def test_invalid_packaging_type_returns_none(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        assert mapper.get_id('box_composite', ('wooden', 400, 300, 200)) is None

    def test_null_type_returns_none(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        assert mapper.get_id('box_composite', ('null', 400, 300, 200)) is None

    def test_incomplete_key_returns_none(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        assert mapper.get_id('box_composite', ('returnable', None, 300, 200)) is None
        key = {'type': 'returnable', 'length': 400, 'width': 300}
        assert mapper.get_id('box_composite', key) is None

    def test_unknown_dimensions_return_none(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        assert mapper.get_id('box_composite', ('returnable', 1, 1, 1)) is None

    def test_composite_mapping_is_cached(self):
        mapper, session = make_mapper(query_rows=BOX_ROWS)
        mapper.get_id('box_composite', ('returnable', 400, 300, 200))
        mapper.get_id('box_composite', ('returnable', 400, 300, 200))
        assert session.query_calls == 1


# ============================================================================
# BOM PRODUCT MAPPING (1 BOM -> N models)
# ============================================================================

MODEL_ROWS = {
    'ModelData': [
        ('a01g-r-bom', 'MDL_1'),
        ('a01g-r-bom', 'MDL_2'),
        ('b02-r-bom', 'MDL_3'),
        (None, 'MDL_4'),
    ]
}


class TestGetModelIdsByBomProduct:
    """Tests for get_model_ids_by_bom_product() (list-valued mapping)."""

    def test_multiple_models_for_one_bom(self):
        mapper, _ = make_mapper(query_rows=MODEL_ROWS)
        result = mapper.get_model_ids_by_bom_product('a01g-r-bom')
        assert sorted(result) == ['MDL_1', 'MDL_2']

    def test_single_model(self):
        mapper, _ = make_mapper(query_rows=MODEL_ROWS)
        assert mapper.get_model_ids_by_bom_product('b02-r-bom') == ['MDL_3']

    def test_unknown_bom_returns_empty(self):
        mapper, _ = make_mapper(query_rows=MODEL_ROWS)
        assert mapper.get_model_ids_by_bom_product('zzz-r-bom') == []

    def test_empty_input_returns_empty_without_query(self):
        mapper, session = make_mapper(query_rows=MODEL_ROWS)
        assert mapper.get_model_ids_by_bom_product('') == []
        assert mapper.get_model_ids_by_bom_product(None) == []  # type: ignore
        assert session.query_calls == 0

    def test_mapping_is_cached(self):
        mapper, session = make_mapper(query_rows=MODEL_ROWS)
        mapper.get_model_ids_by_bom_product('a01g-r-bom')
        mapper.get_model_ids_by_bom_product('b02-r-bom')
        # Both lookups are served by a single bom->models mapping load
        assert session.query_calls == 1


# ============================================================================
# BATCH-BASED MODEL RESOLUTION (batch_to_vehicle)
# ============================================================================

class TestGetModelIdsByBatch:
    """Tests for get_model_ids_by_batch() (select()/execute() path)."""

    def test_returns_distinct_model_ids(self):
        mapper, _ = make_mapper(
            execute_values={'BatchToVehicle': ['MDL_1', 'MDL_2', 'MDL_1']}
        )
        result = mapper.get_model_ids_by_batch('RAR')
        assert sorted(result) == ['MDL_1', 'MDL_2']

    def test_empty_batch_tables_return_empty(self):
        # batch_data/batch_to_vehicle are not populated yet -> []
        mapper, _ = make_mapper(execute_values={'BatchToVehicle': []})
        assert mapper.get_model_ids_by_batch('RAR') == []

    def test_empty_batch_code_returns_empty_without_query(self):
        mapper, session = make_mapper(
            execute_values={'BatchToVehicle': ['MDL_1']}
        )
        assert mapper.get_model_ids_by_batch('') == []
        assert mapper.get_model_ids_by_batch(None) == []  # type: ignore
        assert session.execute_calls == 0

    def test_result_is_cached(self):
        mapper, session = make_mapper(
            execute_values={'BatchToVehicle': ['MDL_1']}
        )
        mapper.get_model_ids_by_batch('RAR')
        mapper.get_model_ids_by_batch('RAR')
        assert session.execute_calls == 1

    def test_configuration_is_part_of_cache_key(self):
        mapper, session = make_mapper(
            execute_values={'BatchToVehicle': ['MDL_1']}
        )
        mapper.get_model_ids_by_batch('RAR')
        mapper.get_model_ids_by_batch('RAR', configuration='premium')
        # Different configuration -> separate cache entry -> second query
        assert session.execute_calls == 2


# ============================================================================
# SPECIALIZED GETTERS (delegation to get_id)
# ============================================================================

class TestSpecializedGetters:
    """Tests for the thin specialized getter methods."""

    def test_get_breakpoint_id(self):
        mapper, _ = make_mapper(
            query_rows={'BreakpointData': [('bp26020395', 'BPT_1')]}
        )
        assert mapper.get_breakpoint_id('bp26020395') == 'BPT_1'

    def test_get_part_id_by_number(self):
        mapper, _ = make_mapper(
            query_rows={'PartData': [('PART-001', 'PRT_1')]}
        )
        assert mapper.get_part_id_by_number('PART-001') == 'PRT_1'

    def test_get_model_id_by_code(self):
        mapper, _ = make_mapper(
            query_rows={'ModelData': [('CC7150BA24C', 'MDL_1')]}
        )
        assert mapper.get_model_id_by_code('CC7150BA24C') == 'MDL_1'

    def test_get_supplier_id_by_name(self):
        mapper, _ = make_mapper(
            query_rows={'SupplierData': [('acme', 'SUP_1')]}
        )
        assert mapper.get_supplier_id_by_name('acme') == 'SUP_1'

    def test_get_workshop_id_by_code(self):
        mapper, _ = make_mapper(
            query_rows={'WorkshopData': [('as', 'WSP_1')]}
        )
        assert mapper.get_workshop_id_by_code('as') == 'WSP_1'

    def test_get_line_id_by_code(self):
        mapper, _ = make_mapper(
            query_rows={'LineData': [('as-01', 'LNE_1')]}
        )
        assert mapper.get_line_id_by_code('as-01') == 'LNE_1'

    def test_get_configuration_id(self):
        mapper, _ = make_mapper(
            query_rows={'ConfigurationData': [('premium', 'CFG_1')]}
        )
        assert mapper.get_configuration_id('premium') == 'CFG_1'

    def test_get_box_id_by_dimensions(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        assert mapper.get_box_id_by_dimensions('returnable', 400, 300, 200) == 'BOX_1'

    def test_get_pallet_id_by_dimensions(self):
        mapper, _ = make_mapper(query_rows=PALLET_ROWS)
        assert mapper.get_pallet_id_by_dimensions(
            'non-returnable', 1200, 1000, 150
        ) == 'PLT_1'


# ============================================================================
# SUPPLIER LANGUAGE COLUMNS (bp_mapper v1.2.0 / database v2.3.0)
# ============================================================================

class TestSupplierLanguageColumns:
    """Tests for the lang parameter of supplier lookups (en/ch columns)."""

    def test_default_lang_uses_en_column(self):
        mapper, _ = make_mapper(
            query_rows={'SupplierData': [('acme', 'SUP_1')]}
        )
        assert mapper.get_supplier_id_by_name('acme') == 'SUP_1'

    def test_ch_lang_uses_ch_column(self):
        mapper, _ = make_mapper(
            query_rows={'SupplierData': [('供应商', 'SUP_1')]}
        )
        assert mapper.get_supplier_id_by_name('供应商', lang='ch') == 'SUP_1'

    def test_invalid_lang_returns_none_without_query(self):
        mapper, session = make_mapper(
            query_rows={'SupplierData': [('acme', 'SUP_1')]}
        )
        assert mapper.get_supplier_id_by_name('acme', lang='ru') is None
        # Unsupported language is rejected before any database access
        assert session.query_calls == 0

    def test_mapping_per_language_cached_separately(self):
        mapper, session = make_mapper(
            query_rows={'SupplierData': [('acme', 'SUP_1')]}
        )
        mapper.get_supplier_mapping(lang='en')
        mapper.get_supplier_mapping(lang='ch')
        # Different columns -> separate cache entries -> two queries
        assert session.query_calls == 2

    def test_mapping_invalid_lang_returns_empty(self):
        mapper, session = make_mapper()
        assert mapper.get_supplier_mapping(lang='ru') == {}
        assert session.query_calls == 0


# ============================================================================
# BULK MAPPINGS AND CACHE MANAGEMENT
# ============================================================================

class TestBulkMappings:
    """Tests for the get_*_mapping() bulk preload methods."""

    def test_get_breakpoint_mapping(self):
        mapper, _ = make_mapper(
            query_rows={'BreakpointData': [('bp26020395', 'BPT_1')]}
        )
        assert mapper.get_breakpoint_mapping() == {'bp26020395': 'BPT_1'}

    def test_get_part_mapping(self):
        mapper, _ = make_mapper(
            query_rows={'PartData': [('PART-001', 'PRT_1')]}
        )
        assert mapper.get_part_mapping() == {'PART-001': 'PRT_1'}

    def test_get_box_mapping_composite(self):
        mapper, _ = make_mapper(query_rows=BOX_ROWS)
        mapping = mapper.get_box_mapping()
        assert mapping == {str(('returnable', 400, 300, 200)): 'BOX_1'}

    def test_get_model_mapping(self):
        mapper, _ = make_mapper(
            query_rows={'ModelData': [('CC7150BA24C', 'MDL_1')]}
        )
        assert mapper.get_model_mapping() == {'CC7150BA24C': 'MDL_1'}


class TestCacheManagement:
    """Tests for log_mapping_statistics() and clear_cache()."""

    def test_log_mapping_statistics_counts_entries(self):
        mapper, _ = make_mapper(
            query_rows={
                'PartData': [('PART-001', 'PRT_1'), ('PART-002', 'PRT_2')],
                'SupplierData': [('acme', 'SUP_1')],
            }
        )
        mapper.get_part_mapping()
        mapper.get_supplier_mapping()
        assert mapper.log_mapping_statistics() == 3

    def test_clear_cache(self):
        mapper, session = make_mapper(
            query_rows={'PartData': [('PART-001', 'PRT_1')]}
        )
        mapper.get_part_mapping()
        assert mapper.log_mapping_statistics() == 1

        mapper.clear_cache()
        assert mapper.log_mapping_statistics() == 0
        assert mapper._cached_mappings == {}

        # After clearing, the next lookup hits the database again
        mapper.get_part_mapping()
        assert session.query_calls == 2
