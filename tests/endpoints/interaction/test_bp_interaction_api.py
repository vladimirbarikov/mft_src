# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position
"""Unit tests for endpoints/interaction/bp_interaction_api.py.

Covers pure helpers (report parsing, file reading, draft validation),
the service layer against a FakeSession (canned rows, no PostgreSQL),
and the Flask endpoints via the test client with real JWT tokens.

All Excel inputs are generated in memory via openpyxl — no files on disk.

Version: 1.2.0
Compatibility: Python 3.14.4+, Flask 3.0.3+
Maintainer: PLD Engineering Center
Created: 2026-12-16
Last Modified: 2026-12-25
License: MIT
Status: Development
"""

import io
from typing import cast

import openpyxl
import pytest
from sqlalchemy.orm import Session

from endpoints.auth import ROLES, generate_token
from endpoints.interaction import bp_interaction_api as api
from endpoints.interaction.bp_interaction_api import (
    BPInteractionService,
    StageConflictError,
)
from database.database import (
    BatchData,
    BreakpointData,
    ColorData,
    ConfigurationData,
    LineData,
    ModelData,
    PartData,
    PartToBox,
    PartToBreakpoint,
    PartToColor,
    PartToLine,
    PartToModel,
    PartToModelLine,
    PartToSupplier,
    BoxToPallet,
    BoxData,
    PalletData,
    SupplierData,
    WorkshopData,
)


# ---------------------------------------------------------------------------
# Fake SQLAlchemy session (canned rows, no database)
# ---------------------------------------------------------------------------

class FakeQuery:
    """Stand-in for Query: where() is a no-op over canned rows."""

    def __init__(self, rows):
        self._rows = rows

    def where(self, *_criteria):
        """Ignore predicates — canned rows are served as-is."""
        return self

    def first(self):
        return self._rows[0] if self._rows else None

    def all(self):
        return list(self._rows)


class FakeScalars:
    """Stand-in for ScalarResult of session.execute(select(...))."""

    def __init__(self, rows):
        self._rows = rows

    def first(self):
        return self._rows[0] if self._rows else None

    def all(self):
        return list(self._rows)


class FakeResult:
    """Stand-in for Result: scalars() for entities, all() for tuples."""

    def __init__(self, rows):
        self._rows = rows

    def scalars(self):
        return FakeScalars(self._rows)

    def all(self):
        return list(self._rows)


# Primary key attribute -> fake ID prefix (mirrors the DB prefixes)
_ID_PREFIXES = {
    'breakpoint_id': 'BPT_fake',
    'part_id': 'PRT_fake',
    'supplier_id': 'SUP_fake',
    'line_id': 'LNE_fake',
    'color_id': 'CLR_fake',
    'configuration_id': 'CFG_fake',
    'box_id': 'BOX_fake',
    'pallet_id': 'PLT_fake',
    'workshop_id': 'WSP_fake',
    'part_to_breakpoint_id': 'PTB_fake',
}


class FakeSession:
    """Minimal session: query tables, execute queue, add/flush/commit.

    Args:
        tables: {ORM class: [canned instances]} served by query(Model).
        execute_results: queue of row lists served by execute(select()).
    """

    def __init__(self, tables=None, execute_results=None):
        self._tables = tables or {}
        self._execute_results = list(execute_results or [])
        self.added = []
        self.flushes = 0
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def query(self, *entities):
        return FakeQuery(self._tables.get(entities[0], []))

    def execute(self, stmt, _params=None):
        if not self._execute_results:
            raise AssertionError(f'Unexpected execute() call: {stmt}')
        return FakeResult(self._execute_results.pop(0))

    def add(self, obj):
        for attr, prefix in _ID_PREFIXES.items():
            if hasattr(type(obj), attr) and getattr(obj, attr) is None:
                setattr(obj, attr, f'{prefix}-{len(self.added):03d}')
        self.added.append(obj)

    def flush(self):
        self.flushes += 1

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True

    def added_of(self, cls):
        """All added instances of one ORM class (in order)."""
        return [obj for obj in self.added if isinstance(obj, cls)]


def _service(tables=None, execute_results=None):
    """Service instance backed by a fresh FakeSession."""
    session = FakeSession(tables, execute_results)
    return BPInteractionService(cast(Session, session)), session


# ---------------------------------------------------------------------------
# ORM factories (no-arg ctor + attribute assignment, like the API itself)
# ---------------------------------------------------------------------------

def _part(number='C1530820FDE', version=1, part_id='PRT_001',
          original=None, deactivated=None):
    part = PartData()
    part.part_id = part_id
    part.part_number = number
    part.version_number = version
    part.original_part_id = original
    part.deactivated_by_breakpoint_id = deactivated
    return part


def _supplier(name_ch='供应商A', supplier_id='SUP_001'):
    supplier = SupplierData()
    supplier.supplier_id = supplier_id
    supplier.supplier_name_ch = name_ch
    supplier.supplier_name_en = 'Supplier A'
    supplier.location = 'Shanghai'
    supplier.city = 'Shanghai'
    supplier.street = 'Main street'
    supplier.building = '1'
    supplier.latitude = 31.2304
    supplier.longitude = 121.4737
    supplier.localization = 'yes'
    return supplier


def _workshop(workshop_id='WSP_001', code='as', name='assembly'):
    workshop = WorkshopData()
    workshop.workshop_id = workshop_id
    workshop.workshop_code = code
    workshop.workshop_name = name
    return workshop


def _line(code='HAA201', line_id='LNE_001', workshop_id='WSP_001'):
    line = LineData()
    line.line_id = line_id
    line.line_code = code
    line.line_name_ch = '内饰二线1工位'
    line.line_name_en = 'Second Line'
    line.workshop_id = workshop_id
    return line


def _color(code='7137M', color_id='CLR_001'):
    color = ColorData()
    color.color_id = color_id
    color.color_code = code
    color.color_name_ch = '颜色'
    color.color_name_ru = 'цвет'
    return color


def _model(code='CC7150BA24C', model_id='MDL_001'):
    model = ModelData()
    model.model_id = model_id
    model.model_code = code
    model.model_name = 'jolion'
    return model


def _configuration(value='comfort', configuration_id='CFG_001'):
    configuration = ConfigurationData()
    configuration.configuration_id = configuration_id
    configuration.configuration = value
    return configuration


def _batch(code='RBA', batch_id='BCH_001'):
    batch = BatchData()
    batch.batch_id = batch_id
    batch.batch_code = code
    return batch


def _breakpoint(number='BP26020395', status='approved'):
    bp = BreakpointData()
    bp.breakpoint_id = 'BPT_001'
    bp.breakpoint_number = number
    bp.breakpoint_status = status
    return bp


# ---------------------------------------------------------------------------
# In-memory Excel builders
# ---------------------------------------------------------------------------

def _make_xlsx(rows, sheet_name='Sheet1'):
    """Serialize rows into in-memory xlsx bytes."""
    workbook = openpyxl.Workbook()
    worksheet = workbook.active or workbook.create_sheet()
    worksheet.title = sheet_name
    for row in rows:
        worksheet.append(row)
    buffer = io.BytesIO()
    workbook.save(buffer)
    return buffer.getvalue()


def _report_xlsx(data_rows, header=('BP No.', 'BOM Product', 'Extra')):
    return _make_xlsx([list(header), *data_rows])


_GBOM_HEADER = [
    'Part No.', 'Part Name(CHN)', 'Update Type', 'Change', 'BOM Product',
    'Quantity', 'Supplier Name', 'Change Order No.', 'MCO No.',
    'Change Description', 'Solution', 'Production Part Disposal',
    'Interchangeable', 'In Stock', 'Color Code', 'Color Name',
    'Workcenter No.', 'Workcenter Name', 'New Part Available Date',
]

_PACKING_HEADER_CN = [
    '批次号', '零部件号码', '包装单元尺寸', '包装单元毛重',
    '纸箱尺寸', '纸箱装入数量', '纸箱数量', '单个零部件净重',
]
_PACKING_HEADER_EN = [
    'Batch NO.', 'Part No.', 'Pallet Size', 'pallet G/W',
    'Box Size', "Parts Q'ty-Box", "Box Q'ty", 'Unit net weight',
]

_GBOM_FILENAME = 'BP26020395.xlsx'
_PACKING_FILENAME = 'Упаковочный лист партия RAP2477.xlsx'


def _gbom_row(**overrides):
    """Build one G-BOM data row aligned with _GBOM_HEADER."""
    row = {
        'part_number': 'C1530820FDE',
        'part_name_ch': '六角头螺栓和平垫圈组合件',
        'update_type': 'Add',
        'change': None,
        'bom_product': 'B02-R-BOM',
        'quantity': '3',
        'supplier': '供应商A',
        'eco': 'ECO26020841',
        'mco': 'KDCO26002015',
        'description': '描述文本',
        'solution': '解决方案',
        'disposal': None,
        'interchangeable': 'N/A',
        'in_stock': 'RBA1103',
        'color_code': None,
        'color_name': None,
        'workcenter_no': 'HAA201',
        'workcenter_name': '内饰二线1工位（Second Line）',
        'available': '2026-11-01',
    }
    row.update(overrides)
    return list(row.values())


def _gbom_xlsx(data_rows):
    return _make_xlsx([_GBOM_HEADER, *data_rows])


def _packing_xlsx(data_rows):
    return _make_xlsx(
        [_PACKING_HEADER_CN, _PACKING_HEADER_EN, *data_rows],
        sheet_name='分箱',
    )


def _packing_row(batch='RAP2477', part='C1530820FDE',
                 pallet='2280×1480×1200', pallet_gw=1254.5,
                 box='550×365×260', qty_box=30, box_qty=2, weight=0.583):
    """Build one packing list data row aligned with the headers."""
    return [batch, part, pallet, pallet_gw, box, qty_box, box_qty, weight]


class _Upload:
    """Minimal uploaded-file stand-in (filename + read())."""

    def __init__(self, content, filename):
        self.filename = filename
        self._content = content

    def read(self):
        return self._content


# ---------------------------------------------------------------------------
# Draft builders
# ---------------------------------------------------------------------------

def _add_leg(**overrides):
    """ADD leg of a user-edited draft (post-preview shape)."""
    leg = {
        'leg_type': 'ADD',
        'part_number': 'C1530820FDE',
        'part_name_ch': '六角头螺栓和平垫圈组合件',
        'part_name_ru': None,
        'part_per_vehicle': 3,
        'part_weight_kg': 0.583,
        'interchangeable': 'N/A',
        'production_part_disposal': None,
        'supplier_names': ['供应商A'],
        'line_code': 'HAA201',
        'line_name_ch': '内饰二线1工位',
        'line_name_en': 'Second Line',
        'suppliers': [{'is_new': False, 'supplier_name_ch': '供应商A'}],
        'line': {'is_new': False, 'line_code': 'HAA201'},
        'color': None,
        'models': [{'model_code': 'CC7150BA24C', 'configuration': 'comfort'}],
        'packaging': None,
        'warnings': [],
    }
    leg.update(overrides)
    return leg


def _delete_leg(**overrides):
    """DELETE leg of a user-edited draft (post-preview shape)."""
    leg = {
        'leg_type': 'DELETE',
        'part_number': 'C1550820F3E',
        'interchangeable': 'N/A',
        'production_part_disposal': None,
        'supplier_names': ['供应商A'],
        'line': None,
        'models': [{'model_code': 'CC7150BA24C', 'configuration': 'comfort'}],
        'warnings': [],
    }
    leg.update(overrides)
    return leg


def _draft(legs, bp_number='BP26020395', **header_overrides):
    """Full draft envelope with a header block."""
    header = {
        'description_ch': '描述文本',
        'solution_ch': None,
        'comments': 'ECO26020841 / KDCO26002015',
        'batch_plan': 'RBA1103',
    }
    header.update(header_overrides)
    return {'breakpoint_number': bp_number, 'header': header, 'legs': legs}


# ---------------------------------------------------------------------------
# Pure helpers: _clean / report parsing
# ---------------------------------------------------------------------------

def test_clean_trims_and_normalizes():
    assert api._clean(None) is None
    assert api._clean('  text  ') == 'text'
    assert api._clean('   ') is None
    assert api._clean(123) == '123'


def test_resolve_report_header_maps_columns():
    col_map = api._resolve_report_header(('BP No.', 'BOM Product', 'Extra'))
    assert col_map == {'bp_no': 0, 'bom_product': 1}


def test_resolve_report_header_rejects_missing_column():
    with pytest.raises(api.ParserError, match='BP No.'):
        api._resolve_report_header(('A', 'B'))


def test_collect_report_rows_normalizes_and_warns():
    rows, warnings = api._collect_report_rows([
        ('bp26020395', 'B02-R-BOM'),
        (None, None),                      # blank -> skipped silently
        (None, 'B06-R-BOM'),               # no BP No. -> warning, skipped
        ('garbage', 'A01G-R-BOM'),         # invalid -> warning, kept
        ('BP26020395', 'A01G-R-BOM'),      # duplicate -> warning
    ], {'bp_no': 0, 'bom_product': 1})

    assert [row['bp_no'] for row in rows] == [
        'BP26020395', 'GARBAGE', 'BP26020395',
    ]
    assert len(warnings) == 3
    assert 'without BP No.' in warnings[0]
    assert 'not a valid' in warnings[1]
    assert 'Duplicate' in warnings[2]


def test_parse_breakpoint_report_happy_path():
    content = _report_xlsx([
        ('BP26020395', 'B02-R-BOM', 'x'),
        (None, None, None),
        ('BP26020396', None, None),
    ])
    result = api._parse_breakpoint_report(content, 'report.xlsx')

    assert not result['warnings']
    assert result['rows'] == [
        {'bp_no': 'BP26020395', 'bom_product': 'B02-R-BOM'},
        {'bp_no': 'BP26020396', 'bom_product': None},
    ]


def test_parse_breakpoint_report_rejects_empty_file():
    with pytest.raises(api.ParserError, match='empty'):
        api._parse_breakpoint_report(_make_xlsx([]), 'report.xlsx')


def test_parse_breakpoint_report_rejects_missing_columns():
    with pytest.raises(api.ParserError, match='missing required columns'):
        api._parse_breakpoint_report(
            _report_xlsx([], header=('A', 'B')), 'report.xlsx')


def test_parse_breakpoint_report_rejects_file_without_usable_rows():
    with pytest.raises(api.ParserError, match='no usable rows'):
        api._parse_breakpoint_report(_report_xlsx([]), 'report.xlsx')


# ---------------------------------------------------------------------------
# Pure helpers: _read_and_scan_file / _parse_packing_uploads
# ---------------------------------------------------------------------------

def test_read_and_scan_file_accepts_xlsx():
    content, error = api._read_and_scan_file(
        _Upload(b'data', 'file.xlsx'), 'G-BOM')
    assert content == b'data'
    assert error is None


def test_read_and_scan_file_rejects_bad_extension():
    content, error = api._read_and_scan_file(_Upload(b'data', 'file.csv'), 'X')
    assert content is None
    assert error is not None
    assert error['status_code'] == 400
    assert '.xlsx' in error['error']


def test_read_and_scan_file_rejects_empty_file():
    content, error = api._read_and_scan_file(_Upload(b'', 'file.xlsx'), 'X')
    assert content is None
    assert error is not None
    assert error['status_code'] == 400


def test_read_and_scan_file_rejects_oversized_file(monkeypatch):
    monkeypatch.setattr(api, 'MAX_FILE_SIZE', 1)
    content, error = api._read_and_scan_file(
        _Upload(b'12', 'file.xlsx'), 'G-BOM')
    assert content is None
    assert error is not None
    assert error['status_code'] == 413


def test_read_and_scan_file_rejects_virus(monkeypatch):
    class FakeScanner:
        @staticmethod
        def is_available():
            return True

        @staticmethod
        def scan_stream(_content, _filename):
            return False, 'Eicar-Test-Signature'

    monkeypatch.setattr(api, 'clamav_scanner', FakeScanner())
    content, error = api._read_and_scan_file(
        _Upload(b'data', 'file.xlsx'), 'G-BOM')
    assert content is None
    assert error is not None
    assert error['status_code'] == 400
    assert error['virus'] == 'Eicar-Test-Signature'


def test_parse_packing_uploads_parses_all_files():
    uploads = [
        _Upload(_packing_xlsx([_packing_row()]), _PACKING_FILENAME),
        _Upload(
            _packing_xlsx([_packing_row(part='P2')]),
            'Упаковочный лист партия RAP2477.xlsx',
        ),
    ]
    packing_lists = api._parse_packing_uploads(uploads)

    assert len(packing_lists) == 2
    assert set(packing_lists[0]['parts']) == {'C1530820FDE'}
    assert set(packing_lists[1]['parts']) == {'P2'}


def test_parse_packing_uploads_wraps_read_error_with_filename():
    uploads = [_Upload(b'', 'bad.xlsx')]
    with pytest.raises(api.ParserError, match='bad.xlsx'):
        api._parse_packing_uploads(uploads)


def test_parse_packing_uploads_wraps_parse_error_with_filename():
    uploads = [
        _Upload(
            _packing_xlsx([_packing_row(batch='RAN2665')]),
            _PACKING_FILENAME,
        ),
    ]
    with pytest.raises(api.ParserError, match='Batch mismatch'):
        api._parse_packing_uploads(uploads)


# ---------------------------------------------------------------------------
# Draft validation
# ---------------------------------------------------------------------------

def test_validate_supplier_block_rejects_non_dict():
    errors: dict = {}
    api._validate_supplier_block('text', errors)
    assert 'suppliers' in errors


def test_validate_supplier_block_requires_name_ch():
    errors: dict = {}
    api._validate_supplier_block({'is_new': False}, errors)
    assert 'supplier_name_ch' in errors


def test_validate_supplier_block_new_requires_manual_fields():
    errors: dict = {}
    api._validate_supplier_block(
        {'is_new': True, 'supplier_name_ch': 'X', 'localization': 'yes'},
        errors,
    )
    for field in ('location', 'city', 'street', 'building'):
        assert field in errors


def test_validate_supplier_block_accepts_no_data_values():
    errors: dict = {}
    api._validate_supplier_block({
        'is_new': True,
        'supplier_name_ch': '新供应商',
        'location': 'no data',
        'city': 'no data',
        'street': 'no data',
        'building': 'no data',
        'localization': 'no data',
    }, errors)
    assert not errors


def test_validate_supplier_block_rejects_bad_localization():
    errors: dict = {}
    api._validate_supplier_block({
        'is_new': True,
        'supplier_name_ch': 'X',
        'location': 'a', 'city': 'b', 'street': 'c', 'building': '1',
        'localization': 'maybe',
    }, errors)
    assert 'localization' in errors


def test_validate_models_requires_entries():
    errors: dict = {}
    api._validate_models([], errors)
    assert 'models' in errors


def test_validate_models_checks_each_entry():
    errors: dict = {}
    api._validate_models([
        {'model_code': 'CC7150BA24C'},                        # no config
        {'configuration': 'comfort'},                         # no code
        {'model_code': 'M', 'configuration': 'lux'},          # bad config
        'text',                                               # not a dict
    ], errors)
    messages = ' '.join(errors['models'])
    assert 'Entry 0: configuration is required' in messages
    assert 'Entry 1: model_code is required' in messages
    assert 'must be one of' in messages
    assert 'Entry 3: must be an object' in messages


def test_validate_packaging_checks_variant_types():
    errors: dict = {}
    api._validate_packaging(
        {'variants': [{'box_type': 'wooden'}, {'pallet_type': 'returnable'}]},
        errors,
    )
    assert len(errors['packaging']) == 1
    assert 'box_type' in errors['packaging'][0]


def test_validate_packaging_rejects_bad_shape():
    errors: dict = {}
    api._validate_packaging({'rows': []}, errors)
    assert errors['packaging'] == ["Must be {'variants': [...]}"]


def test_validate_add_suppliers_requires_at_least_one():
    errors: dict = {}
    api._validate_add_suppliers([], errors)
    assert errors['suppliers'] == ['ADD leg requires at least one supplier']


def test_validate_line_block_new_line_requires_workshop():
    errors: dict = {}
    api._validate_line_block(
        {'is_new': True, 'line_code': 'L9'}, errors)
    assert 'workshop_code' in errors['line']


def test_validate_line_block_rejects_unknown_workshop_code():
    errors: dict = {}
    api._validate_line_block(
        {'is_new': True, 'line_code': 'L9', 'workshop_code': 'xxx'},
        errors,
    )
    assert 'workshop_code' in errors['line']
    assert 'Must be one of' in errors['line']['workshop_code'][0]


def test_validate_leg_delete_skips_add_only_checks():
    assert not api._validate_leg(0, _delete_leg())


def test_validate_leg_rejects_bad_leg_type():
    leg = _add_leg(leg_type='MOVE')
    assert 'leg_type' in api._validate_leg(0, leg)


def test_validate_draft_happy_paths():
    api._validate_draft(_draft([_add_leg()]))
    api._validate_draft(_draft([_delete_leg()]))
    api._validate_draft(_draft([_add_leg(), _delete_leg()]))
    api._validate_draft(_draft([_add_leg()], bp_number='bp26020395'))


def test_validate_draft_rejects_non_dict():
    from marshmallow import ValidationError
    with pytest.raises(ValidationError):
        api._validate_draft('text')


def test_validate_draft_rejects_bad_breakpoint_number():
    from marshmallow import ValidationError
    with pytest.raises(ValidationError) as exc_info:
        api._validate_draft(_draft([_add_leg()], bp_number='26020395'))
    assert 'BP + 8 digits' in str(exc_info.value.messages)


def test_validate_draft_collects_leg_errors():
    from marshmallow import ValidationError
    leg = _add_leg(suppliers=[], models=[])
    with pytest.raises(ValidationError) as exc_info:
        api._validate_draft(_draft([leg]))
    messages = exc_info.value.messages
    assert isinstance(messages, dict)
    assert 'legs' in messages
    assert 0 in messages['legs']


# ---------------------------------------------------------------------------
# Service: read side (triage, lookups, suggestions, enrichment)
# ---------------------------------------------------------------------------

def test_triage_report_splits_new_and_existing():
    service, _ = _service(
        tables={BreakpointData: [_breakpoint(status='published')]},
    )
    result = service.triage_report([
        {'bp_no': 'BP26020395', 'bom_product': 'B02-R-BOM'},
        {'bp_no': 'BP26020396', 'bom_product': 'A01G-R-BOM'},
    ])

    assert result['total_in_file'] == 2
    assert [row['bp_no'] for row in result['new']] == ['BP26020396']
    assert result['existing'] == [{
        'bp_no': 'BP26020395',
        'bom_product': 'B02-R-BOM',
        'breakpoint_id': 'BPT_001',
        'breakpoint_status': 'published',
    }]


def test_lookup_part_reports_missing_part():
    service, _ = _service(execute_results=[[]])
    assert service._lookup_part('X') == {
        'exists': False,
        'current_version': 0,
        'next_version': 1,
        'is_active': False,
    }


def test_lookup_part_reports_latest_version():
    service, _ = _service(execute_results=[[_part(version=3)]])
    result = service._lookup_part('C1530820FDE')
    assert result['exists'] is True
    assert result['current_version'] == 3
    assert result['next_version'] == 4
    assert result['is_active'] is True


def test_lookup_part_marks_deactivated_version_inactive():
    service, _ = _service(execute_results=[[
        _part(version=2, deactivated='BPT_009'),
    ]])
    assert service._lookup_part('C1530820FDE')['is_active'] is False


def test_lookup_supplier_returns_existing_fields():
    service, _ = _service(tables={SupplierData: [_supplier()]})
    block = service._lookup_supplier('供应商A')

    assert block['is_new'] is False
    assert block['supplier_id'] == 'SUP_001'
    assert block['location'] == 'Shanghai'
    assert block['localization'] == 'yes'
    assert block['latitude'] == 31.2304
    assert block['longitude'] == 121.4737
    assert 'required_fields' not in block


def test_lookup_supplier_returns_new_supplier_stub():
    service, _ = _service(tables={SupplierData: []})
    block = service._lookup_supplier('新供应商')

    assert block['is_new'] is True
    assert block['supplier_name_ch'] == '新供应商'
    assert block['location'] is None
    assert 'localization' in block['required_fields']


def test_lookup_line_returns_none_without_code():
    service, _ = _service()
    leg = _add_leg()
    leg.pop('line_code', None)
    assert service._lookup_line({'line_code': None}) is None


def test_lookup_line_returns_existing_with_workshop():
    service, _ = _service(tables={
        LineData: [_line()],
        WorkshopData: [_workshop()],
    })
    block = service._lookup_line(_add_leg())

    assert block is not None
    assert block['is_new'] is False
    assert block['line_id'] == 'LNE_001'
    assert block['workshop_code'] == 'as'
    assert block['workshop_name'] == 'assembly'


def test_lookup_line_returns_new_line_stub():
    service, _ = _service(tables={LineData: []})
    block = service._lookup_line(_add_leg())

    assert block is not None
    assert block['is_new'] is True
    assert block['line_code'] == 'HAA201'
    assert block['line_name_en'] == 'Second Line'
    assert block['workshop_required'] is True


def test_lookup_color_returns_none_without_code():
    service, _ = _service()
    assert service._lookup_line({'line_code': None}) is None
    assert service._lookup_color({'color_code': None}) is None


def test_lookup_color_returns_existing_and_new_stub():
    service, _ = _service(tables={ColorData: [_color()]})
    block = service._lookup_color(
        {'color_code': '7137M', 'color_name': None})
    assert block is not None
    assert block['is_new'] is False
    assert block['color_id'] == 'CLR_001'

    service, _ = _service(tables={ColorData: []})
    block = service._lookup_color(
        {'color_code': '9999X', 'color_name': '白色'})
    assert block is not None
    assert block['is_new'] is True
    assert block['color_name_ch'] == '白色'


def test_suggest_models_empty_without_codes():
    service, _ = _service()
    assert service._suggest_models({}) == []


def test_suggest_models_empty_when_batch_unknown():
    service, _ = _service(tables={BatchData: []})
    assert service._suggest_models({'batch_code': 'RBA'}) == []


def test_suggest_models_prefers_bom_product_cross_product():
    service, _ = _service(tables={
        ModelData: [_model()],
        ConfigurationData: [
            _configuration('comfort'),
            _configuration('elite', 'CFG_002'),
        ],
    })
    suggestions = service._suggest_models({'bom_product_code': 'b02-r-bom'})
    assert suggestions == [
        {'model_code': 'CC7150BA24C', 'model_name': 'jolion',
         'configuration': 'comfort'},
        {'model_code': 'CC7150BA24C', 'model_name': 'jolion',
         'configuration': 'elite'},
    ]


def test_suggest_models_falls_back_to_batch_when_bom_misses():
    model, configuration = _model(), _configuration('elite')
    service, _ = _service(
        tables={ModelData: [], BatchData: [_batch()]},
        execute_results=[[(model, configuration)]],
    )
    assert service._suggest_models(
        {'bom_product_code': 'b02-r-bom', 'batch_code': 'RBA'}
    ) == [{
        'model_code': 'CC7150BA24C',
        'model_name': 'jolion',
        'configuration': 'elite',
    }]


def test_get_workshop_options_lists_enum_mapping():
    service, _ = _service()
    options = service.get_workshop_options()
    assert options == [
        {'workshop_code': code, 'workshop_name': name}
        for code, name in sorted(api._WORKSHOP_NAME_BY_CODE.items())
    ]
    assert {'workshop_code': 'as', 'workshop_name': 'assembly'} in options
    assert 'no data' not in {option['workshop_code'] for option in options}


def test_enrich_draft_builds_header_and_leg_blocks():
    model, configuration = _model(), _configuration('comfort')
    service, _ = _service(
        tables={
            SupplierData: [_supplier()],
            LineData: [_line()],
            WorkshopData: [_workshop()],
            ColorData: [],
            BatchData: [_batch()],
        },
        execute_results=[
            [_part(version=2)],        # _lookup_part
            [(model, configuration)],  # _suggest_by_batch (no bom code)
        ],
    )
    draft = {
        'breakpoint_number': 'BP26020395',
        'warnings': [],
        'legs': [{
            'leg_type': 'ADD',
            'part_number': 'C1530820FDE',
            'part_name_ch': '名称',
            'supplier_names': ['供应商A'],
            'line_code': 'HAA201',
            'line_name_ch': '内饰二线1工位',
            'line_name_en': 'Second Line',
            'color_code': None,
            'color_name': None,
            'batch_code': 'RBA',
            'batch_plan': 'RBA1103',
            'description_ch': '描述文本',
            'solution_raw': '解决方案',
            'comments': 'ECO26020841',
            'warnings': [],
        }],
    }
    enriched = service.enrich_draft(draft)

    assert enriched['header']['description_ch'] == '描述文本'
    assert enriched['header']['batch_plan'] == 'RBA1103'
    assert enriched['header']['solution_ch'] is None
    assert enriched['workshop_options'] == [
        {'workshop_code': code, 'workshop_name': name}
        for code, name in sorted(api._WORKSHOP_NAME_BY_CODE.items())
    ]
    leg = enriched['legs'][0]
    assert leg['part_lookup']['current_version'] == 2
    assert leg['part_lookup']['next_version'] == 3
    assert leg['suppliers'][0]['is_new'] is False
    assert leg['line']['workshop_code'] == 'as'
    assert leg['color'] is None
    assert leg['models'] == [{
        'model_code': 'CC7150BA24C',
        'model_name': 'jolion',
        'configuration': 'comfort',
    }]


def test_enrich_draft_warns_when_no_model_suggestions():
    service, _ = _service(
        tables={BatchData: [_batch()], SupplierData: [], LineData: [],
                ColorData: []},
        execute_results=[[], []],  # part lookup, batch join
    )
    leg = {
        'leg_type': 'ADD', 'part_number': 'P9', 'supplier_names': [],
        'line_code': None, 'color_code': None, 'batch_code': 'RBA',
        'batch_plan': None, 'description_ch': None, 'solution_raw': None,
        'comments': None, 'warnings': [],
    }
    enriched = service.enrich_draft({'breakpoint_number': 'BP26020395',
                                     'legs': [leg], 'warnings': []})
    assert enriched['legs'][0]['models'] == []
    assert any('fill models manually' in w
               for w in enriched['legs'][0]['warnings'])


# ---------------------------------------------------------------------------
# Service: write-side helpers
# ---------------------------------------------------------------------------

def test_next_part_version_returns_one_for_new_part():
    service, _ = _service(execute_results=[[]])
    assert service._next_part_version('X') == (None, 1)


def test_next_part_version_continues_existing_group():
    service, _ = _service(execute_results=[[
        _part(version=3, original='PRT_root'),
    ]])
    assert service._next_part_version('C1530820FDE') == ('PRT_root', 4)


def test_next_part_version_falls_back_to_own_id_as_root():
    service, _ = _service(execute_results=[[
        _part(version=2, original=None, part_id='PRT_self'),
    ]])
    assert service._next_part_version('C1530820FDE') == ('PRT_self', 3)


def test_latest_active_part_ignores_deactivated_versions():
    active = _part(version=2)
    service, _ = _service(execute_results=[[active]])
    assert service._latest_active_part('C1530820FDE') is active


def test_resolve_supplier_links_existing():
    service, _ = _service(tables={SupplierData: [_supplier()]})
    warnings: list = []
    supplier_id = service._resolve_supplier(
        {'is_new': False, 'supplier_name_ch': '供应商A'}, warnings)

    assert supplier_id == 'SUP_001'
    assert not warnings


def test_resolve_supplier_warns_on_duplicate_new():
    service, _ = _service(tables={SupplierData: [_supplier()]})
    warnings: list = []
    supplier_id = service._resolve_supplier(
        {'is_new': True, 'supplier_name_ch': '供应商A'}, warnings)

    assert supplier_id == 'SUP_001'
    assert any('already exists' in w for w in warnings)


def test_resolve_supplier_rejects_missing_existing():
    service, _ = _service(tables={SupplierData: []})
    with pytest.raises(StageConflictError) as exc_info:
        service._resolve_supplier(
            {'is_new': False, 'supplier_name_ch': 'X'}, [])
    assert exc_info.value.status_code == 422
    assert 'not found' in str(exc_info.value)


def test_resolve_supplier_creates_new_with_manual_fields():
    service, session = _service(tables={SupplierData: []})
    supplier_id = service._resolve_supplier({
        'is_new': True,
        'supplier_name_ch': '新供应商',
        'supplier_name_en': None,
        'location': 'no data',
        'city': 'no data',
        'street': 'no data',
        'building': 'no data',
        'localization': 'no data',
        'latitude': 31.2304,
        'longitude': 121.4737,
    }, [])

    created = session.added_of(SupplierData)[0]
    assert supplier_id == created.supplier_id
    assert created.localization == 'no data'
    assert created.city == 'no data'
    assert created.latitude == 31.2304
    assert created.longitude == 121.4737


def test_find_supplier_id_read_only_lookup():
    service, _ = _service(tables={SupplierData: [_supplier()]})
    assert service._find_supplier_id(
        {'part_number': 'P', 'supplier_names': ['供应商A']}, []) == 'SUP_001'


def test_find_supplier_id_warns_and_returns_none():
    service, _ = _service(tables={SupplierData: []})
    warnings: list = []
    assert service._find_supplier_id(
        {'part_number': 'P', 'supplier_names': ['X']}, warnings) is None
    assert any('supplier_id left empty' in w for w in warnings)
    assert service._find_supplier_id(
        {'part_number': 'P', 'supplier_names': []}, []) is None


def test_resolve_line_links_existing():
    service, _ = _service(tables={LineData: [_line()]})
    line_id = service._resolve_line(_add_leg(), [])
    assert line_id == 'LNE_001'


def test_resolve_line_returns_none_without_block():
    service, _ = _service()
    assert service._resolve_line(_add_leg(line=None), []) is None


def test_resolve_line_creates_new_with_workshop():
    service, session = _service(
        tables={LineData: [], WorkshopData: [_workshop()]})
    line_block = {
        'is_new': True,
        'line_code': 'L9',
        'line_name_ch': '线',
        'line_name_en': 'Line 9',
        'workshop_code': 'as',
    }
    line_id = service._resolve_line(_add_leg(line=line_block), [])

    created = session.added_of(LineData)[0]
    assert line_id == created.line_id
    assert created.workshop_id == 'WSP_001'


def test_resolve_line_rejects_unknown_workshop_code():
    service, _ = _service(tables={LineData: [], WorkshopData: []})
    line_block = {'is_new': True, 'line_code': 'L9',
                  'workshop_code': 'xxx'}
    with pytest.raises(StageConflictError, match='WORKSHOP_CODES_ENUM'):
        service._resolve_line(_add_leg(line=line_block), [])


def test_resolve_line_creates_workshop_from_enum_mapping():
    service, session = _service(tables={LineData: [], WorkshopData: []})
    line_block = {
        'is_new': True,
        'line_code': 'L9',
        'line_name_ch': '线',
        'line_name_en': 'Line 9',
        'workshop_code': 'weld',
    }
    line_id = service._resolve_line(_add_leg(line=line_block), [])

    workshop = session.added_of(WorkshopData)[0]
    assert workshop.workshop_code == 'weld'
    assert workshop.workshop_name == 'welding'  # positional enum mapping
    line = session.added_of(LineData)[0]
    assert line_id == line.line_id
    assert line.workshop_id == workshop.workshop_id


def test_find_line_id_read_only_lookup():
    service, _ = _service(tables={LineData: [_line()]})
    leg = {'part_number': 'P', 'line': {'line_code': 'HAA201'}}
    assert service._find_line_id(leg, []) == 'LNE_001'
    assert service._find_line_id({'part_number': 'P', 'line': None},
                                 []) is None


def test_resolve_color_links_existing():
    service, _ = _service(tables={ColorData: [_color()]})
    leg = _add_leg(color={'color_code': '7137M', 'color_name_ch': None})
    assert service._resolve_color(leg, []) == 'CLR_001'


def test_resolve_color_creates_with_code_fallback_name():
    service, session = _service(tables={ColorData: []})
    leg = _add_leg(color={
        'color_code': '9999X',
        'color_name_ch': None,
        'color_name_ru': 'белый',
    })
    warnings: list = []
    color_id = service._resolve_color(leg, warnings)

    created = session.added_of(ColorData)[0]
    assert color_id == created.color_id
    assert created.color_name_ch == '9999X'  # chk_color_name_present
    assert created.color_name_ru == 'белый'  # manual translation kept
    assert any('no name in G-BOM' in w for w in warnings)


def test_resolve_model_config_rejects_unknown_model():
    service, _ = _service(tables={ModelData: []})
    with pytest.raises(StageConflictError) as exc_info:
        service._resolve_model_config(
            {'model_code': 'X', 'configuration': 'comfort'})
    assert exc_info.value.status_code == 422
    assert 'MFT pipeline' in str(exc_info.value)


def test_resolve_model_config_finds_existing_pair():
    service, _ = _service(tables={
        ModelData: [_model()],
        ConfigurationData: [_configuration('comfort')],
    })
    assert service._resolve_model_config(
        {'model_code': 'CC7150BA24C', 'configuration': 'comfort'}
    ) == ('MDL_001', 'CFG_001')


def test_resolve_model_config_creates_missing_configuration():
    service, session = _service(tables={
        ModelData: [_model()],
        ConfigurationData: [],
    })
    model_id, configuration_id = service._resolve_model_config(
        {'model_code': 'CC7150BA24C', 'configuration': 'elite'})

    created = session.added_of(ConfigurationData)[0]
    assert model_id == 'MDL_001'
    assert configuration_id == created.configuration_id
    assert created.configuration == 'elite'


def test_find_or_create_box_variants():
    service, session = _service(tables={BoxData: []})
    # box-less variant -> None, nothing created
    assert service._find_or_create_box({'box_length_mm': None}) is None
    # create with manual weight and default type
    box_id = service._find_or_create_box({
        'box_length_mm': 550, 'box_width_mm': 365, 'box_height_mm': 260,
        'box_weight_kg': 2.5,
    })
    created = session.added_of(BoxData)[0]
    assert box_id == created.box_id
    assert created.box_type == 'no data'
    assert created.box_weight_kg == 2.5
    # same size but different manual weight -> a separate box row
    other_id = service._find_or_create_box({
        'box_length_mm': 550, 'box_width_mm': 365, 'box_height_mm': 260,
        'box_weight_kg': 3.0,
    })
    assert other_id != box_id
    assert len(session.added_of(BoxData)) == 2


def test_find_or_create_box_links_existing():
    box = BoxData()
    box.box_id = 'BOX_009'
    service, session = _service(tables={BoxData: [box]})
    box_id = service._find_or_create_box({
        'box_length_mm': 550, 'box_width_mm': 365, 'box_height_mm': 260,
    })
    assert box_id == 'BOX_009'
    assert not session.added_of(BoxData)


def test_find_or_create_pallet_uses_gross_weight():
    service, session = _service(tables={PalletData: []})
    pallet_id = service._find_or_create_pallet({
        'pallet_length_mm': 2280, 'pallet_width_mm': 1480,
        'pallet_height_mm': 1200, 'pallet_gross_weight_kg': 1254.5,
    })
    created = session.added_of(PalletData)[0]
    assert pallet_id == created.pallet_id
    assert created.pallet_weight_kg == 1254.5
    # gross is shipment-specific -> different weight, new pallet row
    other_id = service._find_or_create_pallet({
        'pallet_length_mm': 2280, 'pallet_width_mm': 1480,
        'pallet_height_mm': 1200, 'pallet_gross_weight_kg': 1300.0,
    })
    assert other_id != pallet_id
    assert len(session.added_of(PalletData)) == 2
    assert service._find_or_create_pallet(
        {'pallet_length_mm': None}) is None


# ---------------------------------------------------------------------------
# Service: stage_breakpoint end-to-end on FakeSession
# ---------------------------------------------------------------------------

_STAGE_TABLES = {
    SupplierData: [_supplier()],
    LineData: [_line()],
    WorkshopData: [_workshop()],
    ColorData: [],
    ModelData: [_model()],
    ConfigurationData: [_configuration('comfort')],
    BoxData: [],
    PalletData: [],
    BatchData: [],
    BreakpointData: [],
}


def test_stage_breakpoint_rejects_duplicate_number():
    service, _ = _service(
        tables={BreakpointData: [_breakpoint()]})
    with pytest.raises(StageConflictError) as exc_info:
        service.stage_breakpoint(_draft([_add_leg()]))
    assert exc_info.value.status_code == 409
    assert 'already exists' in str(exc_info.value)


def test_create_header_stages_approved_with_null_dates():
    service, _ = _service()
    bp = service._create_header(_draft([]), 'BP26020395')

    assert bp.breakpoint_number == 'BP26020395'
    assert bp.breakpoint_status == 'approved'
    assert bp.breakpoint_date_plan is None
    assert bp.breakpoint_date_fact is None
    assert bp.breakpoint_date_feedback is None
    assert bp.change_domain is None
    assert bp.change_nature is None
    assert bp.batch_plan == 'RBA1103'
    assert bp.description_ch == '描述文本'


def test_stage_add_leg_creates_first_version_for_new_part():
    service, session = _service(
        tables=dict(_STAGE_TABLES), execute_results=[[]])
    result = service.stage_breakpoint(
        _draft([_add_leg(part_name_ru='Болт с шайбой')]))

    assert result['legs'] == {'add': 1, 'delete': 0}
    assert not result['warnings']
    created = result['created_parts'][0]
    assert created['version_number'] == 1

    part = session.added_of(PartData)[0]
    assert part.part_number == 'C1530820FDE'
    assert part.version_number == 1
    # brand-new part: the root of the version group is itself
    assert part.original_part_id == part.part_id
    assert part.supplier_id == 'SUP_001'
    assert part.part_weight_kg == 0.583
    assert part.part_name_ru == 'Болт с шайбой'  # manual translation
    assert part.deactivated_by_breakpoint_id is None

    header = session.added_of(BreakpointData)[0]
    assert header.breakpoint_status == 'approved'

    supplier_link = session.added_of(PartToSupplier)[0]
    assert supplier_link.part_id == part.part_id
    assert supplier_link.supplier_id == 'SUP_001'

    line_link = session.added_of(PartToLine)[0]
    assert line_link.line_id == 'LNE_001'

    model_link = session.added_of(PartToModel)[0]
    assert model_link.is_active is False  # staged, applied at close
    quantity_link = session.added_of(PartToModelLine)[0]
    assert quantity_link.part_id == part.part_id
    assert quantity_link.model_id == model_link.model_id
    assert quantity_link.configuration_id == model_link.configuration_id
    assert quantity_link.line_id == 'LNE_001'
    assert quantity_link.part_per_vehicle == 3

    ptb = session.added_of(PartToBreakpoint)[0]
    assert ptb.new_part_id == part.part_id
    assert ptb.old_part_id is None
    assert ptb.breakpoint_id == header.breakpoint_id
    assert ptb.model_id == 'MDL_001'
    assert ptb.configuration_id == 'CFG_001'
    assert ptb.supplier_id == 'SUP_001'
    assert ptb.line_id == 'LNE_001'


def test_stage_add_leg_bumps_version_for_existing_part():
    service, session = _service(
        tables=dict(_STAGE_TABLES),
        execute_results=[[_part(version=3, original='PRT_root')]],
    )
    result = service.stage_breakpoint(_draft([_add_leg()]))

    part = session.added_of(PartData)[0]
    assert part.version_number == 4
    assert part.original_part_id == 'PRT_root'
    assert result['created_parts'][0]['version_number'] == 4


def test_stage_add_leg_without_color_skips_color_link():
    service, session = _service(
        tables=dict(_STAGE_TABLES), execute_results=[[]])
    service.stage_breakpoint(_draft([_add_leg()]))
    assert not session.added_of(PartToColor)


def test_stage_add_leg_links_color_when_present():
    tables = dict(_STAGE_TABLES)
    tables[ColorData] = [_color()]
    service, session = _service(
        tables=tables, execute_results=[[]])
    leg = _add_leg(color={
        'is_new': False, 'color_code': '7137M',
        'color_name_ch': '颜色', 'color_name_ru': 'цвет',
    })
    service.stage_breakpoint(_draft([leg]))

    color_link = session.added_of(PartToColor)[0]
    assert color_link.color_id == 'CLR_001'


def test_stage_add_leg_packaging_creates_box_pallet_links():
    service, session = _service(
        tables=dict(_STAGE_TABLES), execute_results=[[]])
    leg = _add_leg(packaging={'variants': [{
        'pallet_length_mm': 2280, 'pallet_width_mm': 1480,
        'pallet_height_mm': 1200, 'pallet_gross_weight_kg': 1254.5,
        'box_length_mm': 550, 'box_width_mm': 365, 'box_height_mm': 260,
        'parts_per_box': 30, 'boxes_per_pallet': 2,
    }]})
    service.stage_breakpoint(_draft([leg]))

    part = session.added_of(PartData)[0]
    box = session.added_of(BoxData)[0]
    pallet = session.added_of(PalletData)[0]
    assert pallet.pallet_weight_kg == 1254.5  # pallet G/W = gross
    box_link = session.added_of(PartToBox)[0]
    assert box_link.part_id == part.part_id
    assert box_link.box_id == box.box_id
    assert box_link.part_per_box == 30
    combination = session.added_of(BoxToPallet)[0]
    assert combination.pallet_id == pallet.pallet_id
    assert combination.box_per_pallet == 2


def test_stage_add_leg_boxless_variant_warns_and_skips():
    service, session = _service(
        tables=dict(_STAGE_TABLES), execute_results=[[]])
    leg = _add_leg(packaging={'variants': [{
        'pallet_length_mm': 2280, 'pallet_width_mm': 1480,
        'pallet_height_mm': 1200, 'pallet_gross_weight_kg': 1254.5,
        'box_length_mm': None, 'box_width_mm': None, 'box_height_mm': None,
        'parts_per_box': None, 'boxes_per_pallet': None,
    }]})
    result = service.stage_breakpoint(_draft([leg]))

    assert not session.added_of(PartToBox)
    assert not session.added_of(BoxToPallet)
    assert any('without Box Size skipped' in w
               for w in result['warnings'])


def test_stage_delete_leg_writes_ptb_for_latest_active():
    old_part = _part(number='C1550820F3E', version=2, part_id='PRT_old')
    service, session = _service(
        tables=dict(_STAGE_TABLES),
        execute_results=[[old_part]],
    )
    result = service.stage_breakpoint(_draft([_delete_leg()]))

    assert result['legs'] == {'add': 0, 'delete': 1}
    assert not result['created_parts']
    ptb = session.added_of(PartToBreakpoint)[0]
    assert ptb.old_part_id == 'PRT_old'
    assert ptb.new_part_id is None
    assert ptb.supplier_id == 'SUP_001'  # read-only payload lookup
    assert not session.added_of(PartData)  # DELETE creates no version
    assert not session.added_of(PartToModel)


def test_stage_delete_leg_rejects_missing_part():
    service, _ = _service(
        tables=dict(_STAGE_TABLES), execute_results=[[]])
    with pytest.raises(StageConflictError) as exc_info:
        service.stage_breakpoint(_draft([_delete_leg()]))
    assert exc_info.value.status_code == 422
    assert 'no active version' in str(exc_info.value)


def test_stage_breakpoint_processes_mixed_legs():
    old_part = _part(number='C1550820F3E', version=1, part_id='PRT_old')
    service, session = _service(
        tables=dict(_STAGE_TABLES),
        execute_results=[[old_part], []],  # DELETE latest, ADD next_version
    )
    result = service.stage_breakpoint(
        _draft([_add_leg(), _delete_leg()]))

    assert result['legs'] == {'add': 1, 'delete': 1}
    ptbs = session.added_of(PartToBreakpoint)
    assert len(ptbs) == 2
    delete_ptb = ptbs[0]  # DELETE legs stage before ADD legs
    add_ptb = ptbs[1]
    assert delete_ptb.new_part_id is None
    assert delete_ptb.old_part_id == 'PRT_old'
    assert add_ptb.old_part_id is None


def test_stage_breakpoint_delete_runs_before_add_for_same_part():
    """Attribute update / redistribution stages DELETE + ADD for one
    part_number in a single breakpoint: the DELETE leg must resolve the
    PRE-EXISTING active version, not the version staged by the ADD leg
    inside the same transaction (autoflush would expose it)."""
    old_part = _part(number='C1530820FDE', version=3, part_id='PRT_old')
    service, session = _service(
        tables=dict(_STAGE_TABLES),
        # draft order is ADD-then-DELETE; stage reorders to DELETE-first
        execute_results=[[old_part], [old_part]],
    )
    result = service.stage_breakpoint(_draft(
        [_add_leg(), _delete_leg(part_number='C1530820FDE')],
    ))

    assert result['legs'] == {'add': 1, 'delete': 1}
    delete_ptb, add_ptb = session.added_of(PartToBreakpoint)
    assert delete_ptb.old_part_id == 'PRT_old'  # pre-existing version
    assert delete_ptb.new_part_id is None
    part = session.added_of(PartData)[0]
    assert part.version_number == 4  # bumped from the resolved old version
    assert part.part_id != 'PRT_old'
    assert add_ptb.new_part_id == part.part_id
    assert add_ptb.old_part_id is None


# ---------------------------------------------------------------------------
# Endpoints (Flask test client + real JWT)
# ---------------------------------------------------------------------------

@pytest.fixture
def client(monkeypatch):
    """Flask test client with rate limiting and engine patched out."""
    from endpoints.base_modify_api import limiter
    monkeypatch.setattr(limiter, 'enabled', False)
    monkeypatch.setattr(api, 'get_engine', object)
    monkeypatch.setattr(api, 'check_connection', lambda _engine: True)
    return api.flask_app.test_client()


@pytest.fixture
def editor_headers():
    token = generate_token('editor', 'editor@example.com', [ROLES['EDITOR']])
    return {'Authorization': f'Bearer {token}'}


@pytest.fixture
def viewer_headers():
    token = generate_token('viewer', 'viewer@example.com', [ROLES['VIEWER']])
    return {'Authorization': f'Bearer {token}'}


def _patch_session(monkeypatch, session):
    """Route get_db_session() of the API module to a FakeSession."""
    monkeypatch.setattr(api, 'get_db_session', lambda: session)


def test_health_ok(client):
    response = client.get('/api/bp/interaction/health')
    assert response.status_code == 200
    assert response.get_json()['status'] == 'healthy'


def test_health_degraded(client, monkeypatch):
    monkeypatch.setattr(api, 'check_connection', lambda _engine: False)
    response = client.get('/api/bp/interaction/health')
    assert response.status_code == 503
    assert response.get_json()['status'] == 'degraded'


def test_report_requires_auth(client):
    response = client.post('/api/bp/interaction/report')
    assert response.status_code == 401


def test_report_forbids_viewer_role(client, viewer_headers):
    response = client.post(
        '/api/bp/interaction/report',
        data={'file': (io.BytesIO(b'data'), 'r.xlsx')},
        content_type='multipart/form-data',
        headers=viewer_headers,
    )
    assert response.status_code == 403


def test_report_rejects_missing_file(client, editor_headers):
    response = client.post('/api/bp/interaction/report',
                           headers=editor_headers)
    assert response.status_code == 400


def test_report_triage_happy_path(client, editor_headers, monkeypatch):
    _patch_session(monkeypatch, FakeSession(
        tables={BreakpointData: [_breakpoint(status='published')]},
    ))
    content = _report_xlsx([
        ('BP26020395', 'B02-R-BOM', 'x'),
        ('BP26020396', 'A01G-R-BOM', 'y'),
    ])
    response = client.post(
        '/api/bp/interaction/report',
        data={'file': (io.BytesIO(content), '2026-09-22_report.xlsx')},
        content_type='multipart/form-data',
        headers=editor_headers,
    )
    body = response.get_json()

    assert response.status_code == 200
    assert body['success'] is True
    assert body['total_in_file'] == 2
    assert [row['bp_no'] for row in body['new']] == ['BP26020396']
    assert body['existing'][0]['breakpoint_status'] == 'published'


def test_report_rejects_unparsable_file(client, editor_headers, monkeypatch):
    _patch_session(monkeypatch, FakeSession())
    content = _report_xlsx([('x', 'y')], header=('A', 'B'))
    response = client.post(
        '/api/bp/interaction/report',
        data={'file': (io.BytesIO(content), 'report.xlsx')},
        content_type='multipart/form-data',
        headers=editor_headers,
    )
    assert response.status_code == 422


def test_preview_happy_path(client, editor_headers, monkeypatch):
    model, configuration = _model(), _configuration('comfort')
    _patch_session(monkeypatch, FakeSession(
        tables={
            SupplierData: [_supplier()],
            LineData: [_line()],
            WorkshopData: [_workshop()],
            ColorData: [],
            BatchData: [_batch()],
        },
        execute_results=[
            [],                        # _lookup_part (new part)
            [(model, configuration)],  # _suggest_by_batch fallback
        ],
    ))
    response = client.post(
        '/api/bp/interaction/preview',
        data={'file': (io.BytesIO(_gbom_xlsx([_gbom_row()])),
                       _GBOM_FILENAME)},
        content_type='multipart/form-data',
        headers=editor_headers,
    )
    body = response.get_json()

    assert response.status_code == 200
    assert body['success'] is True
    draft = body['draft']
    assert draft['breakpoint_number'] == 'BP26020395'
    assert draft['header']['description_ch'] == '描述文本'
    leg = draft['legs'][0]
    assert leg['leg_type'] == 'ADD'
    assert leg['part_lookup'] == {
        'exists': False, 'current_version': 0,
        'next_version': 1, 'is_active': False,
    }
    assert leg['suppliers'][0]['is_new'] is False
    assert leg['line']['workshop_code'] == 'as'
    assert leg['models'] == [{
        'model_code': 'CC7150BA24C',
        'model_name': 'jolion',
        'configuration': 'comfort',
    }]


def test_preview_attaches_packing_list(client, editor_headers, monkeypatch):
    model, configuration = _model(), _configuration('comfort')
    _patch_session(monkeypatch, FakeSession(
        tables={
            SupplierData: [_supplier()],
            LineData: [_line()],
            WorkshopData: [_workshop()],
            ColorData: [],
            BatchData: [_batch()],
        },
        execute_results=[
            [], [(model, configuration)],
        ],
    ))
    response = client.post(
        '/api/bp/interaction/preview',
        data={
            'file': (io.BytesIO(_gbom_xlsx([_gbom_row()])),
                     _GBOM_FILENAME),
            'packing_lists': (io.BytesIO(_packing_xlsx([_packing_row()])),
                              _PACKING_FILENAME),
        },
        content_type='multipart/form-data',
        headers=editor_headers,
    )
    body = response.get_json()

    assert response.status_code == 200
    leg = body['draft']['legs'][0]
    assert leg['packaging'] is not None
    variant = leg['packaging']['variants'][0]
    assert variant['pallet_gross_weight_kg'] == 1254.5
    assert variant['parts_per_box'] == 30
    assert leg['part_weight_kg'] == 0.583


def test_preview_rejects_gbom_without_bp_in_filename(
        client, editor_headers):
    response = client.post(
        '/api/bp/interaction/preview',
        data={'file': (io.BytesIO(_gbom_xlsx([_gbom_row()])), 'gbom.xlsx')},
        content_type='multipart/form-data',
        headers=editor_headers,
    )
    assert response.status_code == 422


def test_breakpoints_rejects_invalid_draft(client, editor_headers):
    response = client.post(
        '/api/bp/interaction/breakpoints',
        json={'breakpoint_number': '26020395', 'legs': []},
        headers=editor_headers,
    )
    body = response.get_json()

    assert response.status_code == 400
    assert body['success'] is False
    assert 'details' in body


def test_breakpoints_rejects_duplicate(client, editor_headers, monkeypatch):
    session = FakeSession(
        tables={BreakpointData: [_breakpoint()]})
    _patch_session(monkeypatch, session)
    response = client.post(
        '/api/bp/interaction/breakpoints',
        json=_draft([_add_leg()]),
        headers=editor_headers,
    )
    body = response.get_json()

    assert response.status_code == 409
    assert body['success'] is False
    assert session.rollbacks == 1
    assert session.commits == 0
    assert session.closed is True


def test_breakpoints_rejects_delete_of_missing_part(
        client, editor_headers, monkeypatch):
    session = FakeSession(
        tables=dict(_STAGE_TABLES), execute_results=[[]])
    _patch_session(monkeypatch, session)
    response = client.post(
        '/api/bp/interaction/breakpoints',
        json=_draft([_delete_leg()]),
        headers=editor_headers,
    )
    body = response.get_json()

    assert response.status_code == 422
    assert body['success'] is False
    assert session.rollbacks == 1
    assert session.commits == 0


def test_breakpoints_stages_add_leg(client, editor_headers, monkeypatch):
    session = FakeSession(
        tables=dict(_STAGE_TABLES), execute_results=[[]])
    _patch_session(monkeypatch, session)
    response = client.post(
        '/api/bp/interaction/breakpoints',
        json=_draft([_add_leg()]),
        headers=editor_headers,
    )
    body = response.get_json()

    assert response.status_code == 200
    assert body['success'] is True
    assert body['breakpoint_status'] == 'approved'
    assert body['legs'] == {'add': 1, 'delete': 0}
    assert body['created_parts'][0]['version_number'] == 1
    assert session.commits == 1
    assert session.rollbacks == 0
    assert session.closed is True
