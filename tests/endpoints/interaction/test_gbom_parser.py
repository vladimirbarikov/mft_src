"""Unit tests for endpoints/interaction/gbom_parser.py.

All Excel inputs are generated in memory via openpyxl — no files on disk.

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 3.0.3+
Maintainer: PLD Engineering Center
Created: 2026-12-16
Last Modified: 2026-12-17
License: MIT
Status: Development
"""

import io

import openpyxl
import pytest

from endpoints.interaction.gbom_parser import (
    ParserError,
    attach_packaging,
    parse_gbom,
    parse_packing_list,
)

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


def _gbom_row(**overrides):
    """Build one G-BOM data row aligned with _GBOM_HEADER."""
    row = {
        'part_number': 'C1530820FDE',
        'part_name_ch': '六角头螺栓和平垫圈组合件',
        'update_type': 'Add',
        'change': None,
        'bom_product': 'B02-R-BOM',
        'quantity': '3',
        'supplier': '上海上标集团紧固件有限公司,宁波敏达汽车科技股份有限公司',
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


def _packing_row(batch: str = 'RAP2477', part: str = '2810950XGW02A',
                 pallet: str | None = '2280×1480×1200',
                 pallet_gw: float | None = 1254.5,
                 box: str | None = '550×365×260',
                 qty_box: int | None = 30, box_qty: int | None = 2,
                 weight: float | None = 0.583) -> list:
    """Build one packing list data row aligned with the headers."""
    return [batch, part, pallet, pallet_gw, box, qty_box, box_qty, weight]


def _packing_xlsx(data_rows):
    return _make_xlsx(
        [_PACKING_HEADER_CN, _PACKING_HEADER_EN, *data_rows],
        sheet_name='分箱',
    )


# ============================================================================
# parse_gbom
# ============================================================================

def test_parse_gbom_returns_legs_with_parsed_fields():
    content = _gbom_xlsx([
        _gbom_row(),
        _gbom_row(part_number='C1550820F3E', update_type='Delete'),
    ])
    draft = parse_gbom(content, _GBOM_FILENAME)

    assert draft['breakpoint_number'] == 'BP26020395'
    assert not draft['warnings']
    assert len(draft['legs']) == 2
    add_leg = draft['legs'][0]
    delete_leg = draft['legs'][1]
    assert add_leg['leg_type'] == 'ADD'
    assert add_leg['part_number'] == 'C1530820FDE'
    assert add_leg['part_per_vehicle'] == 3
    assert add_leg['supplier_names'] == [
        '上海上标集团紧固件有限公司', '宁波敏达汽车科技股份有限公司',
    ]
    assert add_leg['bom_product_code'] == 'b02-r-bom'
    assert add_leg['batch_plan'] == 'RBA1103'
    assert add_leg['batch_code'] == 'RBA'
    assert add_leg['comments'] == 'ECO26020841 / KDCO26002015'
    assert add_leg['line_code'] == 'HAA201'
    assert add_leg['line_name_ch'] == '内饰二线1工位'
    assert add_leg['line_name_en'] == 'Second Line'
    assert add_leg['new_part_available_date'] == '2026-11-01'
    assert delete_leg['leg_type'] == 'DELETE'


def test_parse_gbom_rejects_filename_without_bp_number():
    with pytest.raises(ParserError, match='breakpoint number'):
        parse_gbom(_gbom_xlsx([_gbom_row()]), 'report.xlsx')


def test_parse_gbom_rejects_missing_header_column():
    header = [col for col in _GBOM_HEADER if col != 'In Stock']
    row = _gbom_row()
    row.pop(_GBOM_HEADER.index('In Stock'))  # 'In Stock' position
    with pytest.raises(ParserError, match='batch_plan'):
        parse_gbom(_make_xlsx([header, row]), _GBOM_FILENAME)


def test_parse_gbom_rejects_file_without_data_rows():
    with pytest.raises(ParserError, match='no usable data rows'):
        parse_gbom(_make_xlsx([_GBOM_HEADER]), _GBOM_FILENAME)


def test_parse_gbom_rejects_invalid_excel_bytes():
    with pytest.raises(ParserError, match='Cannot read Excel file'):
        parse_gbom(b'not an excel file', _GBOM_FILENAME)


def test_parse_gbom_skips_unknown_update_type_with_warning():
    draft = parse_gbom(_gbom_xlsx([
        _gbom_row(update_type='Merge'),
        _gbom_row(part_number='P2'),
    ]), _GBOM_FILENAME)

    assert [leg['part_number'] for leg in draft['legs']] == ['P2']
    assert 'cannot determine the leg side' in draft['warnings'][0]


def test_parse_gbom_replace_pair_becomes_delete_and_add():
    """Update(Before)+Replace(After) with different parts = replacement."""
    draft = parse_gbom(_gbom_xlsx([
        _gbom_row(part_number='OLD01', update_type='Update',
                  change='Before Change'),
        _gbom_row(part_number='NEW01', update_type='Replace',
                  change='After Change'),
    ]), _GBOM_FILENAME)

    assert [
        (leg['leg_type'], leg['part_number']) for leg in draft['legs']
    ] == [('DELETE', 'OLD01'), ('ADD', 'NEW01')]
    assert not draft['warnings']


def test_parse_gbom_update_pair_on_same_part_becomes_delete_and_add():
    """Update(Before)+Update(After) with one part = attribute update."""
    draft = parse_gbom(_gbom_xlsx([
        _gbom_row(update_type='Update', change='Before Change'),
        _gbom_row(update_type='Update', change='After Change',
                  quantity='5'),
    ]), _GBOM_FILENAME)

    assert [leg['leg_type'] for leg in draft['legs']] == ['DELETE', 'ADD']
    assert draft['legs'][0]['part_number'] == 'C1530820FDE'
    assert draft['legs'][1]['part_number'] == 'C1530820FDE'
    assert draft['legs'][1]['part_per_vehicle'] == 5
    assert not draft['warnings']


def test_parse_gbom_change_marker_wins_over_update_type():
    """Change='Before Change' beats Update Type='Add' (legacy _role rule)."""
    draft = parse_gbom(_gbom_xlsx([
        _gbom_row(update_type='Add', change='Before Change'),
        _gbom_row(update_type='Update', change='After Change'),
    ]), _GBOM_FILENAME)

    assert [leg['leg_type'] for leg in draft['legs']] == ['DELETE', 'ADD']
    assert not draft['warnings']


def test_parse_gbom_skips_update_replace_without_change_marker():
    """Update/Replace with empty Change cannot be classified (legacy '')."""
    draft = parse_gbom(_gbom_xlsx([
        _gbom_row(part_number='P1', update_type='Replace'),
        _gbom_row(part_number='P2', update_type='Update'),
        _gbom_row(part_number='P3'),
    ]), _GBOM_FILENAME)

    assert [leg['part_number'] for leg in draft['legs']] == ['P3']
    assert len(draft['warnings']) == 2
    assert 'cannot determine the leg side' in draft['warnings'][0]


def test_parse_gbom_warns_on_unbalanced_before_after():
    """A Before Change row without its After counterpart = broken pair."""
    draft = parse_gbom(_gbom_xlsx([
        _gbom_row(part_number='OLD01', change='Before Change'),
        _gbom_row(part_number='P2'),
    ]), _GBOM_FILENAME)

    assert [leg['leg_type'] for leg in draft['legs']] == ['DELETE', 'ADD']
    assert any('unbalanced' in warning for warning in draft['warnings'])


def test_parse_gbom_splits_suppliers_on_all_separators():
    leg = parse_gbom(_gbom_xlsx([
        _gbom_row(supplier='A公司,B公司；C公司;D公司，E公司'),
    ]), _GBOM_FILENAME)['legs'][0]

    assert leg['supplier_names'] == [
        'A公司', 'B公司', 'C公司', 'D公司', 'E公司'
    ]


def test_parse_gbom_workcenter_without_parentheses_warns():
    leg = parse_gbom(_gbom_xlsx([
        _gbom_row(workcenter_name='内饰二线1工位'),
    ]), _GBOM_FILENAME)['legs'][0]

    assert leg['line_name_ch'] == '内饰二线1工位'
    assert leg['line_name_en'] is None
    assert leg['warnings'] == [
        'Workcenter Name has no English part in parentheses'
    ]


def test_parse_gbom_skips_trailing_blank_rows():
    draft = parse_gbom(_gbom_xlsx([
        _gbom_row(),
        [None] * len(_GBOM_HEADER),
    ]), _GBOM_FILENAME)

    assert len(draft['legs']) == 1


# ============================================================================
# parse_packing_list
# ============================================================================

def test_parse_packing_list_forward_fills_merged_pallet_cells():
    result = parse_packing_list(_packing_xlsx([
        _packing_row(part='P1'),
        _packing_row(part='P2', pallet=None, pallet_gw=None),
        _packing_row(part='P1', box='550×365×280'),
    ]), _PACKING_FILENAME)

    assert result['batch_code'] == 'RAP2477'
    assert not result['warnings']
    assert set(result['parts']) == {'P1', 'P2'}
    p2_variant = result['parts']['P2'][0]
    assert p2_variant['pallet_length_mm'] == 2280
    assert p2_variant['pallet_width_mm'] == 1480
    assert p2_variant['pallet_height_mm'] == 1200
    assert p2_variant['pallet_gross_weight_kg'] == 1254.5
    assert len(result['parts']['P1']) == 2  # two box sizes -> two variants


def test_parse_packing_list_skips_case_rows_and_repeated_headers():
    result = parse_packing_list(_packing_xlsx([
        _packing_row(part='P1'),
        [None] * 8,            # CASE subtotal row -> resets the fill
        _PACKING_HEADER_CN,    # repeated header block
        _PACKING_HEADER_EN,
        _packing_row(part='P2', pallet=None, pallet_gw=None),
    ]), _PACKING_FILENAME)

    assert list(result['parts']) == ['P1', 'P2']
    p2_variant = result['parts']['P2'][0]
    assert p2_variant['pallet_length_mm'] is None
    assert any(
        'no valid Pallet Size' in warning for warning in result['warnings']
    )


def test_parse_packing_list_deduplicates_identical_variants():
    result = parse_packing_list(_packing_xlsx([
        _packing_row(part='P1'),
        _packing_row(part='P1'),
    ]), _PACKING_FILENAME)

    assert len(result['parts']['P1']) == 1


def test_parse_packing_list_allows_part_without_box():
    result = parse_packing_list(_packing_xlsx([
        _packing_row(box=None, qty_box=None, box_qty=None),
    ]), _PACKING_FILENAME)

    variant = result['parts']['2810950XGW02A'][0]
    assert variant['box_length_mm'] is None
    assert variant['box_width_mm'] is None
    assert variant['box_height_mm'] is None
    assert variant['parts_per_box'] is None
    assert variant['boxes_per_pallet'] is None
    assert variant['pallet_length_mm'] == 2280


def test_parse_packing_list_rejects_missing_sheet():
    with pytest.raises(ParserError, match='分箱'):
        parse_packing_list(
            _make_xlsx([_PACKING_HEADER_CN, _PACKING_HEADER_EN]),
            _PACKING_FILENAME,
        )


def test_parse_packing_list_rejects_missing_header_column():
    header_cn = [col for col in _PACKING_HEADER_CN if col != '纸箱尺寸']
    header_en = [col for col in _PACKING_HEADER_EN if col != 'Box Size']
    row = _packing_row()
    row.pop(4)  # Box Size position
    with pytest.raises(ParserError, match='Box Size'):
        parse_packing_list(
            _make_xlsx([header_cn, header_en, row], sheet_name='分箱'),
            _PACKING_FILENAME,
        )


def test_parse_packing_list_rejects_batch_mismatch():
    with pytest.raises(ParserError, match='Batch mismatch'):
        parse_packing_list(
            _packing_xlsx([_packing_row(batch='RAN2665')]),
            _PACKING_FILENAME,
        )


def test_parse_packing_list_warns_when_filename_has_no_batch():
    result = parse_packing_list(
        _packing_xlsx([_packing_row()]), 'packing_list.xlsx')

    assert result['batch_code'] == 'RAP2477'
    assert any('filename has no' in warning for warning in result['warnings'])


# ============================================================================
# attach_packaging
# ============================================================================

def _leg(leg_type='ADD', part_number='P1'):
    return {
        'leg_type': leg_type,
        'part_number': part_number,
        'part_weight_kg': None,
        'packaging': None,
        'warnings': [],
    }


def _draft(legs):
    return {'breakpoint_number': 'BP26020395', 'legs': legs, 'warnings': []}


def test_attach_packaging_enriches_add_legs_only():
    draft = _draft([
        _leg('ADD', 'P1'),
        _leg('DELETE', 'P2'),
        _leg('ADD', 'P3'),
    ])
    packing = {'parts': {'P1': [{'unit_net_weight_kg': 0.5,
                                 'box_length_mm': 550}]}}
    attach_packaging(draft, [packing])

    add_leg, delete_leg, missing_leg = draft['legs']
    assert add_leg['packaging'] == {
        'variants': [{'unit_net_weight_kg': 0.5, 'box_length_mm': 550}]
    }
    assert add_leg['part_weight_kg'] == 0.5
    assert delete_leg['packaging'] is None
    assert not delete_leg['warnings']
    assert missing_leg['packaging'] is None
    assert 'No packaging rows' in missing_leg['warnings'][0]


def test_attach_packaging_merges_lists_without_duplicates():
    variant = {'unit_net_weight_kg': 0.5}
    draft = _draft([_leg('ADD', 'P1')])
    attach_packaging(draft, [
        {'parts': {'P1': [variant]}},
        {'parts': {'P1': [dict(variant)]}},
    ])

    assert len(draft['legs'][0]['packaging']['variants']) == 1


def test_attach_packaging_keeps_existing_part_weight():
    leg = _leg('ADD', 'P1')
    leg['part_weight_kg'] = 9.9
    draft = _draft([leg])
    attach_packaging(draft, [{'parts': {'P1': [{'unit_net_weight_kg': 0.5}]}}])

    assert leg['part_weight_kg'] == 9.9
