"""Pure Excel parsers for the bp_interaction_api preview pipeline.

Two upload sources are parsed into stateless draft structures (no DB access):

1. G-BOM file ``BPxxxxxxxxx.xlsx`` — single-sheet BOM change export with a
   one-row header (76 columns). Every data row becomes one draft leg
   (``ADD`` or ``DELETE``) of the breakpoint. The leg side follows the
   legacy find_pairs rule: the ``Change`` column wins over
   ``Update Type`` — 'Before Change' marks the old side (DELETE leg) and
   'After Change' the new side (ADD leg) of a replacement/attribute-update
   pair; ``Update Type`` is only a fallback when ``Change`` is empty
   ('Add'/'Delete').
2. Packing list ``Упаковочный лист партия <batch>.xlsx`` — sheet ``分箱``
   with a two-row header (Chinese in row 1, English in row 2), split into
   container sections separated by ``CASE`` subtotal rows and repeated
   header blocks. Pallet-level columns are merged vertically, so they are
   forward-filled inside a section and reset at every section boundary.

The module is intentionally pure: it never touches the database, Flask or
the project ORM, so it is independently unit-testable on raw files.

Version: 1.1.0
Maintainer: PLD Engineering Center
Created: 2026-02-16
Last Modified: 2026-12-17
License: MIT
Status: Production
"""

import io
import logging
import re
import warnings
from datetime import datetime
from typing import Any

import openpyxl

from config.columns_config import (
    GBOM_COLUMN_MAPPING,
    PACKING_LIST_COLUMNS,
    PACKING_LIST_SHEET_NAME,
)

logger = logging.getLogger(__name__)

__all__ = ['ParserError', 'parse_gbom', 'parse_packing_list', 'attach_packaging']


class ParserError(ValueError):
    """Raised when an uploaded file is structurally invalid (HTTP 422)."""


# ============================================================================
# Regex / constants
# ============================================================================

_GBOM_FILENAME_RE = re.compile(r'(BP\d{8})', re.IGNORECASE)
_BATCH_CODE_RE = re.compile(r'^([A-Za-z]+)')
_PACKING_FILENAME_RE = re.compile(r'партия[\s_]+([A-Za-z]+\d+)', re.IGNORECASE)
_DIMENSIONS_RE = re.compile(
    r'^\s*(\d{1,5})\s*[×xX*хХ]\s*(\d{1,5})\s*[×xX*хХ]\s*(\d{1,5})\s*$'
)
_WORKCENTER_PARENS_RE = re.compile(
    r'^(?P<ch>.*?)\s*[（(]\s*(?P<en>[^)）]*)\s*[)）]\s*$'
)
_SUPPLIER_SPLIT_RE = re.compile(r'[,，;；]')

_UPDATE_TYPE_MAP = {'add': 'ADD', 'delete': 'DELETE'}
_CHANGE_BEFORE = 'before change'
_CHANGE_AFTER = 'after change'

_PACKING_HEADER_VALUES = {
    '零部件号码', 'Part No.',
    *[cn for cn, _, _, _ in PACKING_LIST_COLUMNS],
    *[en for _, en, _, _ in PACKING_LIST_COLUMNS],
}


# ============================================================================
# Scalar helpers
# ============================================================================

def _clean(value: Any) -> str | None:
    """Collapse whitespace and map empty strings to None."""
    if value is None:
        return None
    text = ' '.join(str(value).split())
    return text or None


def _to_int(value: Any) -> int | None:
    """Best-effort int conversion ('3', 3.0 -> 3); None on failure."""
    if value is None:
        return None
    try:
        return round(float(str(value).strip().replace(',', '.')))
    except (TypeError, ValueError):
        return None


def _to_float(value: Any) -> float | None:
    """Best-effort float conversion; None on failure."""
    if value is None:
        return None
    try:
        return float(str(value).strip().replace(',', '.'))
    except (TypeError, ValueError):
        return None


def _parse_dimensions(text: str | None) -> tuple[int, int, int] | None:
    """Parse '550×365×260' (also x/X/*/Cyrillic х) into (L, W, H) ints."""
    if not text:
        return None
    match = _DIMENSIONS_RE.match(text)
    if not match:
        return None
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def _split_workcenter_name(raw: str | None) -> tuple[str | None, str | None]:
    """Split '内饰二线1工位（Second Line…）' into (Chinese, English) parts."""
    if not raw:
        return None, None
    match = _WORKCENTER_PARENS_RE.match(raw)
    if not match:
        return raw, None
    return _clean(match.group('ch')), _clean(match.group('en'))


def _split_suppliers(raw: str | None) -> list[str]:
    """Split a multi-supplier cell on ',', '，', ';', '；'."""
    if not raw:
        return []
    return [name for name in
            (_clean(part) for part in _SUPPLIER_SPLIT_RE.split(raw)) if name]


def _open_workbook(file_content: bytes) -> openpyxl.Workbook:
    """Load an xlsx workbook from raw bytes or raise ParserError."""
    try:
        with warnings.catch_warnings():
            warnings.filterwarnings(
                'ignore', message='Workbook contains no default style'
            )
            return openpyxl.load_workbook(
                io.BytesIO(file_content), read_only=True, data_only=True
            )
    except Exception as exc:  # pylint: disable=broad-exception-caught
        raise ParserError(f'Cannot read Excel file: {exc}') from exc


# ============================================================================
# G-BOM parsing
# ============================================================================

def _resolve_gbom_header(header_row: tuple) -> dict[int, str]:
    """Map column indexes to draft keys; fail-fast on missing columns."""
    col_map: dict[int, str] = {}
    for idx, cell in enumerate(header_row):
        key = GBOM_COLUMN_MAPPING.get(_clean(cell) or '')
        if key:
            col_map[idx] = key
    missing = sorted(set(GBOM_COLUMN_MAPPING.values()) - set(col_map.values()))
    if missing:
        raise ParserError(
            f'G-BOM header is missing required columns: {", ".join(missing)}'
        )
    return col_map


def _classify_leg_side(change_raw: str | None,
                       update_type_raw: str | None) -> str | None:
    """Resolve the leg side of a G-BOM row; None when unclassifiable.

    Legacy find_pairs rule: the Change column wins over Update Type —
    'Before Change' is always the old side (DELETE leg) and
    'After Change' the new side (ADD leg), whatever Update Type says
    (Add/Update/Replace markers inside a pair are ignored). Update Type
    is only a fallback when Change is empty ('Add'/'Delete'); 'Update' or
    'Replace' without a Change marker cannot be classified.
    """
    change = (change_raw or '').lower()
    if change == _CHANGE_BEFORE:
        return 'DELETE'
    if change == _CHANGE_AFTER:
        return 'ADD'
    return _UPDATE_TYPE_MAP.get((update_type_raw or '').lower())


def _build_leg(raw: dict[str, Any], row_number: int,
               warnings: list[str]) -> dict[str, Any] | None:
    """Build one draft leg from a G-BOM data row; None when skipped."""
    part_number = _clean(raw.get('part_number'))
    update_type_raw = _clean(raw.get('update_type'))
    change_raw = _clean(raw.get('change_marker'))
    if (part_number is None and update_type_raw is None
            and change_raw is None):
        return None  # trailing blank row
    if part_number is None:
        warnings.append(f'Row {row_number}: skipped, Part No. is empty')
        return None
    leg_type = _classify_leg_side(change_raw, update_type_raw)
    if leg_type is None:
        warnings.append(
            f'Row {row_number}: skipped, cannot determine the leg side '
            f'(Change={change_raw!r}, Update Type={update_type_raw!r})'
        )
        return None

    leg_warnings: list[str] = []
    batch_plan = _clean(raw.get('batch_plan'))
    batch_match = _BATCH_CODE_RE.match(batch_plan or '')
    line_name_ch, line_name_en = _split_workcenter_name(
        _clean(raw.get('workcenter_name_raw'))
    )
    if _clean(raw.get('workcenter_name_raw')) and line_name_en is None:
        leg_warnings.append(
            'Workcenter Name has no English part in parentheses'
        )

    comment_parts = [
        _clean(raw.get('change_order_no')), _clean(raw.get('mco_no'))
    ]
    available_raw = raw.get('new_part_available_date')
    available_date = _clean(available_raw)
    if isinstance(available_raw, datetime):
        available_date = available_raw.date().isoformat()

    return {
        'leg_type': leg_type,
        'part_number': part_number,
        'part_name_ch': _clean(raw.get('part_name_ch')),
        'part_per_vehicle': _to_int(raw.get('part_per_vehicle')),
        'supplier_names': _split_suppliers(
            _clean(raw.get('supplier_names_raw'))
        ),
        'bom_product_code': (_clean(raw.get('bom_product_code')) or '').lower(),
        'line_code': _clean(raw.get('line_code')),
        'line_name_ch': line_name_ch,
        'line_name_en': line_name_en,
        'color_code': _clean(raw.get('color_code')),
        'color_name': _clean(raw.get('color_name')),
        'interchangeable': _clean(raw.get('interchangeable')),
        'production_part_disposal': _clean(
            raw.get('production_part_disposal')
        ),
        'batch_plan': batch_plan,
        'batch_code': batch_match.group(1).upper() if batch_match else None,
        'change_order_no': comment_parts[0],
        'mco_no': comment_parts[1],
        'comments': ' / '.join(part for part in comment_parts if part) or None,
        'description_ch': _clean(raw.get('description_ch')),
        'solution_raw': _clean(raw.get('solution_raw')),
        'new_part_available_date': available_date,
        'part_weight_kg': None,  # filled from the packing list if available
        'packaging': None,       # filled by attach_packaging()
        'warnings': leg_warnings,
    }


def _collect_gbom_legs(
    rows: Any,
    col_map: dict[int, str],
) -> tuple[list[dict[str, Any]], list[str], int, int]:
    """Walk G-BOM data rows and build the legs plus Change balance counts.

    Returns ``(legs, warnings, before_rows, after_rows)`` where the two
    counters only track rows that produced a leg (skipped rows do not
    distort the Before/After balance check).
    """
    legs: list[dict[str, Any]] = []
    warnings: list[str] = []
    before_rows = 0
    after_rows = 0
    for row_number, row in enumerate(rows, start=2):
        raw = {
            key: row[idx] for idx, key in col_map.items() if idx < len(row)
        }
        change = (_clean(raw.get('change_marker')) or '').lower()
        leg = _build_leg(raw, row_number, warnings)
        if leg is not None:
            legs.append(leg)
            if change == _CHANGE_BEFORE:
                before_rows += 1
            elif change == _CHANGE_AFTER:
                after_rows += 1
    return legs, warnings, before_rows, after_rows


def parse_gbom(file_content: bytes, filename: str) -> dict[str, Any]:
    """
    Parse a G-BOM file into a breakpoint draft with ADD/DELETE legs.

    Leg sides follow the Change column (see the module docstring); a draft
    with unbalanced Before/After Change counts still parses but gets a
    draft-level warning (a Before row without its After counterpart means
    a broken replacement/update pair in the source file).

    Args:
        file_content: raw bytes of ``BPxxxxxxxxx.xlsx``.
        filename: original upload filename; the breakpoint number is taken
            from it (``BP`` + 8 digits).

    Returns:
        ``{'breakpoint_number': str, 'legs': [...], 'warnings': [...]}``.

    Raises:
        ParserError: filename has no BP number, the header misses required
            columns, or the sheet contains no data rows.
    """
    bp_match = _GBOM_FILENAME_RE.search(filename or '')
    if not bp_match:
        raise ParserError(
            f'Cannot extract breakpoint number (BPxxxxxxxx) from filename '
            f'{filename!r}'
        )
    workbook = _open_workbook(file_content)
    worksheet = workbook[workbook.sheetnames[0]]
    rows = worksheet.iter_rows(values_only=True)
    header = next(rows, None)
    if header is None:
        raise ParserError('G-BOM file is empty')
    col_map = _resolve_gbom_header(header)

    legs, warnings, before_rows, after_rows = _collect_gbom_legs(
        rows, col_map
    )
    workbook.close()
    if not legs:
        raise ParserError('G-BOM file contains no usable data rows')
    if before_rows != after_rows:
        warnings.append(
            f'Before/After Change rows are unbalanced: {before_rows} '
            f'Before vs {after_rows} After — check for a broken pair'
        )
    return {
        'breakpoint_number': bp_match.group(1).upper(),
        'legs': legs,
        'warnings': warnings,
    }


# ============================================================================
# Packing list parsing
# ============================================================================

def _resolve_packing_header(row_cn: tuple, row_en: tuple) -> dict[int, tuple]:
    """Map column indexes to (key, level); fail-fast on missing columns."""
    cn_cells = [_clean(cell) for cell in row_cn]
    en_cells = [_clean(cell) for cell in row_en]
    col_map: dict[int, tuple] = {}
    for cn, en, key, level in PACKING_LIST_COLUMNS:
        for idx, (cn_cell, en_cell) in enumerate(zip(cn_cells, en_cells)):
            if cn_cell == cn or en_cell == en:
                col_map[idx] = (key, level)
                break
    missing = [
        f'{cn} / {en}' for cn, en, key, _ in PACKING_LIST_COLUMNS
        if key not in {value[0] for value in col_map.values()}
    ]
    if missing:
        raise ParserError(
            f'Packing list header is missing required columns: '
            f'{"; ".join(missing)}'
        )
    return col_map


def _build_packing_variant(
    raw: dict[str, Any],
    row_number: int,
    part_number: str,
    warnings: list[str],
) -> dict[str, Any]:
    """Build one packaging variant dict from a packing list data row."""
    pallet_dims = _parse_dimensions(_clean(raw.get('pallet_size')))
    if pallet_dims is None:
        warnings.append(
            f'Row {row_number}: no valid Pallet Size for part {part_number}'
        )
    box_dims = _parse_dimensions(_clean(raw.get('box_size')))
    return {
        'pallet_length_mm': pallet_dims[0] if pallet_dims else None,
        'pallet_width_mm': pallet_dims[1] if pallet_dims else None,
        'pallet_height_mm': pallet_dims[2] if pallet_dims else None,
        'pallet_gross_weight_kg': _to_float(
            raw.get('pallet_gross_weight_kg')
        ),
        'box_length_mm': box_dims[0] if box_dims else None,
        'box_width_mm': box_dims[1] if box_dims else None,
        'box_height_mm': box_dims[2] if box_dims else None,
        'parts_per_box': _to_int(raw.get('parts_per_box')),
        'boxes_per_pallet': _to_int(raw.get('boxes_per_pallet')),
        'unit_net_weight_kg': _to_float(raw.get('unit_net_weight_kg')),
    }


def _apply_pallet_fill(
    raw: dict[str, Any],
    col_map: dict[int, tuple],
    fill: dict[str, Any],
) -> None:
    """
    Forward-fill merged (vertically empty) pallet-level columns.

    Values are taken from the last non-empty cell inside the current
    container section; ``fill`` is updated in place.
    """
    for key, level in col_map.values():
        if level != 'pallet':
            continue
        if raw.get(key) is None:
            raw[key] = fill.get(key)
        else:
            fill[key] = raw[key]


def _collect_packing_parts(
    rows: Any,
    col_map: dict[int, tuple],
) -> tuple[dict[str, list], set[str], list[str]]:
    """
    Walk data rows and build the part -> packaging variants index.

    ``CASE`` subtotal rows and repeated header blocks are skipped and reset
    the forward-fill state. Returns ``(parts, batches, warnings)``.
    """
    parts: dict[str, list[dict[str, Any]]] = {}
    warnings: list[str] = []
    batches: set[str] = set()
    fill: dict[str, Any] = {}
    for row_number, row in enumerate(rows, start=3):
        raw = {
            key: row[idx] for idx, (key, _) in col_map.items()
            if idx < len(row)
        }
        part_number = _clean(raw.get('part_number'))
        if part_number is None or part_number in _PACKING_HEADER_VALUES:
            fill = {}  # CASE subtotal row or repeated header block
            continue
        _apply_pallet_fill(raw, col_map, fill)
        batch_no = _clean(raw.get('batch_no'))
        if batch_no:
            batches.add(batch_no.upper())
        variant = _build_packing_variant(raw, row_number, part_number,
                                         warnings)
        variants = parts.setdefault(part_number, [])
        if variant not in variants:
            variants.append(variant)
    return parts, batches, warnings


def parse_packing_list(file_content: bytes, filename: str) -> dict[str, Any]:
    """
    Parse one packing list into a packaging index grouped by part number.

    The sheet ``分箱`` is split into container sections separated by ``CASE``
    subtotal rows and repeated header blocks; both are skipped and reset the
    forward-fill of the merged pallet-level columns. One part may appear in
    several rows with different box/pallet sizes — every distinct variant is
    kept.

    Returns:
        ``{'batch_code': str, 'parts': {part_number: [variant, ...]},
        'warnings': [...]}`` where variant carries pallet/box dimensions,
        weights and quantities.

    Raises:
        ParserError: sheet ``分箱`` missing, header incomplete, or the batch
            number in the file does not match the filename.
    """
    workbook = _open_workbook(file_content)
    if PACKING_LIST_SHEET_NAME not in workbook.sheetnames:
        workbook.close()
        raise ParserError(
            f'Packing list has no sheet {PACKING_LIST_SHEET_NAME!r} '
            f'(sheets: {", ".join(workbook.sheetnames)})'
        )
    worksheet = workbook[PACKING_LIST_SHEET_NAME]
    rows = worksheet.iter_rows(values_only=True)
    row_cn, row_en = next(rows, None), next(rows, None)
    if row_cn is None or row_en is None:
        workbook.close()
        raise ParserError('Packing list sheet has no two-row header')
    col_map = _resolve_packing_header(row_cn, row_en)

    filename_match = _PACKING_FILENAME_RE.search(filename or '')
    filename_batch = (
        filename_match.group(1).upper() if filename_match else None
    )
    parts, batches, warnings = _collect_packing_parts(rows, col_map)
    workbook.close()

    if len(batches) > 1:
        warnings.append(
            f'File mixes several batch numbers: {", ".join(sorted(batches))}'
        )
    batch_code = next(iter(batches), None)
    if filename_batch and batch_code and filename_batch != batch_code:
        raise ParserError(
            f'Batch mismatch: filename says {filename_batch}, '
            f'file contains {batch_code}'
        )
    if filename_batch is None:
        warnings.append(
            'Cannot verify batch number: filename has no "партия <batch>" part'
        )
    return {
        'batch_code': batch_code or filename_batch,
        'parts': parts,
        'warnings': warnings,
    }


# ============================================================================
# Draft enrichment
# ============================================================================

def attach_packaging(
    draft: dict[str, Any],
    packing_lists: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Attach packaging variants from parsed packing lists to ADD legs.

    Merges the ``parts`` indexes of all packing lists, then for every ADD
    leg looks up its part number: found variants are stored in
    ``leg['packaging']['variants']`` and the first variant's unit net weight
    fills ``leg['part_weight_kg']`` (still editable in the draft). A leg
    without packaging stays valid and only gets a warning. DELETE legs are
    never touched — the old part's packaging already exists in the DB.
    """
    merged: dict[str, list[dict[str, Any]]] = {}
    for packing_list in packing_lists:
        for part_number, variants in packing_list.get('parts', {}).items():
            known = merged.setdefault(part_number, [])
            for variant in variants:
                if variant not in known:
                    known.append(variant)

    for leg in draft.get('legs', []):
        if leg.get('leg_type') != 'ADD':
            continue
        variants = merged.get(leg['part_number'])
        if not variants:
            leg['warnings'].append(
                f"No packaging rows found in packing lists for part "
                f"{leg['part_number']}"
            )
            continue
        leg['packaging'] = {'variants': variants}
        if leg['part_weight_kg'] is None:
            leg['part_weight_kg'] = variants[0].get('unit_net_weight_kg')
    return draft
