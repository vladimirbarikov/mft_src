# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position
"""
BP Interaction API Module.

PURPOSE:
    REST API for interactive creation of breakpoints from plant source
    files. The service is ADD-ONLY: every breakpoint is created with
    status 'approved' and this API NEVER drives status transitions or
    applies changes (that lifecycle belongs entirely to bp_modify_api).

INPUT FILES:
    1. Breakpoint report ``YYYY-mm-dd_breakpoint_report.xlsx`` — tracker
       with 'BP No.' and 'BOM Product' columns; used only for triage
       (which BP numbers are new vs already in the database).
    2. G-BOM file ``BPxxxxxxxxx.xlsx`` — one file per breakpoint, rows
       become ADD/DELETE legs of the draft (see gbom_parser.py).
    3. Optional packing lists ``Упаковочный лист партия <batch>.xlsx`` —
       packaging variants for ADD legs (sheet '分箱').

KEY FEATURES:
    1. POST /report — read-only triage of the report file against the
       database (new vs existing breakpoint numbers).
    2. POST /preview — parses G-BOM (+ optional packing lists) into a
       STATELESS draft and enriches it with database lookups (existing
       part versions, suppliers, lines, configuration suggestions from
       batch_to_vehicle, workshop options). Nothing is written.
    3. POST /breakpoints — validates the user-edited draft and stages it
       in ONE transaction: BreakpointData header (status 'approved'),
       new PartData versions for ADD legs (versioning rule: even an
       existing part ALWAYS gets version_number = max+1 with all
       relationships rebuilt from the draft), staged PartToModel rows
       (is_active=false), line-specific PartToModelLine quantities,
       packaging links, part_to_breakpoint legs.
       DELETE legs reference the latest active part version and are
       rejected (422) when the part does not exist.

SUPPLIER MECHANICS (approved 2026-12-16):
    - Existing supplier (matched by supplier_name_ch): linked as-is, all
      fields come from the database automatically.
    - New supplier: location/city/street/building/localization are
      REQUIRED manual fields in the draft ('no data' is an allowed
      conscious value); missing values reject the whole write (422).

ENDPOINTS OVERVIEW (Base URL: /api/bp/interaction):
    POST   /report        - Triage report file (admin OR editor)
    POST   /preview       - Build an enriched draft (admin OR editor)
    POST   /breakpoints   - Stage one edited draft (admin OR editor)
    POST   /auth/token    - JWT token generation (for testing only)
    GET    /health        - Health check endpoint (no auth required)
    GET    /              - API documentation

ARCHITECTURE:
    - Inherits from BaseModifyService (endpoints/modify/base_modify_api.py)
    - Uses create_modify_app() for Flask initialization
    - Excel parsing lives in endpoints/interaction/gbom_parser.py (pure,
      independently tested); column mappings live in
      config/columns_config.py (BP INTERACTION section)

DEPENDENCIES:
    Flask 3.0.3+         - Web framework
    Flask-Limiter 3.12+  - Rate limiting
    flask-cors 6.0.2+    - CORS support
    marshmallow 3.20.0+  - Request validation
    pyjwt 2.8.0+         - JWT authentication
    SQLAlchemy 1.4.54+   - Database ORM
    openpyxl 3.1+        - Excel parsing

Version: 1.2.0
Compatibility: Python 3.14.4+, Flask 3.0.3+
Maintainer: PLD Engineering Center
Created: 2026-12-16
Last Modified: 2026-12-25
License: MIT
Status: Development
"""
# Standard library imports
from pathlib import Path
import io
import os
import re
import sys
import warnings
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

# Third-party imports
from dotenv import load_dotenv
from flask import Blueprint, request
from marshmallow import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
import openpyxl

# The relative path to the root project directory
try:
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
except NameError:
    PROJECT_ROOT = Path("/opt/airflow")

# Add project root to path if needed
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Load environment variables
env_path = PROJECT_ROOT / '.env'
load_dotenv(dotenv_path=env_path)

# Local imports
from config import get_logger
from config.clamav_service import clamav_scanner
from dags.common.connector import check_connection
from endpoints.auth import (
    jwt_required,
    role_required,
    ROLES,
    generate_token,
)
from endpoints.base_modify_api import (
    BaseModifyService,
    get_engine,
    get_db_session,
    rate_limit,
    handle_api_response,
    create_modify_app,
    MOSCOW_TZ,
    FLASK_ENV,
)
from endpoints.interaction.gbom_parser import (
    ParserError,
    parse_gbom,
    parse_packing_list,
    attach_packaging,
)
from database.database import (
    BatchData,
    BatchToVehicle,
    BoxData,
    BoxToPallet,
    BreakpointData,
    ColorData,
    ConfigurationData,
    LineData,
    ModelData,
    PalletData,
    PartData,
    PartToBox,
    PartToBreakpoint,
    PartToColor,
    PartToLine,
    PartToModel,
    PartToModelLine,
    PartToSupplier,
    SupplierData,
    WorkshopData,
    WORKSHOP_CODES_ENUM,
    WORKSHOP_NAMES_ENUM,
)

# Logger setup
logger = get_logger(__name__)

# ========== CONFIGURATION ==========
MAX_FILE_SIZE_MB = int(os.getenv('MAX_FILE_SIZE_MB', '10'))
MAX_FILE_SIZE = MAX_FILE_SIZE_MB * 1024 * 1024

# Report file columns (first sheet, one-row header)
_REPORT_COLUMNS = {'BP No.': 'bp_no', 'BOM Product': 'bom_product'}

# Valid localization values (mirror of LOCALIZATION_ENUM in database.py)
_LOCALIZATION_VALUES = ('yes', 'no', 'no data')

# Breakpoint number pattern (BP + YY + 6 digits)
_BP_NUMBER_RE = re.compile(r'^BP\d{8}$')

# ========== CREATING BLUEPRINT ==========
bp_interaction_bp = Blueprint(
    'bp_interaction', __name__, url_prefix='/api/bp/interaction'
)


class StageConflictError(Exception):
    """Business-rule conflict during staging (carries HTTP status)."""

    def __init__(self, message: str, status_code: int = 422):
        super().__init__(message)
        self.status_code = status_code


# New-supplier fields the user must fill manually in the draft
# ('no data' is an allowed conscious value)
_NEW_SUPPLIER_REQUIRED_FIELDS = (
    'location', 'city', 'street', 'building', 'localization'
)

# Valid packaging type values (mirror of PACKAGING_TYPE_ENUM in database.py)
_PACKAGING_TYPE_VALUES = ('returnable', 'non-returnable', 'no data')

# Valid configuration values (mirror of CONFIGURATION_ENUM in database.py)
_CONFIGURATION_VALUES = (
    'comfort', 'elite', 'tech plus', 'premium', 's version', 'no data'
)

# Workshop code -> name: positional mapping of WORKSHOP_CODES_ENUM to
# WORKSHOP_NAMES_ENUM from database.py ('no data' excluded — placeholder,
# not a real workshop)
_WORKSHOP_NAME_BY_CODE = {
    code: name
    for code, name in zip(
        WORKSHOP_CODES_ENUM.enums, WORKSHOP_NAMES_ENUM.enums
    )
    if code != 'no data'
}


# ========== FILE HELPERS ==========
def _clean(value: Any) -> Optional[str]:
    """Trim a scalar cell value to a string or None (empty -> None)."""
    if value is None:
        return None
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return str(value)


def _open_workbook(file_content: bytes) -> openpyxl.Workbook:
    """Open an .xlsx from bytes (read-only), style warnings suppressed."""
    with warnings.catch_warnings():
        warnings.filterwarnings(
            'ignore', message='Workbook contains no default style'
        )
        return openpyxl.load_workbook(
            io.BytesIO(file_content), read_only=True, data_only=True
        )


def _resolve_report_header(header: Tuple[Any, ...]) -> Dict[str, int]:
    """Map report header titles to column indexes; fail-fast on missing."""
    header_cells = [_clean(cell) for cell in header]
    col_map: Dict[str, int] = {}
    for title, key in _REPORT_COLUMNS.items():
        if title in header_cells:
            col_map[key] = header_cells.index(title)
    missing = [
        title for title, key in _REPORT_COLUMNS.items() if key not in col_map
    ]
    if missing:
        raise ParserError(
            f'Report header is missing required columns: '
            f'{", ".join(missing)}'
        )
    return col_map


def _collect_report_rows(
    rows: Any, col_map: Dict[str, int]
) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Walk report data rows -> (rows, warnings).

    Unusable rows (no BP No., invalid number, duplicates) are skipped
    with a warning instead of failing the whole file.
    """
    report_rows: List[Dict[str, Any]] = []
    report_warnings: List[str] = []
    seen: set = set()
    for row_number, row in enumerate(rows, start=2):
        bp_no = (
            _clean(row[col_map['bp_no']])
            if col_map['bp_no'] < len(row) else None
        )
        bom_product = (
            _clean(row[col_map['bom_product']])
            if col_map['bom_product'] < len(row) else None
        )
        if bp_no is None and bom_product is None:
            continue
        if bp_no is None:
            report_warnings.append(
                f'Row {row_number}: BOM Product without BP No. skipped'
            )
            continue
        bp_no = bp_no.upper()
        if not _BP_NUMBER_RE.match(bp_no):
            report_warnings.append(
                f"Row {row_number}: {bp_no!r} is not a valid "
                f"breakpoint number (BP + 8 digits)"
            )
        if bp_no in seen:
            report_warnings.append(
                f'Duplicate BP No. {bp_no} in the report'
            )
        seen.add(bp_no)
        report_rows.append({'bp_no': bp_no, 'bom_product': bom_product})
    return report_rows, report_warnings


def _parse_breakpoint_report(
    file_content: bytes, filename: str
) -> Dict[str, Any]:
    """Parse the breakpoint report into rows for triage.

    The report (``YYYY-mm-dd_breakpoint_report.xlsx``) has a one-row
    header on the first sheet with 'BP No.' and 'BOM Product' columns.
    Rows are normalized (BP number uppercased); unusable rows are
    skipped with a warning instead of failing the whole file.

    Returns:
        ``{'rows': [{'bp_no': ..., 'bom_product': ...}], 'warnings': []}``.

    Raises:
        ParserError: file empty, header misses required columns, or no
            usable data rows.
    """
    del filename  # kept for a uniform parser signature
    workbook = _open_workbook(file_content)
    worksheet = workbook[workbook.sheetnames[0]]
    rows = worksheet.iter_rows(values_only=True)
    header = next(rows, None)
    if header is None:
        raise ParserError('Breakpoint report file is empty')
    col_map = _resolve_report_header(header)
    report_rows, report_warnings = _collect_report_rows(rows, col_map)
    workbook.close()
    if not report_rows:
        raise ParserError('Breakpoint report contains no usable rows')
    return {'rows': report_rows, 'warnings': report_warnings}


def _read_and_scan_file(
    file: Any, label: str
) -> Tuple[Optional[bytes], Optional[Dict[str, Any]]]:
    """Read an uploaded file into bytes with validation + virus scan.

    Returns:
        ``(content, None)`` on success or ``(None, error_response)``
        where error_response is a ready-to-return error dict.
    """
    filename = file.filename or ''
    if not filename.lower().endswith(('.xlsx', '.xlsm')):
        return None, {
            'success': False,
            'error': f'{label}: only .xlsx/.xlsm files are supported',
            'status_code': 400,
        }
    content = file.read()
    if not content:
        return None, {
            'success': False,
            'error': f'{label}: file {filename!r} is empty',
            'status_code': 400,
        }
    if len(content) > MAX_FILE_SIZE:
        return None, {
            'success': False,
            'error': (
                f'{label}: file {filename!r} exceeds the '
                f'{MAX_FILE_SIZE_MB} MB limit'
            ),
            'status_code': 413,
        }
    if clamav_scanner.is_available():
        is_clean, scan_result = clamav_scanner.scan_stream(content, filename)
        if not is_clean:
            logger.error('VIRUS DETECTED in %s: %s', filename, scan_result)
            return None, {
                'success': False,
                'error': 'File rejected: virus detected',
                'virus': scan_result,
                'status_code': 400,
            }
    return content, None


# ========== DRAFT VALIDATION ==========
def _validate_supplier_block(
    block: Any, errors: Dict[str, List[str]]
) -> None:
    """Validate one supplier block of an ADD leg (in place)."""
    if not isinstance(block, dict):
        errors.setdefault('suppliers', []).append(
            'Each supplier must be an object'
        )
        return
    if not block.get('supplier_name_ch'):
        errors.setdefault('supplier_name_ch', []).append(
            'Required for every supplier'
        )
    if block.get('is_new'):
        for field in _NEW_SUPPLIER_REQUIRED_FIELDS:
            if not block.get(field):
                errors.setdefault(field, []).append(
                    "Required for a new supplier ('no data' is allowed)"
                )
        localization = block.get('localization')
        if localization and localization not in _LOCALIZATION_VALUES:
            errors.setdefault('localization', []).append(
                f'Must be one of: {", ".join(_LOCALIZATION_VALUES)}'
            )


def _validate_models(models: Any, errors: Dict[str, Any]) -> None:
    """Validate the models list of a leg (in place).

    part_to_breakpoint.model_id/configuration_id are NOT NULL, so every
    leg needs at least one model+configuration entry.
    """
    if not isinstance(models, list) or not models:
        errors['models'] = [
            'At least one model+configuration entry is required '
            '(part_to_breakpoint needs both)'
        ]
        return
    for model_index, block in enumerate(models):
        if not isinstance(block, dict):
            errors.setdefault('models', []).append(
                f'Entry {model_index}: must be an object'
            )
            continue
        if not block.get('model_code'):
            errors.setdefault('models', []).append(
                f'Entry {model_index}: model_code is required'
            )
        configuration = block.get('configuration')
        if not configuration:
            errors.setdefault('models', []).append(
                f'Entry {model_index}: configuration is required'
            )
        elif configuration not in _CONFIGURATION_VALUES:
            errors.setdefault('models', []).append(
                f'Entry {model_index}: configuration must be one of: '
                f'{", ".join(_CONFIGURATION_VALUES)}'
            )


def _validate_packaging(packaging: Any, errors: Dict[str, Any]) -> None:
    """Validate the optional packaging block of an ADD leg (in place)."""
    if not isinstance(packaging, dict) or not isinstance(
        packaging.get('variants'), list
    ):
        errors['packaging'] = ["Must be {'variants': [...]}"]
        return
    for variant_index, variant in enumerate(packaging['variants']):
        if not isinstance(variant, dict):
            continue
        for type_field in ('box_type', 'pallet_type'):
            value = variant.get(type_field)
            if value and value not in _PACKAGING_TYPE_VALUES:
                errors.setdefault('packaging', []).append(
                    f'Variant {variant_index}: {type_field} '
                    f'must be one of: '
                    f'{", ".join(_PACKAGING_TYPE_VALUES)}'
                )


def _validate_add_suppliers(suppliers: Any, errors: Dict[str, Any]) -> None:
    """Validate the suppliers list of an ADD leg (in place)."""
    if not isinstance(suppliers, list) or not suppliers:
        errors['suppliers'] = ['ADD leg requires at least one supplier']
        return
    for supplier_index, block in enumerate(suppliers):
        block_errors: Dict[str, List[str]] = {}
        _validate_supplier_block(block, block_errors)
        if block_errors:
            errors.setdefault('suppliers', {})[supplier_index] = (
                block_errors
            )


def _validate_line_block(line: Any, errors: Dict[str, Any]) -> None:
    """Validate the optional line block of an ADD leg (in place)."""
    if line is None:
        return
    if not isinstance(line, dict):
        errors['line'] = ['Must be an object']
        return
    if line.get('is_new'):
        if not line.get('line_code'):
            errors.setdefault('line', {})['line_code'] = ['Required']
        workshop_code = line.get('workshop_code')
        if not workshop_code:
            errors.setdefault('line', {})['workshop_code'] = [
                'Required for a new line (choose from workshop_options)'
            ]
        elif workshop_code not in _WORKSHOP_NAME_BY_CODE:
            errors.setdefault('line', {})['workshop_code'] = [
                'Must be one of: '
                f'{", ".join(sorted(_WORKSHOP_NAME_BY_CODE))}'
            ]


def _validate_leg(_index: int, leg: Any) -> Dict[str, Any]:
    """Validate one draft leg; returns an error dict (empty = valid).

    ``_index`` is the leg position in the draft — kept for the
    symmetric call interface with _validate_draft (unused for now).
    """
    if not isinstance(leg, dict):
        return {'leg': ['Each leg must be an object']}
    errors: Dict[str, Any] = {}
    leg_type = leg.get('leg_type')
    if leg_type not in ('ADD', 'DELETE'):
        errors['leg_type'] = ["Must be 'ADD' or 'DELETE'"]
    if not leg.get('part_number'):
        errors['part_number'] = ['Required']
    _validate_models(leg.get('models'), errors)

    if leg_type != 'ADD':
        return errors
    _validate_add_suppliers(leg.get('suppliers'), errors)
    _validate_line_block(leg.get('line'), errors)
    packaging = leg.get('packaging')
    if packaging is not None:
        _validate_packaging(packaging, errors)
    return errors


def _validate_draft(draft: Any) -> None:
    """Validate the user-edited draft before staging.

    Raises:
        ValidationError: structured messages dict (HTTP 400 via
            handle_api_response).
    """
    if not isinstance(draft, dict):
        raise ValidationError({'draft': ['Request body must be an object']})
    errors: Dict[str, Any] = {}
    bp_number = draft.get('breakpoint_number')
    if not bp_number or not isinstance(bp_number, str):
        errors['breakpoint_number'] = ['Required']
    elif not _BP_NUMBER_RE.match(bp_number.upper()):
        errors['breakpoint_number'] = [
            'Must match BP + 8 digits (e.g. BP26020395)'
        ]
    header = draft.get('header')
    if header is not None and not isinstance(header, dict):
        errors['header'] = ['Must be an object']
    legs = draft.get('legs')
    if not isinstance(legs, list) or not legs:
        errors['legs'] = ['At least one leg is required']
    else:
        leg_errors = {}
        for index, leg in enumerate(legs):
            current = _validate_leg(index, leg)
            if current:
                leg_errors[index] = current
        if leg_errors:
            errors['legs'] = leg_errors
    if errors:
        raise ValidationError(errors)


# ========== SERVICE ==========
class BPInteractionService(BaseModifyService):
    """Interactive breakpoint creation: triage, enrichment, staging."""

    # ------------------------------------------------------------------
    # READ: report triage
    # ------------------------------------------------------------------
    def triage_report(self, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Split report rows into new vs existing breakpoints (read-only)."""
        bp_numbers = [row['bp_no'] for row in rows]
        existing_rows = (
            self.session.query(BreakpointData)
            .where(BreakpointData.breakpoint_number.in_(bp_numbers))
            .all()
            if bp_numbers else []
        )
        existing_map = {
            bp.breakpoint_number: bp for bp in existing_rows
        }
        new_rows: List[Dict[str, Any]] = []
        existing: List[Dict[str, Any]] = []
        for row in rows:
            bp = existing_map.get(row['bp_no'])
            if bp is None:
                new_rows.append(row)
            else:
                existing.append({
                    'bp_no': row['bp_no'],
                    'bom_product': row['bom_product'],
                    'breakpoint_id': bp.breakpoint_id,
                    'breakpoint_status': bp.breakpoint_status,
                })
        return {
            'total_in_file': len(rows),
            'new': new_rows,
            'existing': existing,
        }

    # ------------------------------------------------------------------
    # READ: draft enrichment (preview)
    # ------------------------------------------------------------------
    def enrich_draft(self, draft: Dict[str, Any]) -> Dict[str, Any]:
        """Enrich a parsed draft with database lookups (read-only).

        Adds ``header`` and ``workshop_options`` to the draft and, per
        leg: ``part_lookup``, ``suppliers``, ``line``, ``color`` and a
        prefilled ``models`` list (by bom_product_code, batch fallback).
        Nothing is written; the user reviews and edits the draft before
        POST /breakpoints.
        """
        legs = draft.get('legs', [])
        draft['header'] = {
            'description_ch': next(
                (leg['description_ch'] for leg in legs
                 if leg.get('description_ch')), None
            ),
            'solution_raw': next(
                (leg['solution_raw'] for leg in legs
                 if leg.get('solution_raw')), None
            ),
            'solution_ch': None,
            'comments': ' / '.join(dict.fromkeys(
                leg['comments'] for leg in legs if leg.get('comments')
            )) or None,
            'batch_plan': next(
                (leg['batch_plan'] for leg in legs
                 if leg.get('batch_plan')), None
            ),
        }
        draft['workshop_options'] = self.get_workshop_options()
        for leg in legs:
            leg['part_lookup'] = self._lookup_part(leg['part_number'])
            leg['suppliers'] = [
                self._lookup_supplier(name)
                for name in leg.get('supplier_names', [])
            ]
            leg['line'] = self._lookup_line(leg)
            leg['color'] = self._lookup_color(leg)
            suggestions = self._suggest_models(leg)
            leg['models'] = suggestions
            if not suggestions:
                leg['warnings'].append(
                    'No model suggestions for BOM Product '
                    f"{leg.get('bom_product_code') or 'n/a'} / batch "
                    f"{leg.get('batch_code') or 'n/a'} — "
                    'fill models manually'
                )
        return draft

    def _lookup_part(self, part_number: str) -> Dict[str, Any]:
        """Latest version info for a part number (any activity state)."""
        stmt = (
            select(PartData)
            .where(PartData.part_number == part_number)
            .order_by(PartData.version_number.desc())
        )
        latest = self.session.execute(stmt).scalars().first()
        if latest is None:
            return {
                'exists': False,
                'current_version': 0,
                'next_version': 1,
                'is_active': False,
            }
        return {
            'exists': True,
            'current_version': latest.version_number,
            'next_version': latest.version_number + 1,
            'is_active': latest.deactivated_by_breakpoint_id is None,
        }

    def _lookup_supplier(self, supplier_name_ch: str) -> Dict[str, Any]:
        """Supplier block: existing fields from DB or a new-supplier stub."""
        supplier = (
            self.session.query(SupplierData)
            .where(SupplierData.supplier_name_ch == supplier_name_ch)
            .first()
        )
        if supplier is None:
            return {
                'is_new': True,
                'supplier_name_ch': supplier_name_ch,
                'supplier_name_en': None,
                'location': None,
                'city': None,
                'street': None,
                'building': None,
                'latitude': None,
                'longitude': None,
                'localization': None,
                'required_fields': list(_NEW_SUPPLIER_REQUIRED_FIELDS),
            }
        return {
            'is_new': False,
            'supplier_id': supplier.supplier_id,
            'supplier_name_ch': supplier.supplier_name_ch,
            'supplier_name_en': supplier.supplier_name_en,
            'location': supplier.location,
            'city': supplier.city,
            'street': supplier.street,
            'building': supplier.building,
            'latitude': supplier.latitude,
            'longitude': supplier.longitude,
            'localization': supplier.localization,
        }

    def _lookup_line(self, leg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Line block: existing (with workshop) or a new-line stub."""
        line_code = leg.get('line_code')
        if not line_code:
            return None
        line = (
            self.session.query(LineData)
            .where(LineData.line_code == line_code)
            .first()
        )
        if line is None:
            return {
                'is_new': True,
                'line_code': line_code,
                'line_name_ch': leg.get('line_name_ch'),
                'line_name_en': leg.get('line_name_en'),
                'workshop_code': None,
                'workshop_required': True,
            }
        workshop = (
            self.session.query(WorkshopData)
            .where(WorkshopData.workshop_id == line.workshop_id)
            .first()
        )
        return {
            'is_new': False,
            'line_id': line.line_id,
            'line_code': line.line_code,
            'line_name_ch': line.line_name_ch,
            'line_name_en': line.line_name_en,
            'workshop_code': (
                workshop.workshop_code if workshop else None
            ),
            'workshop_name': (
                workshop.workshop_name if workshop else None
            ),
        }

    def _lookup_color(self, leg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Color block: existing or a new-color stub (None if no color)."""
        color_code = leg.get('color_code')
        if not color_code:
            return None
        color = (
            self.session.query(ColorData)
            .where(ColorData.color_code == color_code)
            .first()
        )
        if color is None:
            return {
                'is_new': True,
                'color_code': color_code,
                'color_name_ch': leg.get('color_name'),
            }
        return {
            'is_new': False,
            'color_id': color.color_id,
            'color_code': color.color_code,
            'color_name_ch': color.color_name_ch,
            'color_name_ru': color.color_name_ru,
        }

    def _suggest_models(self, leg: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Model+configuration suggestions for one leg.

        Primary mapping: ``bom_product_code`` (G-BOM 'BOM Product') ->
        ModelData rows x all ConfigurationData entries. Fallback:
        ``batch_code`` ('In Stock') -> batch_to_vehicle links.
        """
        suggestions = self._suggest_by_bom_product(
            leg.get('bom_product_code')
        )
        if suggestions:
            return suggestions
        return self._suggest_by_batch(leg.get('batch_code'))

    def _suggest_by_bom_product(
        self, bom_product_code: Optional[str]
    ) -> List[Dict[str, Any]]:
        """Models by BOM Product code x all configurations (sorted)."""
        if not bom_product_code:
            return []
        models = (
            self.session.query(ModelData)
            .where(ModelData.bom_product_code == bom_product_code)
            .all()
        )
        if not models:
            return []
        configurations = self.session.query(ConfigurationData).all()
        return sorted(
            (
                {
                    'model_code': model.model_code,
                    'model_name': model.model_name,
                    'configuration': configuration.configuration,
                }
                for model in models
                for configuration in configurations
            ),
            key=lambda entry: (entry['model_code'], entry['configuration']),
        )

    def _suggest_by_batch(
        self, batch_code: Optional[str]
    ) -> List[Dict[str, Any]]:
        """Model+configuration suggestions from batch_to_vehicle."""
        if not batch_code:
            return []
        batch = (
            self.session.query(BatchData)
            .where(BatchData.batch_code == batch_code.upper())
            .first()
        )
        if batch is None:
            return []
        stmt = (
            select(ModelData, ConfigurationData)
            .join(
                BatchToVehicle,
                BatchToVehicle.model_id == ModelData.model_id,
            )
            .join(
                ConfigurationData,
                BatchToVehicle.configuration_id
                == ConfigurationData.configuration_id,
            )
            .where(BatchToVehicle.batch_id == batch.batch_id)
        )
        rows = self.session.execute(stmt).all()
        return [
            {
                'model_code': model.model_code,
                'model_name': model.model_name,
                'configuration': configuration.configuration,
            }
            for model, configuration in rows
        ]

    def get_workshop_options(self) -> List[Dict[str, Any]]:
        """All valid workshop codes with names (enum mapping, no DB)."""
        return [
            {'workshop_code': code, 'workshop_name': name}
            for code, name in sorted(_WORKSHOP_NAME_BY_CODE.items())
        ]


    # ------------------------------------------------------------------
    # WRITE: staging (called in ONE transaction by the endpoint)
    # ------------------------------------------------------------------
    def get_breakpoint(
        self, breakpoint_number: str
    ) -> Optional[BreakpointData]:
        """Return the breakpoint by number or None."""
        return (
            self.session.query(BreakpointData)
            .where(BreakpointData.breakpoint_number == breakpoint_number)
            .first()
        )

    def stage_breakpoint(self, draft: Dict[str, Any]) -> Dict[str, Any]:
        """Stage one validated draft: header + all legs (no commit).

        The caller (endpoint) owns the transaction: commit on success,
        rollback on any exception. Raises StageConflictError for
        business-rule conflicts (carries the HTTP status code).
        """
        bp_number = draft['breakpoint_number'].upper()
        if self.get_breakpoint(bp_number) is not None:
            raise StageConflictError(
                f'Breakpoint {bp_number} already exists',
                status_code=409,
            )
        bp = self._create_header(draft, bp_number)
        warnings: List[str] = []
        created_parts: List[Dict[str, Any]] = []
        add_count = 0
        delete_count = 0
        # DELETE legs first: they must resolve the PRE-EXISTING active
        # version of a part. Attribute updates / workcenter redistribution
        # stage DELETE + ADD for the same part_number in one breakpoint,
        # and after an ADD leg the freshly staged version would become
        # "latest active" inside this transaction (autoflush).
        ordered_legs = sorted(
            draft['legs'], key=lambda leg: leg['leg_type'] == 'ADD'
        )
        for leg in ordered_legs:
            if leg['leg_type'] == 'ADD':
                self._stage_add_leg(leg, bp, warnings, created_parts)
                add_count += 1
            else:
                self._stage_delete_leg(leg, bp, warnings)
                delete_count += 1
        self.session.flush()
        logger.info(
            'Staged breakpoint %s: %d ADD / %d DELETE legs, '
            '%d parts created',
            bp_number, add_count, delete_count, len(created_parts),
        )
        return {
            'breakpoint_id': bp.breakpoint_id,
            'breakpoint_number': bp_number,
            'breakpoint_status': bp.breakpoint_status,
            'legs': {'add': add_count, 'delete': delete_count},
            'created_parts': created_parts,
            'warnings': warnings,
        }

    def _create_header(
        self, draft: Dict[str, Any], bp_number: str
    ) -> BreakpointData:
        """Create the BreakpointData header (status 'approved').

        All three dates (plan/fact/feedback), batch_fact/feedback,
        description_ru/solution_ru and change_domain/change_nature stay
        NULL — they are filled later by bp_modify_api / the pipelines.
        """
        header = draft.get('header') or {}
        bp = BreakpointData()
        bp.breakpoint_number = bp_number
        bp.breakpoint_status = 'approved'
        bp.batch_plan = header.get('batch_plan')
        bp.description_ch = header.get('description_ch')
        bp.solution_ch = header.get('solution_ch')
        bp.comments = header.get('comments')
        self.apply_audit_fields(bp)
        self.session.add(bp)
        self.session.flush()
        return bp

    def _stage_add_leg(
        self,
        leg: Dict[str, Any],
        bp: BreakpointData,
        warnings: List[str],
        created_parts: List[Dict[str, Any]],
    ) -> None:
        """ADD leg: ALWAYS a new PartData version (versioning rule).

        Even when the part already exists, a new version
        (max(version_number) + 1) is created with all relationships
        rebuilt from the draft; old versions stay untouched.
        """
        part_number = leg['part_number']
        supplier_ids = [
            self._resolve_supplier(block, warnings)
            for block in leg['suppliers']
        ]
        original_part_id, next_version = self._next_part_version(
            part_number
        )
        part = PartData()
        part.part_number = part_number
        part.part_name_ch = leg.get('part_name_ch')
        part.part_name_ru = leg.get('part_name_ru')
        part.part_weight_kg = leg.get('part_weight_kg')
        part.supplier_id = supplier_ids[0]
        part.original_part_id = original_part_id
        part.version_number = next_version
        self.apply_audit_fields(part)
        self.session.add(part)
        self.session.flush()
        if part.original_part_id is None:
            # Brand-new part: the root of the version group is itself
            part.original_part_id = part.part_id
        created_parts.append({
            'part_number': part_number,
            'part_id': part.part_id,
            'version_number': next_version,
        })
        line_id = self._resolve_line(leg, warnings)
        color_id = self._resolve_color(leg, warnings)
        self._stage_part_links(part.part_id, supplier_ids, line_id, color_id)
        model_configs = self._stage_models(
            leg,
            part.part_id,
            line_id,
        )
        self._stage_ptb_rows(leg, bp, {
            'new_part_id': part.part_id,
            'supplier_id': supplier_ids[0],
            'line_id': line_id,
        }, model_configs)
        self._stage_packaging(leg, part.part_id, warnings)

    def _stage_part_links(
        self,
        part_id: str,
        supplier_ids: List[str],
        line_id: Optional[str],
        color_id: Optional[str],
    ) -> None:
        """Junction rows of a new part version (supplier/line/color)."""
        for supplier_id in supplier_ids:
            supplier_link = PartToSupplier()
            supplier_link.part_id = part_id
            supplier_link.supplier_id = supplier_id
            self.apply_audit_fields(supplier_link)
            self.session.add(supplier_link)
        if line_id is not None:
            line_link = PartToLine()
            line_link.part_id = part_id
            line_link.line_id = line_id
            self.apply_audit_fields(line_link)
            self.session.add(line_link)
        if color_id is not None:
            color_link = PartToColor()
            color_link.part_id = part_id
            color_link.color_id = color_id
            self.apply_audit_fields(color_link)
            self.session.add(color_link)
        self.session.flush()

    def _stage_ptb_rows(
        self,
        leg: Dict[str, Any],
        bp: BreakpointData,
        part_refs: Dict[str, Any],
        model_configs: List[Tuple[str, str]],
    ) -> None:
        """One part_to_breakpoint row per (model, configuration).

        ``part_refs`` carries new_part_id (ADD) or old_part_id
        (DELETE) plus the supplier_id/line_id payload.
        """
        for model_id, configuration_id in model_configs:
            ptb = PartToBreakpoint()
            ptb.new_part_id = part_refs.get('new_part_id')
            ptb.old_part_id = part_refs.get('old_part_id')
            ptb.breakpoint_id = bp.breakpoint_id
            ptb.model_id = model_id
            ptb.configuration_id = configuration_id
            ptb.interchangeable = leg.get('interchangeable')
            ptb.production_part_disposal = leg.get(
                'production_part_disposal'
            )
            ptb.supplier_id = part_refs.get('supplier_id')
            ptb.line_id = part_refs.get('line_id')
            self.apply_audit_fields(ptb)
            self.session.add(ptb)

    def _stage_delete_leg(
        self,
        leg: Dict[str, Any],
        bp: BreakpointData,
        warnings: List[str],
    ) -> None:
        """DELETE leg: ptb rows referencing the latest ACTIVE version.

        The actual deactivation happens later at apply-time in
        bp_modify_api; here only the history rows are staged.
        """
        part_number = leg['part_number']
        part = self._latest_active_part(part_number)
        if part is None:
            raise StageConflictError(
                f'DELETE leg: part {part_number} not found or has no '
                'active version',
            )
        supplier_id = self._find_supplier_id(leg, warnings)
        line_id = self._find_line_id(leg, warnings)
        model_configs = [
            self._resolve_model_config(block) for block in leg['models']
        ]
        self._stage_ptb_rows(leg, bp, {
            'old_part_id': part.part_id,
            'supplier_id': supplier_id,
            'line_id': line_id,
        }, model_configs)

    def _stage_models(
        self,
        leg: Dict[str, Any],
        part_id: str,
        line_id: Optional[str],
    ) -> List[Tuple[str, str]]:
        """
        Stage inactive model links and line-specific quantities.

        A quantity row is created only when the draft resolves a production
        line. Like the inactive PartToModel parent, it becomes visible through
        active-parts views after bp_modify_api closes the breakpoint.
        """
        model_configs: List[Tuple[str, str]] = []
        for block in leg['models']:
            model_id, configuration_id = self._resolve_model_config(block)

            link = PartToModel()
            link.part_id = part_id
            link.model_id = model_id
            link.configuration_id = configuration_id
            link.is_active = False
            self.apply_audit_fields(link)
            self.session.add(link)

            if line_id is not None:
                quantity = PartToModelLine()
                quantity.part_id = part_id
                quantity.model_id = model_id
                quantity.configuration_id = configuration_id
                quantity.line_id = line_id
                quantity.part_per_vehicle = leg.get('part_per_vehicle')
                self.apply_audit_fields(quantity)
                self.session.add(quantity)

            model_configs.append((model_id, configuration_id))

        self.session.flush()
        return model_configs

    def _stage_packaging(
        self,
        leg: Dict[str, Any],
        part_id: str,
        warnings: List[str],
    ) -> None:
        """Packaging links from packing list variants (box optional)."""
        packaging = leg.get('packaging')
        if not packaging:
            return
        for variant in packaging.get('variants', []):
            box_id = self._find_or_create_box(variant)
            if box_id is None:
                warnings.append(
                    f"Part {leg['part_number']}: packaging variant "
                    'without Box Size skipped'
                )
                continue
            pallet_id = self._find_or_create_pallet(variant)
            link = PartToBox()
            link.part_id = part_id
            link.box_id = box_id
            link.part_per_box = variant.get('parts_per_box')
            self.apply_audit_fields(link)
            self.session.add(link)
            if pallet_id is not None:
                combination = BoxToPallet()
                combination.part_id = part_id
                combination.box_id = box_id
                combination.pallet_id = pallet_id
                combination.box_per_pallet = variant.get('boxes_per_pallet')
                self.apply_audit_fields(combination)
                self.session.add(combination)
        self.session.flush()


    # ------------------------------------------------------------------
    # WRITE helpers: resolution of referenced entities
    # ------------------------------------------------------------------
    def _next_part_version(
        self, part_number: str
    ) -> Tuple[Optional[str], int]:
        """(original_part_id, next_version) for the versioning rule."""
        stmt = (
            select(PartData)
            .where(PartData.part_number == part_number)
            .order_by(PartData.version_number.desc())
        )
        latest = self.session.execute(stmt).scalars().first()
        if latest is None:
            return None, 1
        return (
            latest.original_part_id or latest.part_id,
            latest.version_number + 1,
        )

    def _latest_active_part(self, part_number: str) -> Optional[PartData]:
        """Latest version that was not deactivated by any breakpoint."""
        stmt = (
            select(PartData)
            .where(
                PartData.part_number == part_number,
                PartData.deactivated_by_breakpoint_id.is_(None),
            )
            .order_by(PartData.version_number.desc())
        )
        return self.session.execute(stmt).scalars().first()

    def _resolve_supplier(
        self, block: Dict[str, Any], warnings: List[str]
    ) -> str:
        """Supplier for an ADD leg: link existing or create manual."""
        supplier_name_ch = block['supplier_name_ch']
        existing = (
            self.session.query(SupplierData)
            .where(SupplierData.supplier_name_ch == supplier_name_ch)
            .first()
        )
        if existing is not None:
            if block.get('is_new'):
                warnings.append(
                    f'Supplier {supplier_name_ch} already exists — '
                    'linked instead of creating a duplicate'
                )
            return existing.supplier_id
        if not block.get('is_new'):
            raise StageConflictError(
                f'Supplier {supplier_name_ch} not found — mark it as '
                'new and fill the required fields',
            )
        supplier = SupplierData()
        supplier.supplier_name_ch = supplier_name_ch
        supplier.supplier_name_en = block.get('supplier_name_en')
        supplier.location = block.get('location')
        supplier.city = block.get('city')
        supplier.street = block.get('street')
        supplier.building = block.get('building')
        supplier.localization = block['localization']
        supplier.latitude = block.get('latitude')
        supplier.longitude = block.get('longitude')
        self.apply_audit_fields(supplier)
        self.session.add(supplier)
        self.session.flush()
        return supplier.supplier_id

    def _find_supplier_id(
        self, leg: Dict[str, Any], warnings: List[str]
    ) -> Optional[str]:
        """Read-only supplier lookup for a DELETE leg payload."""
        names = leg.get('supplier_names') or []
        if not names:
            return None
        supplier = (
            self.session.query(SupplierData)
            .where(SupplierData.supplier_name_ch == names[0])
            .first()
        )
        if supplier is None:
            warnings.append(
                f'DELETE leg {leg["part_number"]}: supplier '
                f'{names[0]} not found — supplier_id left empty'
            )
            return None
        return supplier.supplier_id

    def _resolve_workshop(self, workshop_code: str) -> WorkshopData:
        """Workshop by code; find-or-create from the enum mapping.

        Codes outside WORKSHOP_CODES_ENUM are a conflict (the draft
        validation already rejects them with HTTP 400).
        """
        workshop = (
            self.session.query(WorkshopData)
            .where(WorkshopData.workshop_code == workshop_code)
            .first()
        )
        if workshop is not None:
            return workshop
        workshop_name = _WORKSHOP_NAME_BY_CODE.get(workshop_code)
        if workshop_name is None:
            raise StageConflictError(
                f'Workshop {workshop_code} is not in '
                'WORKSHOP_CODES_ENUM — choose one from workshop_options',
            )
        workshop = WorkshopData()
        workshop.workshop_code = workshop_code
        workshop.workshop_name = workshop_name
        self.apply_audit_fields(workshop)
        self.session.add(workshop)
        self.session.flush()
        return workshop

    def _resolve_line(
        self, leg: Dict[str, Any], warnings: List[str]
    ) -> Optional[str]:
        """Line for an ADD leg: link existing or create with workshop."""
        line_block = leg.get('line')
        if not line_block or not line_block.get('line_code'):
            return None
        existing = (
            self.session.query(LineData)
            .where(LineData.line_code == line_block['line_code'])
            .first()
        )
        if existing is not None:
            if line_block.get('is_new'):
                warnings.append(
                    f"Line {line_block['line_code']} already exists — "
                    'linked instead of creating a duplicate'
                )
            return existing.line_id
        workshop = self._resolve_workshop(line_block['workshop_code'])
        line = LineData()
        line.line_code = line_block['line_code']
        line.line_name_ch = line_block.get('line_name_ch')
        line.line_name_en = line_block.get('line_name_en')
        line.workshop_id = workshop.workshop_id
        self.apply_audit_fields(line)
        self.session.add(line)
        self.session.flush()
        return line.line_id

    def _find_line_id(
        self, leg: Dict[str, Any], warnings: List[str]
    ) -> Optional[str]:
        """Read-only line lookup for a DELETE leg payload."""
        line_block = leg.get('line')
        if not line_block or not line_block.get('line_code'):
            return None
        line = (
            self.session.query(LineData)
            .where(LineData.line_code == line_block['line_code'])
            .first()
        )
        if line is None:
            warnings.append(
                f'DELETE leg {leg["part_number"]}: line '
                f"{line_block['line_code']} not found — "
                'line_id left empty'
            )
            return None
        return line.line_id

    def _resolve_color(
        self, leg: Dict[str, Any], warnings: List[str]
    ) -> Optional[str]:
        """Color for an ADD leg: find-or-create by color_code."""
        color_block = leg.get('color')
        if not color_block or not color_block.get('color_code'):
            return None
        color = (
            self.session.query(ColorData)
            .where(ColorData.color_code == color_block['color_code'])
            .first()
        )
        if color is not None:
            return color.color_id
        # chk_color_name_present: at least one name must be NOT NULL —
        # fall back to the code itself when G-BOM has no name
        color_name_ch = color_block.get('color_name_ch')
        if not color_name_ch:
            color_name_ch = color_block['color_code']
            warnings.append(
                f"Color {color_block['color_code']}: no name in G-BOM, "
                'color_code used as color_name_ch'
            )
        color = ColorData()
        color.color_code = color_block['color_code']
        color.color_name_ch = color_name_ch
        color.color_name_ru = color_block.get('color_name_ru')
        self.apply_audit_fields(color)
        self.session.add(color)
        self.session.flush()
        return color.color_id

    def _resolve_model_config(
        self, block: Dict[str, Any]
    ) -> Tuple[str, str]:
        """(model_id, configuration_id) for one draft model entry.

        Models are master data owned by the MFT pipeline — an unknown
        model_code is a conflict (422). Configurations follow the
        pipeline's find-or-create pattern.
        """
        model = (
            self.session.query(ModelData)
            .where(ModelData.model_code == block['model_code'])
            .first()
        )
        if model is None:
            raise StageConflictError(
                f"Model {block['model_code']} not found in model_data — "
                'models are created by the MFT pipeline',
            )
        configuration = (
            self.session.query(ConfigurationData)
            .where(
                ConfigurationData.configuration == block['configuration']
            )
            .first()
        )
        if configuration is None:
            configuration = ConfigurationData()
            configuration.configuration = block['configuration']
            self.apply_audit_fields(configuration)
            self.session.add(configuration)
            self.session.flush()
        return model.model_id, configuration.configuration_id

    def _find_or_create_box(
        self, variant: Dict[str, Any]
    ) -> Optional[str]:
        """Box by (box_type, L, W, H, weight); None when box-less."""
        dims = (
            variant.get('box_length_mm'),
            variant.get('box_width_mm'),
            variant.get('box_height_mm'),
        )
        if any(dim is None for dim in dims):
            return None
        box_type = variant.get('box_type') or 'no data'
        # Manual weight is part of the match key: same-size boxes with
        # different weights stay separate rows (steps 21/23)
        box_weight = variant.get('box_weight_kg')
        box = (
            self.session.query(BoxData)
            .where(
                BoxData.box_type == box_type,
                BoxData.box_length_mm == dims[0],
                BoxData.box_width_mm == dims[1],
                BoxData.box_height_mm == dims[2],
                BoxData.box_weight_kg == box_weight,
            )
            .first()
        )
        if box is not None:
            return box.box_id
        box = BoxData()
        box.box_type = box_type
        box.box_length_mm = dims[0]
        box.box_width_mm = dims[1]
        box.box_height_mm = dims[2]
        # Manual field — the packing list has no box weight
        box.box_weight_kg = box_weight
        self.apply_audit_fields(box)
        self.session.add(box)
        self.session.flush()
        return box.box_id

    def _find_or_create_pallet(
        self, variant: Dict[str, Any]
    ) -> Optional[str]:
        """Pallet by (pallet_type, L, W, H, gross); None w/o Pallet Size."""
        dims = (
            variant.get('pallet_length_mm'),
            variant.get('pallet_width_mm'),
            variant.get('pallet_height_mm'),
        )
        if any(dim is None for dim in dims):
            return None
        pallet_type = variant.get('pallet_type') or 'no data'
        # pallet G/W = gross LOADED pallet: shipment-specific, so it is
        # part of the match key (steps 22/24)
        gross_weight = variant.get('pallet_gross_weight_kg')
        pallet = (
            self.session.query(PalletData)
            .where(
                PalletData.pallet_type == pallet_type,
                PalletData.pallet_length_mm == dims[0],
                PalletData.pallet_width_mm == dims[1],
                PalletData.pallet_height_mm == dims[2],
                PalletData.pallet_weight_kg == gross_weight,
            )
            .first()
        )
        if pallet is not None:
            return pallet.pallet_id
        pallet = PalletData()
        pallet.pallet_type = pallet_type
        pallet.pallet_length_mm = dims[0]
        pallet.pallet_width_mm = dims[1]
        pallet.pallet_height_mm = dims[2]
        # pallet G/W from the packing list = gross loaded pallet
        pallet.pallet_weight_kg = gross_weight
        self.apply_audit_fields(pallet)
        self.session.add(pallet)
        self.session.flush()
        return pallet.pallet_id


def _parse_packing_uploads(files: Any) -> List[Dict[str, Any]]:
    """Read, scan and parse all optional packing list uploads.

    Raises:
        ParserError: file-level problem (read/scan/parse), prefixed
            with the filename (HTTP 422 in the endpoint).
    """
    packing_lists: List[Dict[str, Any]] = []
    for packing_file in files:
        content, error = _read_and_scan_file(packing_file, 'Packing list')
        if content is None:
            raise ParserError(
                f'{packing_file.filename}: '
                f'{(error or {}).get("error", "failed to read file")}'
            )
        try:
            packing_lists.append(
                parse_packing_list(content, packing_file.filename or '')
            )
        except ParserError as e:
            raise ParserError(f'{packing_file.filename}: {e}') from e
    return packing_lists


# ========== ENDPOINTS ==========
@bp_interaction_bp.route('/report', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
@handle_api_response
def triage_report():
    """Triage a breakpoint report file against the DB (read-only)."""
    file = request.files.get('file')
    if file is None:
        return {
            'success': False,
            'error': "No file part 'file' in the request",
            'status_code': 400,
        }
    content, error = _read_and_scan_file(file, 'Breakpoint report')
    if content is None:
        return error if error is not None else {
            'success': False,
            'error': 'Failed to read the report file',
            'status_code': 400,
        }
    try:
        report = _parse_breakpoint_report(content, file.filename or '')
    except ParserError as e:
        return {'success': False, 'error': str(e), 'status_code': 422}

    session = get_db_session()
    try:
        service = BPInteractionService(session)
        result = service.triage_report(report['rows'])
        result['warnings'] = report['warnings']
        return {'success': True, **result}
    except SQLAlchemyError as e:
        logger.error('Database error in triage_report: %s', e)
        return {
            'success': False,
            'error': 'Database error',
            'status_code': 500,
        }
    finally:
        session.close()


@bp_interaction_bp.route('/preview', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
@handle_api_response
def preview_breakpoint():
    """Build a stateless enriched draft from G-BOM (+ packing lists)."""
    file = request.files.get('file')
    if file is None:
        return {
            'success': False,
            'error': "No file part 'file' (G-BOM) in the request",
            'status_code': 400,
        }
    content, error = _read_and_scan_file(file, 'G-BOM')
    if content is None:
        return error if error is not None else {
            'success': False,
            'error': 'Failed to read the G-BOM file',
            'status_code': 400,
        }
    try:
        draft = parse_gbom(content, file.filename or '')
        packing_lists = _parse_packing_uploads(
            request.files.getlist('packing_lists')
        )
    except ParserError as e:
        return {'success': False, 'error': str(e), 'status_code': 422}
    if packing_lists:
        draft = attach_packaging(draft, packing_lists)

    session = get_db_session()
    try:
        service = BPInteractionService(session)
        enriched = service.enrich_draft(draft)
        return {'success': True, 'draft': enriched}
    except SQLAlchemyError as e:
        logger.error('Database error in preview_breakpoint: %s', e)
        return {
            'success': False,
            'error': 'Database error',
            'status_code': 500,
        }
    finally:
        session.close()


@bp_interaction_bp.route('/breakpoints', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
@handle_api_response
def stage_breakpoint():
    """Stage one user-edited draft in ONE transaction (add-only)."""
    draft = request.json
    _validate_draft(draft)

    session = get_db_session()
    try:
        service = BPInteractionService(session)
        result = service.stage_breakpoint(draft)
        session.commit()
        return {'success': True, **result}
    except StageConflictError as e:
        session.rollback()
        logger.warning('Stage conflict: %s', e)
        return {
            'success': False,
            'error': str(e),
            'status_code': e.status_code,
        }
    except SQLAlchemyError as e:
        session.rollback()
        logger.error('Database error in stage_breakpoint: %s', e)
        return {
            'success': False,
            'error': 'Database error',
            'status_code': 500,
        }
    finally:
        session.close()


@bp_interaction_bp.route('/auth/token', methods=['POST'])
@rate_limit()
def generate_auth_token():
    """Generate JWT token for testing."""
    try:
        data = request.json or {}
        username = data.get('username', 'test_user')
        email = data.get('email', 'test@company.com')
        roles = data.get('roles', ['viewer'])

        token = generate_token(username, email, roles)

        return {
            'success': True,
            'token': token,
            'expires_in': 8 * 3600,
            'user': {
                'username': username,
                'email': email,
                'roles': roles,
            },
        }

    except Exception as e:  # pylint: disable=broad-exception-caught
        logger.error('Error generating token: %s', e)
        return {
            'success': False,
            'error': str(e),
        }, 500


@bp_interaction_bp.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint (uses the shared engine)."""
    try:
        healthy = check_connection(get_engine())
        return {
            'status': 'healthy' if healthy else 'degraded',
            'service': 'BP Interaction API',
            'version': '1.0.0',
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'environment': FLASK_ENV,
            'database': 'healthy' if healthy else 'unhealthy',
        }, 200 if healthy else 503

    except Exception as e:  # pylint: disable=broad-exception-caught
        return {
            'status': 'unhealthy',
            'service': 'BP Interaction API',
            'error': str(e),
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
        }, 503


@bp_interaction_bp.route('/', methods=['GET'])
def api_documentation():
    """API documentation."""
    return {
        'name': 'BP Interaction API',
        'version': '1.0.0',
        'description': (
            'Interactive creation of breakpoints from plant source '
            'files (G-BOM + packing lists). ADD-ONLY: breakpoints are '
            'staged with status approved; the lifecycle and apply-time '
            'logic belong to bp_modify_api.'
        ),
        'endpoints': {
            '/api/bp/interaction/report': {
                'methods': ['POST'],
                'auth': ['admin', 'editor'],
                'description': (
                    'Read-only triage of a breakpoint report file: '
                    'which BP numbers are new vs already in the database'
                ),
            },
            '/api/bp/interaction/preview': {
                'methods': ['POST'],
                'auth': ['admin', 'editor'],
                'description': (
                    'Parse G-BOM (+ optional packing_lists files) into '
                    'a stateless draft enriched with database lookups '
                    '(parts, suppliers, lines, model suggestions, '
                    'workshop options). Nothing is written.'
                ),
            },
            '/api/bp/interaction/breakpoints': {
                'methods': ['POST'],
                'auth': ['admin', 'editor'],
                'description': (
                    'Validate and stage the user-edited draft in one '
                    'transaction: BreakpointData header (approved), new '
                    'PartData versions for ADD legs with all '
                    'relationships, staged part_to_breakpoint legs'
                ),
            },
            '/api/bp/interaction/auth/token': {
                'methods': ['POST'],
                'auth': 'none',
                'description': 'JWT token generation (for testing only)',
            },
            '/api/bp/interaction/health': {
                'methods': ['GET'],
                'auth': 'none',
                'description': 'Health check',
            },
        },
    }


# ========== APPLICATION SETUP ==========
flask_app = create_modify_app(bp_interaction_bp, "BP Interaction API")

if __name__ == '__main__':
    # Define host, port, and debug specifically for this API
    FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
    FLASK_PORT = int(os.getenv('BP_INTERACTION_API_PORT', '5006'))
    FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'
    FLASK_ENV = os.getenv('FLASK_ENV', 'development')

    logger.info("=" * 60)
    logger.info("Starting BP Interaction API on %s:%s", FLASK_HOST, FLASK_PORT)
    logger.info("Environment: %s", FLASK_ENV)
    logger.info("=" * 60)

    try:
        flask_app.run(
            host=FLASK_HOST,
            port=FLASK_PORT,
            debug=FLASK_DEBUG,
            threaded=True
        )
    except KeyboardInterrupt:
        logger.info("Shutting down gracefully...")
    except Exception as e:  # pylint: disable=broad-exception-caught
        logger.error("Failed to start application: %s", e, exc_info=True)
        sys.exit(1)
