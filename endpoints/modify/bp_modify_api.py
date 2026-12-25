# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position
"""
BP Manual Modification API Module.

PURPOSE:
    REST API for correcting existing breakpoints and driving their full
    status lifecycle: approved -> published -> closed.

KEY FEATURES:
    1. Excel Layout Read (bp_test shape, lower_snake keys):
        - GET full information about a breakpoint by its number
        - One JSON row per part_to_breakpoint record
        - BEFORE columns come from the old part leg, AFTER columns from the
          new part leg; ADD -> BEFORE columns NULL, DELETE -> AFTER NULL,
          REPLACE -> two rows (DELETE leg + ADD leg)
        - Language fallback (schema v2.3.0 convention):
          part_name/color_name/description/solution -> COALESCE(_ru, _ch)
          supplier_name/line_name -> COALESCE(_en, _ch)
        - Columns that cannot be reconstructed from the database are
          always NULL: new_part_available_date, quantity_batches_in_ss,
          batches_for_old_parts_using_out

    2. Per-Column Filters (GET /breakpoints/search):
        - Every layout column can be filtered
        - Text columns: case-insensitive substring match (ILIKE semantics)
        - ENUM columns (status, box_type, pallet_type, localization): exact
          case-insensitive match
        - Numeric and date columns: <key>_min / <key>_max range filters
        - Breakpoint-level filters (bp_no, status, batch_*, change_*,
          description, solution, comments, change_date) are pushed to SQL;
          all row-level filters are applied on assembled layout rows
        - Pagination: limit (default 100, max 500) + offset

    3. Correction of Breakpoint Header (phase 1 scope):
        - Editable fields: description_ru, solution_ru, comments,
          batch_plan, batch_fact, batch_feedback, breakpoint_date_plan,
          breakpoint_date_fact, breakpoint_date_feedback, change_domain,
          change_nature
        - Never editable here: breakpoint_number, breakpoint_status,
          technical ids (status changes only via /status endpoint)
        - NULL value clears a nullable column
        - part_to_breakpoint payload edits (stock_*, interchangeable,
          production_part_disposal) are phase 2

    4. Status Lifecycle (owned by this API):
        - approved -> published: requires an existing NotificationData
          record (switch notification, 1:1 with breakpoint)
        - published -> closed: requires confirm_feedback=true (production
          feedback received) and applies the changes to part_to_model /
          part_data via apply_breakpoint_changes()
        - closed is terminal; reverse and skip transitions are rejected
        - bp_interaction_api only ADDS new breakpoints (even historical
          already-closed ones); it never drives status transitions

    5. apply_breakpoint_changes():
        - Idempotent: guarded by WHERE is_active = true / NULL checks,
          safe to call more than once
        - For each part_to_breakpoint row: deactivates PartToModel of the
          old part leg, marks part_data deactivated when no active model
          links remain, activates (or creates) PartToModel of the new leg
        - The ETL pipeline applies changes immediately only for breakpoints
          already marked closed in Excel. Approved/published breakpoints are
          staged with inactive PartToModel links and are applied here during
          the published -> closed transition.

    6. Notification Management (phase 1):
        - POST creates the notification (notification_date + optional note)
        - GET returns metadata with file-presence flags (no BYTEA download)
        - PDF upload/download endpoints are planned later

    7. Security & Access Control:
        - JWT authentication required for all data endpoints
        - Role-based access: admin/editor can modify, viewer is read-only
        - Rate limiting to prevent abuse
        - Audit fields (updated_by) via BaseModifyService

ENDPOINTS OVERVIEW (Base URL: /api/bp/modify):
    GET    /breakpoints/{breakpoint_number}
        - Full Excel-layout info for one breakpoint
        - Requires: viewer, editor OR admin role

    GET    /breakpoints/search
        - Same layout with a filter on every column + pagination
        - Requires: viewer, editor OR admin role

    POST   /breakpoints/{breakpoint_number}/modify
        - Correct breakpoint header fields (phase 1 scope)
        - Requires: admin OR editor role

    POST   /breakpoints/{breakpoint_number}/status
        - Status transitions approved -> published -> closed
        - Requires: admin OR editor role

    POST   /breakpoints/{breakpoint_number}/notification
        - Create the switch notification (one per breakpoint)
        - Requires: admin OR editor role

    GET    /breakpoints/{breakpoint_number}/notification
        - Notification metadata with file-presence flags
        - Requires: viewer, editor OR admin role

    GET    /health
        - Health check endpoint (no auth required)

    POST   /auth/token
        - JWT token generation (for testing only)

    GET    /
        - API documentation

ARCHITECTURE:
    - Inherits from BaseModifyService (endpoints/base_modify_api.py)
    - Uses create_modify_app() for Flask initialization
    - Uses apply_audit_fields() for automatic audit trail population

DEPENDENCIES:
    Flask 3.0.3+         - Web framework
    Flask-Limiter 3.12+  - Rate limiting
    flask-cors 6.0.2+    - CORS support
    marshmallow 3.20.0+  - Request validation
    pyjwt 2.8.0+         - JWT authentication
    SQLAlchemy 1.4.54+   - Database ORM

Version: 1.2.0
Compatibility: Python 3.14.4+, Flask 3.0.3+
Maintainer: PLD Engineering Center
Created: 2026-12-04
Last Modified: 2026-12-25
License: MIT
Status: Development
"""
# Standard library imports
from pathlib import Path
import sys
import os
from datetime import datetime
from typing import Dict, Any, List, Optional, Tuple

# Third-party imports
from dotenv import load_dotenv
from flask import Blueprint, request
from marshmallow import Schema, fields, validate, ValidationError
from sqlalchemy import cast, func, String, text
from sqlalchemy.exc import SQLAlchemyError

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
from dags.common.connector import check_connection
from endpoints.auth import (
    jwt_required,
    role_required,
    get_current_email,
    get_current_username,
    ROLES,
    generate_token,
)
from endpoints.base_modify_api import (
    BaseModifyService,
    get_db_session,
    get_engine,
    rate_limit,
    handle_api_response,
    create_modify_app,
    MOSCOW_TZ,
    FLASK_ENV,
)
from database.database import (
    BreakpointData,
    NotificationData,
    PartToBreakpoint,
    PartToModel,
    PartToModelLine,
    ConfigurationToTransmission,
)


# Logger setup
logger = get_logger(__name__)

# ========== CREATING BLUEPRINT ==========
bp_modify_bp = Blueprint('bp_modify', __name__, url_prefix='/api/bp/modify')

# ============================================================================
# FILTER KEY SPECIFICATIONS
# ============================================================================
# Breakpoint-level keys are pushed to SQL in search_breakpoints();
# every other key is matched in Python on the assembled layout rows.

BP_LEVEL_TEXT_KEYS = {
    'bp_no', 'batch_plan', 'batch_fact', 'batch_feedback',
    'change_domain', 'change_nature', 'description', 'solution', 'comments',
}

BP_LEVEL_ENUM_KEYS = {'status'}

BP_LEVEL_RANGE_KEYS = {'change_date'}

ROW_TEXT_KEYS = {
    'bom_product_code', 'bom_product_name', 'configuration', 'transmission',
    'part_no_before', 'part_name_before', 'part_no_after', 'part_name_after',
    'workcenter_code_before', 'workcenter_name_before',
    'workshop_code_before', 'workshop_name_before',
    'workcenter_code_after', 'workcenter_name_after',
    'workshop_code_after', 'workshop_name_after',
    'interchangeable', 'production_part_disposal',
    'supplier_name_before', 'supplier_location_before',
    'supplier_city_before', 'supplier_street_before',
    'supplier_building_before',
    'supplier_name_after', 'supplier_location_after',
    'supplier_city_after', 'supplier_street_after',
    'supplier_building_after',
    'color_code', 'color_name',
}

ROW_ENUM_KEYS = {
    'box_type_before', 'box_type_after',
    'pallet_type_before', 'pallet_type_after',
    'localization_before', 'localization_after',
}

ROW_NUMBER_KEYS = {
    'quantity_parts_in_ss', 'quantity_batches_in_ss',
    'quantity_per_vehicle_before', 'quantity_per_vehicle_after',
    'part_net_weight_before_kg', 'part_net_weight_after_kg',
    'quantity_per_box_before', 'quantity_per_box_after',
    'box_length_before_mm', 'box_width_before_mm', 'box_height_before_mm',
    'box_area_before_m2', 'box_volume_before_m3',
    'box_net_weight_before_kg', 'box_stacking_before_units',
    'box_length_after_mm', 'box_width_after_mm', 'box_height_after_mm',
    'box_area_after_m2', 'box_volume_after_m3',
    'box_net_weight_after_kg', 'box_stacking_after_units',
    'boxes_per_pallet_before_units', 'boxes_per_pallet_after_units',
    'pallet_length_before_mm', 'pallet_width_before_mm',
    'pallet_height_before_mm', 'pallet_area_before_m2',
    'pallet_volume_before_m3', 'pallet_gross_weight_before_kg',
    'pallet_stacking_before_units',
    'pallet_length_after_mm', 'pallet_width_after_mm',
    'pallet_height_after_mm', 'pallet_area_after_m2',
    'pallet_volume_after_m3', 'pallet_gross_weight_after_kg',
    'pallet_stacking_after_units',
    'supplier_latitude_before', 'supplier_longitude_before',
    'supplier_latitude_after', 'supplier_longitude_after',
}

ALL_FILTER_KEYS = (
    BP_LEVEL_TEXT_KEYS | BP_LEVEL_ENUM_KEYS | BP_LEVEL_RANGE_KEYS |
    ROW_TEXT_KEYS | ROW_ENUM_KEYS | ROW_NUMBER_KEYS
)


# ============================================================================
# MARSHMALLOW SCHEMAS
# ============================================================================

class BreakpointModifySchema(Schema):
    """Request schema for breakpoint header correction (phase 1 scope)."""
    changes = fields.Dict(
        required=True,
        validate=validate.Length(min=1, error="At least one change required")
    )
    change_reason = fields.Str(
        required=True,
        validate=validate.Length(min=5, max=500)
    )
    ticket_number = fields.Str(
        required=False,
        allow_none=True,
        validate=validate.Length(max=50)
    )

    # Editable breakpoint_data columns; everything else is rejected.
    EDITABLE_FIELDS = {
        'description_ru': {'type': str, 'max_length': 5000},
        'solution_ru': {'type': str, 'max_length': 5000},
        'comments': {'type': str, 'max_length': 5000},
        'batch_plan': {'type': str, 'max_length': 100},
        'batch_fact': {'type': str, 'max_length': 100},
        'batch_feedback': {'type': str, 'max_length': 100},
        'breakpoint_date_plan': {'type': str, 'format': 'datetime'},
        'breakpoint_date_fact': {'type': str, 'format': 'datetime'},
        'breakpoint_date_feedback': {'type': str, 'format': 'datetime'},
        'change_domain': {'type': str, 'max_length': 50},
        'change_nature': {'type': str, 'max_length': 50},
    }

    @staticmethod
    def validate_changes(data):
        """Validate changes contain only allowed fields and correct types."""
        changes = data.get('changes', {})

        # 1. Check for invalid fields
        invalid_fields = set(changes.keys()) - set(
            BreakpointModifySchema.EDITABLE_FIELDS.keys()
        )
        if invalid_fields:
            raise ValidationError(
                f"Invalid fields: {', '.join(sorted(invalid_fields))}. "
                f"Allowed fields: "
                f"{', '.join(sorted(BreakpointModifySchema.EDITABLE_FIELDS.keys()))}"
            )

        # 2. Check types and values for each field
        errors = []
        for field, value in changes.items():
            rule = BreakpointModifySchema.EDITABLE_FIELDS[field]

            # NULL clears the column (allowed for every editable field)
            if value is None:
                continue

            if not isinstance(value, rule['type']):
                errors.append(
                    f"Field '{field}' must be of type str, "
                    f"got {type(value).__name__}"
                )
                continue

            if 'max_length' in rule and len(value) > rule['max_length']:
                errors.append(
                    f"Field '{field}' exceeds maximum length "
                    f"{rule['max_length']} (got {len(value)} characters)"
                )

            if rule.get('format') == 'datetime':
                try:
                    datetime.fromisoformat(value)
                except ValueError:
                    errors.append(
                        f"Field '{field}' must be an ISO 8601 datetime "
                        f"string, got '{value}'"
                    )

        if errors:
            raise ValidationError("; ".join(errors))

        return data


class StatusChangeSchema(Schema):
    """Request schema for breakpoint status transitions."""
    target_status = fields.Str(
        required=True,
        validate=validate.OneOf(
            ['published', 'closed'],
            error="target_status must be 'published' or 'closed'"
        )
    )
    confirm_feedback = fields.Boolean(required=False)


class NotificationSchema(Schema):
    """Request schema for switch notification creation."""
    notification_date = fields.Str(required=True)
    unproduced_batches_note = fields.Str(
        required=False,
        allow_none=True,
        validate=validate.Length(max=2000)
    )

    @staticmethod
    def validate_notification_date(data):
        """Validate notification_date is an ISO 8601 date."""
        try:
            datetime.fromisoformat(data['notification_date'])
        except ValueError as exc:
            raise ValidationError(
                "Field 'notification_date' must be an ISO 8601 date "
                f"string (YYYY-MM-DD), got '{data['notification_date']}'"
            ) from exc
        return data


# ============================================================================
# CORE SERVICE
# ============================================================================

class BPModifyService(BaseModifyService):
    """Service for breakpoint correction, layout assembly and lifecycle."""

    # ------------------------------------------------------------------
    # Lookup helpers
    # ------------------------------------------------------------------

    def get_breakpoint(self, breakpoint_number: str) -> Optional[BreakpointData]:
        """Get breakpoint by its human-readable number."""
        return self.session.query(BreakpointData).where(
            BreakpointData.breakpoint_number == breakpoint_number
        ).first()

    def get_ptb_rows(self, breakpoint_id: str) -> List[PartToBreakpoint]:
        """Get all part_to_breakpoint rows of a breakpoint."""
        return self.session.query(PartToBreakpoint).where(
            PartToBreakpoint.breakpoint_id == breakpoint_id
        ).all()

    def get_notification(self, breakpoint_id: str) -> Optional[NotificationData]:
        """Get the switch notification linked to a breakpoint."""
        return self.session.query(NotificationData).where(
            NotificationData.breakpoint_id == breakpoint_id
        ).first()

    # ------------------------------------------------------------------
    # Breakpoint-level search (SQL)
    # ------------------------------------------------------------------

    def search_breakpoints(
        self,
        bp_filters: List[Dict[str, Any]]
    ) -> List[BreakpointData]:
        """Search breakpoints with SQL-level filters."""
        query = self.session.query(BreakpointData)

        for flt in bp_filters:
            key = flt['key']
            value = flt['value']

            if key == 'bp_no':
                query = query.where(
                    BreakpointData.breakpoint_number.ilike(f"%{value}%")
                )
            elif key == 'status':
                query = query.where(
                    func.lower(cast(BreakpointData.breakpoint_status, String)) == value.lower()
                )
            elif key == 'description':
                query = query.where(
                    func.coalesce(
                        BreakpointData.description_ru,
                        BreakpointData.description_ch
                    ).ilike(f"%{value}%")
                )
            elif key == 'solution':
                query = query.where(
                    func.coalesce(
                        BreakpointData.solution_ru,
                        BreakpointData.solution_ch
                    ).ilike(f"%{value}%")
                )
            elif key == 'change_date':
                effective_date = func.coalesce(
                    BreakpointData.breakpoint_date_fact,
                    BreakpointData.breakpoint_date_plan
                )
                if flt['op'] == 'min':
                    query = query.where(effective_date >= value)
                elif flt['op'] == 'max':
                    query = query.where(effective_date <= value)
            else:
                column = getattr(BreakpointData, key)
                query = query.where(column.ilike(f"%{value}%"))

        # Sorting in Python: SQLAlchemy 1.4 stubs type Query.order_by as
        # Unknown | None, which triggers false-positive Pylance errors
        breakpoints = query.all()
        breakpoints.sort(key=lambda bp: bp.breakpoint_number or '')
        return breakpoints

    # ------------------------------------------------------------------
    # Excel layout assembly (bp_test shape, lower_snake keys)
    # ------------------------------------------------------------------

    @staticmethod
    def _numeric(value) -> Optional[float]:
        """Convert Numeric/int to float, keep None as None."""
        return float(value) if value is not None else None

    @staticmethod
    def _change_type(ptb: PartToBreakpoint) -> str:
        """Derive change type from the NULL pattern of part legs."""
        if ptb.old_part_id is None:
            return 'ADD'
        if ptb.new_part_id is None:
            return 'DELETE'
        if ptb.new_part_id == ptb.old_part_id:
            return 'UPDATE'
        return 'REPLACE'

    def _part_per_vehicle(self, part, ptb, line) -> Optional[int]:
        """Return quantity for the ptb model/configuration and resolved line."""
        if part is None or line is None:
            return None

        for ptm in (part.models or []):
            if (
                ptm.model_id == ptb.model_id
                and ptm.configuration_id == ptb.configuration_id
            ):
                for quantity in (ptm.line_quantities or []):
                    if quantity.line_id == line.line_id:
                        return quantity.part_per_vehicle

        return None

    @staticmethod
    def _resolve_line(part, ptb, is_after: bool):
        """
        Line for a layout leg. For AFTER the ptb.line_id (line relevant for
        this change) wins; otherwise the first PartToLine link of the part.
        """
        if is_after and ptb.line is not None:
            return ptb.line
        if part is None:
            return None
        links = part.lines or []
        return links[0].line if links else None

    @staticmethod
    def _resolve_supplier(part, ptb, is_after: bool):
        """
        Supplier for a layout leg. For AFTER the ptb.supplier_id (supplier
        relevant for this change) wins; otherwise the part's own supplier.
        """
        if is_after and ptb.supplier is not None:
            return ptb.supplier
        if part is None:
            return None
        return part.supplier

    @staticmethod
    def _resolve_box_pallet(part, box):
        """BoxToPallet link matching the leg's box (or the first one)."""
        if part is None:
            return None
        combinations = part.box_pallet_combinations or []
        if box is not None:
            for btp in combinations:
                if btp.box_id == box.box_id:
                    return btp
        return combinations[0] if combinations else None

    def _transmission_list(self, configuration_id: Optional[str]) -> Optional[str]:
        """Comma-joined active transmissions of the configuration."""
        if not configuration_id:
            return None
        links = self.session.query(ConfigurationToTransmission).where(
            ConfigurationToTransmission.configuration_id == configuration_id,
            ConfigurationToTransmission.is_active.is_(True)
        ).all()
        names = [link.transmission.transmission
                 for link in links if link.transmission]
        return ', '.join(names) if names else None

    @staticmethod
    def _colors(old_part, new_part) -> Tuple[Optional[str], Optional[str]]:
        """
        Color code/name. Per the BP convention the color is taken from the
        AFTER part; the BEFORE part has no color data. Falls back to the
        old part if the new one has none.
        """
        links = []
        if new_part is not None and new_part.colors:
            links = new_part.colors
        elif old_part is not None and old_part.colors:
            links = old_part.colors
        codes = [ptc.color.color_code for ptc in links if ptc.color]
        names = [
            (ptc.color.color_name_ru or ptc.color.color_name_ch)
            for ptc in links if ptc.color
        ]
        color_code = ', '.join(codes) if codes else None
        color_name = ', '.join(n for n in names if n) or None
        return color_code, color_name

    def _leg_data(self, part, ptb, is_after: bool) -> Dict[str, Any]:
        """Assemble one BEFORE/AFTER leg of the layout row."""
        line = self._resolve_line(part, ptb, is_after)
        workshop = line.workshop if line is not None else None
        supplier = self._resolve_supplier(part, ptb, is_after)

        ptb_box = (part.boxes[0] if part and part.boxes else None)
        box = ptb_box.box if ptb_box is not None else None
        btp = self._resolve_box_pallet(part, box)
        pallet = btp.pallet if btp is not None else None

        return {
            'part_per_vehicle': self._part_per_vehicle(part, ptb, line),
            'part_weight_kg': self._numeric(part.part_weight_kg) if part else None,
            # Workcenter / workshop
            'workcenter_code': line.line_code if line else None,
            'workcenter_name': (
                (line.line_name_en or line.line_name_ch) if line else None
            ),
            'workshop_code': workshop.workshop_code if workshop else None,
            'workshop_name': workshop.workshop_name if workshop else None,
            # Box
            'part_per_box': ptb_box.part_per_box if ptb_box else None,
            'box_type': box.box_type if box else None,
            'box_length_mm': box.box_length_mm if box else None,
            'box_width_mm': box.box_width_mm if box else None,
            'box_height_mm': box.box_height_mm if box else None,
            'box_area_m2': self._numeric(box.box_area_m2) if box else None,
            'box_vol_m3': self._numeric(box.box_vol_m3) if box else None,
            'box_weight_kg': self._numeric(box.box_weight_kg) if box else None,
            'box_stacking': box.box_stacking if box else None,
            # Pallet
            'box_per_pallet': btp.box_per_pallet if btp else None,
            'pallet_type': pallet.pallet_type if pallet else None,
            'pallet_length_mm': pallet.pallet_length_mm if pallet else None,
            'pallet_width_mm': pallet.pallet_width_mm if pallet else None,
            'pallet_height_mm': pallet.pallet_height_mm if pallet else None,
            'pallet_area_m2': self._numeric(pallet.pallet_area_m2) if pallet else None,
            'pallet_vol_m3': self._numeric(pallet.pallet_vol_m3) if pallet else None,
            'pallet_weight_kg': self._numeric(pallet.pallet_weight_kg) if pallet else None,
            'pallet_stacking': pallet.pallet_stacking if pallet else None,
            # Supplier
            'supplier_name': (
                (supplier.supplier_name_en or supplier.supplier_name_ch)
                if supplier else None
            ),
            'supplier_location': supplier.location if supplier else None,
            'supplier_city': supplier.city if supplier else None,
            'supplier_street': supplier.street if supplier else None,
            'supplier_building': supplier.building if supplier else None,
            'supplier_latitude': self._numeric(supplier.latitude) if supplier else None,
            'supplier_longitude': self._numeric(supplier.longitude) if supplier else None,
            'localization': supplier.localization if supplier else None,
        }

    def _build_row(self, bp: BreakpointData, ptb: PartToBreakpoint) -> Dict[str, Any]:
        """Assemble one bp_test-layout row (lower_snake keys)."""
        old_part = ptb.old_part
        new_part = ptb.new_part
        before = self._leg_data(old_part, ptb, is_after=False)
        after = self._leg_data(new_part, ptb, is_after=True)
        color_code, color_name = self._colors(old_part, new_part)

        return {
            # Technical extra (not part of the 89 Excel columns)
            'change_type': self._change_type(ptb),
            # Breakpoint header
            'bp_no': bp.breakpoint_number,
            'status': bp.breakpoint_status,
            'batch_plan': bp.batch_plan,
            'new_part_available_date': None,
            'batch_fact': bp.batch_fact,
            'change_date': (
                (bp.breakpoint_date_fact or bp.breakpoint_date_plan).isoformat()
                if (bp.breakpoint_date_fact or bp.breakpoint_date_plan) else None
            ),
            'batch_feedback': bp.batch_feedback,
            'bom_product_code': (
                ptb.model.bom_product_code if ptb.model else None
            ),
            'bom_product_name': ptb.model.model_name if ptb.model else None,
            # Part identity
            'part_no_before': old_part.part_number if old_part else None,
            'part_name_before': (
                (old_part.part_name_ru or old_part.part_name_ch)
                if old_part else None
            ),
            'quantity_parts_in_ss': self._numeric(ptb.stock_3029),
            'quantity_batches_in_ss': None,
            'configuration': (
                ptb.configuration.configuration if ptb.configuration else None
            ),
            'batches_for_old_parts_using_out': None,
            'transmission': self._transmission_list(ptb.configuration_id),
            'part_no_after': new_part.part_number if new_part else None,
            'part_name_after': (
                (new_part.part_name_ru or new_part.part_name_ch)
                if new_part else None
            ),
            # Vehicle usage + workcenter/workshop
            'quantity_per_vehicle_before': before['part_per_vehicle'],
            'workcenter_code_before': before['workcenter_code'],
            'workcenter_name_before': before['workcenter_name'],
            'workshop_code_before': before['workshop_code'],
            'workshop_name_before': before['workshop_name'],
            'quantity_per_vehicle_after': after['part_per_vehicle'],
            'workcenter_code_after': after['workcenter_code'],
            'workcenter_name_after': after['workcenter_name'],
            'workshop_code_after': after['workshop_code'],
            'workshop_name_after': after['workshop_name'],
            # Part weight
            'part_net_weight_before_kg': before['part_weight_kg'],
            'part_net_weight_after_kg': after['part_weight_kg'],
            # Box BEFORE
            'quantity_per_box_before': before['part_per_box'],
            'box_type_before': before['box_type'],
            'box_length_before_mm': before['box_length_mm'],
            'box_width_before_mm': before['box_width_mm'],
            'box_height_before_mm': before['box_height_mm'],
            'box_area_before_m2': before['box_area_m2'],
            'box_volume_before_m3': before['box_vol_m3'],
            'box_net_weight_before_kg': before['box_weight_kg'],
            'box_stacking_before_units': before['box_stacking'],
            # Box AFTER
            'quantity_per_box_after': after['part_per_box'],
            'box_type_after': after['box_type'],
            'box_length_after_mm': after['box_length_mm'],
            'box_width_after_mm': after['box_width_mm'],
            'box_height_after_mm': after['box_height_mm'],
            'box_area_after_m2': after['box_area_m2'],
            'box_volume_after_m3': after['box_vol_m3'],
            'box_net_weight_after_kg': after['box_weight_kg'],
            'box_stacking_after_units': after['box_stacking'],
            # Pallet BEFORE
            'boxes_per_pallet_before_units': before['box_per_pallet'],
            'pallet_type_before': before['pallet_type'],
            'pallet_length_before_mm': before['pallet_length_mm'],
            'pallet_width_before_mm': before['pallet_width_mm'],
            'pallet_height_before_mm': before['pallet_height_mm'],
            'pallet_area_before_m2': before['pallet_area_m2'],
            'pallet_volume_before_m3': before['pallet_vol_m3'],
            'pallet_gross_weight_before_kg': before['pallet_weight_kg'],
            'pallet_stacking_before_units': before['pallet_stacking'],
            # Pallet AFTER
            'boxes_per_pallet_after_units': after['box_per_pallet'],
            'pallet_type_after': after['pallet_type'],
            'pallet_length_after_mm': after['pallet_length_mm'],
            'pallet_width_after_mm': after['pallet_width_mm'],
            'pallet_height_after_mm': after['pallet_height_mm'],
            'pallet_area_after_m2': after['pallet_area_m2'],
            'pallet_volume_after_m3': after['pallet_vol_m3'],
            'pallet_gross_weight_after_kg': after['pallet_weight_kg'],
            'pallet_stacking_after_units': after['pallet_stacking'],
            # Change attributes
            'production_part_disposal': ptb.production_part_disposal,
            'interchangeable': ptb.interchangeable,
            # Supplier BEFORE
            'supplier_name_before': before['supplier_name'],
            'supplier_location_before': before['supplier_location'],
            'supplier_city_before': before['supplier_city'],
            'supplier_street_before': before['supplier_street'],
            'supplier_building_before': before['supplier_building'],
            'supplier_latitude_before': before['supplier_latitude'],
            'supplier_longitude_before': before['supplier_longitude'],
            'localization_before': before['localization'],
            # Supplier AFTER
            'supplier_name_after': after['supplier_name'],
            'supplier_location_after': after['supplier_location'],
            'supplier_city_after': after['supplier_city'],
            'supplier_street_after': after['supplier_street'],
            'supplier_building_after': after['supplier_building'],
            'supplier_latitude_after': after['supplier_latitude'],
            'supplier_longitude_after': after['supplier_longitude'],
            'localization_after': after['localization'],
            # Texts
            'description': bp.description_ru or bp.description_ch,
            'solution': bp.solution_ru or bp.solution_ch,
            'color_code': color_code,
            'color_name': color_name,
            'comments': bp.comments,
        }

    def build_layout_rows(
        self,
        bp: BreakpointData,
        ptb_rows: List[PartToBreakpoint]
    ) -> List[Dict[str, Any]]:
        """Assemble layout rows for all ptb records of a breakpoint."""
        return [self._build_row(bp, ptb) for ptb in ptb_rows]

    # ------------------------------------------------------------------
    # Header correction (phase 1 scope)
    # ------------------------------------------------------------------

    @staticmethod
    def apply_header_changes(
        bp: BreakpointData,
        changes: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Apply validated header changes. Returns a dict of actually applied
        changes with old/new values (empty dict = nothing changed).
        """
        applied = {}
        for field, new_value in changes.items():
            old_value = getattr(bp, field)

            if field in ('breakpoint_date_plan', 'breakpoint_date_fact', 'breakpoint_date_feedback') and isinstance(new_value, str):
                new_value = datetime.fromisoformat(new_value)

            if old_value is None and new_value is None:
                continue
            if old_value is not None and new_value is not None:
                if str(old_value) == str(new_value):
                    continue

            setattr(bp, field, new_value)
            applied[field] = {
                'old': (
                    old_value.isoformat()
                    if isinstance(old_value, datetime) else old_value
                ),
                'new': (
                    new_value.isoformat()
                    if isinstance(new_value, datetime) else new_value
                ),
            }
        return applied

    # ------------------------------------------------------------------
    # Status lifecycle: apply changes on published -> closed
    # ------------------------------------------------------------------

    def apply_breakpoint_changes(self, bp: BreakpointData) -> Dict[str, Any]:
        """
        Apply the breakpoint's changes to part_to_model / part_data.

        Idempotent: deactivation is guarded by WHERE is_active = true,
        reactivation by WHERE is_active = false OR
        deactivated_by_breakpoint_id IS NOT NULL, and part_data deactivation
        by IS NULL, so repeated calls are safe.

        The ETL pipeline applies changes immediately only for breakpoints
        already marked closed in Excel. Approved/published breakpoints are
        staged with inactive PartToModel links and are applied here during
        the published -> closed transition.
        """
        ptb_rows = self.get_ptb_rows(bp.breakpoint_id)

        deactivated_links = 0
        activated_links = 0
        created_links = 0
        parts_marked_inactive = 0
        parts_reactivated = 0

        for ptb in ptb_rows:
            old_part_per_vehicle = None

            # --- Old leg: deactivate PartToModel ------------------------
            if ptb.old_part_id:
                if ptb.line_id:
                    old_quantity = self.session.query(PartToModelLine).where(
                        PartToModelLine.part_id == ptb.old_part_id,
                        PartToModelLine.model_id == ptb.model_id,
                        PartToModelLine.configuration_id == ptb.configuration_id,
                        PartToModelLine.line_id == ptb.line_id,
                    ).first()
                    if old_quantity is not None:
                        old_part_per_vehicle = (
                            old_quantity.part_per_vehicle
                        )

                result = self.session.execute(
                    text("""
                        UPDATE part_to_model
                        SET is_active = false,
                            deactivated_by_breakpoint_id = :bp_id
                        WHERE part_id = :part_id
                          AND model_id = :model_id
                          AND configuration_id = :config_id
                          AND is_active = true
                    """),
                    {
                        'bp_id': bp.breakpoint_id,
                        'part_id': ptb.old_part_id,
                        'model_id': ptb.model_id,
                        'config_id': ptb.configuration_id,
                    }
                )
                deactivated_links += result.rowcount or 0

                # Mark part_data deactivated when no active models remain
                remaining = self.session.query(PartToModel).where(
                    PartToModel.part_id == ptb.old_part_id,
                    PartToModel.is_active.is_(True)
                ).count()
                if remaining == 0:
                    mark_result = self.session.execute(
                        text("""
                            UPDATE part_data
                            SET deactivated_by_breakpoint_id = :bp_id
                            WHERE part_id = :part_id
                              AND deactivated_by_breakpoint_id IS NULL
                        """),
                        {'bp_id': bp.breakpoint_id, 'part_id': ptb.old_part_id}
                    )
                    parts_marked_inactive += mark_result.rowcount or 0

            # --- New leg: activate (or create) PartToModel --------------
            if ptb.new_part_id:
                new_ptm = self.session.query(PartToModel).where(
                    PartToModel.part_id == ptb.new_part_id,
                    PartToModel.model_id == ptb.model_id,
                    PartToModel.configuration_id == ptb.configuration_id
                ).first()

                if new_ptm is not None:
                    # Raw UPDATE on purpose: the deactivate above bypasses the
                    # ORM identity map, so attribute checks on new_ptm would see
                    # stale state when old and new legs are the same row
                    activate_result = self.session.execute(
                        text("""
                            UPDATE part_to_model
                            SET is_active = true,
                                deactivated_by_breakpoint_id = NULL
                            WHERE part_id = :part_id
                            AND model_id = :model_id
                            AND configuration_id = :config_id
                            AND (is_active = false
                                OR deactivated_by_breakpoint_id IS NOT NULL)
                        """),
                        {
                            'part_id': ptb.new_part_id,
                            'model_id': ptb.model_id,
                            'config_id': ptb.configuration_id,
                        }
                    )
                    activated_links += activate_result.rowcount or 0
                else:
                    ptm = PartToModel()
                    ptm.part_id = ptb.new_part_id
                    ptm.model_id = ptb.model_id
                    ptm.configuration_id = ptb.configuration_id
                    ptm.is_active = True
                    self.apply_audit_fields(ptm)
                    self.session.add(ptm)
                    created_links += 1

                if ptb.line_id:
                    new_quantity = self.session.query(PartToModelLine).where(
                        PartToModelLine.part_id == ptb.new_part_id,
                        PartToModelLine.model_id == ptb.model_id,
                        PartToModelLine.configuration_id == ptb.configuration_id,
                        PartToModelLine.line_id == ptb.line_id,
                    ).first()

                    if new_quantity is None:
                        new_quantity = PartToModelLine()
                        new_quantity.part_id = ptb.new_part_id
                        new_quantity.model_id = ptb.model_id
                        new_quantity.configuration_id = ptb.configuration_id
                        new_quantity.line_id = ptb.line_id
                        new_quantity.part_per_vehicle = old_part_per_vehicle
                        self.apply_audit_fields(new_quantity)
                        self.session.add(new_quantity)

                # Clear a stale deactivation mark on the new part version
                clear_result = self.session.execute(
                    text("""
                        UPDATE part_data
                        SET deactivated_by_breakpoint_id = NULL
                        WHERE part_id = :part_id
                          AND deactivated_by_breakpoint_id IS NOT NULL
                    """),
                    {'part_id': ptb.new_part_id}
                )
                parts_reactivated += clear_result.rowcount or 0

        return {
            'transitions_processed': len(ptb_rows),
            'deactivated_links': deactivated_links,
            'activated_links': activated_links,
            'created_links': created_links,
            'parts_marked_inactive': parts_marked_inactive,
            'parts_reactivated': parts_reactivated,
        }


# ============================================================================
# FILTER HELPERS
# ============================================================================

def _parse_filters(args) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Parse query params into (breakpoint-level, row-level) filter lists.
    Raises ValueError (HTTP 400) on unknown keys or bad numeric values.
    """
    bp_filters: List[Dict[str, Any]] = []
    row_filters: List[Dict[str, Any]] = []

    for raw_key, raw_value in args.items():
        if raw_key in ('limit', 'offset') or raw_value in (None, ''):
            continue

        key = raw_key.lower()

        # Range filters: <key>_min / <key>_max for numeric and date columns
        if key.endswith('_min') or key.endswith('_max'):
            base = key[:-4]
            op = key[-3:]
            if base in ROW_NUMBER_KEYS:
                try:
                    value = float(raw_value)
                except (ValueError, TypeError) as exc:
                    raise ValueError(
                        f"Filter '{key}' must be numeric, got '{raw_value}'"
                    ) from exc
                row_filters.append(
                    {'key': base, 'op': op, 'kind': 'number', 'value': value}
                )
            elif base in BP_LEVEL_RANGE_KEYS:
                bp_filters.append(
                    {'key': base, 'op': op, 'kind': 'date', 'value': raw_value}
                )
            else:
                raise ValueError(
                    f"Range filter '{key}' is not supported. Range filters "
                    f"are available for numeric columns and 'change_date'."
                )
            continue

        # Exact/contains filters
        if key in BP_LEVEL_TEXT_KEYS or key in ROW_TEXT_KEYS:
            flt = {'key': key, 'op': 'text', 'kind': 'text', 'value': raw_value}
        elif key in BP_LEVEL_ENUM_KEYS or key in ROW_ENUM_KEYS:
            flt = {'key': key, 'op': 'eq', 'kind': 'enum', 'value': raw_value}
        elif key in ROW_NUMBER_KEYS:
            try:
                value = float(raw_value)
            except (ValueError, TypeError) as exc:
                raise ValueError(
                    f"Filter '{key}' must be numeric, got '{raw_value}'"
                ) from exc
            flt = {'key': key, 'op': 'num_eq', 'kind': 'number', 'value': value}
        elif key in BP_LEVEL_RANGE_KEYS:
            # Exact change_date: substring match against ISO output
            flt = {'key': key, 'op': 'text', 'kind': 'date', 'value': raw_value}
        else:
            raise ValueError(
                f"Unknown filter '{key}'. Allowed filter keys: "
                f"{', '.join(sorted(ALL_FILTER_KEYS))} "
                f"(plus '<key>_min'/'<key>_max' for numeric columns "
                f"and change_date)"
            )

        if key in BP_LEVEL_TEXT_KEYS or key in BP_LEVEL_ENUM_KEYS:
            bp_filters.append(flt)
        else:
            row_filters.append(flt)

    return bp_filters, row_filters


def _row_matches(row: Dict[str, Any], filters: List[Dict[str, Any]]) -> bool:
    """Match one assembled layout row against row-level filters."""
    for flt in filters:
        value = row.get(flt['key'])
        if value is None:
            return False

        if flt['op'] == 'text':
            if flt['value'].lower() not in str(value).lower():
                return False
        elif flt['op'] == 'eq':
            if str(value).lower() != flt['value'].lower():
                return False
        elif flt['op'] == 'num_eq':
            if float(value) != flt['value']:
                return False
        elif flt['op'] in ('min', 'max'):
            cmp_value = float(value) if flt['kind'] == 'number' else str(value)
            if flt['op'] == 'min' and cmp_value < flt['value']:
                return False
            if flt['op'] == 'max' and cmp_value > flt['value']:
                return False
    return True


def _parse_pagination() -> Tuple[int, int]:
    """Parse limit/offset query params with sane defaults."""
    try:
        limit = request.args.get('limit', 100, type=int)
        if limit is None or limit < 1:
            limit = 100
        limit = min(limit, 500)
    except (ValueError, TypeError):
        limit = 100

    try:
        offset = request.args.get('offset', 0, type=int)
        if offset is None or offset < 0:
            offset = 0
    except (ValueError, TypeError):
        offset = 0

    return limit, offset


# ============================================================================
# FLASK ENDPOINTS
# ============================================================================

@bp_modify_bp.route('/breakpoints/<string:breakpoint_number>', methods=['GET'])
@rate_limit()
@jwt_required
@role_required([ROLES['VIEWER'], ROLES['EDITOR'], ROLES['ADMIN']])
@handle_api_response
def get_breakpoint_layout(breakpoint_number):
    """Get full Excel-layout info for one breakpoint."""
    if not breakpoint_number or not breakpoint_number.strip():
        return {
            'success': False,
            'error': 'breakpoint_number is required',
            'status_code': 400
        }

    session = get_db_session()
    try:
        service = BPModifyService(session)
        bp = service.get_breakpoint(breakpoint_number.strip())

        if not bp:
            return {
                'success': False,
                'error': f'Breakpoint {breakpoint_number} not found',
                'status_code': 404
            }

        ptb_rows = service.get_ptb_rows(bp.breakpoint_id)
        rows = service.build_layout_rows(bp, ptb_rows)

        return {
            'success': True,
            'breakpoint_number': bp.breakpoint_number,
            'total_rows': len(rows),
            'rows': rows
        }

    except SQLAlchemyError as e:
        session.rollback()
        logger.error(
            "Database error in get_breakpoint_layout for %s: %s",
            breakpoint_number, str(e)
        )
        return {
            'success': False,
            'error': f"Database error: {str(e)}",
            'status_code': 500
        }
    finally:
        session.close()


@bp_modify_bp.route('/breakpoints/search', methods=['GET'])
@rate_limit()
@jwt_required
@role_required([ROLES['VIEWER'], ROLES['EDITOR'], ROLES['ADMIN']])
@handle_api_response
def search_breakpoints():
    """Search breakpoints with a filter on every layout column."""
    bp_filters, row_filters = _parse_filters(request.args)
    limit, offset = _parse_pagination()

    session = get_db_session()
    try:
        service = BPModifyService(session)
        breakpoints = service.search_breakpoints(bp_filters)

        rows: List[Dict[str, Any]] = []
        for bp in breakpoints:
            ptb_rows = service.get_ptb_rows(bp.breakpoint_id)
            rows.extend(service.build_layout_rows(bp, ptb_rows))

        if row_filters:
            rows = [row for row in rows if _row_matches(row, row_filters)]

        total = len(rows)
        rows = rows[offset:offset + limit]

        return {
            'success': True,
            'total_rows': total,
            'limit': limit,
            'offset': offset,
            'rows': rows
        }

    except SQLAlchemyError as e:
        session.rollback()
        logger.error("Database error in search_breakpoints: %s", str(e))
        return {
            'success': False,
            'error': f"Database error: {str(e)}",
            'status_code': 500
        }
    finally:
        session.close()


@bp_modify_bp.route('/breakpoints/<string:breakpoint_number>/modify', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
@handle_api_response
def modify_breakpoint(breakpoint_number):
    """Correct breakpoint header fields (phase 1 scope)."""
    schema = BreakpointModifySchema()
    data = schema.load(request.json)

    if not isinstance(data, dict):
        return {
            'success': False,
            'error': 'Invalid request data format',
            'status_code': 400
        }

    if not breakpoint_number or not breakpoint_number.strip():
        return {
            'success': False,
            'error': 'breakpoint_number is required',
            'status_code': 400
        }

    changed_by = get_current_email() or get_current_username() or 'unknown'

    session = get_db_session()
    try:
        service = BPModifyService(session)
        bp = service.get_breakpoint(breakpoint_number.strip())

        if not bp:
            return {
                'success': False,
                'error': f'Breakpoint {breakpoint_number} not found',
                'status_code': 404
            }

        changes_applied = service.apply_header_changes(bp, data['changes'])

        if not changes_applied:
            logger.info(
                "No actual header changes for breakpoint %s",
                breakpoint_number
            )
            return {
                'success': True,
                'message': 'No actual changes detected',
                'breakpoint_number': bp.breakpoint_number,
                'changes_applied': {}
            }

        service.apply_audit_fields(bp, is_update=True)
        session.commit()

        logger.info(
            "User %s corrected breakpoint %s header: %s (reason: %s, "
            "ticket: %s)",
            changed_by, breakpoint_number, list(changes_applied.keys()),
            data['change_reason'], data.get('ticket_number') or 'N/A'
        )

        return {
            'success': True,
            'message': 'Breakpoint corrected successfully',
            'breakpoint_number': bp.breakpoint_number,
            'changes_applied': changes_applied,
            'changed_by': changed_by
        }

    except Exception as e:
        session.rollback()
        logger.error(
            "Error in modify_breakpoint for %s: %s",
            breakpoint_number, e, exc_info=True
        )
        return {'success': False, 'error': str(e)}, 500

    finally:
        session.close()


@bp_modify_bp.route('/breakpoints/<string:breakpoint_number>/status', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
@handle_api_response
def change_breakpoint_status(breakpoint_number):
    """
    Drive the breakpoint lifecycle:
    approved -> published (requires an existing switch notification),
    published -> closed (requires confirm_feedback + applies changes).
    """
    schema = StatusChangeSchema()
    data = schema.load(request.json or {})

    if not isinstance(data, dict):
        return {
            'success': False,
            'error': 'Invalid request data format',
            'status_code': 400
        }

    changed_by = get_current_email() or get_current_username() or 'unknown'
    target = data['target_status']

    session = get_db_session()
    try:
        service = BPModifyService(session)
        bp = service.get_breakpoint(breakpoint_number.strip())

        if not bp:
            return {
                'success': False,
                'error': f'Breakpoint {breakpoint_number} not found',
                'status_code': 404
            }

        current = bp.breakpoint_status

        # ---- approved -> published ------------------------------------
        if target == 'published':
            if current != 'approved':
                return {
                    'success': False,
                    'error': (
                        f"Transition approved -> published only; "
                        f"current status is '{current}'"
                    ),
                    'status_code': 400
                }

            notification = service.get_notification(bp.breakpoint_id)
            if notification is None:
                return {
                    'success': False,
                    'error': (
                        'Switch notification is required before publishing. '
                        'Create it first: POST /api/bp/modify/breakpoints/'
                        f'{breakpoint_number}/notification'
                    ),
                    'status_code': 400
                }

            bp.breakpoint_status = 'published'
            service.apply_audit_fields(bp, is_update=True)
            session.commit()

            logger.info(
                "User %s published breakpoint %s (notification %s)",
                changed_by, breakpoint_number, notification.notification_id
            )

            return {
                'success': True,
                'breakpoint_number': bp.breakpoint_number,
                'old_status': 'approved',
                'new_status': 'published',
                'notification_id': notification.notification_id,
                'changed_by': changed_by
            }

        # ---- published -> closed ---------------------------------------
        if current != 'published':
            return {
                'success': False,
                'error': (
                    f"Transition published -> closed only; "
                    f"current status is '{current}'"
                ),
                'status_code': 400
            }

        if not data.get('confirm_feedback'):
            return {
                'success': False,
                'error': (
                    'confirm_feedback=true is required: production feedback '
                    'that the changes took effect must be received before '
                    'closing a breakpoint'
                ),
                'status_code': 400
            }

        apply_summary = service.apply_breakpoint_changes(bp)

        if bp.breakpoint_date_fact is None:
            bp.breakpoint_date_fact = datetime.now(MOSCOW_TZ)
        bp.breakpoint_status = 'closed'
        service.apply_audit_fields(bp, is_update=True)
        session.commit()

        logger.info(
            "User %s closed breakpoint %s; apply summary: %s",
            changed_by, breakpoint_number, apply_summary
        )

        return {
            'success': True,
            'breakpoint_number': bp.breakpoint_number,
            'old_status': 'published',
            'new_status': 'closed',
            'apply_summary': apply_summary,
            'changed_by': changed_by
        }

    except Exception as e:
        session.rollback()
        logger.error(
            "Error in change_breakpoint_status for %s: %s",
            breakpoint_number, e, exc_info=True
        )
        return {'success': False, 'error': str(e)}, 500

    finally:
        session.close()


@bp_modify_bp.route('/breakpoints/<string:breakpoint_number>/notification', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
@handle_api_response
def create_notification(breakpoint_number):
    """Create the switch notification for a breakpoint (one per breakpoint)."""
    schema = NotificationSchema()
    data = schema.load(request.json or {})

    if not isinstance(data, dict):
        return {
            'success': False,
            'error': 'Invalid request data format',
            'status_code': 400
        }

    session = get_db_session()
    try:
        service = BPModifyService(session)
        bp = service.get_breakpoint(breakpoint_number.strip())

        if not bp:
            return {
                'success': False,
                'error': f'Breakpoint {breakpoint_number} not found',
                'status_code': 404
            }

        existing = service.get_notification(bp.breakpoint_id)
        if existing is not None:
            return {
                'success': False,
                'error': (
                    f'Notification already exists for breakpoint '
                    f'{breakpoint_number} (id: {existing.notification_id})'
                ),
                'status_code': 409
            }

        notification = NotificationData()
        notification.breakpoint_id = bp.breakpoint_id
        notification.notification_date = datetime.fromisoformat(
            data['notification_date']
        ).date()
        notification.unproduced_batches_note = data.get(
            'unproduced_batches_note'
        )
        service.apply_audit_fields(notification)

        session.add(notification)
        session.commit()

        logger.info(
            "Created notification %s for breakpoint %s",
            notification.notification_id, breakpoint_number
        )

        return ({
            'success': True,
            'message': 'Notification created successfully',
            'breakpoint_number': bp.breakpoint_number,
            'notification_id': notification.notification_id,
            'notification_date': notification.notification_date.isoformat()
        }, 201)

    except SQLAlchemyError as e:
        session.rollback()
        logger.error(
            "Database error in create_notification for %s: %s",
            breakpoint_number, str(e)
        )
        return {
            'success': False,
            'error': f"Database error: {str(e)}",
            'status_code': 500
        }
    finally:
        session.close()


@bp_modify_bp.route('/breakpoints/<string:breakpoint_number>/notification', methods=['GET'])
@rate_limit()
@jwt_required
@role_required([ROLES['VIEWER'], ROLES['EDITOR'], ROLES['ADMIN']])
@handle_api_response
def get_notification(breakpoint_number):
    """Get notification metadata with file-presence flags (no BYTEA)."""
    session = get_db_session()
    try:
        service = BPModifyService(session)
        bp = service.get_breakpoint(breakpoint_number.strip())

        if not bp:
            return {
                'success': False,
                'error': f'Breakpoint {breakpoint_number} not found',
                'status_code': 404
            }

        notification = service.get_notification(bp.breakpoint_id)
        if notification is None:
            return {
                'success': False,
                'error': (
                    f'No notification for breakpoint {breakpoint_number}'
                ),
                'status_code': 404
            }

        return {
            'success': True,
            'breakpoint_number': bp.breakpoint_number,
            'notification': {
                'notification_id': notification.notification_id,
                'notification_date': (
                    notification.notification_date.isoformat()
                    if notification.notification_date else None
                ),
                'unproduced_batches_note': notification.unproduced_batches_note,
                'has_source_file': notification.source_file is not None,
                'has_approved_file': notification.approved_file is not None,
                'has_feedback_file': notification.feedback_file is not None,
                'created_at': (
                    notification.created_at.isoformat()
                    if notification.created_at else None
                )
            }
        }

    except SQLAlchemyError as e:
        session.rollback()
        logger.error(
            "Database error in get_notification for %s: %s",
            breakpoint_number, str(e)
        )
        return {
            'success': False,
            'error': f"Database error: {str(e)}",
            'status_code': 500
        }
    finally:
        session.close()


@bp_modify_bp.route('/auth/token', methods=['POST'])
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
                'roles': roles
            }
        }

    except Exception as e:
        logger.error("Error generating token: %s", e)
        return {
            'success': False,
            'error': str(e)
        }, 500


@bp_modify_bp.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint (uses the shared engine)."""
    try:
        healthy = check_connection(get_engine())
        return {
            'status': 'healthy' if healthy else 'degraded',
            'service': 'BP Modify API',
            'version': '1.0.0',
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'environment': FLASK_ENV,
            'database': 'healthy' if healthy else 'unhealthy',
        }, 200 if healthy else 503

    except Exception as e:
        return {
            'status': 'unhealthy',
            'service': 'BP Modify API',
            'error': str(e),
            'timestamp': datetime.now(MOSCOW_TZ).isoformat()
        }, 503


@bp_modify_bp.route('/', methods=['GET'])
def api_documentation():
    """API documentation."""
    return {
        'name': 'BP Modify API',
        'version': '1.0.0',
        'description': (
            'Breakpoint correction and status lifecycle: '
            'approved -> published -> closed'
        ),
        'endpoints': {
            '/api/bp/modify/breakpoints/{breakpoint_number}': {
                'methods': ['GET'],
                'auth': ['viewer', 'editor', 'admin'],
                'description': (
                    'Full Excel-layout info for one breakpoint'
                )
            },
            '/api/bp/modify/breakpoints/search': {
                'methods': ['GET'],
                'auth': ['viewer', 'editor', 'admin'],
                'description': (
                    'Excel-layout search with a filter on every column '
                    '(text = substring, enum = exact, numeric/date = '
                    '<key>_min/<key>_max) + limit/offset pagination'
                )
            },
            '/api/bp/modify/breakpoints/{breakpoint_number}/modify': {
                'methods': ['POST'],
                'auth': ['admin', 'editor'],
                'description': (
                    'Correct breakpoint header fields (phase 1 scope)'
                )
            },
            '/api/bp/modify/breakpoints/{breakpoint_number}/status': {
                'methods': ['POST'],
                'auth': ['admin', 'editor'],
                'description': (
                    'Status transitions: approved -> published (requires '
                    'switch notification), published -> closed (requires '
                    'confirm_feedback and applies changes)'
                )
            },
            '/api/bp/modify/breakpoints/{breakpoint_number}/notification': {
                'methods': ['GET', 'POST'],
                'auth': ['viewer', 'editor', 'admin'],
                'description': (
                    'Switch notification: POST creates (one per breakpoint), '
                    'GET returns metadata with file-presence flags'
                )
            },
            '/api/bp/modify/health': {
                'methods': ['GET'],
                'auth': 'none',
                'description': 'Health check'
            }
        }
    }


flask_app = create_modify_app(bp_modify_bp, "BP Modify API")

if __name__ == '__main__':
    # Define host, port, and debug specifically for this API
    FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
    FLASK_PORT = int(os.getenv('BP_MODIFY_API_PORT', '5007'))
    FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'
    FLASK_ENV = os.getenv('FLASK_ENV', 'development')

    logger.info("=" * 60)
    logger.info("Starting BP Modify API on %s:%s", FLASK_HOST, FLASK_PORT)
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
    except Exception as e:
        logger.error("Failed to start application: %s", e, exc_info=True)
        sys.exit(1)
