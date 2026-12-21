# pylint: disable=too-many-lines
# pylint: disable=wrong-import-position
"""
Breakpoint Checklist API Module for Material Flow Table Database.

Provides breakpoint search, checklist persistence, stock snapshot management,
and checklist workflow operations. Breakpoint numbers accept both BPXXXXXXXX
and XXXXXXXX forms. Dates accept DD.MM.YYYY and YYYY-MM-DD formats.

Endpoints (base URL: /api/bp/checklist):
    GET  /breakpoints/search
    GET  /breakpoints/<breakpoint_number>/checklist
    POST /breakpoints/<breakpoint_number>/checklist
    PATCH /breakpoints/<breakpoint_number>/checklist
    POST /breakpoints/<breakpoint_number>/checklist/complete
    POST /breakpoints/<breakpoint_number>/checklist/reopen
    GET  /filter-options
    GET  /health
    GET  /

Stock quantities are stored in PartToBreakpoint.stock_* fields. Checklist
answers and stock completion flags are stored in BreakpointChecklistData.
All changes made by one write request are committed in one transaction.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""

import os
import re
import sys
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from functools import wraps
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, cast

import zoneinfo
from flask import Blueprint, jsonify, request
from sqlalchemy import String, desc, func
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

try:
    PROJECT_ROOT = Path(__file__).resolve().parents[2]
except NameError:
    PROJECT_ROOT = Path("/opt/airflow")

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import get_logger
from dags.common.connector import check_connection
from database.database import (
    BOM_PRODUCT_CODE_ENUM,
    BREAKPOINT_STATUS_ENUM,
    WORKSHOP_CODES_ENUM,
    BreakpointChecklistData,
    BreakpointData,
    ConfigurationData,
    LineData,
    ModelData,
    PartToBreakpoint,
    WorkshopData,
)
from endpoints.auth import (
    ROLES,
    get_current_user_id,
    jwt_required,
    role_required,
)
from endpoints.display.base_display_api import BaseDisplayAPI
from endpoints.modify.base_modify_api import (
    create_modify_app,
    get_engine,
    limiter,
    rate_limit,
)

logger = get_logger(__name__)

FLASK_HOST = os.getenv("FLASK_HOST", "0.0.0.0")
FLASK_PORT = int(os.getenv("BP_CHECK_LIST_UPLOAD_API_PORT", "5011"))
FLASK_DEBUG = os.getenv("FLASK_DEBUG", "false").lower() == "true"
MOSCOW_TZ = zoneinfo.ZoneInfo("Europe/Moscow")

checklist_bp = Blueprint(
    "bp_check_list", __name__, url_prefix="/api/bp/checklist"
)

STOCK_FIELDS = (
    "stock_1001",
    "stock_1002",
    "stock_1005",
    "stock_3029",
    "stock_1003",
    "stock_1604",
    "stock_assembly_kit",
    "stock_welding_kit",
    "stock_assembly_buffer",
    "stock_welding_buffer",
)

BOOLEAN_ANSWER_FIELDS = (
    "part_number_changed",
    "bom_replaced_parts",
    "bom_replaced_parts_confirmed",
    "bom_new_parts",
    "bom_new_parts_confirmed",
    "bom_old_parts",
    "bom_old_parts_confirmed",
    "disposal_by_localization",
    "checklist_interchangeable",
    "require_disposal",
    "impossible_disposal",
    "package_size_changed",
    "package_size_storage_adjustment",
    "package_size_storage_confirmed",
    "package_size_delivery_adjustment",
    "package_size_delivery_confirmed",
    "package_capacity_changed",
    "package_capacity_storage_adjustment",
    "package_capacity_storage_confirmed",
    "package_capacity_delivery_adjustment",
    "package_capacity_delivery_confirmed",
    "station_changed",
    "station_delivery_adjustment",
    "station_delivery_confirmed",
) + tuple(
    f"{stock_field}_{suffix}"
    for stock_field in STOCK_FIELDS
    for suffix in ("has_remains", "completed")
)

TEXT_ANSWER_FIELDS = (
    "bom_replaced_parts_comment",
    "bom_new_parts_comment",
    "bom_old_parts_comment",
    "package_size_storage_comment",
    "package_size_delivery_comment",
    "package_capacity_storage_comment",
    "package_capacity_delivery_comment",
    "station_delivery_comment",
    "staff_change_wl",
    "staff_change_dl",
    "equipment_change_wl",
    "equipment_change_dl",
)

ANSWER_FIELDS = frozenset(BOOLEAN_ANSWER_FIELDS + TEXT_ANSWER_FIELDS)
BREAKPOINT_AUDIT_FIELDS = frozenset(
    ("created_at", "updated_at", "created_by_user_id", "updated_by_user_id")
)
BREAKPOINT_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(Any, BreakpointData).__table__.columns
    if column.name not in BREAKPOINT_AUDIT_FIELDS
)
PART_AUDIT_FIELDS = BREAKPOINT_AUDIT_FIELDS
PART_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(Any, PartToBreakpoint).__table__.columns
    if column.name not in PART_AUDIT_FIELDS
)

MAX_STOCK_QUANTITY = Decimal("999999999.999")
DEFAULT_PAGE_SIZE = 100
MAX_PAGE_SIZE = 500


class ChecklistValidationError(ValueError):
    """Raised when checklist input or workflow rules are violated."""

    def __init__(
        self,
        message: str,
        details: Optional[Any] = None,
        status: str = "validation_error",
        status_code: int = 400,
    ) -> None:
        super().__init__(message)
        self.details = details
        self.status = status
        self.status_code = status_code


def error_response(
    message: str,
    status: str,
    status_code: int,
    details: Optional[Any] = None,
) -> Dict[str, Any]:
    """Build a consistent service-level error response."""
    result = {
        "success": False,
        "status": status,
        "status_code": status_code,
        "error": message,
    }
    if details is not None:
        result["details"] = details
    return result


def serialize_value(value: Any) -> Any:
    """Convert database values to JSON-safe values."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def normalize_breakpoint_number(value: str) -> str:
    """Normalize BPXXXXXXXX or XXXXXXXX to the stored BPXXXXXXXX form."""
    normalized = str(value).strip().upper()
    match = re.fullmatch(r"(?:BP)?(\d{8})", normalized)
    if not match:
        raise ChecklistValidationError(
            "breakpoint_number must have the BPXXXXXXXX or XXXXXXXX format"
        )
    return f"BP{match.group(1)}"


def parse_filter_date(value: Any, field_name: str) -> date:
    """Parse a date in DD.MM.YYYY or YYYY-MM-DD format."""
    if not isinstance(value, str):
        raise ChecklistValidationError(f"{field_name} must be a string")
    for parser in (
        lambda raw: datetime.strptime(raw, "%d.%m.%Y").date(),
        date.fromisoformat,
    ):
        try:
            return parser(value.strip())
        except ValueError:
            continue
    raise ChecklistValidationError(
        f"{field_name} must have the DD.MM.YYYY or YYYY-MM-DD format"
    )


def parse_nonnegative_integer(
    value: Any,
    field_name: str,
    default: int,
    maximum: Optional[int] = None,
) -> int:
    """Parse pagination values without silently accepting invalid input."""
    if value in (None, ""):
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ChecklistValidationError(f"{field_name} must be an integer") from exc
    if parsed < 0 or (maximum is not None and parsed > maximum):
        limit_text = f" from 0 to {maximum}" if maximum is not None else ""
        raise ChecklistValidationError(
            f"{field_name} must be a non-negative integer{limit_text}"
        )
    return parsed


def parse_stock_quantity(value: Any) -> Decimal:
    """Validate a non-negative Numeric(12, 3) stock quantity."""
    if isinstance(value, bool) or value is None:
        raise ChecklistValidationError("Stock quantity must be a number")
    try:
        quantity = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ChecklistValidationError("Stock quantity must be a number") from exc
    if not quantity.is_finite() or quantity < 0:
        raise ChecklistValidationError(
            "Stock quantity must be a finite non-negative number"
        )
    if quantity > MAX_STOCK_QUANTITY:
        raise ChecklistValidationError(
            "Stock quantity exceeds the Numeric(12, 3) limit"
        )
    exponent = quantity.as_tuple().exponent
    if isinstance(exponent, int) and exponent < -3:
        raise ChecklistValidationError(
            "Stock quantity supports at most three decimal places"
        )
    return quantity


class BPChecklistAPI(BaseDisplayAPI):
    """Service for breakpoint checklist search and transactional writes."""

    @staticmethod
    def _enum_values(enum_type: Any, uppercase: bool = False) -> List[str]:
        values = list(enum_type.enums)
        return [value.upper() for value in values] if uppercase else values

    def get_filter_options(self) -> Dict[str, Any]:
        """Return values for frontend select controls."""
        return {
            "success": True,
            "data": {
                "breakpoint_status": self._enum_values(BREAKPOINT_STATUS_ENUM),
                "bom_product_code": self._enum_values(
                    BOM_PRODUCT_CODE_ENUM, uppercase=True
                ),
                "workshop_code": self._enum_values(
                    WORKSHOP_CODES_ENUM, uppercase=True
                ),
            },
            "date_formats": ["DD.MM.YYYY", "YYYY-MM-DD"],
        }

    def _prepare_filters(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        allowed = {
            "breakpoint_number",
            "breakpoint_status",
            "bom_product_code",
            "workshop_code",
            "date_from",
            "date_to",
            "limit",
            "offset",
        }
        unknown = sorted(set(filters) - allowed)
        if unknown:
            raise ChecklistValidationError(
                f"Unknown filters: {', '.join(unknown)}"
            )

        prepared: Dict[str, Any] = {}
        if filters.get("breakpoint_number"):
            prepared["breakpoint_number"] = normalize_breakpoint_number(
                filters["breakpoint_number"]
            )

        enum_filters = {
            "breakpoint_status": set(BREAKPOINT_STATUS_ENUM.enums),
            "bom_product_code": set(BOM_PRODUCT_CODE_ENUM.enums),
            "workshop_code": set(WORKSHOP_CODES_ENUM.enums),
        }
        for field_name, allowed_values in enum_filters.items():
            value = filters.get(field_name)
            if value in (None, ""):
                continue
            normalized = str(value).strip().lower()
            if normalized not in allowed_values:
                raise ChecklistValidationError(
                    f"Invalid {field_name}: {value}",
                    details={"allowed_values": sorted(allowed_values)},
                )
            prepared[field_name] = normalized

        for field_name in ("date_from", "date_to"):
            if filters.get(field_name) not in (None, ""):
                prepared[field_name] = parse_filter_date(
                    filters[field_name], field_name
                )
        if (
            prepared.get("date_from")
            and prepared.get("date_to")
            and prepared["date_from"] > prepared["date_to"]
        ):
            raise ChecklistValidationError("date_from cannot be later than date_to")

        prepared["limit"] = parse_nonnegative_integer(
            filters.get("limit"), "limit", DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE
        )
        if prepared["limit"] == 0:
            raise ChecklistValidationError("limit must be greater than zero")
        prepared["offset"] = parse_nonnegative_integer(
            filters.get("offset"), "offset", 0
        )
        return prepared

    @staticmethod
    def _base_search_query(session: Any) -> Any:
        return session.query(
            BreakpointData,
            PartToBreakpoint,
            ModelData,
            ConfigurationData,
            LineData,
            WorkshopData,
            BreakpointChecklistData,
        ).outerjoin(
            PartToBreakpoint,
            PartToBreakpoint.breakpoint_id == BreakpointData.breakpoint_id,
        ).outerjoin(
            ModelData, ModelData.model_id == PartToBreakpoint.model_id
        ).outerjoin(
            ConfigurationData,
            ConfigurationData.configuration_id == PartToBreakpoint.configuration_id,
        ).outerjoin(
            LineData, LineData.line_id == PartToBreakpoint.line_id
        ).outerjoin(
            WorkshopData, WorkshopData.workshop_id == LineData.workshop_id
        ).outerjoin(
            BreakpointChecklistData,
            BreakpointChecklistData.breakpoint_id == BreakpointData.breakpoint_id,
        )

    @staticmethod
    def _apply_search_filters(query: Any, filters: Dict[str, Any]) -> Any:
        effective_date = func.coalesce(
            BreakpointData.breakpoint_date_fact,
            BreakpointData.breakpoint_date_plan,
        )
        if filters.get("breakpoint_number"):
            query = query.filter(
                func.upper(BreakpointData.breakpoint_number)
                == filters["breakpoint_number"]
            )
        if filters.get("breakpoint_status"):
            query = query.filter(
                BreakpointData.breakpoint_status.cast(String)
                == filters["breakpoint_status"]
            )
        if filters.get("bom_product_code"):
            model_exists = query.session.query(ModelData.model_id).filter(
                ModelData.model_id == PartToBreakpoint.model_id,
                ModelData.bom_product_code.cast(String)
                == filters["bom_product_code"],
            ).exists()
            query = query.filter(model_exists)
        if filters.get("workshop_code"):
            workshop_exists = query.session.query(LineData.line_id).join(
                WorkshopData, WorkshopData.workshop_id == LineData.workshop_id
            ).filter(
                LineData.line_id == PartToBreakpoint.line_id,
                WorkshopData.workshop_code.cast(String)
                == filters["workshop_code"],
            ).exists()
            query = query.filter(workshop_exists)
        if filters.get("date_from"):
            query = query.filter(
                effective_date >= datetime.combine(filters["date_from"], time.min)
            )
        if filters.get("date_to"):
            next_day = filters["date_to"] + timedelta(days=1)
            query = query.filter(
                effective_date < datetime.combine(next_day, time.min)
            )
        return query

    @staticmethod
    def _serialize_search_row(row: Any) -> Dict[str, Any]:
        (
            breakpoint_row,
            part_change,
            model,
            configuration,
            line,
            workshop,
            checklist,
        ) = row
        result = {
            field: serialize_value(getattr(breakpoint_row, field))
            for field in BREAKPOINT_OUTPUT_FIELDS
        }
        result["breakpoint_date"] = serialize_value(
            breakpoint_row.breakpoint_date_fact or breakpoint_row.breakpoint_date_plan
        )
        result["description"] = (
            breakpoint_row.description_ru or breakpoint_row.description_ch
        )
        result["solution"] = breakpoint_row.solution_ru or breakpoint_row.solution_ch
        result["has_checklist"] = checklist is not None
        result["checklist_status"] = (
            checklist.checklist_status if checklist is not None else "not_started"
        )

        for field in PART_OUTPUT_FIELDS:
            result[field] = (
                serialize_value(getattr(part_change, field))
                if part_change is not None
                else None
            )

        result.update({
            "bom_product_code": model.bom_product_code if model else None,
            "model_code": model.model_code if model else None,
            "model_name": model.model_name if model else None,
            "configuration": configuration.configuration if configuration else None,
            "line_code": line.line_code if line else None,
            "line_name": (
                line.line_name_en or line.line_name_ch if line else None
            ),
            "workshop_code": workshop.workshop_code if workshop else None,
            "workshop_name": workshop.workshop_name if workshop else None,
            "old_part_number": (
                part_change.old_part.part_number
                if part_change is not None and part_change.old_part is not None
                else None
            ),
            "old_part_name": (
                part_change.old_part.part_name_ru
                or part_change.old_part.part_name_ch
                if part_change is not None and part_change.old_part is not None
                else None
            ),
            "new_part_number": (
                part_change.new_part.part_number
                if part_change is not None and part_change.new_part is not None
                else None
            ),
            "new_part_name": (
                part_change.new_part.part_name_ru
                or part_change.new_part.part_name_ch
                if part_change is not None and part_change.new_part is not None
                else None
            ),
        })
        return result

    def _get_rows(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        prepared = self._prepare_filters(filters)

        def query(session: Any) -> Dict[str, Any]:
            db_query = self._apply_search_filters(
                self._base_search_query(session), prepared
            )
            total_records = db_query.order_by(None).count()
            effective_date = func.coalesce(
                BreakpointData.breakpoint_date_fact,
                BreakpointData.breakpoint_date_plan,
            )
            rows = db_query.order_by(
                desc(effective_date).nullslast(),
                BreakpointData.breakpoint_number,
                PartToBreakpoint.part_to_breakpoint_id,
            ).offset(prepared["offset"]).limit(prepared["limit"]).all()
            return {
                "success": True,
                "found": bool(rows),
                "total_records": total_records,
                "returned_records": len(rows),
                "limit": prepared["limit"],
                "offset": prepared["offset"],
                "applied_filters": {
                    key: serialize_value(value)
                    for key, value in prepared.items()
                    if key not in ("limit", "offset")
                },
                "data": [self._serialize_search_row(row) for row in rows],
            }

        return self._safe_query(query)

    def search_breakpoints(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Search breakpoints and return flat breakpoint/part-change rows."""
        return self._get_rows(filters)

    @staticmethod
    def _serialize_checklist(
        checklist: Optional[BreakpointChecklistData],
        breakpoint_id: str,
    ) -> Dict[str, Any]:
        if checklist is None:
            result: Dict[str, Any] = {
                field: False if field.endswith(("_confirmed", "_completed")) else None
                for field in ANSWER_FIELDS
            }
            result.update({
                "checklist_id": None,
                "breakpoint_id": breakpoint_id,
                "checklist_status": "not_started",
                "checklist_completed_at": None,
                "checklist_completed_by_user_id": None,
                "exists": False,
            })
            return result

        result = {
            field: serialize_value(getattr(checklist, field))
            for field in sorted(ANSWER_FIELDS)
        }
        result.update({
            "checklist_id": checklist.checklist_id,
            "breakpoint_id": checklist.breakpoint_id,
            "checklist_status": checklist.checklist_status,
            "checklist_completed_at": serialize_value(
                checklist.checklist_completed_at
            ),
            "checklist_completed_by_user_id": (
                checklist.checklist_completed_by_user_id
            ),
            "exists": True,
        })
        return result

    @staticmethod
    def _serialize_stock_data(part_rows: List[PartToBreakpoint]) -> Dict[str, Any]:
        stock_data: Dict[str, List[Dict[str, Any]]] = {}
        for stock_field in STOCK_FIELDS:
            entries = []
            for part_row in part_rows:
                quantity = getattr(part_row, stock_field)
                if quantity is None or quantity == 0:
                    continue
                entries.append({
                    "part_to_breakpoint_id": part_row.part_to_breakpoint_id,
                    "part_number": (
                        part_row.old_part.part_number
                        if part_row.old_part is not None
                        else None
                    ),
                    "quantity": serialize_value(quantity),
                })
            stock_data[stock_field] = entries
        return stock_data

    def get_checklist(self, breakpoint_number: str) -> Dict[str, Any]:
        """Return breakpoint rows, checklist answers, and stock quantities."""
        normalized = normalize_breakpoint_number(breakpoint_number)
        search_result = self._get_rows({
            "breakpoint_number": normalized,
            "limit": MAX_PAGE_SIZE,
            "offset": 0,
        })
        if not search_result.get("success"):
            return search_result
        if not search_result["data"]:
            return error_response(
                f"Breakpoint {normalized} not found", "not_found", 404
            )

        def query(session: Any) -> Dict[str, Any]:
            breakpoint_row = session.query(BreakpointData).filter(
                func.upper(BreakpointData.breakpoint_number) == normalized
            ).first()
            part_rows = session.query(PartToBreakpoint).filter(
                PartToBreakpoint.breakpoint_id == breakpoint_row.breakpoint_id
            ).order_by(PartToBreakpoint.part_to_breakpoint_id).all()
            search_result["checklist"] = self._serialize_checklist(
                breakpoint_row.checklist, breakpoint_row.breakpoint_id
            )
            search_result["stock_data"] = self._serialize_stock_data(part_rows)
            search_result.pop("limit", None)
            search_result.pop("offset", None)
            return search_result

        return self._safe_query(query)

    @staticmethod
    def _validate_payload(
        payload: Dict[str, Any],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        # pylint: disable=too-many-locals,too-many-branches
        if not isinstance(payload, dict):
            raise ChecklistValidationError("JSON body must be an object")
        unknown = set(payload) - {"answers", "checklist", "stock_data"}
        if unknown:
            raise ChecklistValidationError(
                f"Unknown request fields: {', '.join(sorted(unknown))}"
            )
        if "answers" in payload and "checklist" in payload:
            raise ChecklistValidationError(
                "Use either answers or checklist, not both"
            )
        answers = payload.get("answers", payload.get("checklist", {}))
        stock_data = payload.get("stock_data", {})
        if not isinstance(answers, dict) or not isinstance(stock_data, dict):
            raise ChecklistValidationError(
                "answers/checklist and stock_data must be JSON objects"
            )

        unknown_answers = set(answers) - ANSWER_FIELDS
        if unknown_answers:
            raise ChecklistValidationError(
                f"Unknown checklist fields: {', '.join(sorted(unknown_answers))}"
            )
        validated_answers: Dict[str, Any] = {}
        for field, value in answers.items():
            if field in BOOLEAN_ANSWER_FIELDS:
                if value is not None and not isinstance(value, bool):
                    raise ChecklistValidationError(f"{field} must be true, false, or null")
                validated_answers[field] = value
            else:
                if value is not None and not isinstance(value, str):
                    raise ChecklistValidationError(f"{field} must be a string or null")
                validated_answers[field] = value.strip() if value else None

        unknown_stocks = set(stock_data) - set(STOCK_FIELDS)
        if unknown_stocks:
            raise ChecklistValidationError(
                f"Unknown stock fields: {', '.join(sorted(unknown_stocks))}"
            )
        validated_stocks: Dict[str, Any] = {}
        for stock_field, entries in stock_data.items():
            if not isinstance(entries, list):
                raise ChecklistValidationError(f"{stock_field} must be a list")
            validated_entries = []
            for index, entry in enumerate(entries):
                if not isinstance(entry, dict):
                    raise ChecklistValidationError(
                        f"{stock_field}[{index}] must be an object"
                    )
                unknown_entry = set(entry) - {
                    "part_to_breakpoint_id", "part_number", "quantity"
                }
                if unknown_entry:
                    raise ChecklistValidationError(
                        f"Unknown fields in {stock_field}[{index}]: "
                        f"{', '.join(sorted(unknown_entry))}"
                    )
                if not entry.get("part_to_breakpoint_id") and not entry.get("part_number"):
                    raise ChecklistValidationError(
                        f"{stock_field}[{index}] requires part_to_breakpoint_id "
                        "or part_number"
                    )
                if "quantity" not in entry:
                    raise ChecklistValidationError(
                        f"{stock_field}[{index}] requires quantity"
                    )
                validated_entries.append({
                    "part_to_breakpoint_id": entry.get("part_to_breakpoint_id"),
                    "part_number": entry.get("part_number"),
                    "quantity": parse_stock_quantity(entry["quantity"]),
                })
            validated_stocks[stock_field] = validated_entries
        return validated_answers, validated_stocks

    @staticmethod
    def _apply_main_answer_rules(answers: Dict[str, Any]) -> None:
        """Mirror dependent-answer behavior of the existing HTML checklist."""
        if answers.get("part_number_changed") is False:
            answers.update({
                "bom_replaced_parts": True,
                "bom_new_parts": True,
                "bom_old_parts": True,
                "bom_replaced_parts_confirmed": False,
                "bom_new_parts_confirmed": False,
                "bom_old_parts_confirmed": False,
                "bom_replaced_parts_comment": None,
                "bom_new_parts_comment": None,
                "bom_old_parts_comment": None,
                "disposal_by_localization": False,
                "checklist_interchangeable": True,
                "require_disposal": False,
                "impossible_disposal": False,
            })
            for stock_field in STOCK_FIELDS:
                answers[f"{stock_field}_has_remains"] = False
                answers[f"{stock_field}_completed"] = False

        for prefix in ("package_size", "package_capacity"):
            if answers.get(f"{prefix}_changed") is False:
                for operation in ("storage", "delivery"):
                    answers[f"{prefix}_{operation}_adjustment"] = None
                    answers[f"{prefix}_{operation}_confirmed"] = False
                    answers[f"{prefix}_{operation}_comment"] = None
        if answers.get("station_changed") is False:
            answers["station_delivery_adjustment"] = None
            answers["station_delivery_confirmed"] = False
            answers["station_delivery_comment"] = None

        if answers.get("disposal_by_localization") is True:
            answers["checklist_interchangeable"] = False
            answers["require_disposal"] = True
        if answers.get("checklist_interchangeable") is False:
            answers["require_disposal"] = True
        if (
            answers.get("disposal_by_localization") is False
            and answers.get("checklist_interchangeable") is True
            and answers.get("require_disposal") is False
        ):
            answers["impossible_disposal"] = False

    @staticmethod
    def _resolve_stock_row(
        entry: Dict[str, Any],
        part_rows: List[PartToBreakpoint],
        stock_field: str,
    ) -> PartToBreakpoint:
        row_id = entry.get("part_to_breakpoint_id")
        if row_id:
            matches = [row for row in part_rows if row.part_to_breakpoint_id == row_id]
        else:
            part_number = str(entry["part_number"]).strip().upper()
            matches = [
                row for row in part_rows
                if row.old_part is not None
                and row.old_part.part_number.upper() == part_number
            ]
        if not matches:
            raise ChecklistValidationError(
                f"{stock_field}: the specified part does not belong to this breakpoint"
            )
        if len(matches) > 1:
            raise ChecklistValidationError(
                f"{stock_field}: part_number is ambiguous; use part_to_breakpoint_id"
            )
        return matches[0]

    def _apply_stock_data(
        self,
        stock_data: Dict[str, Any],
        part_rows: List[PartToBreakpoint],
        user_id: Optional[str],
        answers: Dict[str, Any],
    ) -> None:
        for stock_field, entries in stock_data.items():
            target_rows = []
            for entry in entries:
                target_row = self._resolve_stock_row(entry, part_rows, stock_field)
                if target_row in target_rows:
                    raise ChecklistValidationError(
                        f"{stock_field}: duplicate part_to_breakpoint_id"
                    )
                target_rows.append(target_row)

            for part_row in part_rows:
                setattr(part_row, stock_field, Decimal("0"))
                if user_id:
                    part_row.updated_by_user_id = user_id
            for entry, part_row in zip(entries, target_rows):
                setattr(part_row, stock_field, entry["quantity"])

            has_remains = any(entry["quantity"] > 0 for entry in entries)
            answers[f"{stock_field}_has_remains"] = has_remains

    @staticmethod
    def _completion_errors(
        checklist: BreakpointChecklistData,
        part_rows: List[PartToBreakpoint],
    ) -> List[str]:
        # pylint: disable=too-many-branches
        errors = []
        for field in (
            "part_number_changed",
            "package_size_changed",
            "package_capacity_changed",
            "station_changed",
        ):
            if getattr(checklist, field) is None:
                errors.append(f"{field} is required")
        for field in (
            "staff_change_wl",
            "staff_change_dl",
            "equipment_change_wl",
            "equipment_change_dl",
        ):
            if not getattr(checklist, field):
                errors.append(f"{field} must not be empty")

        if checklist.part_number_changed is True:
            for field in ("bom_replaced_parts", "bom_new_parts", "bom_old_parts"):
                if getattr(checklist, field) is None:
                    errors.append(f"{field} is required")
                elif getattr(checklist, field) is False:
                    confirmed_field = f"{field}_confirmed"
                    if getattr(checklist, confirmed_field) is not True:
                        errors.append(f"{confirmed_field} must be true")

            for stock_field in STOCK_FIELDS:
                has_remains = getattr(checklist, f"{stock_field}_has_remains")
                completed = getattr(checklist, f"{stock_field}_completed")
                if has_remains is None:
                    errors.append(f"{stock_field}_has_remains is required")
                    continue
                quantities = [getattr(row, stock_field) for row in part_rows]
                has_quantity = any(value is not None and value > 0 for value in quantities)
                if has_remains and not has_quantity:
                    errors.append(f"{stock_field}: at least one positive quantity is required")
                if has_remains and completed is not True:
                    errors.append(f"{stock_field}_completed must be true")
                if not has_remains and has_quantity:
                    errors.append(
                        f"{stock_field}: positive quantities contradict "
                        "has_remains=false"
                    )

            for field in (
                "disposal_by_localization",
                "checklist_interchangeable",
                "require_disposal",
                "impossible_disposal",
            ):
                if getattr(checklist, field) is None:
                    errors.append(f"{field} is required")

        for prefix in ("package_size", "package_capacity"):
            if getattr(checklist, f"{prefix}_changed") is True:
                for operation in ("storage", "delivery"):
                    adjustment = getattr(checklist, f"{prefix}_{operation}_adjustment")
                    if adjustment is None:
                        errors.append(f"{prefix}_{operation}_adjustment is required")
                    elif adjustment and not getattr(
                        checklist, f"{prefix}_{operation}_confirmed"
                    ):
                        errors.append(f"{prefix}_{operation}_confirmed must be true")
        if checklist.station_changed is True:
            if checklist.station_delivery_adjustment is None:
                errors.append("station_delivery_adjustment is required")
            elif (
                checklist.station_delivery_adjustment
                and not checklist.station_delivery_confirmed
            ):
                errors.append("station_delivery_confirmed must be true")
        return errors

    def save_checklist(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
        mode: str,
    ) -> Dict[str, Any]:
        """Create, update, or complete a checklist in one transaction."""
        # pylint: disable=too-many-locals,too-many-return-statements
        # pylint: disable=too-many-branches,too-many-statements
        normalized = normalize_breakpoint_number(breakpoint_number)
        answers, stock_data = self._validate_payload(payload)
        if mode not in {"create", "update", "complete"}:
            raise ValueError(f"Unsupported checklist save mode: {mode}")

        session = cast(Any, self._get_session())
        try:
            breakpoint_row = session.query(BreakpointData).filter(
                func.upper(BreakpointData.breakpoint_number) == normalized
            ).with_for_update(of=BreakpointData).first()
            if breakpoint_row is None:
                return error_response(
                    f"Breakpoint {normalized} not found", "not_found", 404
                )

            checklist = session.query(BreakpointChecklistData).filter(
                BreakpointChecklistData.breakpoint_id == breakpoint_row.breakpoint_id
            ).first()
            if mode == "create" and checklist is not None:
                return error_response(
                    f"Checklist for {normalized} already exists", "conflict", 409
                )
            if mode in {"update", "complete"} and checklist is None:
                return error_response(
                    f"Checklist for {normalized} not found", "not_found", 404
                )
            if (
                checklist is not None
                and checklist.checklist_status == "completed"
                and (mode == "update" or answers or stock_data)
            ):
                return error_response(
                    "Completed checklist is read-only; reopen it before editing",
                    "checklist_completed",
                    409,
                )
            if (
                checklist is not None
                and checklist.checklist_status == "completed"
                and mode == "complete"
                and not answers
                and not stock_data
            ):
                part_rows = session.query(PartToBreakpoint).filter(
                    PartToBreakpoint.breakpoint_id == breakpoint_row.breakpoint_id
                ).all()
                return {
                    "success": True,
                    "message": "Checklist is already completed",
                    "breakpoint_number": normalized,
                    "checklist": self._serialize_checklist(
                        checklist, breakpoint_row.breakpoint_id
                    ),
                    "stock_data": self._serialize_stock_data(part_rows),
                }

            created = checklist is None
            if created:
                checklist = BreakpointChecklistData()
                checklist.breakpoint_id = breakpoint_row.breakpoint_id
                if user_id:
                    checklist.created_by_user_id = user_id
                session.add(checklist)

            effective_answers = {}
            for field in ANSWER_FIELDS:
                value = getattr(checklist, field, None)
                if (
                    created
                    and value is None
                    and field.endswith(("_confirmed", "_completed"))
                ):
                    value = False
                effective_answers[field] = value
            effective_answers.update(answers)
            self._apply_main_answer_rules(effective_answers)
            if effective_answers.get("part_number_changed") is False and stock_data:
                raise ChecklistValidationError(
                    "stock_data is not allowed when part_number_changed is false"
                )

            part_rows = session.query(PartToBreakpoint).filter(
                PartToBreakpoint.breakpoint_id == breakpoint_row.breakpoint_id
            ).with_for_update(of=PartToBreakpoint).order_by(
                PartToBreakpoint.part_to_breakpoint_id
            ).all()
            self._apply_stock_data(stock_data, part_rows, user_id, effective_answers)
            if effective_answers.get("part_number_changed") is False:
                for part_row in part_rows:
                    for stock_field in STOCK_FIELDS:
                        setattr(part_row, stock_field, Decimal("0"))
                    if user_id:
                        part_row.updated_by_user_id = user_id

            for field, value in effective_answers.items():
                setattr(checklist, field, value)
            if user_id:
                checklist.updated_by_user_id = user_id

            if mode == "complete":
                errors = self._completion_errors(checklist, part_rows)
                if errors:
                    return error_response(
                        "Checklist cannot be completed",
                        "completion_validation_error",
                        400,
                        errors,
                    )
                checklist.checklist_status = "completed"
                checklist.checklist_completed_at = datetime.now(MOSCOW_TZ)
                checklist.checklist_completed_by_user_id = user_id
            elif created:
                checklist.checklist_status = (
                    "in_progress" if answers or stock_data else "not_started"
                )
            elif answers or stock_data:
                checklist.checklist_status = "in_progress"

            session.commit()
            return {
                "success": True,
                "created": created,
                "message": (
                    "Checklist completed"
                    if mode == "complete"
                    else "Checklist created" if created else "Checklist updated"
                ),
                "breakpoint_number": normalized,
                "checklist": self._serialize_checklist(
                    checklist, breakpoint_row.breakpoint_id
                ),
                "stock_data": self._serialize_stock_data(part_rows),
            }
        except ChecklistValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error("Checklist integrity error for %s: %s", normalized, exc)
            return error_response(
                "Data integrity violation", "integrity_error", 400
            )
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error("Checklist database error for %s: %s", normalized, exc)
            return error_response("Database error", "database_error", 500)
        finally:
            session.close()

    def reopen_checklist(
        self,
        breakpoint_number: str,
        user_id: Optional[str],
    ) -> Dict[str, Any]:
        """Return a completed checklist to in_progress for correction."""
        normalized = normalize_breakpoint_number(breakpoint_number)
        session = cast(Any, self._get_session())
        try:
            checklist = session.query(BreakpointChecklistData).join(
                BreakpointData,
                BreakpointData.breakpoint_id == BreakpointChecklistData.breakpoint_id,
            ).filter(
                func.upper(BreakpointData.breakpoint_number) == normalized
            ).with_for_update(of=BreakpointChecklistData).first()
            if checklist is None:
                return error_response(
                    f"Checklist for {normalized} not found", "not_found", 404
                )
            if checklist.checklist_status != "completed":
                return error_response(
                    "Only a completed checklist can be reopened", "conflict", 409
                )
            checklist.checklist_status = "in_progress"
            checklist.checklist_completed_at = None
            checklist.checklist_completed_by_user_id = None
            if user_id:
                checklist.updated_by_user_id = user_id
            session.commit()
            return {
                "success": True,
                "message": "Checklist reopened",
                "breakpoint_number": normalized,
                "checklist": self._serialize_checklist(
                    checklist, checklist.breakpoint_id
                ),
            }
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error("Checklist reopen error for %s: %s", normalized, exc)
            return error_response("Database error", "database_error", 500)
        finally:
            session.close()


def get_checklist_api() -> BPChecklistAPI:
    """Create a service using the process-wide database engine."""
    return BPChecklistAPI(get_engine())


def handle_api_response(function: Any) -> Any:
    """Serialize service responses and map errors to HTTP status codes."""
    # pylint: disable=too-many-return-statements
    @wraps(function)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            result = function(*args, **kwargs)
            if isinstance(result, tuple):
                return result
            if isinstance(result, dict):
                default_status = 500 if result.get("error") else 200
                status_code = result.pop("status_code", default_status)
                return jsonify(result), status_code
            return result
        except ChecklistValidationError as exc:
            result = error_response(
                str(exc), exc.status, exc.status_code, exc.details
            )
            result.pop("status_code")
            return jsonify(result), exc.status_code
        except ValueError as exc:
            return jsonify({
                "success": False,
                "status": "bad_request",
                "error": str(exc),
            }), 400
        except SQLAlchemyError as exc:
            logger.error("Unhandled checklist API database error: %s", exc)
            return jsonify({
                "success": False,
                "status": "database_error",
                "error": "Database error",
            }), 500
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Unexpected checklist API error: %s", exc, exc_info=True)
            return jsonify({
                "success": False,
                "status": "internal_error",
                "error": "Internal server error",
            }), 500

    return wrapper


def get_json_body(required: bool = True) -> Dict[str, Any]:
    """Return a JSON object or raise a client-facing validation error."""
    payload = request.get_json(silent=True)
    if payload is None:
        if required:
            raise ChecklistValidationError("JSON object body is required")
        return {}
    if not isinstance(payload, dict):
        raise ChecklistValidationError("JSON body must be an object")
    return payload


@checklist_bp.route("/breakpoints/search", methods=["GET", "POST"])
@rate_limit()
@jwt_required
@handle_api_response
def search_breakpoints_endpoint() -> Dict[str, Any]:
    """Search breakpoints using the six supported filters and pagination."""
    filters = (
        get_json_body(required=False)
        if request.method == "POST"
        else request.args.to_dict()
    )
    return get_checklist_api().search_breakpoints(filters)


@checklist_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist", methods=["GET"]
)
@rate_limit()
@jwt_required
@handle_api_response
def get_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Get breakpoint data and a persisted or blank checklist."""
    return get_checklist_api().get_checklist(breakpoint_number)


@checklist_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist", methods=["POST"]
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def create_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Create one checklist for a breakpoint; duplicates return HTTP 409."""
    result = get_checklist_api().save_checklist(
        breakpoint_number, get_json_body(), get_current_user_id(), "create"
    )
    if result.get("success"):
        result["status_code"] = 201
    return result


@checklist_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist", methods=["PATCH"]
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def update_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Partially update checklist answers and/or per-location stock data."""
    return get_checklist_api().save_checklist(
        breakpoint_number, get_json_body(), get_current_user_id(), "update"
    )


@checklist_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/complete", methods=["POST"]
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def complete_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Validate and complete a checklist, optionally saving final answers."""
    return get_checklist_api().save_checklist(
        breakpoint_number,
        get_json_body(required=False),
        get_current_user_id(),
        "complete",
    )


@checklist_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/reopen", methods=["POST"]
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def reopen_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Reopen a completed checklist for correction."""
    return get_checklist_api().reopen_checklist(
        breakpoint_number, get_current_user_id()
    )


@checklist_bp.route("/filter-options", methods=["GET"])
@jwt_required
@handle_api_response
def filter_options_endpoint() -> Dict[str, Any]:
    """Return ENUM values for frontend filter controls."""
    return get_checklist_api().get_filter_options()


@checklist_bp.route("/health", methods=["GET"])
@limiter.exempt
def health_check() -> Tuple[Any, int]:
    """Return service and database health without authentication."""
    database_status = "connected" if check_connection(get_engine()) else "disconnected"
    return jsonify({
        "status": "healthy" if database_status == "connected" else "degraded",
        "service": "BP Checklist API",
        "version": "1.0.0",
        "timestamp": datetime.now(MOSCOW_TZ).isoformat(),
        "database_status": database_status,
        "features": {
            "breakpoint_search": True,
            "checklist_create": True,
            "checklist_update": True,
            "stock_snapshot": True,
            "checklist_completion": True,
        },
    }), 200


@checklist_bp.route("/", methods=["GET"])
def api_documentation() -> Tuple[Any, int]:
    """Return endpoint, filter, and payload documentation."""
    return jsonify({
        "name": "BP Checklist API",
        "version": "1.0.0",
        "endpoints": {
            "GET/POST /api/bp/checklist/breakpoints/search": (
                "Search breakpoints and PartToBreakpoint rows"
            ),
            "GET /api/bp/checklist/breakpoints/{bp}/checklist": (
                "Get breakpoint rows, checklist, and stock_data"
            ),
            "POST /api/bp/checklist/breakpoints/{bp}/checklist": (
                "Create a checklist"
            ),
            "PATCH /api/bp/checklist/breakpoints/{bp}/checklist": (
                "Update a draft checklist"
            ),
            "POST /api/bp/checklist/breakpoints/{bp}/checklist/complete": (
                "Validate and complete a checklist"
            ),
            "POST /api/bp/checklist/breakpoints/{bp}/checklist/reopen": (
                "Reopen a completed checklist"
            ),
            "GET /api/bp/checklist/filter-options": "ENUM filter values",
            "GET /api/bp/checklist/health": "Health check",
        },
        "filters": {
            "breakpoint_number": "BPXXXXXXXX or XXXXXXXX, exact match",
            "breakpoint_status": list(BREAKPOINT_STATUS_ENUM.enums),
            "bom_product_code": list(BOM_PRODUCT_CODE_ENUM.enums),
            "workshop_code": list(WORKSHOP_CODES_ENUM.enums),
            "date_from": "DD.MM.YYYY or YYYY-MM-DD, inclusive",
            "date_to": "DD.MM.YYYY or YYYY-MM-DD, inclusive",
            "limit": f"1..{MAX_PAGE_SIZE}, default {DEFAULT_PAGE_SIZE}",
            "offset": "Non-negative integer, default 0",
        },
        "write_payload": {
            "answers": {
                "part_number_changed": True,
                "stock_1002_has_remains": True,
                "stock_1002_completed": True,
            },
            "stock_data": {
                "stock_1002": [{
                    "part_to_breakpoint_id": "PTB_<uuid>",
                    "quantity": 37,
                }],
            },
        },
        "notes": [
            "checklist is accepted as an alias for answers",
            "part_number may replace part_to_breakpoint_id only when unambiguous",
            "each stock_data location replaces the full snapshot for that location",
            "audit fields are never included in breakpoint search rows",
        ],
    }), 200


def create_app() -> Any:
    """Create and configure the Flask application."""
    return create_modify_app(checklist_bp, "BP Checklist API")


app = create_app()

if __name__ == "__main__":
    logger.info("Starting BP Checklist API on %s:%s", FLASK_HOST, FLASK_PORT)
    app.run(host=FLASK_HOST, port=FLASK_PORT, debug=FLASK_DEBUG, threaded=True)


__all__ = ["BPChecklistAPI", "ChecklistValidationError", "create_app"]
