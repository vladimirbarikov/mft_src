# pylint: disable=too-many-lines
"""
Shared breakpoint checklist services for Material Flow Table Database.

Provides common constants, validation, search, serialization and stock snapshot
helpers for the upload, display and modify checklist APIs. This module contains
no Flask application, blueprint or route definitions.

Version: 1.0.0
Compatibility: Python 3.14.4+, SQLAlchemy 1.4.54+, PostgreSQL 13+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-22
License: MIT
Status: Development
"""

import re
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Tuple, cast

from sqlalchemy import String, and_, desc, func

from config.columns_config import (
    BP_CHECKLIST_BOOLEAN_ANSWER_FIELDS as BOOLEAN_ANSWER_FIELDS,
    BP_CHECKLIST_STOCK_FIELDS as STOCK_FIELDS,
    BP_CHECKLIST_TEXT_ANSWER_FIELDS as TEXT_ANSWER_FIELDS,
)

from database.database import (
    BOM_PRODUCT_CODE_ENUM,
    BREAKPOINT_STATUS_ENUM,
    WORKSHOP_CODES_ENUM,
    BreakpointChecklistData,
    BreakpointChecklistStockData,
    BreakpointData,
    ConfigurationData,
    LineData,
    ModelData,
    PartToBreakpoint,
    WorkshopData,
)
from endpoints.base_display_api import BaseDisplayAPI


ANSWER_FIELDS = frozenset(BOOLEAN_ANSWER_FIELDS + TEXT_ANSWER_FIELDS)
AUDIT_FIELDS = frozenset(
    ("created_at", "updated_at", "created_by_user_id", "updated_by_user_id")
)
BREAKPOINT_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(Any, BreakpointData).__table__.columns
    if column.name not in AUDIT_FIELDS
)
PART_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(Any, PartToBreakpoint).__table__.columns
    if column.name not in AUDIT_FIELDS
)

CHECKLIST_STATUSES = frozenset(("in_progress", "completed"))
VERSION_FILTERS = frozenset(("active", "inactive"))
SEARCH_STATUSES = CHECKLIST_STATUSES | VERSION_FILTERS
MAX_STOCK_QUANTITY = Decimal("999999999.999")
ZERO_STOCK_QUANTITY = Decimal("0")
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
    result: Dict[str, Any] = {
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
    """Normalize BPXXXXXXXX or XXXXXXXX input to BPXXXXXXXX."""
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


def parse_expected_version(value: Any) -> int:
    """Require a positive optimistic-concurrency version number."""
    if isinstance(value, bool):
        raise ChecklistValidationError("expected_version must be a positive integer")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ChecklistValidationError(
            "expected_version must be a positive integer"
        ) from exc
    if parsed < 1:
        raise ChecklistValidationError("expected_version must be a positive integer")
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


class BaseBPChecklistAPI(BaseDisplayAPI):
    """Shared breakpoint checklist search, validation and snapshot services."""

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
                "status": sorted(SEARCH_STATUSES),
            },
            "date_formats": ["DD.MM.YYYY", "YYYY-MM-DD"],
        }

    def _prepare_filters(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Validate breakpoint, checklist-status and pagination filters."""
        allowed = {
            "breakpoint_number",
            "breakpoint_status",
            "bom_product_code",
            "workshop_code",
            "status",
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

        status = filters.get("status")
        if status not in (None, ""):
            normalized_status = str(status).strip().lower()
            if normalized_status not in SEARCH_STATUSES:
                raise ChecklistValidationError(
                    f"Invalid status: {status}",
                    details={"allowed_values": sorted(SEARCH_STATUSES)},
                )
            prepared["status"] = normalized_status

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
    def _base_search_query(session: Any, include_inactive: bool = False) -> Any:
        checklist_join = BreakpointChecklistData.breakpoint_id == (
            BreakpointData.breakpoint_id
        )
        if not include_inactive:
            checklist_join = and_(
                checklist_join,
                BreakpointChecklistData.is_current.is_(True),
            )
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
        ).outerjoin(BreakpointChecklistData, checklist_join)

    @staticmethod
    def _apply_search_filters(query: Any, filters: Dict[str, Any]) -> Any:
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

        status = filters.get("status")
        if status in CHECKLIST_STATUSES:
            query = query.filter(BreakpointChecklistData.checklist_status == status)
        elif status == "active":
            query = query.filter(BreakpointChecklistData.is_current.is_(True))
        elif status == "inactive":
            query = query.filter(BreakpointChecklistData.is_current.is_(False))

        for field_name, operator in (("date_from", ">="), ("date_to", "<")):
            if not filters.get(field_name):
                continue
            boundary_date = filters[field_name]
            if field_name == "date_to":
                boundary_date += timedelta(days=1)
            boundary = datetime.combine(boundary_date, time.min)
            if operator == ">=":
                query = query.filter(BreakpointData.created_at >= boundary)
            else:
                query = query.filter(BreakpointData.created_at < boundary)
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
        result.update({
            "breakpoint_date": serialize_value(
                breakpoint_row.breakpoint_date_fact
                or breakpoint_row.breakpoint_date_plan
            ),
            "description": (
                breakpoint_row.description_ru or breakpoint_row.description_ch
            ),
            "solution": breakpoint_row.solution_ru or breakpoint_row.solution_ch,
            "has_checklist": checklist is not None,
            "checklist_id": checklist.checklist_id if checklist else None,
            "checklist_status": (
                checklist.checklist_status if checklist else "not_started"
            ),
            "version_number": checklist.version_number if checklist else None,
            "is_current": checklist.is_current if checklist else None,
        })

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
            include_inactive = prepared.get("status") == "inactive"
            db_query = self._apply_search_filters(
                self._base_search_query(session, include_inactive), prepared
            )
            total_records = db_query.order_by(None).count()
            rows = db_query.order_by(
                desc(BreakpointData.created_at),
                BreakpointData.breakpoint_number,
                BreakpointChecklistData.version_number.desc(),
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
        """Serialize answers and version metadata without generic audit fields."""
        if checklist is None:
            result: Dict[str, Any] = {
                field: False if field.endswith(("_confirmed", "_completed")) else None
                for field in ANSWER_FIELDS
            }
            result.update({
                "checklist_id": None,
                "breakpoint_id": breakpoint_id,
                "version_number": None,
                "is_current": None,
                "superseded_by_checklist_id": None,
                "superseded_reason": None,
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
            "version_number": checklist.version_number,
            "is_current": checklist.is_current,
            "superseded_by_checklist_id": checklist.superseded_by_checklist_id,
            "superseded_reason": checklist.superseded_reason,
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
    def _part_number(part_row: PartToBreakpoint) -> Optional[str]:
        return part_row.old_part.part_number if part_row.old_part is not None else None

    @classmethod
    def _serialize_stock_data(
        cls, part_rows: List[PartToBreakpoint]
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Serialize current operational stocks, omitting zero quantities."""
        stock_data: Dict[str, List[Dict[str, Any]]] = {}
        for stock_field in STOCK_FIELDS:
            entries = []
            for part_row in part_rows:
                quantity = getattr(part_row, stock_field)
                if quantity is None or quantity == 0:
                    continue
                entries.append({
                    "part_to_breakpoint_id": part_row.part_to_breakpoint_id,
                    "part_number": cls._part_number(part_row),
                    "quantity": serialize_value(quantity),
                })
            stock_data[stock_field] = entries
        return stock_data

    @classmethod
    def _serialize_stock_snapshots(
        cls, snapshots: List[BreakpointChecklistStockData]
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Serialize a complete version snapshot, including zero quantities."""
        stock_data: Dict[str, List[Dict[str, Any]]] = {
            stock_field: [] for stock_field in STOCK_FIELDS
        }
        for snapshot in snapshots:
            part_row = snapshot.part_to_breakpoint
            stock_data[snapshot.stock_location].append({
                "part_to_breakpoint_id": snapshot.part_to_breakpoint_id,
                "part_number": cls._part_number(part_row),
                "quantity": serialize_value(snapshot.quantity),
            })
        return stock_data

    @staticmethod
    def _get_breakpoint(
        session: Any, normalized: str, lock: bool = False
    ) -> Optional[BreakpointData]:
        query = session.query(BreakpointData).filter(
            func.upper(BreakpointData.breakpoint_number) == normalized
        )
        if lock:
            query = query.with_for_update(of=BreakpointData)
        return query.first()

    @staticmethod
    def _get_active_checklist(
        session: Any, breakpoint_id: str, lock: bool = False
    ) -> Optional[BreakpointChecklistData]:
        query = session.query(BreakpointChecklistData).filter(
            BreakpointChecklistData.breakpoint_id == breakpoint_id,
            BreakpointChecklistData.is_current.is_(True),
        )
        if lock:
            query = query.with_for_update(of=BreakpointChecklistData)
        return query.first()

    @staticmethod
    def _get_part_rows(
        session: Any, breakpoint_id: str, lock: bool = False
    ) -> List[PartToBreakpoint]:
        query = session.query(PartToBreakpoint).filter(
            PartToBreakpoint.breakpoint_id == breakpoint_id
        )
        if lock:
            query = query.with_for_update(of=PartToBreakpoint)
        return query.order_by(PartToBreakpoint.part_to_breakpoint_id).all()

    @staticmethod
    def _get_stock_snapshots(
        session: Any, checklist_id: str
    ) -> List[BreakpointChecklistStockData]:
        return session.query(BreakpointChecklistStockData).filter(
            BreakpointChecklistStockData.checklist_id == checklist_id
        ).order_by(
            BreakpointChecklistStockData.part_to_breakpoint_id,
            BreakpointChecklistStockData.stock_location,
        ).all()

    @staticmethod
    def _snapshot_current_stocks(
        session: Any,
        checklist_id: str,
        part_rows: List[PartToBreakpoint],
        user_id: Optional[str],
    ) -> None:
        """Capture all ten stocks for every part transition, including zeros."""
        for part_row in part_rows:
            for stock_field in STOCK_FIELDS:
                snapshot = BreakpointChecklistStockData()
                snapshot.checklist_id = checklist_id
                snapshot.part_to_breakpoint_id = part_row.part_to_breakpoint_id
                snapshot.stock_location = stock_field
                snapshot.quantity = (
                    getattr(part_row, stock_field) or ZERO_STOCK_QUANTITY
                )
                if user_id:
                    snapshot.created_by_user_id = user_id
                session.add(snapshot)

    @staticmethod
    def _copy_stock_snapshots(
        session: Any,
        source_checklist_id: str,
        target_checklist_id: str,
        user_id: Optional[str],
    ) -> None:
        """Copy a historical stock snapshot to a new checklist version."""
        snapshots = BaseBPChecklistAPI._get_stock_snapshots(
            session, source_checklist_id
        )
        for source in snapshots:
            target = BreakpointChecklistStockData()
            target.checklist_id = target_checklist_id
            target.part_to_breakpoint_id = source.part_to_breakpoint_id
            target.stock_location = source.stock_location
            target.quantity = source.quantity
            if user_id:
                target.created_by_user_id = user_id
            session.add(target)

    @staticmethod
    def _validate_payload(
        payload: Dict[str, Any],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Validate checklist answers and full-per-stock quantity replacements."""
        # pylint: disable=too-many-locals,too-many-branches
        if not isinstance(payload, dict):
            raise ChecklistValidationError("JSON body must be an object")
        unknown = set(payload) - {
            "answers", "checklist", "stock_data", "expected_version",
            "confirm_complete", "superseded_reason",
        }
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
                    raise ChecklistValidationError(
                        f"{field} must be true, false, or null"
                    )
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
                if not entry.get("part_to_breakpoint_id") and not entry.get(
                    "part_number"
                ):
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
            matches = [
                row for row in part_rows if row.part_to_breakpoint_id == row_id
            ]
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
                setattr(part_row, stock_field, ZERO_STOCK_QUANTITY)
                if user_id:
                    part_row.updated_by_user_id = user_id
            for entry, part_row in zip(entries, target_rows):
                setattr(part_row, stock_field, entry["quantity"])

            has_remains = any(entry["quantity"] > 0 for entry in entries)
            answers[f"{stock_field}_has_remains"] = has_remains

    @staticmethod
    def _completion_errors(
        checklist: BreakpointChecklistData,
        part_rows: Optional[List[PartToBreakpoint]] = None,
        snapshots: Optional[List[BreakpointChecklistStockData]] = None,
    ) -> List[str]:
        """Return completion errors for operational stocks or a version snapshot."""
        # pylint: disable=too-many-branches
        if (part_rows is None) == (snapshots is None):
            raise ValueError(
                "Provide exactly one of part_rows or snapshots"
            )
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
                if snapshots is not None:
                    quantities = [
                        snapshot.quantity
                        for snapshot in snapshots
                        if snapshot.stock_location == stock_field
                    ]
                else:
                    quantities = [
                        getattr(row, stock_field)
                        for row in (part_rows or [])
                    ]
                has_quantity = any(
                    value is not None and value > 0 for value in quantities
                )
                if has_remains and not has_quantity:
                    errors.append(
                        f"{stock_field}: at least one positive quantity is required"
                    )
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
