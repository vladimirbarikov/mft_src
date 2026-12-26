# pylint: disable=wrong-import-position
"""
Shared breakpoint notification services for Material Flow Table Database.

Provides common validation, filtering, serialization and quantity-formatting
helpers for notification upload, modify and display APIs. This module contains
no Flask application, blueprint or route definitions.

Version: 1.0.0
Compatibility: Python 3.14.4+, SQLAlchemy 1.4.54+, PostgreSQL 13+
Maintainer: PLD Engineering Center
Created: 2026-12-25
Last Modified: 2026-12-25
License: MIT
Status: Development
"""

from pathlib import Path
import re
import sys
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Tuple, cast

from sqlalchemy import String, and_, desc, func

try:
    PROJECT_ROOT = Path(__file__).resolve().parents[2]
except NameError:
    PROJECT_ROOT = Path("/opt/airflow")

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.columns_config import (
    BP_NOTIFICATION_COPY_FIELDS as NOTIFICATION_COPY_FIELDS,
    BP_NOTIFICATION_MANUAL_FIELDS as NOTIFICATION_MANUAL_FIELDS,
    BP_NOTIFICATION_MANUAL_TEXT_LIMITS as MANUAL_TEXT_LIMITS,
    DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE
)
from database.database import (
    BOM_PRODUCT_CODE_ENUM,
    BREAKPOINT_STATUS_ENUM,
    MODEL_NAMES_ENUM,
    WORKSHOP_CODES_ENUM,
    WORKSHOP_NAMES_ENUM,
    BreakpointData,
    ConfigurationData,
    LineData,
    ModelData,
    NotificationData,
    NotificationPartData,
    PartToBreakpoint,
    WorkshopData,
)
from endpoints.base_display_api import BaseDisplayAPI


NOTIFICATION_STATUSES = frozenset(("in_progress", "completed"))
VERSION_FILTERS = frozenset(("active", "inactive"))
SEARCH_STATUSES = NOTIFICATION_STATUSES | VERSION_FILTERS
AUDIT_FIELDS = frozenset(
    ("created_at", "updated_at", "created_by_user_id", "updated_by_user_id")
)
DOCUMENT_FIELDS = frozenset(
    ("source_file", "approved_file", "feedback_file")
)
BREAKPOINT_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(Any, BreakpointData).__table__.columns
    if column.name not in AUDIT_FIELDS
)
NOTIFICATION_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(Any, NotificationData).__table__.columns
    if column.name not in AUDIT_FIELDS | DOCUMENT_FIELDS
)
NOTIFICATION_PART_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(Any, NotificationPartData).__table__.columns
    if column.name not in AUDIT_FIELDS
)
NOTIFICATION_PART_COPY_FIELDS = tuple(
    field
    for field in NOTIFICATION_PART_OUTPUT_FIELDS
    if field not in ("notification_part_id", "notification_id")
)



class NotificationValidationError(ValueError):
    """Raised when notification input or workflow rules are violated."""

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
    """Normalize BP/MAN breakpoint numbers to their canonical uppercase form."""
    normalized = str(value).strip().upper()
    match = re.fullmatch(r"(?:(BP|MAN))?(\d{7,8})", normalized)
    if not match:
        raise NotificationValidationError(
            "breakpoint_number must use BPXXXXXXXX, MANYYNNNNN "
            "or their numeric forms"
        )

    prefix = match.group(1) or "BP"
    digits = match.group(2)
    expected_length = 8 if prefix == "BP" else 7
    if len(digits) != expected_length:
        raise NotificationValidationError(
            f"{prefix} breakpoint number must contain "
            f"{expected_length} digits"
        )
    return f"{prefix}{digits}"


def parse_filter_date(value: Any, field_name: str) -> date:
    """Parse a date in DD.MM.YYYY or YYYY-MM-DD format."""
    if not isinstance(value, str):
        raise NotificationValidationError(f"{field_name} must be a string")

    for parser in (
        lambda raw: datetime.strptime(raw, "%d.%m.%Y").date(),
        date.fromisoformat,
    ):
        try:
            return parser(value.strip())
        except ValueError:
            continue

    raise NotificationValidationError(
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
        raise NotificationValidationError(
            f"{field_name} must be an integer"
        ) from exc

    if parsed < 0 or (maximum is not None and parsed > maximum):
        limit_text = (
            f" from 0 to {maximum}" if maximum is not None else ""
        )
        raise NotificationValidationError(
            f"{field_name} must be a non-negative integer{limit_text}"
        )
    return parsed


def parse_expected_version(value: Any) -> int:
    """Require a positive optimistic-concurrency version number."""
    if isinstance(value, bool):
        raise NotificationValidationError(
            "expected_version must be a positive integer"
        )
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise NotificationValidationError(
            "expected_version must be a positive integer"
        ) from exc

    if parsed < 1:
        raise NotificationValidationError(
            "expected_version must be a positive integer"
        )
    return parsed


def format_line_quantities(
    rows: Iterable[Tuple[str, Optional[int]]],
) -> Optional[str]:
    """
    Format quantities with explicit line codes and deterministic ordering.

    Equal quantities are intentionally not collapsed. Missing quantities use
    the established ``no data`` fallback. Repeated line codes are deduplicated
    while retaining their first value.
    """
    quantities: Dict[str, Optional[int]] = {}
    for line_code, quantity in rows:
        normalized_code = str(line_code).strip()
        if normalized_code:
            quantities.setdefault(normalized_code, quantity)

    if not quantities:
        return None

    return "; ".join(
        f"{line_code}: "
        f"{quantity if quantity is not None else 'no data'}"
        for line_code, quantity in sorted(quantities.items())
    )


class BaseBPNotificationAPI(BaseDisplayAPI):
    """Shared notification validation, filtering and serialization services."""

    @staticmethod
    def _enum_values(enum_type: Any, uppercase: bool = False) -> List[str]:
        values = list(enum_type.enums)
        return [value.upper() for value in values] if uppercase else values

    def get_filter_options(self) -> Dict[str, Any]:
        """Return values for frontend select controls."""
        return {
            "success": True,
            "data": {
                "breakpoint_status": self._enum_values(
                    BREAKPOINT_STATUS_ENUM
                ),
                "bom_product_code": self._enum_values(
                    BOM_PRODUCT_CODE_ENUM,
                    uppercase=True,
                ),
                "model_name": self._enum_values(
                    MODEL_NAMES_ENUM,
                    uppercase=True,
                ),
                "workshop_code": self._enum_values(
                    WORKSHOP_CODES_ENUM,
                    uppercase=True,
                ),
                "workshop_name": self._enum_values(
                    WORKSHOP_NAMES_ENUM,
                    uppercase=True,
                ),
                "status": sorted(SEARCH_STATUSES),
            },
            "date_formats": ["DD.MM.YYYY", "YYYY-MM-DD"],
        }

    def _prepare_filters(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Validate notification search filters and pagination."""
        allowed = {
            "breakpoint_number",
            "breakpoint_status",
            "workshop_code",
            "workshop_name",
            "bom_product_code",
            "model_name",
            "status",
            "breakpoint_date_plan_from",
            "breakpoint_date_plan_to",
            "limit",
            "offset",
        }
        unknown = sorted(set(filters) - allowed)
        if unknown:
            raise NotificationValidationError(
                f"Unknown filters: {', '.join(unknown)}"
            )

        prepared: Dict[str, Any] = {}
        if filters.get("breakpoint_number"):
            prepared["breakpoint_number"] = normalize_breakpoint_number(
                filters["breakpoint_number"]
            )

        enum_filters = {
            "breakpoint_status": set(BREAKPOINT_STATUS_ENUM.enums),
            "workshop_code": set(WORKSHOP_CODES_ENUM.enums),
            "workshop_name": set(WORKSHOP_NAMES_ENUM.enums),
            "bom_product_code": set(BOM_PRODUCT_CODE_ENUM.enums),
            "model_name": set(MODEL_NAMES_ENUM.enums),
        }
        for field_name, allowed_values in enum_filters.items():
            value = filters.get(field_name)
            if value in (None, ""):
                continue
            normalized = str(value).strip().lower()
            if normalized not in allowed_values:
                raise NotificationValidationError(
                    f"Invalid {field_name}: {value}",
                    details={"allowed_values": sorted(allowed_values)},
                )
            prepared[field_name] = normalized

        status = filters.get("status")
        if status not in (None, ""):
            normalized_status = str(status).strip().lower()
            if normalized_status not in SEARCH_STATUSES:
                raise NotificationValidationError(
                    f"Invalid status: {status}",
                    details={"allowed_values": sorted(SEARCH_STATUSES)},
                )
            prepared["status"] = normalized_status

        date_fields = (
            "breakpoint_date_plan_from",
            "breakpoint_date_plan_to",
        )
        for field_name in date_fields:
            if filters.get(field_name) not in (None, ""):
                prepared[field_name] = parse_filter_date(
                    filters[field_name],
                    field_name,
                )

        date_from = prepared.get("breakpoint_date_plan_from")
        date_to = prepared.get("breakpoint_date_plan_to")
        if date_from and date_to and date_from > date_to:
            raise NotificationValidationError(
                "breakpoint_date_plan_from cannot be later than "
                "breakpoint_date_plan_to"
            )

        prepared["limit"] = parse_nonnegative_integer(
            filters.get("limit"),
            "limit",
            DEFAULT_PAGE_SIZE,
            MAX_PAGE_SIZE,
        )
        if prepared["limit"] == 0:
            raise NotificationValidationError(
                "limit must be greater than zero"
            )
        prepared["offset"] = parse_nonnegative_integer(
            filters.get("offset"),
            "offset",
            0,
        )
        return prepared

    @staticmethod
    def _base_search_query(
        session: Any,
        include_inactive: bool = False,
    ) -> Any:
        """Build breakpoint/part search with an optional current notification."""
        notification_join = NotificationData.breakpoint_id == (
            BreakpointData.breakpoint_id
        )
        if not include_inactive:
            notification_join = and_(
                notification_join,
                NotificationData.is_current.is_(True),
            )

        return session.query(
            BreakpointData,
            PartToBreakpoint,
            ModelData,
            ConfigurationData,
            LineData,
            WorkshopData,
            NotificationData,
        ).outerjoin(
            PartToBreakpoint,
            PartToBreakpoint.breakpoint_id == BreakpointData.breakpoint_id,
        ).outerjoin(
            ModelData,
            ModelData.model_id == PartToBreakpoint.model_id,
        ).outerjoin(
            ConfigurationData,
            ConfigurationData.configuration_id
            == PartToBreakpoint.configuration_id,
        ).outerjoin(
            LineData,
            LineData.line_id == PartToBreakpoint.line_id,
        ).outerjoin(
            WorkshopData,
            WorkshopData.workshop_id == LineData.workshop_id,
        ).outerjoin(
            NotificationData,
            notification_join,
        )

    @staticmethod
    def _apply_search_filters(query: Any, filters: Dict[str, Any]) -> Any:
        """Apply validated breakpoint and notification filters."""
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

        model_filters = {
            "bom_product_code": ModelData.bom_product_code,
            "model_name": ModelData.model_name,
        }
        for field_name, column in model_filters.items():
            if filters.get(field_name):
                model_exists = query.session.query(ModelData.model_id).filter(
                    ModelData.model_id == PartToBreakpoint.model_id,
                    column.cast(String) == filters[field_name],
                ).exists()
                query = query.filter(model_exists)

        workshop_filters = {
            "workshop_code": WorkshopData.workshop_code,
            "workshop_name": WorkshopData.workshop_name,
        }
        for field_name, column in workshop_filters.items():
            if filters.get(field_name):
                workshop_exists = query.session.query(LineData.line_id).join(
                    WorkshopData,
                    WorkshopData.workshop_id == LineData.workshop_id,
                ).filter(
                    LineData.line_id == PartToBreakpoint.line_id,
                    column.cast(String) == filters[field_name],
                ).exists()
                query = query.filter(workshop_exists)

        status = filters.get("status")
        if status in NOTIFICATION_STATUSES:
            query = query.filter(
                NotificationData.notification_status == status
            )
        elif status == "active":
            query = query.filter(NotificationData.is_current.is_(True))
        elif status == "inactive":
            query = query.filter(NotificationData.is_current.is_(False))

        if filters.get("breakpoint_date_plan_from"):
            query = query.filter(
                BreakpointData.breakpoint_date_plan
                >= filters["breakpoint_date_plan_from"]
            )
        if filters.get("breakpoint_date_plan_to"):
            query = query.filter(
                BreakpointData.breakpoint_date_plan
                <= filters["breakpoint_date_plan_to"]
            )
        return query

    @staticmethod
    def _serialize_search_row(row: Any) -> Dict[str, Any]:
        """Serialize one flat breakpoint/part/notification search row."""
        (
            breakpoint_row,
            part_change,
            model,
            configuration,
            line,
            workshop,
            notification,
        ) = row

        result = {
            field: serialize_value(getattr(breakpoint_row, field))
            for field in BREAKPOINT_OUTPUT_FIELDS
        }
        result.update({
            "description": (
                breakpoint_row.description_ru
                or breakpoint_row.description_ch
            ),
            "solution": (
                breakpoint_row.solution_ru
                or breakpoint_row.solution_ch
            ),
            "has_notification": notification is not None,
            "notification_id": (
                notification.notification_id if notification else None
            ),
            "notification_status": (
                notification.notification_status
                if notification
                else "not_started"
            ),
            "version_number": (
                notification.version_number if notification else None
            ),
            "is_current": (
                notification.is_current if notification else None
            ),
            "bom_product_code": (
                model.bom_product_code if model else None
            ),
            "model_code": model.model_code if model else None,
            "model_name": model.model_name if model else None,
            "configuration": (
                configuration.configuration if configuration else None
            ),
            "line_code": line.line_code if line else None,
            "line_name": (
                line.line_name_en or line.line_name_ch if line else None
            ),
            "workshop_code": (
                workshop.workshop_code if workshop else None
            ),
            "workshop_name": (
                workshop.workshop_name if workshop else None
            ),
        })

        if part_change is not None:
            result.update({
                "part_to_breakpoint_id": (
                    part_change.part_to_breakpoint_id
                ),
                "old_part_number": (
                    part_change.old_part.part_number
                    if part_change.old_part
                    else None
                ),
                "new_part_number": (
                    part_change.new_part.part_number
                    if part_change.new_part
                    else None
                ),
                "interchangeable": part_change.interchangeable,
                "production_part_disposal": (
                    part_change.production_part_disposal
                ),
                "stock_3029": serialize_value(part_change.stock_3029),
            })
        return result

    def _get_rows(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Search breakpoint/part rows with notification version metadata."""
        prepared = self._prepare_filters(filters)

        def query(session: Any) -> Dict[str, Any]:
            include_inactive = prepared.get("status") == "inactive"
            db_query = self._apply_search_filters(
                self._base_search_query(session, include_inactive),
                prepared,
            )
            total_records = db_query.order_by(None).count()
            rows = db_query.order_by(
                desc(BreakpointData.created_at),
                BreakpointData.breakpoint_number,
                NotificationData.version_number.desc(),
                PartToBreakpoint.part_to_breakpoint_id,
            ).offset(
                prepared["offset"]
            ).limit(
                prepared["limit"]
            ).all()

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
                "data": [
                    self._serialize_search_row(row)
                    for row in rows
                ],
            }

        return self._safe_query(query)

    def search_breakpoints(self, filters: Dict[str, Any]) -> Dict[str, Any]:
        """Return flat breakpoint/part rows for all three notification APIs."""
        return self._get_rows(filters)

    @staticmethod
    def _get_breakpoint(
        session: Any,
        breakpoint_number: str,
        lock: bool = False,
    ) -> BreakpointData:
        """Get a breakpoint by its normalized public number or raise 404."""
        normalized = normalize_breakpoint_number(breakpoint_number)
        query = session.query(BreakpointData).where(
            func.upper(BreakpointData.breakpoint_number) == normalized
        )
        if lock:
            query = query.with_for_update()
        breakpoint_row = query.first()
        if breakpoint_row is None:
            raise NotificationValidationError(
                f"Breakpoint not found: {normalized}",
                status="not_found",
                status_code=404,
            )
        return breakpoint_row

    @staticmethod
    def _get_notification_version(
        session: Any,
        breakpoint_id: str,
        version_number: Optional[int] = None,
        lock: bool = False,
    ) -> NotificationData:
        """Get the active or an explicitly numbered notification version."""
        query = session.query(NotificationData).where(
            NotificationData.breakpoint_id == breakpoint_id
        )
        if version_number is None:
            query = query.where(NotificationData.is_current.is_(True))
        else:
            query = query.where(
                NotificationData.version_number == version_number
            )

        if lock:
            query = query.with_for_update()

        notification = query.first()
        if notification is None:
            version_text = (
                "active"
                if version_number is None
                else f"version {version_number}"
            )
            raise NotificationValidationError(
                f"Notification {version_text} not found",
                status="not_found",
                status_code=404,
            )
        return notification

    @staticmethod
    def _serialize_notification(
        notification: NotificationData,
    ) -> Dict[str, Any]:
        """Serialize a full version with snapshots and document-presence flags."""
        result = {
            field: serialize_value(getattr(notification, field))
            for field in NOTIFICATION_OUTPUT_FIELDS
        }
        result.update({
            "breakpoint_number": (
                notification.breakpoint.breakpoint_number
                if notification.breakpoint
                else None
            ),
            "has_source_file": notification.source_file is not None,
            "has_approved_file": notification.approved_file is not None,
            "has_feedback_file": notification.feedback_file is not None,
            "parts": [
                {
                    field: serialize_value(getattr(part, field))
                    for field in NOTIFICATION_PART_OUTPUT_FIELDS
                }
                for part in notification.part_snapshots
            ],
        })
        return result

    @staticmethod
    def _join_snapshot_values(values: Iterable[Optional[str]]) -> Optional[str]:
        """Join unique non-empty snapshot values in deterministic order."""
        normalized = {
            str(value).strip()
            for value in values
            if value is not None and str(value).strip()
        }
        return "; ".join(sorted(normalized)) if normalized else None

    @staticmethod
    def _language_fallback(
        preferred: Optional[str],
        chinese: Optional[str],
        label: str,
        warnings: List[str],
    ) -> Optional[str]:
        """Prefer Russian/English text and record an explicit Chinese fallback."""
        if preferred:
            return preferred
        if chinese:
            warnings.append(
                f"{label}: preferred language value is missing; "
                "Chinese database value used"
            )
        return chinese

    @staticmethod
    def _format_stock_quantity(value: Any) -> str:
        """Format Numeric stock without unnecessary trailing zeroes."""
        decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
        normalized = decimal_value.normalize()
        return format(normalized, "f")

    @classmethod
    def _line_snapshot_values(
        cls,
        part: Any,
        warnings: List[str],
    ) -> Dict[str, Optional[str]]:
        """Aggregate line names and their workshops for one part."""
        line_names: List[Optional[str]] = []
        workshop_codes: List[Optional[str]] = []
        workshop_names: List[Optional[str]] = []

        for line_link in (part.lines or []):
            line = line_link.line
            if line is None:
                continue

            line_name = cls._language_fallback(
                line.line_name_en,
                line.line_name_ch,
                f"Line {line.line_code}",
                warnings,
            )
            line_names.append(
                f"{line.line_code}: {line_name}"
                if line_name
                else line.line_code
            )

            workshop = line.workshop
            if workshop is not None:
                workshop_codes.append(workshop.workshop_code)
                workshop_names.append(workshop.workshop_name)

        return {
            "line_names": cls._join_snapshot_values(line_names),
            "workshop_codes": cls._join_snapshot_values(workshop_codes),
            "workshop_names": cls._join_snapshot_values(workshop_names),
        }

    @classmethod
    def _supplier_snapshot_values(
        cls,
        part: Any,
        warnings: List[str],
    ) -> Optional[str]:
        """Aggregate all part suppliers with language-fallback warnings."""
        supplier_names: List[Optional[str]] = []
        supplier_links = list(part.suppliers or [])

        if supplier_links:
            for supplier_link in supplier_links:
                supplier = supplier_link.supplier
                if supplier is not None:
                    supplier_names.append(
                        cls._language_fallback(
                            supplier.supplier_name_en,
                            supplier.supplier_name_ch,
                            f"Supplier {supplier.supplier_id}",
                            warnings,
                        )
                    )
        elif part.supplier is not None:
            supplier_names.append(
                cls._language_fallback(
                    part.supplier.supplier_name_en,
                    part.supplier.supplier_name_ch,
                    f"Supplier {part.supplier.supplier_id}",
                    warnings,
                )
            )

        return cls._join_snapshot_values(supplier_names)

    @classmethod
    def _part_snapshot_values(
        cls,
        part: Any,
        model_id: str,
        configuration_id: str,
        warnings: List[str],
    ) -> Dict[str, Optional[str]]:
        """Aggregate quantities, lines, suppliers and workshops for one part."""
        if part is None:
            return {
                "quantity_per_line": None,
                "line_names": None,
                "supplier_names": None,
                "workshop_codes": None,
                "workshop_names": None,
            }

        quantity_rows: List[Tuple[str, Optional[int]]] = []
        for model_link in (part.models or []):
            if (
                model_link.model_id == model_id
                and model_link.configuration_id == configuration_id
            ):
                for quantity in (model_link.line_quantities or []):
                    if quantity.line is not None:
                        quantity_rows.append(
                            (quantity.line.line_code, quantity.part_per_vehicle)
                        )

        result = {
            "quantity_per_line": format_line_quantities(quantity_rows),
            "supplier_names": cls._supplier_snapshot_values(part, warnings),
        }
        result.update(cls._line_snapshot_values(part, warnings))
        return result

    @classmethod
    def _safety_stock_note(cls, part_rows: Iterable[Any]) -> Optional[str]:
        """Build a deduplicated stock_3029 note for old parts only."""
        stock_by_part: Dict[str, Any] = {}
        for part_row in part_rows:
            old_part = part_row.old_part
            quantity = part_row.stock_3029
            if (
                old_part is not None
                and quantity is not None
                and quantity > 0
                and old_part.part_number not in stock_by_part
            ):
                stock_by_part[old_part.part_number] = quantity

        if not stock_by_part:
            return None

        return "; ".join(
            f"{part_number}: {cls._format_stock_quantity(quantity)}"
            for part_number, quantity in sorted(stock_by_part.items())
        )

    @staticmethod
    def _assign_instance_values(
        instance: Any,
        values: Dict[str, Any],
    ) -> Any:
        """Assign ORM attributes without relying on typed kwargs constructors."""
        for field_name, value in values.items():
            setattr(instance, field_name, value)
        return instance

    @staticmethod
    def _warn_part_name_fallback(
        part: Any,
        side: str,
        warnings: List[str],
    ) -> None:
        """Record that a part has only its Chinese name snapshot."""
        if part is not None and not part.part_name_ru and part.part_name_ch:
            warnings.append(
                f"{side} part {part.part_number}: Russian name "
                "is missing; Chinese snapshot value is available"
            )

    @classmethod
    def _build_notification_snapshot(
        cls,
        breakpoint_row: BreakpointData,
        unproduced_batches_note: Optional[str],
        warnings: List[str],
        user_id: Optional[str] = None,
    ) -> NotificationData:
        """
        Build version 1 with complete breakpoint and part snapshots.

        The returned object is not added to a session. The caller owns the
        transaction and must persist it together with all part snapshots.
        """
        cls._language_fallback(
            breakpoint_row.description_ru,
            breakpoint_row.description_ch,
            f"Description {breakpoint_row.breakpoint_number}",
            warnings,
        )
        cls._language_fallback(
            breakpoint_row.solution_ru,
            breakpoint_row.solution_ch,
            f"Solution {breakpoint_row.breakpoint_number}",
            warnings,
        )

        notification = cls._assign_instance_values(
            NotificationData(),
            {
                "breakpoint_id": breakpoint_row.breakpoint_id,
                "notification_date": date.today(),
                "version_number": 1,
                "is_current": True,
                "notification_status": "in_progress",
                "batch_plan": breakpoint_row.batch_plan,
                "batch_fact": breakpoint_row.batch_fact,
                "batch_feedback": breakpoint_row.batch_feedback,
                "breakpoint_date_plan": (
                    breakpoint_row.breakpoint_date_plan
                ),
                "breakpoint_date_fact": (
                    breakpoint_row.breakpoint_date_fact
                ),
                "breakpoint_date_feedback": (
                    breakpoint_row.breakpoint_date_feedback
                ),
                "description_ch": breakpoint_row.description_ch,
                "description_ru": breakpoint_row.description_ru,
                "solution_ch": breakpoint_row.solution_ch,
                "solution_ru": breakpoint_row.solution_ru,
                "unproduced_batches_note": unproduced_batches_note,
                "safety_stock_note": cls._safety_stock_note(
                    breakpoint_row.part_transitions
                ),
                "created_by_user_id": user_id,
                "updated_by_user_id": user_id,
            },
        )

        part_snapshots: List[NotificationPartData] = []
        for part_row in sorted(
            breakpoint_row.part_transitions,
            key=lambda row: row.part_to_breakpoint_id,
        ):
            old_values = cls._part_snapshot_values(
                part_row.old_part,
                part_row.model_id,
                part_row.configuration_id,
                warnings,
            )
            new_values = cls._part_snapshot_values(
                part_row.new_part,
                part_row.model_id,
                part_row.configuration_id,
                warnings,
            )

            cls._warn_part_name_fallback(
                part_row.old_part,
                "Old",
                warnings,
            )
            cls._warn_part_name_fallback(
                part_row.new_part,
                "New",
                warnings,
            )

            part_snapshots.append(
                cls._assign_instance_values(
                    NotificationPartData(),
                    {
                        "notification": notification,
                        "part_to_breakpoint_id": (
                            part_row.part_to_breakpoint_id
                        ),
                        "model_id": part_row.model_id,
                        "configuration_id": part_row.configuration_id,
                        "bom_product_code": (
                            part_row.model.bom_product_code
                            if part_row.model
                            else None
                        ),
                        "model_code": (
                            part_row.model.model_code
                            if part_row.model
                            else None
                        ),
                        "model_name": (
                            part_row.model.model_name
                            if part_row.model
                            else None
                        ),
                        "configuration": (
                            part_row.configuration.configuration
                            if part_row.configuration
                            else None
                        ),
                        "old_part_id": (
                            part_row.old_part.part_id
                            if part_row.old_part
                            else None
                        ),
                        "old_part_number": (
                            part_row.old_part.part_number
                            if part_row.old_part
                            else None
                        ),
                        "old_part_name_ch": (
                            part_row.old_part.part_name_ch
                            if part_row.old_part
                            else None
                        ),
                        "old_part_name_ru": (
                            part_row.old_part.part_name_ru
                            if part_row.old_part
                            else None
                        ),
                        "old_quantity_per_line": (
                            old_values["quantity_per_line"]
                        ),
                        "old_line_names": old_values["line_names"],
                        "old_supplier_names": (
                            old_values["supplier_names"]
                        ),
                        "old_workshop_codes": (
                            old_values["workshop_codes"]
                        ),
                        "old_workshop_names": (
                            old_values["workshop_names"]
                        ),
                        "new_part_id": (
                            part_row.new_part.part_id
                            if part_row.new_part
                            else None
                        ),
                        "new_part_number": (
                            part_row.new_part.part_number
                            if part_row.new_part
                            else None
                        ),
                        "new_part_name_ch": (
                            part_row.new_part.part_name_ch
                            if part_row.new_part
                            else None
                        ),
                        "new_part_name_ru": (
                            part_row.new_part.part_name_ru
                            if part_row.new_part
                            else None
                        ),
                        "new_quantity_per_line": (
                            new_values["quantity_per_line"]
                        ),
                        "new_line_names": new_values["line_names"],
                        "new_supplier_names": (
                            new_values["supplier_names"]
                        ),
                        "new_workshop_codes": (
                            new_values["workshop_codes"]
                        ),
                        "new_workshop_names": (
                            new_values["workshop_names"]
                        ),
                        "interchangeable": part_row.interchangeable,
                        "production_part_disposal": (
                            part_row.production_part_disposal
                        ),
                        "stock_3029": part_row.stock_3029,
                        "created_by_user_id": user_id,
                        "updated_by_user_id": user_id,
                    },
                )
            )

        notification.part_snapshots = part_snapshots
        return notification

    @staticmethod
    def _parse_manual_datetime(value: Any, field_name: str) -> datetime:
        """Parse a manual switching date in ISO or DD.MM.YYYY format."""
        if isinstance(value, datetime):
            return value
        if not isinstance(value, str):
            raise NotificationValidationError(
                f"{field_name} must be a datetime string or null"
            )

        raw_value = value.strip()
        for parser in (
            datetime.fromisoformat,
            lambda raw: datetime.strptime(raw, "%d.%m.%Y"),
        ):
            try:
                return parser(raw_value)
            except ValueError:
                continue

        raise NotificationValidationError(
            f"{field_name} must use ISO datetime or DD.MM.YYYY"
        )

    @classmethod
    def _normalize_manual_value(
        cls,
        field_name: str,
        value: Any,
    ) -> Any:
        """Normalize one nullable manual field."""
        if value is None:
            return None
        if field_name in ("breakpoint_date_fact", "breakpoint_date_feedback"):
            return cls._parse_manual_datetime(value, field_name)
        if not isinstance(value, str):
            raise NotificationValidationError(
                f"{field_name} must be a string or null"
            )

        normalized = value.strip()
        if not normalized:
            raise NotificationValidationError(
                f"{field_name} cannot be empty; use null to clear it"
            )
        maximum = MANUAL_TEXT_LIMITS[field_name]
        if len(normalized) > maximum:
            raise NotificationValidationError(
                f"{field_name} exceeds maximum length {maximum}"
            )
        return normalized

    @classmethod
    def _manual_changes(
        cls,
        notification: NotificationData,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Validate payload and return only actual manual-field changes."""
        unknown = sorted(set(payload) - set(NOTIFICATION_MANUAL_FIELDS))
        if unknown:
            raise NotificationValidationError(
                f"Unknown notification fields: {', '.join(unknown)}"
            )

        changes: Dict[str, Any] = {}
        for field_name in NOTIFICATION_MANUAL_FIELDS:
            if field_name not in payload:
                continue
            value = cls._normalize_manual_value(
                field_name,
                payload[field_name],
            )
            if getattr(notification, field_name) != value:
                changes[field_name] = value
        return changes

    @staticmethod
    def _apply_manual_changes(
        notification: NotificationData,
        changes: Dict[str, Any],
    ) -> None:
        """Apply manual values and synchronize BreakpointData in one transaction."""
        for field_name, value in changes.items():
            setattr(notification, field_name, value)
            breakpoint_field = NOTIFICATION_MANUAL_FIELDS[field_name]
            if breakpoint_field is not None:
                setattr(
                    notification.breakpoint,
                    breakpoint_field,
                    value,
                )

    @classmethod
    def _copy_notification_version(
        cls,
        source: NotificationData,
        user_id: Optional[str],
        superseded_reason: Optional[str] = None,
    ) -> NotificationData:
        """
        Copy the active version into a new in-progress version.

        Documents and all immutable part rows are copied. Completion metadata
        is deliberately reset; the source version itself is not changed here.
        """
        values = {
            field: getattr(source, field)
            for field in NOTIFICATION_COPY_FIELDS
        }
        values.update({
            "breakpoint_id": source.breakpoint_id,
            "notification_date": date.today(),
            "version_number": source.version_number + 1,
            "is_current": True,
            "notification_status": "in_progress",
            "notification_completed_at": None,
            "notification_completed_by_user_id": None,
            "superseded_reason": superseded_reason,
            "created_by_user_id": user_id,
            "updated_by_user_id": user_id,
        })
        replacement = cls._assign_instance_values(
            NotificationData(),
            values,
        )

        replacement.part_snapshots = [
            cls._assign_instance_values(
                NotificationPartData(),
                {
                    **{
                        field: getattr(part, field)
                        for field in NOTIFICATION_PART_COPY_FIELDS
                    },
                    "created_by_user_id": user_id,
                    "updated_by_user_id": user_id,
                },
            )
            for part in source.part_snapshots
        ]
        return replacement

    @staticmethod
    def _completion_errors(notification: NotificationData) -> List[str]:
        """Return blocking errors for notification completion."""
        errors: List[str] = []
        if notification.source_file is None:
            errors.append("source_file is required before completion")
        return errors

    @staticmethod
    def parse_version_number(value: Any) -> int:
        """Require a positive notification version number."""
        if isinstance(value, bool):
            raise NotificationValidationError(
                "version_number must be a positive integer"
            )
        if isinstance(value, float) and not value.is_integer():
            raise NotificationValidationError(
                "version_number must be a positive integer"
            )
        try:
            parsed = int(value)
        except (TypeError, ValueError) as exc:
            raise NotificationValidationError(
                "version_number must be a positive integer"
            ) from exc
        if parsed < 1:
            raise NotificationValidationError(
                "version_number must be a positive integer"
            )
        return parsed
