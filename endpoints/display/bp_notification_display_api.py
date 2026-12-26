# pylint: disable=wrong-import-position
"""
Breakpoint Notification Display API for Material Flow Table Database.

Provides strictly read-only breakpoint search, active and historical
notification display, version history and document downloads. Notification
business data is read from v_bp_notification_display; immutable part snapshots
and binary documents are loaded separately to avoid multiplying rows.

Endpoints (base URL: /api/bp/notification/display):
    GET/POST /breakpoints/search
    GET      /breakpoints/<breakpoint_number>/notification
    GET      /breakpoints/<breakpoint_number>/notification/export
    GET      /breakpoints/<breakpoint_number>/notification/versions
    GET      /breakpoints/<breakpoint_number>/notification/versions/<version>
    GET      /breakpoints/<breakpoint_number>/notification/versions/<version>/export
    GET      /breakpoints/<breakpoint_number>/notification/documents/<field>
    GET      /breakpoints/<breakpoint_number>/notification/versions/<version>/documents/<field>
    GET      /filter-options
    GET      /health
    GET      /

No endpoint creates, modifies, completes, reopens or deletes notification data.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

import os
import sys
import zoneinfo
from datetime import datetime
from functools import wraps
from io import BytesIO
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from flask import Blueprint, jsonify, request, send_file
from sqlalchemy import desc, func
from sqlalchemy.exc import SQLAlchemyError

try:
    PROJECT_ROOT = Path(__file__).resolve().parents[2]
except NameError:
    PROJECT_ROOT = Path("/opt/airflow")

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import get_logger
from config.xlsx_config import BP_NOTIFICATION_XLSX_CONFIG
from dags.common.connector import check_connection
from database.database import (
    BreakpointData,
    NotificationData,
    NotificationPartData,
    BOM_PRODUCT_CODE_ENUM,
    BREAKPOINT_STATUS_ENUM,
    MODEL_NAMES_ENUM,
    WORKSHOP_CODES_ENUM,
    WORKSHOP_NAMES_ENUM,
)
from database.views import BreakpointNotificationDisplayView
from endpoints.auth import jwt_required
from endpoints.base_bp_notification import (
    AUDIT_FIELDS,
    DEFAULT_PAGE_SIZE,
    DOCUMENT_FIELDS,
    MAX_PAGE_SIZE,
    NOTIFICATION_OUTPUT_FIELDS,
    NOTIFICATION_PART_OUTPUT_FIELDS,
    SEARCH_STATUSES,
    BaseBPNotificationAPI,
    NotificationValidationError,
    error_response,
    normalize_breakpoint_number,
    serialize_value,
)
from endpoints.base_modify_api import (
    create_modify_app,
    get_engine,
    limiter,
    rate_limit,
)
from endpoints.base_xlsx_export import BaseXLSXExport


VERSION_METADATA_FIELDS = (
    "notification_id",
    "breakpoint_id",
    "breakpoint_number",
    "notification_date",
    "version_number",
    "is_current",
    "superseded_by_notification_id",
    "superseded_reason",
    "notification_status",
    "notification_completed_at",
    "notification_completed_by_user_id",
)

logger = get_logger(__name__)

API_NAME = "BP Notification Display API"
API_VERSION = "1.0.0"
FLASK_HOST = os.getenv("FLASK_HOST", "0.0.0.0")
FLASK_PORT = int(os.getenv("BP_NOTIFICATION_DISPLAY_API_PORT", "5017"))
FLASK_DEBUG = os.getenv("FLASK_DEBUG", "false").lower() == "true"
MOSCOW_TZ = zoneinfo.ZoneInfo("Europe/Moscow")
XLSX_MIMETYPE = (
    "application/vnd.openxmlformats-officedocument."
    "spreadsheetml.sheet"
)

notification_display_bp = Blueprint(
    "bp_notification_display",
    __name__,
    url_prefix="/api/bp/notification/display",
)


class BPNotificationDisplayAPI(BaseBPNotificationAPI):
    """Read active and historical notifications without modifying data."""

    @staticmethod
    def _serialize_part_rows(
        part_rows: list[NotificationPartData],
    ) -> list[Dict[str, Any]]:
        """Serialize immutable part snapshots without generic audit fields."""
        return [
            {
                field: serialize_value(getattr(part, field))
                for field in NOTIFICATION_PART_OUTPUT_FIELDS
            }
            for part in part_rows
        ]

    @classmethod
    def _serialize_display_row(
        cls,
        row: BreakpointNotificationDisplayView,
        part_rows: list[NotificationPartData],
        document_presence: Dict[str, bool],
    ) -> Dict[str, Any]:
        """Serialize one view row and its independent part snapshots."""
        result = {
            field: serialize_value(getattr(row, field))
            for field in NOTIFICATION_OUTPUT_FIELDS
            if field not in AUDIT_FIELDS
        }
        result.update({
            "breakpoint_number": row.breakpoint_number,
            **document_presence,
            "parts": cls._serialize_part_rows(part_rows),
        })
        return result

    @staticmethod
    def _serialize_version_metadata(
        row: BreakpointNotificationDisplayView,
    ) -> Dict[str, Any]:
        """Serialize version history without business data or part rows."""
        return {
            field: serialize_value(getattr(row, field))
            for field in VERSION_METADATA_FIELDS
        }

    @staticmethod
    def _view_query(
        session: Any,
        normalized: str,
        version_number: Optional[int] = None,
        current_only: bool = True,
    ) -> Any:
        """Select active, explicit or unrestricted notification versions."""
        query = session.query(BreakpointNotificationDisplayView).filter(
            func.upper(
                BreakpointNotificationDisplayView.breakpoint_number
            ) == normalized
        )
        if version_number is None and current_only:
            query = query.filter(
                BreakpointNotificationDisplayView.is_current.is_(True)
            )
        elif version_number is not None:
            query = query.filter(
                BreakpointNotificationDisplayView.version_number
                == version_number
            )
        return query

    @staticmethod
    def _get_part_rows(
        session: Any,
        notification_id: str,
    ) -> list[NotificationPartData]:
        """Return immutable part snapshots in deterministic order."""
        return session.query(NotificationPartData).filter(
            NotificationPartData.notification_id == notification_id
        ).order_by(NotificationPartData.notification_part_id).all()

    @staticmethod
    def _get_document_presence(
        session: Any,
        notification_id: str,
    ) -> Dict[str, bool]:
        """Read document-presence flags without loading binary content."""
        row = session.query(
            NotificationData.source_file,
            NotificationData.approved_file,
            NotificationData.feedback_file,
        ).filter(
            NotificationData.notification_id == notification_id
        ).first()
        if row is None:
            return {
                "has_source_file": False,
                "has_approved_file": False,
                "has_feedback_file": False,
            }
        return {
            "has_source_file": row.source_file is not None,
            "has_approved_file": row.approved_file is not None,
            "has_feedback_file": row.feedback_file is not None,
        }

    def _get_notification(
        self,
        breakpoint_number: str,
        version_number: Optional[int],
    ) -> Dict[str, Any]:
        """Return one active or historical notification and its part rows."""
        normalized = normalize_breakpoint_number(breakpoint_number)

        def query(session: Any) -> Dict[str, Any]:
            row = self._view_query(
                session,
                normalized,
                version_number,
            ).first()
            if row is None:
                version_text = (
                    "active notification"
                    if version_number is None
                    else f"notification version {version_number}"
                )
                return error_response(
                    f"No {version_text} found for {normalized}",
                    "not_found",
                    404,
                )

            part_rows = self._get_part_rows(session, row.notification_id)
            document_presence = self._get_document_presence(
                session,
                row.notification_id,
            )
            return {
                "success": True,
                "breakpoint_number": normalized,
                "notification": self._serialize_display_row(
                    row,
                    part_rows,
                    document_presence,
                ),
            }

        return self._safe_query(query)

    def get_notification(
        self,
        breakpoint_number: str,
    ) -> Dict[str, Any]:
        """Return the active notification regardless of workflow status."""
        return self._get_notification(breakpoint_number, None)

    def get_notification_version(
        self,
        breakpoint_number: str,
        version_number: Any,
    ) -> Dict[str, Any]:
        """Return one active or inactive notification version."""
        parsed_version = self.parse_version_number(version_number)
        return self._get_notification(breakpoint_number, parsed_version)

    def get_notification_versions(
        self,
        breakpoint_number: str,
    ) -> Dict[str, Any]:
        """Return version metadata ordered from newest to oldest."""
        normalized = normalize_breakpoint_number(breakpoint_number)

        def query(session: Any) -> Dict[str, Any]:
            rows = self._view_query(
                session,
                normalized,
                current_only=False,
            ).order_by(
                desc(BreakpointNotificationDisplayView.version_number)
            ).all()
            if not rows:
                return error_response(
                    f"No notification versions found for {normalized}",
                    "not_found",
                    404,
                )
            return {
                "success": True,
                "breakpoint_number": normalized,
                "total_versions": len(rows),
                "data": [
                    self._serialize_version_metadata(row)
                    for row in rows
                ],
            }

        return self._safe_query(query)

    @staticmethod
    def _document_details(
        document_field: str,
        content: bytes,
    ) -> tuple[str, str]:
        """Return a safe download filename and MIME type."""
        if document_field != "source_file":
            return "pdf", "application/pdf"
        if content.startswith(b"PK\x03\x04"):
            return (
                "xlsx",
                "application/vnd.openxmlformats-officedocument."
                "spreadsheetml.sheet",
            )
        return "xls", "application/vnd.ms-excel"

    def download_document(
        self,
        breakpoint_number: str,
        document_field: str,
        version_number: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """Return one binary document from an active or historical version."""
        normalized = normalize_breakpoint_number(breakpoint_number)
        if document_field not in DOCUMENT_FIELDS:
            raise NotificationValidationError(
                f"Unsupported document field: {document_field}"
            )
        parsed_version = (
            self.parse_version_number(version_number)
            if version_number is not None
            else None
        )

        def query(session: Any) -> Dict[str, Any]:
            document_query = session.query(NotificationData).join(
                BreakpointData,
                NotificationData.breakpoint_id
                == BreakpointData.breakpoint_id,
            ).filter(
                func.upper(BreakpointData.breakpoint_number) == normalized
            )
            if parsed_version is None:
                document_query = document_query.filter(
                    NotificationData.is_current.is_(True)
                )
            else:
                document_query = document_query.filter(
                    NotificationData.version_number == parsed_version
                )

            notification = document_query.first()
            if notification is None:
                return error_response(
                    "Notification version not found",
                    "not_found",
                    404,
                )

            content = getattr(notification, document_field)
            if content is None:
                return error_response(
                    f"Document {document_field} is not attached",
                    "document_not_found",
                    404,
                )

            extension, mimetype = self._document_details(
                document_field,
                content,
            )
            version = notification.version_number
            return {
                "success": True,
                "content": content,
                "filename": (
                    f"{normalized}_v{version}_{document_field}.{extension}"
                ),
                "mimetype": mimetype,
                "document_field": document_field,
                "version_number": version,
            }

        return self._safe_query(query)

    @staticmethod
    def _join_part_values(
        parts: list[Dict[str, Any]],
        field_name: str,
    ) -> Optional[str]:
        """Join unique non-empty values from part snapshots."""
        values = {
            str(part[field_name]).strip()
            for part in parts
            if part.get(field_name) and str(part[field_name]).strip()
        }
        return "; ".join(sorted(values)) if values else None

    @classmethod
    def _write_notification_header(
        cls,
        worksheet: Any,
        notification: Dict[str, Any],
        normalized: str,
    ) -> None:
        """Fill notification header and planned/actual switching blocks."""
        parts = notification["parts"]
        models = cls._join_part_values(parts, "model_code")
        workshops = cls._join_part_values(
            parts,
            "new_workshop_codes",
        ) or cls._join_part_values(parts, "old_workshop_codes")

        worksheet["A3"] = normalized
        worksheet["D3"] = notification.get("notification_date")
        worksheet["A6"] = notification.get("description_ch")
        worksheet["A7"] = notification.get("description_ru")
        worksheet["A8"] = (
            "Непроизведенные партии до переключения:\n "
            f"{notification.get('unproduced_batches_note') or '-'}"
        )
        worksheet["A9"] = (
            "Остатки деталей на Safety stock:\n "
            f"{notification.get('safety_stock_note') or '-'}"
        )

        worksheet["A12"] = models
        worksheet["C12"] = notification.get("batch_plan")
        worksheet["D12"] = notification.get("batch_fact")
        worksheet["E12"] = workshops
        worksheet["G12"] = notification.get("breakpoint_date_fact")
        worksheet["J12"] = notification.get("body_number_plan")

        worksheet["A15"] = models
        worksheet["C15"] = notification.get("batch_plan")
        worksheet["D15"] = notification.get("batch_feedback")
        worksheet["E15"] = workshops
        worksheet["G15"] = notification.get("breakpoint_date_feedback")
        worksheet["J15"] = notification.get("body_number_feedback")

    @staticmethod
    def _part_export_rows(
        parts: list[Dict[str, Any]],
    ) -> list[Dict[str, Any]]:
        """Convert old/new snapshots into independent add/delete rows."""
        rows: list[Dict[str, Any]] = []
        for part in parts:
            for side, operation in (("new", "Добавить"), ("old", "Удалить")):
                if not part.get(f"{side}_part_number"):
                    continue
                rows.append({
                    "operation": operation,
                    "part_number": part[f"{side}_part_number"],
                    "part_name_ch": part.get(f"{side}_part_name_ch"),
                    "part_name_ru": part.get(f"{side}_part_name_ru"),
                    "quantity": part.get(f"{side}_quantity_per_line"),
                    "workshop": part.get(f"{side}_workshop_names"),
                    "supplier": part.get(f"{side}_supplier_names"),
                    "interchangeable": part.get("interchangeable"),
                    "disposal": (
                        part.get("production_part_disposal")
                        if side == "old"
                        else None
                    ),
                })
        return rows

    @staticmethod
    def _write_part_row(
        worksheet: Any,
        row_number: int,
        sequence_number: int,
        part: Dict[str, Any],
    ) -> None:
        """Write one dynamic part row."""
        interchangeable = part.get("interchangeable")
        values = (
            sequence_number,
            None,
            part["operation"],
            part["part_number"],
            part["part_name_ch"],
            part["part_name_ru"],
            part["quantity"],
            part["workshop"],
            part["supplier"],
            (
                "Да" if interchangeable is True
                else "Нет" if interchangeable is False
                else "N/A"
            ),
            part["disposal"] or "N/A",
        )
        for column, value in enumerate(values, start=1):
            worksheet.cell(row=row_number, column=column, value=value)

    @classmethod
    def _write_dynamic_rows(
        cls,
        worksheet: Any,
        part_rows: list[Dict[str, Any]],
    ) -> int:
        """Write part rows and return the final slogan row number."""
        settings = BP_NOTIFICATION_XLSX_CONFIG["part_rows"]
        start_row = settings["start_row"]
        row_count = max(settings["template_row_count"], len(part_rows))
        max_column = len(BP_NOTIFICATION_XLSX_CONFIG["column_widths"])

        for offset in range(row_count):
            target_row = start_row + offset
            BaseXLSXExport.copy_row_style(
                worksheet,
                start_row,
                target_row,
                max_column,
            )

        for sequence_number, part in enumerate(part_rows, start=1):
            cls._write_part_row(
                worksheet,
                start_row + sequence_number - 1,
                sequence_number,
                part,
            )

        slogan_row = start_row + row_count
        BaseXLSXExport.copy_row_style(
            worksheet,
            start_row,
            slogan_row,
            max_column,
        )
        worksheet.merge_cells(
            start_row=slogan_row,
            start_column=10,
            end_row=slogan_row,
            end_column=11,
        )
        slogan_cell = worksheet.cell(slogan_row, 10)
        slogan_cell.value = settings["slogan_text"]
        BaseXLSXExport.apply_style(
            slogan_cell,
            BP_NOTIFICATION_XLSX_CONFIG["style_profiles"][
                settings["slogan_style_name"]
            ],
        )
        return slogan_row

    @classmethod
    def _build_notification_export(
        cls,
        notification: Dict[str, Any],
        normalized: str,
    ) -> Dict[str, Any]:
        """Build an XLSX workbook entirely from declarative settings."""
        workbook, worksheet = BaseXLSXExport.create_workbook(
            BP_NOTIFICATION_XLSX_CONFIG
        )
        BaseXLSXExport.add_logo(
            worksheet,
            BP_NOTIFICATION_XLSX_CONFIG["logo"],
        )
        cls._write_notification_header(worksheet, notification, normalized)
        part_rows = cls._part_export_rows(notification["parts"])
        slogan_row = cls._write_dynamic_rows(worksheet, part_rows)
        BaseXLSXExport.set_print_area(
            worksheet,
            slogan_row + 1,
            len(BP_NOTIFICATION_XLSX_CONFIG["column_widths"]),
        )

        output_path = BaseXLSXExport.save_workbook(
            workbook,
            prefix=f"bp_notification_{normalized}_",
        )
        return {
            "success": True,
            "file_path": output_path,
            "filename": (
                f"{normalized}_v{notification['version_number']}_"
                "switch_notification.xlsx"
            ),
        }

    def _export_notification(
        self,
        breakpoint_number: str,
        version_number: Optional[int],
    ) -> Dict[str, Any]:
        """Export one active or historical notification version."""
        normalized = normalize_breakpoint_number(breakpoint_number)
        result = self._get_notification(normalized, version_number)
        if not result.get("success"):
            return result
        return self._build_notification_export(
            result["notification"],
            normalized,
        )

    def export_notification(
        self,
        breakpoint_number: str,
    ) -> Dict[str, Any]:
        """Export the active notification regardless of workflow status."""
        return self._export_notification(breakpoint_number, None)

    def export_notification_version(
        self,
        breakpoint_number: str,
        version_number: Any,
    ) -> Dict[str, Any]:
        """Export any active or inactive notification version."""
        parsed_version = self.parse_version_number(version_number)
        return self._export_notification(breakpoint_number, parsed_version)


def get_notification_display_api() -> BPNotificationDisplayAPI:
    """Create a service using the process-wide database engine."""
    return BPNotificationDisplayAPI(get_engine())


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
        except NotificationValidationError as exc:
            result = error_response(
                str(exc),
                exc.status,
                exc.status_code,
                exc.details,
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
            logger.error("Notification display database error: %s", exc)
            return jsonify({
                "success": False,
                "status": "database_error",
                "error": "Database error",
            }), 500
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error(
                "Unexpected notification display error: %s",
                exc,
                exc_info=True,
            )
            return jsonify({
                "success": False,
                "status": "internal_error",
                "error": "Internal server error",
            }), 500

    return wrapper


def get_json_body() -> Dict[str, Any]:
    """Return an optional JSON object for POST search requests."""
    payload = request.get_json(silent=True)
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        raise NotificationValidationError("JSON body must be an object")
    return payload


def send_excel_export(result: Dict[str, Any]) -> Any:
    """Return a successful XLSX export or its existing error response."""
    if not result.get("success"):
        return result
    return send_file(
        result["file_path"],
        as_attachment=True,
        download_name=result["filename"],
        mimetype=XLSX_MIMETYPE,
    )


def send_document(result: Dict[str, Any]) -> Any:
    """Return a binary document or its existing error response."""
    if not result.get("success"):
        return result
    return send_file(
        BytesIO(result["content"]),
        as_attachment=True,
        download_name=result["filename"],
        mimetype=result["mimetype"],
    )


@notification_display_bp.route(
    "/breakpoints/search",
    methods=["GET", "POST"],
)
@rate_limit()
@jwt_required
@handle_api_response
def search_breakpoints_endpoint() -> Dict[str, Any]:
    """Search breakpoints using supported filters and pagination."""
    filters = (
        get_json_body()
        if request.method == "POST"
        else request.args.to_dict()
    )
    return get_notification_display_api().search_breakpoints(filters)


@notification_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def get_notification_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Return the active notification and its immutable part snapshots."""
    return get_notification_display_api().get_notification(
        breakpoint_number
    )


@notification_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/export",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def export_notification_endpoint(
    breakpoint_number: str,
) -> Any:
    """Download the active notification as XLSX."""
    result = get_notification_display_api().export_notification(
        breakpoint_number
    )
    return send_excel_export(result)


@notification_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/versions",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def get_notification_versions_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Return notification version metadata without business snapshots."""
    return get_notification_display_api().get_notification_versions(
        breakpoint_number
    )


@notification_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/versions/"
    "<int:version_number>",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def get_notification_version_endpoint(
    breakpoint_number: str,
    version_number: int,
) -> Dict[str, Any]:
    """Return one active or inactive notification version."""
    return get_notification_display_api().get_notification_version(
        breakpoint_number,
        version_number,
    )


@notification_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/versions/"
    "<int:version_number>/export",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def export_notification_version_endpoint(
    breakpoint_number: str,
    version_number: int,
) -> Any:
    """Download any active or inactive notification version as XLSX."""
    result = get_notification_display_api().export_notification_version(
        breakpoint_number,
        version_number,
    )
    return send_excel_export(result)


@notification_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/"
    "documents/<string:document_field>",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def download_document_endpoint(
    breakpoint_number: str,
    document_field: str,
) -> Any:
    """Download a document from the active notification version."""
    result = get_notification_display_api().download_document(
        breakpoint_number,
        document_field,
    )
    return send_document(result)


@notification_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/versions/"
    "<int:version_number>/documents/<string:document_field>",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def download_version_document_endpoint(
    breakpoint_number: str,
    version_number: int,
    document_field: str,
) -> Any:
    """Download a document from an active or inactive version."""
    result = get_notification_display_api().download_document(
        breakpoint_number,
        document_field,
        version_number,
    )
    return send_document(result)


@notification_display_bp.route("/filter-options", methods=["GET"])
@jwt_required
@handle_api_response
def filter_options_endpoint() -> Dict[str, Any]:
    """Return ENUM and notification status values for frontend filters."""
    return get_notification_display_api().get_filter_options()


@notification_display_bp.route("/health", methods=["GET"])
@limiter.exempt
def health_check() -> Tuple[Any, int]:
    """Return service and database health without authentication."""
    database_status = (
        "connected" if check_connection(get_engine()) else "disconnected"
    )
    return jsonify({
        "status": (
            "healthy" if database_status == "connected" else "degraded"
        ),
        "service": API_NAME,
        "version": API_VERSION,
        "timestamp": datetime.now(MOSCOW_TZ).isoformat(),
        "database_status": database_status,
        "features": {
            "breakpoint_search": True,
            "active_notification_display": True,
            "notification_version_history": True,
            "immutable_part_snapshots": True,
            "document_download": True,
            "template_free_xlsx_export": True,
            "read_only": True,
        },
    }), 200


@notification_display_bp.route("/", methods=["GET"])
def api_documentation() -> Tuple[Any, int]:
    """Return read-only endpoint and filter documentation."""
    return jsonify({
        "name": API_NAME,
        "version": API_VERSION,
        "endpoints": {
            "GET/POST /api/bp/notification/display/breakpoints/search": (
                "Search breakpoints and notification versions"
            ),
            "GET /api/bp/notification/display/breakpoints/{bp}/"
            "notification": (
                "Get the active notification and its part snapshots"
            ),
            "GET /api/bp/notification/display/breakpoints/{bp}/"
            "notification/export": "Export the active notification to XLSX",
            "GET /api/bp/notification/display/breakpoints/{bp}/"
            "notification/versions": "Get notification version metadata",
            "GET /api/bp/notification/display/breakpoints/{bp}/"
            "notification/versions/{version_number}": (
                "Get one active or inactive notification version"
            ),
            "GET /api/bp/notification/display/breakpoints/{bp}/"
            "notification/versions/{version_number}/export": (
                "Export any active or inactive notification version"
            ),
            "GET /api/bp/notification/display/breakpoints/{bp}/"
            "notification/documents/{field}": (
                "Download a document from the active version"
            ),
            "GET /api/bp/notification/display/breakpoints/{bp}/"
            "notification/versions/{version_number}/documents/{field}": (
                "Download a document from any notification version"
            ),
            "GET /api/bp/notification/display/filter-options": (
                "ENUM and notification status filter values"
            ),
            "GET /api/bp/notification/display/health": "Health check",
        },
        "filters": {
            "breakpoint_number": (
                "BPXXXXXXXX, MANXXXXXXX or their digits, exact match"
            ),
            "breakpoint_status": list(BREAKPOINT_STATUS_ENUM.enums),
            "workshop_code": list(WORKSHOP_CODES_ENUM.enums),
            "workshop_name": list(WORKSHOP_NAMES_ENUM.enums),
            "bom_product_code": list(BOM_PRODUCT_CODE_ENUM.enums),
            "model_name": list(MODEL_NAMES_ENUM.enums),
            "status": sorted(SEARCH_STATUSES),
            "breakpoint_date_plan_from": (
                "DD.MM.YYYY or YYYY-MM-DD, inclusive"
            ),
            "breakpoint_date_plan_to": (
                "DD.MM.YYYY or YYYY-MM-DD, inclusive"
            ),
            "limit": (
                f"1..{MAX_PAGE_SIZE}, default {DEFAULT_PAGE_SIZE}"
            ),
            "offset": "Non-negative integer, default 0",
        },
        "document_fields": [
            "source_file",
            "approved_file",
            "feedback_file",
        ],
        "notes": [
            "This service is strictly read-only",
            "The active version is returned by default",
            "Inactive versions are available by positive version_number",
            "Version history contains metadata without business snapshots",
            "Each version response includes its immutable part snapshots",
            "XLSX export supports active/inactive and in_progress/completed",
            "XLSX workbooks are generated without a static template file",
            "The confidential logo is optional and has a text fallback",
        ],
    }), 200


def create_app() -> Any:
    """Create and configure the Flask application."""
    return create_modify_app(notification_display_bp, API_NAME)


app = create_app()


if __name__ == "__main__":
    logger.info(
        "Starting %s on %s:%s",
        API_NAME,
        FLASK_HOST,
        FLASK_PORT,
    )
    app.run(
        host=FLASK_HOST,
        port=FLASK_PORT,
        debug=FLASK_DEBUG,
        threaded=True,
    )


__all__ = [
    "BPNotificationDisplayAPI",
    "NotificationValidationError",
    "create_app",
]
