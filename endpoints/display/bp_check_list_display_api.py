# pylint: disable=wrong-import-position
"""
Breakpoint Checklist Display API for Material Flow Table Database.

Provides strictly read-only breakpoint search, active checklist visualization
and checklist version history. Checklist business data is read from
v_breakpoint_checklist_display. Immutable stock snapshots are loaded separately
by checklist_id to avoid multiplying checklist rows.

Endpoints (base URL: /api/bp/checklist/display):
    GET/POST /breakpoints/search
    GET      /breakpoints/<breakpoint_number>/checklist
    GET      /breakpoints/<breakpoint_number>/checklist/export
    GET      /breakpoints/<breakpoint_number>/checklist/versions
    GET      /breakpoints/<breakpoint_number>/checklist/versions/<version_number>
    GET      /breakpoints/<breakpoint_number>/checklist/versions/<version_number>/export
    GET      /filter-options
    GET      /health
    GET      /

No endpoint creates, modifies, completes, reopens or deletes checklist data.

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-23
License: MIT
Status: Development
"""

import os
import sys
import zoneinfo
from datetime import datetime
from functools import wraps
from pathlib import Path
from typing import Any, Dict, Optional, Tuple, cast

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
from dags.common.connector import check_connection
from database.database import (
    BOM_PRODUCT_CODE_ENUM,
    BREAKPOINT_STATUS_ENUM,
    WORKSHOP_CODES_ENUM,
)
from database.views import BreakpointChecklistDisplayView
from endpoints.auth import jwt_required
from endpoints.base_bp_check_list import (
    AUDIT_FIELDS,
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    SEARCH_STATUSES,
    BaseBPChecklistAPI,
    ChecklistValidationError,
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

logger = get_logger(__name__)

API_NAME = "BP Checklist Display API"
API_VERSION = "1.1.0"
FLASK_HOST = os.getenv("FLASK_HOST", "0.0.0.0")
FLASK_PORT = int(os.getenv("BP_CHECK_LIST_DISPLAY_API_PORT", "5012"))
FLASK_DEBUG = os.getenv("FLASK_DEBUG", "false").lower() == "true"
MOSCOW_TZ = zoneinfo.ZoneInfo("Europe/Moscow")
XLSX_MIMETYPE = (
    "application/vnd.openxmlformats-officedocument."
    "spreadsheetml.sheet"
)

checklist_display_bp = Blueprint(
    "bp_check_list_display",
    __name__,
    url_prefix="/api/bp/checklist/display",
)

VIEW_OUTPUT_FIELDS = tuple(
    column.name
    for column in cast(
        Any, BreakpointChecklistDisplayView
    ).__table__.columns
    if column.name not in AUDIT_FIELDS
)

VERSION_METADATA_FIELDS = (
    "checklist_id",
    "breakpoint_id",
    "breakpoint_number",
    "version_number",
    "is_current",
    "superseded_by_checklist_id",
    "superseded_reason",
    "checklist_status",
    "checklist_completed_at",
    "checklist_completed_by_user_id",
)


def parse_version_number(value: Any) -> int:
    """Require a positive checklist version number."""
    if isinstance(value, bool):
        raise ChecklistValidationError(
            "version_number must be a positive integer"
        )
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ChecklistValidationError(
            "version_number must be a positive integer"
        ) from exc
    if parsed < 1:
        raise ChecklistValidationError(
            "version_number must be a positive integer"
        )
    return parsed


class BPChecklistDisplayAPI(BaseBPChecklistAPI):
    """Read active and historical checklists through the display view."""

    @staticmethod
    def _serialize_view_row(
        row: BreakpointChecklistDisplayView,
    ) -> Dict[str, Any]:
        """Serialize all public view fields without generic audit columns."""
        result = {
            field: serialize_value(getattr(row, field))
            for field in VIEW_OUTPUT_FIELDS
        }
        result["exists"] = True
        return result

    @staticmethod
    def _serialize_version_metadata(
        row: BreakpointChecklistDisplayView,
    ) -> Dict[str, Any]:
        """Serialize version history without answers or stock snapshots."""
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
        """Select active, explicit or unrestricted checklist versions."""
        query = session.query(BreakpointChecklistDisplayView).filter(
            func.upper(
                BreakpointChecklistDisplayView.breakpoint_number
            ) == normalized
        )
        if version_number is None and current_only:
            query = query.filter(
                BreakpointChecklistDisplayView.is_current.is_(True)
            )
        elif version_number is not None:
            query = query.filter(
                BreakpointChecklistDisplayView.version_number
                == version_number
            )
        return query

    def _get_checklist(
        self,
        breakpoint_number: str,
        version_number: Optional[int],
    ) -> Dict[str, Any]:
        """Return one view row and its independent stock snapshot."""
        normalized = normalize_breakpoint_number(breakpoint_number)

        def query(session: Any) -> Dict[str, Any]:
            row = self._view_query(
                session, normalized, version_number
            ).first()
            if row is None:
                version_text = (
                    "active checklist"
                    if version_number is None
                    else f"checklist version {version_number}"
                )
                return error_response(
                    f"No {version_text} found for {normalized}",
                    "not_found",
                    404,
                )

            snapshots = self._get_stock_snapshots(
                session, row.checklist_id
            )
            return {
                "success": True,
                "breakpoint_number": normalized,
                "checklist": self._serialize_view_row(row),
                "stock_data": self._serialize_stock_snapshots(snapshots),
            }

        return self._safe_query(query)

    def get_checklist(
        self,
        breakpoint_number: str,
    ) -> Dict[str, Any]:
        """Return the active checklist version and its stock snapshot."""
        return self._get_checklist(breakpoint_number, None)

    def get_checklist_version(
        self,
        breakpoint_number: str,
        version_number: Any,
    ) -> Dict[str, Any]:
        """Return one active or inactive version and its stock snapshot."""
        parsed_version = parse_version_number(version_number)
        return self._get_checklist(breakpoint_number, parsed_version)

    def _export_checklist(
        self,
        breakpoint_number: str,
        version_number: Optional[int],
    ) -> Dict[str, Any]:
        """Export one checklist version as flat checklist-stock rows."""
        normalized = normalize_breakpoint_number(breakpoint_number)
        result = self._get_checklist(normalized, version_number)
        if not result.get("success"):
            return result

        checklist = result["checklist"]
        rows: list[Dict[str, Any]] = []
        for stock_location, entries in result["stock_data"].items():
            for entry in entries:
                exported_row = dict(checklist)
                exported_row.update({
                    "stock_location": stock_location,
                    "part_to_breakpoint_id": (
                        entry["part_to_breakpoint_id"]
                    ),
                    "part_number": entry["part_number"],
                    "quantity": entry["quantity"],
                })
                rows.append(exported_row)

        return self.export_to_excel(
            data=rows,
            filters={
                "breakpoint_number": normalized,
                "version_number": checklist["version_number"],
                "is_current": checklist["is_current"],
                "checklist_status": checklist["checklist_status"],
            },
            prefix=(
                f"bp_checklist_{normalized}_"
                f"v{checklist['version_number']}"
            ),
        )

    def export_checklist(
        self,
        breakpoint_number: str,
    ) -> Dict[str, Any]:
        """Export the active checklist regardless of workflow status."""
        return self._export_checklist(breakpoint_number, None)

    def export_checklist_version(
        self,
        breakpoint_number: str,
        version_number: Any,
    ) -> Dict[str, Any]:
        """Export any active or inactive checklist version."""
        parsed_version = parse_version_number(version_number)
        return self._export_checklist(breakpoint_number, parsed_version)

    def get_checklist_versions(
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
                desc(BreakpointChecklistDisplayView.version_number)
            ).all()
            if not rows:
                return error_response(
                    f"No checklist versions found for {normalized}",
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


def get_checklist_display_api() -> BPChecklistDisplayAPI:
    """Create a service using the process-wide database engine."""
    return BPChecklistDisplayAPI(get_engine())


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
            logger.error("Checklist display database error: %s", exc)
            return jsonify({
                "success": False,
                "status": "database_error",
                "error": "Database error",
            }), 500
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error(
                "Unexpected checklist display error: %s",
                exc,
                exc_info=True,
            )
            return jsonify({
                "success": False,
                "status": "internal_error",
                "error": "Internal server error",
            }), 500

    return wrapper


def get_json_body(required: bool = False) -> Dict[str, Any]:
    """Return a JSON object for POST search requests."""
    payload = request.get_json(silent=True)
    if payload is None:
        if required:
            raise ChecklistValidationError("JSON object body is required")
        return {}
    if not isinstance(payload, dict):
        raise ChecklistValidationError("JSON body must be an object")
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


@checklist_display_bp.route(
    "/breakpoints/search", methods=["GET", "POST"]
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
    return get_checklist_display_api().search_breakpoints(filters)


@checklist_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def get_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Return the active checklist version."""
    return get_checklist_display_api().get_checklist(breakpoint_number)


@checklist_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/export",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def export_checklist_endpoint(breakpoint_number: str) -> Any:
    """Download the active checklist and its stock snapshots."""
    result = get_checklist_display_api().export_checklist(
        breakpoint_number
    )
    return send_excel_export(result)


@checklist_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/versions",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def get_checklist_versions_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Return checklist version metadata without answers or snapshots."""
    return get_checklist_display_api().get_checklist_versions(
        breakpoint_number
    )


@checklist_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/versions/"
    "<int:version_number>",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def get_checklist_version_endpoint(
    breakpoint_number: str,
    version_number: int,
) -> Dict[str, Any]:
    """Return one active or inactive checklist version."""
    return get_checklist_display_api().get_checklist_version(
        breakpoint_number, version_number
    )


@checklist_display_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/versions/"
    "<int:version_number>/export",
    methods=["GET"],
)
@rate_limit()
@jwt_required
@handle_api_response
def export_checklist_version_endpoint(
    breakpoint_number: str,
    version_number: int,
) -> Any:
    """Download any active or inactive checklist version."""
    result = get_checklist_display_api().export_checklist_version(
        breakpoint_number,
        version_number,
    )
    return send_excel_export(result)


@checklist_display_bp.route("/filter-options", methods=["GET"])
@jwt_required
@handle_api_response
def filter_options_endpoint() -> Dict[str, Any]:
    """Return ENUM and checklist status values for frontend filters."""
    return get_checklist_display_api().get_filter_options()


@checklist_display_bp.route("/health", methods=["GET"])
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
            "active_checklist_display": True,
            "checklist_version_history": True,
            "versioned_stock_snapshots": True,
            "read_only": True,
            "checklist_excel_export": True,
        },
    }), 200


@checklist_display_bp.route("/", methods=["GET"])
def api_documentation() -> Tuple[Any, int]:
    """Return read-only endpoint and filter documentation."""
    return jsonify({
        "name": API_NAME,
        "version": API_VERSION,
        "endpoints": {
            "GET/POST /api/bp/checklist/display/breakpoints/search": (
                "Search breakpoints and checklist versions"
            ),
            "GET /api/bp/checklist/display/breakpoints/{bp}/checklist": (
                "Get the active checklist and its stock snapshot"
            ),
            "GET /api/bp/checklist/display/breakpoints/{bp}/checklist/"
            "versions": "Get checklist version metadata",
            "GET /api/bp/checklist/display/breakpoints/{bp}/checklist/"
            "versions/{version_number}": (
                "Get one active or inactive checklist version"
            ),
            "GET /api/bp/checklist/display/filter-options": (
                "ENUM and checklist status filter values"
            ),
            "GET /api/bp/checklist/display/health": "Health check",
            "GET /api/bp/checklist/display/breakpoints/{bp}/checklist/"
            "export": "Export the active checklist to XLSX",
            "GET /api/bp/checklist/display/breakpoints/{bp}/checklist/"
            "versions/{version_number}/export": (
                "Export any active or inactive checklist version to XLSX"
            ),
        },
        "filters": {
            "breakpoint_number": "BPXXXXXXXX or XXXXXXXX, exact match",
            "breakpoint_status": list(BREAKPOINT_STATUS_ENUM.enums),
            "bom_product_code": list(BOM_PRODUCT_CODE_ENUM.enums),
            "workshop_code": list(WORKSHOP_CODES_ENUM.enums),
            "status": sorted(SEARCH_STATUSES),
            "date_from": "BreakpointData.created_at, inclusive",
            "date_to": "BreakpointData.created_at, inclusive",
            "limit": f"1..{MAX_PAGE_SIZE}, default {DEFAULT_PAGE_SIZE}",
            "offset": "Non-negative integer, default 0",
        },
        "notes": [
            "This service is strictly read-only",
            "The active version is returned by default",
            "Inactive versions are available by positive version_number",
            "Version history contains metadata without answers or stocks",
            "Each version response includes its immutable stock snapshot",
            "Generic audit fields are excluded from view serialization",
            "XLSX export supports active/inactive and in_progress/completed versions",
            "Each XLSX row contains checklist answers and one stock snapshot",
        ],
    }), 200


def create_app() -> Any:
    """Create and configure the Flask application."""
    return create_modify_app(checklist_display_bp, API_NAME)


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
    "BPChecklistDisplayAPI",
    "ChecklistValidationError",
    "create_app",
    "parse_version_number",
]
