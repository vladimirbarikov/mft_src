# pylint: disable=too-many-lines
# pylint: disable=wrong-import-position
"""
Breakpoint Checklist Upload API for Material Flow Table Database.

Provides breakpoint search, active checklist visualization, creation of the
first checklist version and explicitly confirmed completion. Editing existing
versions and viewing historical versions are delegated to the dedicated modify
and display APIs.

Endpoints (base URL: /api/bp/checklist):
    GET/POST /breakpoints/search
    POST     /breakpoints/<breakpoint_number>/checklist
    POST     /breakpoints/<breakpoint_number>/checklist/complete
    GET      /filter-options
    GET      /health
    GET      /

Creation stores a complete stock snapshot for version 1. Completion validates
that snapshot, requires confirm_complete=true and supports expected_version.
Neither operation creates a replacement checklist version.

Version: 2.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-22
License: MIT
Status: Development
"""

import os
import sys
from datetime import datetime
from functools import wraps
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

import zoneinfo
from flask import Blueprint, jsonify, request
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

try:
    PROJECT_ROOT = Path(__file__).resolve().parents[2]
except NameError:
    PROJECT_ROOT = Path("/opt/airflow")

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import get_logger
from config.columns_config import (
    BP_CHECKLIST_STOCK_FIELDS as STOCK_FIELDS,
)
from dags.common.connector import check_connection
from database.database import (
    BOM_PRODUCT_CODE_ENUM,
    BREAKPOINT_STATUS_ENUM,
    WORKSHOP_CODES_ENUM,
    BreakpointChecklistData,
)
from endpoints.auth import (
    ROLES,
    get_current_user_id,
    jwt_required,
    role_required,
)
from endpoints.base_bp_check_list import (
    ANSWER_FIELDS,
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    BaseBPChecklistAPI,
    ChecklistValidationError,
    error_response,
    normalize_breakpoint_number,
    parse_expected_version,
)
from endpoints.base_modify_api import (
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


class BPChecklistAPI(BaseBPChecklistAPI):
    """Create and complete the first active checklist version."""

    def create_checklist(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
    ) -> Dict[str, Any]:
        """Create active version 1 with its initial answers and stock snapshot."""
        # pylint: disable=too-many-locals,too-many-statements,too-many-branches
        normalized = normalize_breakpoint_number(breakpoint_number)
        answers, stock_data = self._validate_payload(payload)
        control_fields = (
            "expected_version",
            "confirm_complete",
            "superseded_reason",
        )
        unexpected_controls = [
            field for field in control_fields if field in payload
        ]
        if unexpected_controls:
            raise ChecklistValidationError(
                "Creation does not accept control fields: "
                + ", ".join(unexpected_controls)
            )

        session: Any = self._get_session()
        try:
            breakpoint_row = self._get_breakpoint(
                session, normalized, lock=True
            )
            if breakpoint_row is None:
                return error_response(
                    f"Breakpoint {normalized} not found", "not_found", 404
                )

            existing = session.query(BreakpointChecklistData).filter(
                BreakpointChecklistData.breakpoint_id
                == breakpoint_row.breakpoint_id
            ).first()
            if existing is not None:
                return error_response(
                    f"Checklist for {normalized} already exists",
                    "conflict",
                    409,
                )

            checklist = BreakpointChecklistData()
            checklist.breakpoint_id = breakpoint_row.breakpoint_id
            checklist.version_number = 1
            checklist.is_current = True
            checklist.checklist_status = "in_progress"
            if user_id:
                checklist.created_by_user_id = user_id
                checklist.updated_by_user_id = user_id

            effective_answers = {
                field: (
                    False
                    if field.endswith(("_confirmed", "_completed"))
                    else None
                )
                for field in ANSWER_FIELDS
            }
            effective_answers.update(answers)
            self._apply_main_answer_rules(effective_answers)

            if (
                effective_answers.get("part_number_changed") is False
                and stock_data
            ):
                raise ChecklistValidationError(
                    "stock_data is not allowed when part_number_changed is false"
                )

            part_rows = self._get_part_rows(
                session, breakpoint_row.breakpoint_id, lock=True
            )
            self._apply_stock_data(
                stock_data, part_rows, user_id, effective_answers
            )

            if effective_answers.get("part_number_changed") is False:
                for part_row in part_rows:
                    for stock_field in STOCK_FIELDS:
                        setattr(part_row, stock_field, 0)
                    if user_id:
                        part_row.updated_by_user_id = user_id

            for field, value in effective_answers.items():
                setattr(checklist, field, value)

            session.add(checklist)
            session.flush()
            self._snapshot_current_stocks(
                session,
                checklist.checklist_id,
                part_rows,
                user_id,
            )
            session.flush()
            snapshots = self._get_stock_snapshots(
                session, checklist.checklist_id
            )
            serialized_stocks = self._serialize_stock_snapshots(snapshots)
            session.commit()

            return {
                "success": True,
                "created": True,
                "message": "Checklist version 1 created",
                "breakpoint_number": normalized,
                "checklist": self._serialize_checklist(
                    checklist, breakpoint_row.breakpoint_id
                ),
                "stock_data": serialized_stocks,
            }
        except ChecklistValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error(
                "Checklist creation integrity error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Checklist already exists or violates data integrity",
                "integrity_error",
                409,
            )
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error(
                "Checklist creation database error for %s: %s",
                normalized,
                exc,
            )
            return error_response("Database error", "database_error", 500)
        finally:
            session.close()

    def complete_checklist(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
    ) -> Dict[str, Any]:
        """Complete the active version after explicit confirmation."""
        # pylint: disable=too-many-return-statements,too-many-branches
        normalized = normalize_breakpoint_number(breakpoint_number)
        answers, stock_data = self._validate_payload(payload)
        if (
            answers
            or stock_data
            or payload.get("superseded_reason") is not None
        ):
            raise ChecklistValidationError(
                "Completion does not accept answers, stock_data "
                "or superseded_reason"
            )

        expected_version = None
        if payload.get("expected_version") is not None:
            expected_version = parse_expected_version(
                payload["expected_version"]
            )

        session = self._get_session()
        try:
            breakpoint_row = self._get_breakpoint(
                session, normalized, lock=True
            )
            if breakpoint_row is None:
                return error_response(
                    f"Breakpoint {normalized} not found", "not_found", 404
                )

            checklist = self._get_active_checklist(
                session, breakpoint_row.breakpoint_id, lock=True
            )
            if checklist is None:
                return error_response(
                    f"Checklist for {normalized} not found",
                    "not_found",
                    404,
                )

            if (
                expected_version is not None
                and checklist.version_number != expected_version
            ):
                return error_response(
                    "Checklist version has changed",
                    "version_conflict",
                    409,
                    {
                        "expected_version": expected_version,
                        "actual_version": checklist.version_number,
                    },
                )

            if payload.get("confirm_complete") is not True:
                return error_response(
                    "Checklist completion requires explicit confirmation",
                    "confirmation_required",
                    409,
                    {
                        "warning": (
                            "Completion finishes the active checklist version. "
                            "Further editing requires the modify API."
                        ),
                        "confirm_complete": True,
                        "version_number": checklist.version_number,
                    },
                )

            snapshots = self._get_stock_snapshots(
                session, checklist.checklist_id
            )
            if checklist.checklist_status == "completed":
                return {
                    "success": True,
                    "message": "Checklist is already completed",
                    "breakpoint_number": normalized,
                    "checklist": self._serialize_checklist(
                        checklist, breakpoint_row.breakpoint_id
                    ),
                    "stock_data": self._serialize_stock_snapshots(snapshots),
                }

            errors = self._completion_errors(
                checklist, snapshots=snapshots
            )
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
            if user_id:
                checklist.updated_by_user_id = user_id
            session.commit()

            return {
                "success": True,
                "message": "Checklist completed",
                "breakpoint_number": normalized,
                "checklist": self._serialize_checklist(
                    checklist, breakpoint_row.breakpoint_id
                ),
                "stock_data": self._serialize_stock_snapshots(snapshots),
            }
        except ChecklistValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error(
                "Checklist completion integrity error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Data integrity violation", "integrity_error", 409
            )
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error(
                "Checklist completion database error for %s: %s",
                normalized,
                exc,
            )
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
    "/breakpoints/<string:breakpoint_number>/checklist", methods=["POST"]
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def create_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Create one checklist for a breakpoint; duplicates return HTTP 409."""
    result = get_checklist_api().create_checklist(
        breakpoint_number, get_json_body(), get_current_user_id()
    )
    if result.get("success"):
        result["status_code"] = 201
    return result


@checklist_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/complete", methods=["POST"]
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def complete_checklist_endpoint(breakpoint_number: str) -> Dict[str, Any]:
    """Complete the active version after explicit user confirmation."""
    return get_checklist_api().complete_checklist(
        breakpoint_number,
        get_json_body(required=False),
        get_current_user_id(),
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
        "service": "BP Checklist Upload API",
        "version": "2.0.0",
        "timestamp": datetime.now(MOSCOW_TZ).isoformat(),
        "database_status": database_status,
        "features": {
            "breakpoint_search": True,
            "checklist_create": True,
            "versioned_stock_snapshots": True,
            "confirmed_checklist_completion": True,
        },
    }), 200


@checklist_bp.route("/", methods=["GET"])
def api_documentation() -> Tuple[Any, int]:
    """Return endpoint, filter, and payload documentation."""
    return jsonify({
        "name": "BP Checklist Upload API",
        "version": "2.0.0",
        "endpoints": {
            "GET/POST /api/bp/checklist/breakpoints/search": (
                "Search breakpoints and active checklist versions"
            ),
            "POST /api/bp/checklist/breakpoints/{bp}/checklist": (
                "Create active checklist version 1"
            ),
            "POST /api/bp/checklist/breakpoints/{bp}/checklist/complete": (
                "Complete the active version after explicit confirmation"
            ),
            "GET /api/bp/checklist/filter-options": "ENUM and status filter values",
            "GET /api/bp/checklist/health": "Health check",
        },
        "filters": {
            "breakpoint_number": "BPXXXXXXXX or XXXXXXXX, exact match",
            "breakpoint_status": list(BREAKPOINT_STATUS_ENUM.enums),
            "bom_product_code": list(BOM_PRODUCT_CODE_ENUM.enums),
            "workshop_code": list(WORKSHOP_CODES_ENUM.enums),
            "status": ["in_progress", "completed", "active", "inactive"],
            "date_from": "BreakpointData.created_at, inclusive",
            "date_to": "BreakpointData.created_at, inclusive",
            "limit": f"1..{MAX_PAGE_SIZE}, default {DEFAULT_PAGE_SIZE}",
            "offset": "Non-negative integer, default 0",
        },
        "create_payload": {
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
        "complete_payload": {
            "expected_version": 1,
            "confirm_complete": True,
        },
        "notes": [
            "checklist is accepted as an alias for answers",
            "part_number may replace part_to_breakpoint_id only when unambiguous",
            "each stock_data location replaces the full operational stock set",
            "creation captures all ten stocks for every part, including zeros",
            "completion accepts only expected_version and confirm_complete",
            "completion validates the active version stock snapshot",
            "PATCH and reopen are not provided by this service",
        ],
    }), 200


def create_app() -> Any:
    """Create and configure the Flask application."""
    return create_modify_app(checklist_bp, "BP Checklist Upload API")


app = create_app()

if __name__ == "__main__":
    logger.info("Starting BP Checklist Upload API on %s:%s", FLASK_HOST, FLASK_PORT)
    app.run(host=FLASK_HOST, port=FLASK_PORT, debug=FLASK_DEBUG, threaded=True)


__all__ = ["BPChecklistAPI", "ChecklistValidationError", "create_app"]
