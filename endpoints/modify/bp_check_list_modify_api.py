# pylint: disable=wrong-import-position
"""
Breakpoint Checklist Modify API for Material Flow Table Database.

Provides optimistic, versioned editing of active checklists and explicitly
confirmed completion. Every effective PATCH creates a new active version and
deactivates its predecessor. No-op PATCH requests do not modify any data.

Editors can modify only active in_progress checklists. Administrators can also
correct a completed checklist by creating a new in_progress version with a
mandatory superseded reason. Historical inactive versions are never modified.

Endpoints (base URL: /api/bp/checklist/modify):
    PATCH /breakpoints/<breakpoint_number>/checklist
    POST  /breakpoints/<breakpoint_number>/checklist/complete
    GET   /health
    GET   /

Checklist search and visualization belong to the upload and display APIs.

Version: 1.0.1
Compatibility: Python 3.14.4+, Flask 3.0.3+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-22
Last Modified: 2026-12-22
License: MIT
Status: Development
"""

import os
import sys
import zoneinfo
from datetime import datetime
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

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
    BreakpointChecklistData,
    BreakpointChecklistStockData,
    PartToBreakpoint,
)
from endpoints.auth import (
    ROLES,
    get_current_roles,
    get_current_user_id,
    jwt_required,
    role_required,
)
from endpoints.base_bp_check_list import (
    ANSWER_FIELDS,
    ZERO_STOCK_QUANTITY,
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

API_NAME = "BP Checklist Modify API"
API_VERSION = "1.0.1"
FLASK_HOST = os.getenv("FLASK_HOST", "0.0.0.0")
FLASK_PORT = int(os.getenv("BP_CHECK_LIST_MODIFY_API_PORT", "5013"))
FLASK_DEBUG = os.getenv("FLASK_DEBUG", "false").lower() == "true"
MOSCOW_TZ = zoneinfo.ZoneInfo("Europe/Moscow")

checklist_modify_bp = Blueprint(
    "bp_check_list_modify",
    __name__,
    url_prefix="/api/bp/checklist/modify",
)

QuantityMap = Dict[str, Dict[str, Decimal]]


def require_expected_version(payload: Dict[str, Any]) -> int:
    """Require optimistic concurrency for every modify operation."""
    if payload.get("expected_version") is None:
        raise ChecklistValidationError("expected_version is required")
    return parse_expected_version(payload["expected_version"])


def parse_superseded_reason(payload: Dict[str, Any]) -> Optional[str]:
    """Validate an optional non-empty reason for version replacement."""
    reason = payload.get("superseded_reason")
    if reason is None:
        return None
    if not isinstance(reason, str) or not reason.strip():
        raise ChecklistValidationError(
            "superseded_reason must be a non-empty string or null"
        )
    return reason.strip()


class BPChecklistModifyAPI(BaseBPChecklistAPI):
    """Create replacement checklist versions and complete active versions."""

    def _resolve_stock_replacements(
        self,
        stock_data: Dict[str, Any],
        part_rows: list[PartToBreakpoint],
    ) -> QuantityMap:
        """Resolve each supplied stock as a full per-location replacement."""
        replacements: QuantityMap = {}
        for stock_field, entries in stock_data.items():
            target_rows = []
            for entry in entries:
                target_row = self._resolve_stock_row(
                    entry, part_rows, stock_field
                )
                if target_row in target_rows:
                    raise ChecklistValidationError(
                        f"{stock_field}: duplicate part_to_breakpoint_id"
                    )
                target_rows.append(target_row)

            quantities = {
                row.part_to_breakpoint_id: ZERO_STOCK_QUANTITY
                for row in part_rows
            }
            for entry, part_row in zip(entries, target_rows):
                quantities[part_row.part_to_breakpoint_id] = (
                    entry["quantity"]
                )
            replacements[stock_field] = quantities
        return replacements

    @staticmethod
    def _source_snapshot_quantities(
        snapshots: list[BreakpointChecklistStockData],
    ) -> QuantityMap:
        """Index a source snapshot by stock and part transition ID."""
        quantities: QuantityMap = {
            stock_field: {} for stock_field in STOCK_FIELDS
        }
        for snapshot in snapshots:
            quantities[snapshot.stock_location][
                snapshot.part_to_breakpoint_id
            ] = snapshot.quantity
        return quantities

    @staticmethod
    def _target_snapshot_quantities(
        part_rows: list[PartToBreakpoint],
        source_quantities: QuantityMap,
        replacements: QuantityMap,
        clear_all_stocks: bool,
    ) -> QuantityMap:
        """Build the complete independent snapshot for a replacement version."""
        targets: QuantityMap = {}
        for stock_field in STOCK_FIELDS:
            if clear_all_stocks:
                targets[stock_field] = {
                    row.part_to_breakpoint_id: ZERO_STOCK_QUANTITY
                    for row in part_rows
                }
            elif stock_field in replacements:
                targets[stock_field] = dict(replacements[stock_field])
            else:
                targets[stock_field] = {
                    row.part_to_breakpoint_id: (
                        source_quantities[stock_field].get(
                            row.part_to_breakpoint_id,
                            ZERO_STOCK_QUANTITY,
                        )
                    )
                    for row in part_rows
                }
        return targets

    @staticmethod
    def _stocks_changed(
        part_rows: list[PartToBreakpoint],
        source_quantities: QuantityMap,
        target_quantities: QuantityMap,
        affected_stocks: set[str],
    ) -> bool:
        """Detect snapshot or operational changes before mutating objects."""
        for stock_field in affected_stocks:
            for part_row in part_rows:
                row_id = part_row.part_to_breakpoint_id
                target = target_quantities[stock_field][row_id]
                source = source_quantities[stock_field].get(
                    row_id, ZERO_STOCK_QUANTITY
                )
                operational = (
                    getattr(part_row, stock_field)
                    or ZERO_STOCK_QUANTITY
                )
                if target != source or target != operational:
                    return True
        return False

    @staticmethod
    def _apply_operational_stocks(
        part_rows: list[PartToBreakpoint],
        target_quantities: QuantityMap,
        affected_stocks: set[str],
        user_id: Optional[str],
    ) -> None:
        """Apply only affected stock locations to operational part rows."""
        for stock_field in affected_stocks:
            for part_row in part_rows:
                row_id = part_row.part_to_breakpoint_id
                setattr(
                    part_row,
                    stock_field,
                    target_quantities[stock_field][row_id],
                )
                if user_id:
                    part_row.updated_by_user_id = user_id

    @staticmethod
    def _create_stock_snapshots(
        session: Any,
        checklist_id: str,
        part_rows: list[PartToBreakpoint],
        target_quantities: QuantityMap,
        user_id: Optional[str],
    ) -> None:
        """Create all ten independent snapshots for every part transition."""
        for stock_field in STOCK_FIELDS:
            for part_row in part_rows:
                snapshot = BreakpointChecklistStockData()
                snapshot.checklist_id = checklist_id
                snapshot.part_to_breakpoint_id = (
                    part_row.part_to_breakpoint_id
                )
                snapshot.stock_location = stock_field
                snapshot.quantity = target_quantities[stock_field][
                    part_row.part_to_breakpoint_id
                ]
                if user_id:
                    snapshot.created_by_user_id = user_id
                session.add(snapshot)

    def modify_checklist(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
        is_admin: bool,
    ) -> Dict[str, Any]:
        """Create a replacement active version or return a true no-op."""
        # pylint: disable=too-many-locals,too-many-branches
        # pylint: disable=too-many-statements,too-many-return-statements
        normalized = normalize_breakpoint_number(breakpoint_number)
        expected_version = require_expected_version(payload)
        superseded_reason = parse_superseded_reason(payload)
        answers, stock_data = self._validate_payload(payload)
        if "confirm_complete" in payload:
            raise ChecklistValidationError(
                "confirm_complete is not allowed when modifying a checklist"
            )

        session: Any = self._get_session()
        try:
            breakpoint_row = self._get_breakpoint(
                session, normalized, lock=True
            )
            if breakpoint_row is None:
                return error_response(
                    f"Breakpoint {normalized} not found",
                    "not_found",
                    404,
                )

            source = self._get_active_checklist(
                session,
                breakpoint_row.breakpoint_id,
                lock=True,
            )
            if source is None:
                return error_response(
                    f"Checklist for {normalized} not found",
                    "not_found",
                    404,
                )
            if source.version_number != expected_version:
                return error_response(
                    "Checklist version has changed",
                    "version_conflict",
                    409,
                    {
                        "expected_version": expected_version,
                        "actual_version": source.version_number,
                    },
                )
            if source.checklist_status == "completed":
                if not is_admin:
                    return error_response(
                        "Only an administrator can correct a completed checklist",
                        "checklist_completed",
                        409,
                    )
                if superseded_reason is None:
                    return error_response(
                        "Administrative correction requires superseded_reason",
                        "superseded_reason_required",
                        400,
                    )

            part_rows = self._get_part_rows(
                session,
                breakpoint_row.breakpoint_id,
                lock=True,
            )
            source_snapshots = self._get_stock_snapshots(
                session, source.checklist_id
            )
            source_quantities = self._source_snapshot_quantities(
                source_snapshots
            )
            replacements = self._resolve_stock_replacements(
                stock_data, part_rows
            )

            effective_answers = {
                field: getattr(source, field)
                for field in ANSWER_FIELDS
            }
            effective_answers.update(answers)
            self._apply_main_answer_rules(effective_answers)
            clear_all_stocks = (
                effective_answers.get("part_number_changed") is False
            )
            if clear_all_stocks and stock_data:
                raise ChecklistValidationError(
                    "stock_data is not allowed when part_number_changed is false"
                )

            for stock_field, quantities in replacements.items():
                effective_answers[f"{stock_field}_has_remains"] = any(
                    quantity > 0 for quantity in quantities.values()
                )

            target_quantities = self._target_snapshot_quantities(
                part_rows,
                source_quantities,
                replacements,
                clear_all_stocks,
            )
            affected_stocks: set[str] = set(replacements)
            if clear_all_stocks:
                affected_stocks = set(STOCK_FIELDS)

            answers_changed = any(
                effective_answers[field] != getattr(source, field)
                for field in ANSWER_FIELDS
            )
            stocks_changed = self._stocks_changed(
                part_rows,
                source_quantities,
                target_quantities,
                affected_stocks,
            )
            if not answers_changed and not stocks_changed:
                return {
                    "success": True,
                    "created": False,
                    "no_op": True,
                    "message": "No checklist changes detected",
                    "breakpoint_number": normalized,
                    "checklist": self._serialize_checklist(
                        source, breakpoint_row.breakpoint_id
                    ),
                    "stock_data": self._serialize_stock_snapshots(
                        source_snapshots
                    ),
                }

            self._apply_operational_stocks(
                part_rows,
                target_quantities,
                affected_stocks,
                user_id,
            )

            source.is_current = False
            source.superseded_by_checklist_id = None
            source.superseded_reason = (
                superseded_reason or "Checklist modification"
            )
            if user_id:
                source.updated_by_user_id = user_id
            session.flush()

            target = BreakpointChecklistData()
            target.breakpoint_id = breakpoint_row.breakpoint_id
            target.version_number = source.version_number + 1
            target.is_current = True
            target.checklist_status = "in_progress"
            target.checklist_completed_at = None
            target.checklist_completed_by_user_id = None
            for field, value in effective_answers.items():
                setattr(target, field, value)
            if user_id:
                target.created_by_user_id = user_id
                target.updated_by_user_id = user_id

            session.add(target)
            session.flush()
            source.superseded_by_checklist_id = target.checklist_id

            self._create_stock_snapshots(
                session,
                target.checklist_id,
                part_rows,
                target_quantities,
                user_id,
            )
            session.flush()
            target_snapshots = self._get_stock_snapshots(
                session, target.checklist_id
            )
            serialized_stocks = self._serialize_stock_snapshots(
                target_snapshots
            )
            session.commit()

            return {
                "success": True,
                "created": True,
                "no_op": False,
                "message": (
                    f"Checklist version {target.version_number} created"
                ),
                "breakpoint_number": normalized,
                "checklist": self._serialize_checklist(
                    target, breakpoint_row.breakpoint_id
                ),
                "stock_data": serialized_stocks,
            }
        except ChecklistValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error(
                "Checklist modification integrity error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Checklist version conflict or data integrity violation",
                "integrity_error",
                409,
            )
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error(
                "Checklist modification database error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Database error", "database_error", 500
            )
        finally:
            session.close()

    def complete_checklist(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
    ) -> Dict[str, Any]:
        """Complete the active in_progress version without replacing it."""
        # pylint: disable=too-many-return-statements
        normalized = normalize_breakpoint_number(breakpoint_number)
        expected_version = require_expected_version(payload)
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

        session: Any = self._get_session()
        try:
            breakpoint_row = self._get_breakpoint(
                session, normalized, lock=True
            )
            if breakpoint_row is None:
                return error_response(
                    f"Breakpoint {normalized} not found",
                    "not_found",
                    404,
                )

            checklist = self._get_active_checklist(
                session,
                breakpoint_row.breakpoint_id,
                lock=True,
            )
            if checklist is None:
                return error_response(
                    f"Checklist for {normalized} not found",
                    "not_found",
                    404,
                )
            if checklist.version_number != expected_version:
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
                            "Only an administrator can subsequently create "
                            "a corrective version."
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
                    "stock_data": self._serialize_stock_snapshots(
                        snapshots
                    ),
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
            return error_response(
                "Database error", "database_error", 500
            )
        finally:
            session.close()


def get_checklist_modify_api() -> BPChecklistModifyAPI:
    """Create a service using the process-wide database engine."""
    return BPChecklistModifyAPI(get_engine())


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
            logger.error("Checklist modify database error: %s", exc)
            return jsonify({
                "success": False,
                "status": "database_error",
                "error": "Database error",
            }), 500
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error(
                "Unexpected checklist modify error: %s",
                exc,
                exc_info=True,
            )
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


@checklist_modify_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist",
    methods=["PATCH"],
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def modify_checklist_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Create a replacement active version or report a no-op."""
    result = get_checklist_modify_api().modify_checklist(
        breakpoint_number,
        get_json_body(),
        get_current_user_id(),
        ROLES["ADMIN"] in get_current_roles(),
    )
    if result.get("success") and not result.get("no_op"):
        result["status_code"] = 201
    return result


@checklist_modify_bp.route(
    "/breakpoints/<string:breakpoint_number>/checklist/complete",
    methods=["POST"],
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def complete_checklist_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Complete the active version after explicit confirmation."""
    return get_checklist_modify_api().complete_checklist(
        breakpoint_number,
        get_json_body(required=False),
        get_current_user_id(),
    )


@checklist_modify_bp.route("/health", methods=["GET"])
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
            "versioned_checklist_modification": True,
            "no_op_detection": True,
            "optimistic_concurrency": True,
            "admin_completed_correction": True,
            "confirmed_checklist_completion": True,
        },
    }), 200


@checklist_modify_bp.route("/", methods=["GET"])
def api_documentation() -> Tuple[Any, int]:
    """Return modification and completion contract documentation."""
    return jsonify({
        "name": API_NAME,
        "version": API_VERSION,
        "endpoints": {
            "PATCH /api/bp/checklist/modify/breakpoints/{bp}/checklist": (
                "Create a replacement active version or return a no-op"
            ),
            "POST /api/bp/checklist/modify/breakpoints/{bp}/checklist/"
            "complete": "Complete the active in_progress version",
            "GET /api/bp/checklist/modify/health": "Health check",
        },
        "modify_payload": {
            "expected_version": 1,
            "answers": {
                "station_changed": False,
                "station_delivery_comment": "Updated",
            },
            "stock_data": {
                "stock_1002": [{
                    "part_to_breakpoint_id": "PTB_<uuid>",
                    "quantity": 15,
                }],
            },
            "superseded_reason": "Correction after production review",
        },
        "complete_payload": {
            "expected_version": 2,
            "confirm_complete": True,
        },
        "notes": [
            "expected_version is required for PATCH and complete",
            "Every effective PATCH creates a new active version",
            "A no-op PATCH does not modify data or audit fields",
            "Inactive versions cannot be modified",
            "Editors cannot correct completed checklists",
            "Administrative correction requires superseded_reason",
            "Administrative correction creates an in_progress version",
            "Completion does not create a new version",
            "Checklist search and display belong to other services",
            "Reopen is not supported",
        ],
    }), 200


def create_app() -> Any:
    """Create and configure the Flask application."""
    return create_modify_app(checklist_modify_bp, API_NAME)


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
    "BPChecklistModifyAPI",
    "ChecklistValidationError",
    "create_app",
    "parse_superseded_reason",
    "require_expected_version",
]
