# pylint: disable=too-many-lines
# pylint: disable=wrong-import-position
"""
Breakpoint Notification Upload API for Material Flow Table Database.

Provides breakpoint search, creation of the first active notification version
and explicitly confirmed completion from frontend JSON. No Excel upload or
Airflow DAG is used. Creation captures an immutable breakpoint and part
snapshot. Editing historical versions and viewing them are delegated to the
dedicated modify and display APIs.

Endpoints (base URL: /api/bp/notification):
    GET/POST /breakpoints/search
    POST     /breakpoints/<breakpoint_number>/notification
    POST     /breakpoints/<breakpoint_number>/notification/complete
    GET      /filter-options
    GET      /health
    GET      /

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-25
Last Modified: 2026-12-26
License: MIT
Status: Development
"""

from datetime import datetime
from functools import wraps
import os
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Tuple

import zoneinfo
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from flask import Blueprint, jsonify, request

try:
    PROJECT_ROOT = Path(__file__).resolve().parents[2]
except NameError:
    PROJECT_ROOT = Path("/opt/airflow")

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import get_logger
from config.columns_config import DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE
from dags.common.connector import check_connection
from database.database import (
    BOM_PRODUCT_CODE_ENUM,
    BREAKPOINT_STATUS_ENUM,
    MODEL_NAMES_ENUM,
    WORKSHOP_CODES_ENUM,
    WORKSHOP_NAMES_ENUM,
    NotificationData,
)
from database.views import BreakpointMonitoringView
from endpoints.base_bp_notification import (
    BaseBPNotificationAPI,
    NotificationValidationError,
    error_response,
    normalize_breakpoint_number,
    parse_expected_version,
)
from endpoints.display.bp_monitoring_api import (
    BreakpointMonitoringService,
    format_unproduced_batches,
)
from endpoints.auth import (
    ROLES,
    get_current_user_id,
    jwt_required,
    role_required,
)
from endpoints.base_modify_api import (
    create_modify_app,
    get_engine,
    limiter,
    rate_limit,
)


logger = get_logger(__name__)
MOSCOW_TZ = zoneinfo.ZoneInfo("Europe/Moscow")

FLASK_HOST = os.getenv("FLASK_HOST", "0.0.0.0")
FLASK_PORT = int(os.getenv("BP_NOTIFICATION_UPLOAD_API_PORT", "5015"))
FLASK_DEBUG = os.getenv("FLASK_DEBUG", "false").lower() == "true"

notification_bp = Blueprint(
    "bp_notification_upload",
    __name__,
    url_prefix="/api/bp/notification",
)


class BPNotificationUploadAPI(BaseBPNotificationAPI):
    """Create and complete the first active notification version."""

    @staticmethod
    def _merge_unproduced_batches(
        sequence_violations: List[Dict[str, Any]],
        breakpoint_id: str,
    ) -> Dict[str, set]:
        """Merge unproduced batch dates for one breakpoint."""
        merged: Dict[str, set] = {}
        for warning in sequence_violations:
            if warning["breakpoint_id"] != breakpoint_id:
                continue
            for violation in warning["violations"]:
                for batch in violation.get("unproduced_batches", []):
                    dates = merged.setdefault(batch["batch"], set())
                    dates.update(
                        batch["production_dates_after_violation"]
                    )
        return merged

    @staticmethod
    def _unproduced_note(
        session: Any,
        breakpoint_id: str,
        warnings: List[str],
    ) -> Optional[str]:
        """Aggregate unproduced batches from all current monitoring plan days."""
        plan_days = session.query(BreakpointMonitoringView).all()
        monitoring = BreakpointMonitoringService(session)
        sequence_violations = monitoring.sequence_violations(plan_days)

        merged = BPNotificationUploadAPI._merge_unproduced_batches(
            sequence_violations,
            breakpoint_id,
        )

        if not merged:
            warnings.append(
                "No unproduced batches were found for this breakpoint"
            )
            return None

        batches = [
            {
                "batch": batch,
                "production_dates_after_violation": sorted(dates),
            }
            for batch, dates in sorted(merged.items())
        ]
        return format_unproduced_batches(batches)

    def create_notification(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
    ) -> Dict[str, Any]:
        """Create active version 1 and apply optional manual frontend fields."""
        normalized = normalize_breakpoint_number(breakpoint_number)
        unexpected = [
            field
            for field in (
                "expected_version",
                "confirm_complete",
                "superseded_reason",
            )
            if field in payload
        ]
        if unexpected:
            raise NotificationValidationError(
                "Creation does not accept control fields: "
                + ", ".join(unexpected)
            )

        session: Any = self._get_session()
        try:
            breakpoint_row = self._get_breakpoint(
                session,
                normalized,
                lock=True,
            )
            existing = session.query(NotificationData).where(
                NotificationData.breakpoint_id
                == breakpoint_row.breakpoint_id
            ).first()
            if existing is not None:
                return error_response(
                    f"Notification for {normalized} already exists",
                    "conflict",
                    409,
                )

            warnings: List[str] = []
            unproduced_note = self._unproduced_note(
                session,
                breakpoint_row.breakpoint_id,
                warnings,
            )
            notification = self._build_notification_snapshot(
                breakpoint_row,
                unproduced_note,
                warnings,
                user_id,
            )
            changes = self._manual_changes(notification, payload)
            self._apply_manual_changes(notification, changes)

            session.add(notification)
            session.flush()
            result = self._serialize_notification(notification)
            session.commit()

            return {
                "success": True,
                "created": True,
                "message": "Notification version 1 created",
                "breakpoint_number": normalized,
                "notification": result,
                "warnings": warnings,
            }

        except NotificationValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error(
                "Notification creation integrity error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Notification already exists or violates data integrity",
                "integrity_error",
                409,
            )
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error(
                "Notification creation database error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Database error",
                "database_error",
                500,
            )
        finally:
            session.close()

    def complete_notification(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
    ) -> Dict[str, Any]:
        """Complete the active version after explicit confirmation."""
        # pylint: disable=too-many-return-statements
        normalized = normalize_breakpoint_number(breakpoint_number)
        allowed_fields = {"expected_version", "confirm_complete"}
        unexpected = sorted(set(payload) - allowed_fields)
        if unexpected:
            raise NotificationValidationError(
                "Completion accepts only expected_version and "
                "confirm_complete; unexpected fields: "
                + ", ".join(unexpected)
            )

        expected_version = parse_expected_version(
            payload.get("expected_version")
        )

        session: Any = self._get_session()
        try:
            breakpoint_row = self._get_breakpoint(
                session,
                normalized,
                lock=True,
            )
            notification = self._get_notification_version(
                session,
                breakpoint_row.breakpoint_id,
                lock=True,
            )

            if notification.version_number != expected_version:
                return error_response(
                    "Notification version has changed",
                    "version_conflict",
                    409,
                    {
                        "expected_version": expected_version,
                        "actual_version": notification.version_number,
                    },
                )

            if payload.get("confirm_complete") is not True:
                return error_response(
                    "Notification completion requires explicit confirmation",
                    "confirmation_required",
                    409,
                    {
                        "warning": (
                            "Completion finishes the active notification "
                            "version. Further editing requires the modify API."
                        ),
                        "confirm_complete": True,
                        "version_number": notification.version_number,
                    },
                )

            if notification.notification_status == "completed":
                return {
                    "success": True,
                    "message": "Notification is already completed",
                    "breakpoint_number": normalized,
                    "notification": self._serialize_notification(
                        notification
                    ),
                }

            errors = self._completion_errors(notification)
            if errors:
                return error_response(
                    "Notification cannot be completed",
                    "completion_validation_error",
                    400,
                    errors,
                )

            notification.notification_status = "completed"
            notification.notification_completed_at = datetime.now(MOSCOW_TZ)
            notification.notification_completed_by_user_id = user_id
            if user_id:
                notification.updated_by_user_id = user_id

            result = self._serialize_notification(notification)
            session.commit()

            return {
                "success": True,
                "message": "Notification completed",
                "breakpoint_number": normalized,
                "notification": result,
            }

        except NotificationValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error(
                "Notification completion integrity error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Data integrity violation",
                "integrity_error",
                409,
            )
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error(
                "Notification completion database error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Database error",
                "database_error",
                500,
            )
        finally:
            session.close()


def get_notification_api() -> BPNotificationUploadAPI:
    """Create a service using the process-wide database engine."""
    return BPNotificationUploadAPI(get_engine())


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
            logger.error(
                "Unhandled notification API database error: %s",
                exc,
            )
            return jsonify({
                "success": False,
                "status": "database_error",
                "error": "Database error",
            }), 500
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error(
                "Unexpected notification API error: %s",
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
            raise NotificationValidationError(
                "JSON object body is required"
            )
        return {}
    if not isinstance(payload, dict):
        raise NotificationValidationError("JSON body must be an object")
    return payload


@notification_bp.route("/breakpoints/search", methods=["GET", "POST"])
@rate_limit()
@jwt_required
@handle_api_response
def search_breakpoints_endpoint() -> Dict[str, Any]:
    """Search breakpoints using supported filters and pagination."""
    filters = (
        get_json_body(required=False)
        if request.method == "POST"
        else request.args.to_dict()
    )
    return get_notification_api().search_breakpoints(filters)


@notification_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification",
    methods=["POST"],
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def create_notification_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Create notification version 1; duplicates return HTTP 409."""
    result = get_notification_api().create_notification(
        breakpoint_number,
        get_json_body(),
        get_current_user_id(),
    )
    if result.get("success"):
        result["status_code"] = 201
    return result


@notification_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/complete",
    methods=["POST"],
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def complete_notification_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Complete the active version after explicit user confirmation."""
    return get_notification_api().complete_notification(
        breakpoint_number,
        get_json_body(required=False),
        get_current_user_id(),
    )


@notification_bp.route("/filter-options", methods=["GET"])
@jwt_required
@handle_api_response
def filter_options_endpoint() -> Dict[str, Any]:
    """Return ENUM values for frontend filter controls."""
    return get_notification_api().get_filter_options()


@notification_bp.route("/health", methods=["GET"])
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
        "service": "BP Notification Upload API",
        "version": "1.0.0",
        "timestamp": datetime.now(MOSCOW_TZ).isoformat(),
        "database_status": database_status,
        "features": {
            "breakpoint_search": True,
            "notification_create": True,
            "immutable_part_snapshots": True,
            "confirmed_notification_completion": True,
            "airflow_dag_used": False,
        },
    }), 200


@notification_bp.route("/", methods=["GET"])
def api_documentation() -> Tuple[Any, int]:
    """Return endpoint, filter and payload documentation."""
    return jsonify({
        "name": "BP Notification Upload API",
        "version": "1.0.0",
        "endpoints": {
            "GET/POST /api/bp/notification/breakpoints/search": (
                "Search breakpoints and active notification versions"
            ),
            "POST /api/bp/notification/breakpoints/{bp}/notification": (
                "Create active notification version 1"
            ),
            (
                "POST /api/bp/notification/breakpoints/"
                "{bp}/notification/complete"
            ): "Complete the active version after explicit confirmation",
            "GET /api/bp/notification/filter-options": (
                "ENUM and status filter values"
            ),
            "GET /api/bp/notification/health": "Health check",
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
            "status": [
                "in_progress",
                "completed",
                "active",
                "inactive",
            ],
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
        "create_payload": {
            "batch_fact": "Optional fact batches",
            "breakpoint_date_fact": "Optional fact date",
            "body_number_plan": "Optional planned body number",
            "batch_feedback": "Optional feedback batches",
            "breakpoint_date_feedback": "Optional feedback date",
            "body_number_feedback": "Optional feedback body number",
        },
        "complete_payload": {
            "expected_version": 1,
            "confirm_complete": True,
        },
        "notes": [
            "No Excel upload or Airflow DAG is used",
            "Creation stores a complete immutable breakpoint/part snapshot",
            "Completion requires expected_version and confirm_complete=true",
            "Completion requires the source G-BOM Excel document",
            "Documents are attached through the dedicated modify API",
            "PATCH, document upload and historical versions are not provided "
            "by this service",
        ],
    }), 200


def create_app() -> Any:
    """Create and configure the Flask application."""
    return create_modify_app(
        notification_bp,
        "BP Notification Upload API",
    )


app = create_app()


if __name__ == "__main__":
    logger.info(
        "Starting BP Notification Upload API on %s:%s",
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
    "BPNotificationUploadAPI",
    "NotificationValidationError",
    "create_app",
]
