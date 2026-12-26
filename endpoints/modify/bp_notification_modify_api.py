# pylint: disable=too-many-lines
# pylint: disable=wrong-import-position
"""
Breakpoint Notification Modify API for Material Flow Table Database.

Provides optimistic, versioned editing of active notifications. Every effective
PATCH creates a new active version with a complete independent snapshot and
deactivates its predecessor. No-op PATCH requests do not modify any data.

Editors can modify only active in_progress notifications. Administrators can
also correct a completed notification by creating a new in_progress version
with a mandatory superseded reason. Historical inactive versions are read-only.

Documents are attached to the active version without creating a business
version. Source documents must be Excel files; approved and feedback documents
must be PDF files. Every document requires a clean ClamAV scan.

Endpoints (base URL: /api/bp/notification/modify):
    PATCH /breakpoints/<breakpoint_number>/notification
    POST  /breakpoints/<breakpoint_number>/notification/complete
    POST  /breakpoints/<breakpoint_number>/notification/documents/<field>
    GET   /health
    GET   /

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 3.0.3+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-26
Last Modified: 2026-12-26
License: MIT
Status: Development
"""
from datetime import datetime
from functools import wraps
from io import BytesIO
import os
from pathlib import Path
import sys
from typing import Any, Dict, Optional, Tuple
import zoneinfo

import openpyxl
import xlrd

from flask import Blueprint, jsonify, request
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

# The relative path to the root project directory
try:
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
except NameError:
    PROJECT_ROOT = Path("/opt/airflow")

# Add project root to path if needed
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import get_logger
from config.clamav_service import clamav_scanner
from config.columns_config import (
    BP_NOTIFICATION_DOCUMENT_EXTENSIONS,
    BP_NOTIFICATION_MAX_DOCUMENT_SIZE,
)
from dags.common.connector import check_connection
from endpoints.auth import (
    ROLES,
    get_current_roles,
    get_current_user_id,
    jwt_required,
    role_required,
)
from endpoints.base_bp_notification import (
    BaseBPNotificationAPI,
    NotificationValidationError,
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
MOSCOW_TZ = zoneinfo.ZoneInfo("Europe/Moscow")

API_NAME = "BP Notification Modify API"
API_VERSION = "1.0.0"
FLASK_HOST = os.getenv("FLASK_HOST", "0.0.0.0")
FLASK_PORT = int(os.getenv("BP_NOTIFICATION_MODIFY_API_PORT", "5016"))
FLASK_DEBUG = os.getenv("FLASK_DEBUG", "false").lower() == "true"

notification_modify_bp = Blueprint(
    "bp_notification_modify",
    __name__,
    url_prefix="/api/bp/notification/modify",
)

def require_expected_version(payload: Dict[str, Any]) -> int:
    """Require optimistic concurrency for every modify operation."""
    if payload.get("expected_version") is None:
        raise NotificationValidationError("expected_version is required")
    return parse_expected_version(payload["expected_version"])


def parse_superseded_reason(payload: Dict[str, Any]) -> Optional[str]:
    """Validate an optional non-empty reason for version replacement."""
    reason = payload.get("superseded_reason")
    if reason is None:
        return None
    if not isinstance(reason, str) or not reason.strip():
        raise NotificationValidationError(
            "superseded_reason must be a non-empty string or null"
        )
    return reason.strip()


class BPNotificationModifyAPI(BaseBPNotificationAPI):
    """Create replacement notification versions and manage their documents."""

    @staticmethod
    def _scan_document(filename: str, content: bytes) -> None:
        """Require a successful clean ClamAV scan for every document."""
        if not clamav_scanner.is_available():
            raise NotificationValidationError(
                "Antivirus service is unavailable; document upload rejected",
                status="antivirus_unavailable",
                status_code=503,
            )

        is_clean, scan_result = clamav_scanner.scan_stream(
            content,
            filename,
        )
        if not is_clean:
            logger.error("Virus detected in notification document: %s", scan_result)
            raise NotificationValidationError(
                "File rejected: virus detected",
                status="virus_detected",
                status_code=400,
            )

    @staticmethod
    def _validate_excel_document(content: bytes) -> None:
        """Verify that the source document is a readable Excel workbook."""
        try:
            if content.startswith(b"PK\x03\x04"):
                workbook = openpyxl.load_workbook(
                    BytesIO(content),
                    read_only=True,
                    data_only=True,
                )
                workbook.close()
                return
            if content.startswith(b"\xD0\xCF\x11\xE0"):
                workbook = xlrd.open_workbook(
                    file_contents=content,
                    on_demand=True,
                )
                workbook.release_resources()
                return
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Invalid notification Excel document: %s", exc)
            raise NotificationValidationError(
                "Invalid or corrupted Excel document"
            ) from exc

        raise NotificationValidationError(
            "source_file must contain a valid XLSX or XLS document"
        )

    @classmethod
    def _validate_document(
        cls,
        document_field: str,
        filename: str,
        content: bytes,
    ) -> None:
        """Validate field, extension, size, content and antivirus result."""
        allowed_extensions = BP_NOTIFICATION_DOCUMENT_EXTENSIONS.get(
            document_field
        )
        if allowed_extensions is None:
            raise NotificationValidationError(
                f"Unsupported document field: {document_field}"
            )
        if not filename:
            raise NotificationValidationError("Document filename is required")
        if not content:
            raise NotificationValidationError("Document must not be empty")
        if len(content) > BP_NOTIFICATION_MAX_DOCUMENT_SIZE:
            raise NotificationValidationError(
                "Document exceeds the maximum size of 5 MB",
                status="file_too_large",
                status_code=413,
            )

        extension = Path(filename).suffix.lower()
        if extension not in allowed_extensions:
            allowed_text = ", ".join(sorted(allowed_extensions))
            raise NotificationValidationError(
                f"{document_field} allows only: {allowed_text}"
            )

        cls._scan_document(filename, content)

        if document_field == "source_file":
            cls._validate_excel_document(content)
        elif not content.startswith(b"%PDF-"):
            raise NotificationValidationError(
                f"{document_field} must contain a valid PDF document"
            )

    def modify_notification(
        self,
        breakpoint_number: str,
        payload: Dict[str, Any],
        user_id: Optional[str],
        is_admin: bool,
    ) -> Dict[str, Any]:
        """Create a replacement active version or return a true no-op."""
        # pylint: disable=too-many-return-statements
        normalized = normalize_breakpoint_number(breakpoint_number)
        expected_version = require_expected_version(payload)
        superseded_reason = parse_superseded_reason(payload)

        session: Any = self._get_session()
        try:
            breakpoint_row = self._get_breakpoint(
                session,
                normalized,
                lock=True,
            )
            source = self._get_notification_version(
                session,
                breakpoint_row.breakpoint_id,
                lock=True,
            )

            if source.version_number != expected_version:
                return error_response(
                    "Notification version has changed",
                    "version_conflict",
                    409,
                    {
                        "expected_version": expected_version,
                        "actual_version": source.version_number,
                    },
                )

            if source.notification_status == "completed":
                if not is_admin:
                    return error_response(
                        "Only an administrator can correct a completed "
                        "notification",
                        "notification_completed",
                        409,
                    )
                if superseded_reason is None:
                    return error_response(
                        "Administrative correction requires superseded_reason",
                        "superseded_reason_required",
                        400,
                    )

            changes = self._manual_changes(source, {
                field: value
                for field, value in payload.items()
                if field not in ("expected_version", "superseded_reason")
            })
            if not changes:
                return {
                    "success": True,
                    "created": False,
                    "no_op": True,
                    "message": "No notification changes detected",
                    "breakpoint_number": normalized,
                    "notification": self._serialize_notification(source),
                }

            source.is_current = False
            source.superseded_by_notification_id = None
            source.superseded_reason = (
                superseded_reason or "Notification modification"
            )
            if user_id:
                source.updated_by_user_id = user_id

            # Flush before inserting the new current version to satisfy the
            # partial unique index allowing one current version per breakpoint.
            session.flush()

            target = self._copy_notification_version(
                source,
                user_id,
                superseded_reason,
            )
            self._apply_manual_changes(target, changes)
            session.add(target)
            session.flush()
            source.superseded_by_notification_id = target.notification_id

            result = self._serialize_notification(target)
            session.commit()

            return {
                "success": True,
                "created": True,
                "no_op": False,
                "message": (
                    f"Notification version {target.version_number} created"
                ),
                "breakpoint_number": normalized,
                "notification": result,
            }

        except NotificationValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error(
                "Notification modification integrity error for %s: %s",
                normalized,
                exc,
            )
            return error_response(
                "Notification version conflict or data integrity violation",
                "integrity_error",
                409,
            )
        except SQLAlchemyError as exc:
            session.rollback()
            logger.error(
                "Notification modification database error for %s: %s",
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
        """Complete the active in_progress version without replacing it."""
        # pylint: disable=too-many-return-statements
        normalized = normalize_breakpoint_number(breakpoint_number)
        expected_version = require_expected_version(payload)
        allowed_fields = {"expected_version", "confirm_complete"}
        unexpected = sorted(set(payload) - allowed_fields)
        if unexpected:
            raise NotificationValidationError(
                "Completion accepts only expected_version and "
                "confirm_complete; unexpected fields: "
                + ", ".join(unexpected)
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
                            "version. Only an administrator can subsequently "
                            "create a corrective version."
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

    def upload_document(
        self,
        breakpoint_number: str,
        document_field: str,
        expected_version: Any,
        filename: str,
        content: bytes,
        user_id: Optional[str],
    ) -> Dict[str, Any]:
        """Attach or replace a document without creating a business version."""
        # pylint: disable=too-many-return-statements
        normalized = normalize_breakpoint_number(breakpoint_number)
        expected = require_expected_version({
            "expected_version": expected_version,
        })
        self._validate_document(document_field, filename, content)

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

            if notification.version_number != expected:
                return error_response(
                    "Notification version has changed",
                    "version_conflict",
                    409,
                    {
                        "expected_version": expected,
                        "actual_version": notification.version_number,
                    },
                )

            replaced = getattr(notification, document_field) is not None
            setattr(notification, document_field, content)
            if user_id:
                notification.updated_by_user_id = user_id

            result = self._serialize_notification(notification)
            session.commit()

            return {
                "success": True,
                "message": "Document uploaded",
                "breakpoint_number": normalized,
                "document_field": document_field,
                "filename": filename,
                "size": len(content),
                "replaced": replaced,
                "version_number": notification.version_number,
                "notification": result,
            }

        except NotificationValidationError:
            session.rollback()
            raise
        except IntegrityError as exc:
            session.rollback()
            logger.error(
                "Document upload integrity error for %s: %s",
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
                "Document upload database error for %s: %s",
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


def get_notification_modify_api() -> BPNotificationModifyAPI:
    """Create a service using the process-wide database engine."""
    return BPNotificationModifyAPI(get_engine())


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
            logger.error("Notification modify database error: %s", exc)
            return jsonify({
                "success": False,
                "status": "database_error",
                "error": "Database error",
            }), 500
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error(
                "Unexpected notification modify error: %s",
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


@notification_modify_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification",
    methods=["PATCH"],
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def modify_notification_endpoint(
    breakpoint_number: str,
) -> Dict[str, Any]:
    """Create a replacement active version or report a no-op."""
    result = get_notification_modify_api().modify_notification(
        breakpoint_number,
        get_json_body(),
        get_current_user_id(),
        ROLES["ADMIN"] in get_current_roles(),
    )
    if result.get("success") and not result.get("no_op"):
        result["status_code"] = 201
    return result


@notification_modify_bp.route(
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
    """Complete the active version after explicit confirmation."""
    return get_notification_modify_api().complete_notification(
        breakpoint_number,
        get_json_body(required=False),
        get_current_user_id(),
    )


@notification_modify_bp.route(
    "/breakpoints/<string:breakpoint_number>/notification/"
    "documents/<string:document_field>",
    methods=["POST"],
)
@rate_limit()
@jwt_required
@role_required([ROLES["ADMIN"], ROLES["EDITOR"]])
@handle_api_response
def upload_document_endpoint(
    breakpoint_number: str,
    document_field: str,
) -> Dict[str, Any]:
    """Attach or replace one document without creating a new version."""
    document = request.files.get("file")
    if document is None or not document.filename:
        raise NotificationValidationError(
            "Multipart file field 'file' is required"
        )

    return get_notification_modify_api().upload_document(
        breakpoint_number,
        document_field,
        request.form.get("expected_version"),
        document.filename,
        document.read(),
        get_current_user_id(),
    )


@notification_modify_bp.route("/health", methods=["GET"])
@limiter.exempt
def health_check() -> Tuple[Any, int]:
    """Return service, database and antivirus health without authentication."""
    database_status = (
        "connected" if check_connection(get_engine()) else "disconnected"
    )
    antivirus_available = clamav_scanner.is_available()
    healthy = database_status == "connected" and antivirus_available
    return jsonify({
        "status": "healthy" if healthy else "degraded",
        "service": API_NAME,
        "version": API_VERSION,
        "timestamp": datetime.now(MOSCOW_TZ).isoformat(),
        "database_status": database_status,
        "antivirus_available": antivirus_available,
        "features": {
            "versioned_notification_modification": True,
            "no_op_detection": True,
            "optimistic_concurrency": True,
            "admin_completed_correction": True,
            "confirmed_notification_completion": True,
            "document_upload_without_business_version": True,
            "mandatory_antivirus_scan": True,
        },
    }), 200


@notification_modify_bp.route("/", methods=["GET"])
def api_documentation() -> Tuple[Any, int]:
    """Return modification, completion and document upload contracts."""
    return jsonify({
        "name": API_NAME,
        "version": API_VERSION,
        "endpoints": {
            "PATCH /api/bp/notification/modify/breakpoints/"
            "{bp}/notification": (
                "Create a replacement active version or return a no-op"
            ),
            "POST /api/bp/notification/modify/breakpoints/"
            "{bp}/notification/complete": (
                "Complete the active in_progress version"
            ),
            "POST /api/bp/notification/modify/breakpoints/"
            "{bp}/notification/documents/{field}": (
                "Attach or replace source_file, approved_file or feedback_file"
            ),
            "GET /api/bp/notification/modify/health": "Health check",
        },
        "modify_payload": {
            "expected_version": 1,
            "batch_fact": "RAM2466",
            "breakpoint_date_fact": "2026-11-10T00:00:00",
            "body_number_plan": "Body 100",
            "batch_feedback": None,
            "breakpoint_date_feedback": None,
            "body_number_feedback": None,
            "superseded_reason": "Correction after production review",
        },
        "complete_payload": {
            "expected_version": 2,
            "confirm_complete": True,
        },
        "document_upload": {
            "content_type": "multipart/form-data",
            "file": "Binary document in form field 'file'",
            "expected_version": "Current notification version in form data",
            "fields": {
                "source_file": ["xlsx", "xls"],
                "approved_file": ["pdf"],
                "feedback_file": ["pdf"],
            },
            "maximum_size": "5 MB",
            "antivirus_required": True,
        },
        "notes": [
            "expected_version is required for PATCH, complete and documents",
            "Every effective PATCH creates a new active version",
            "A no-op PATCH does not modify data or audit fields",
            "Inactive versions cannot be modified",
            "Editors cannot correct completed notifications",
            "Administrative correction requires superseded_reason",
            "Administrative correction creates an in_progress version",
            "Completion does not create a new version",
            "Documents do not create business versions",
            "Documents may be attached to completed active versions",
            "Antivirus unavailability rejects document upload with HTTP 503",
            "Omitted manual fields remain unchanged; null clears a field",
        ],
    }), 200


def create_app() -> Any:
    """Create and configure the Flask application."""
    return create_modify_app(notification_modify_bp, API_NAME)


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
    "BPNotificationModifyAPI",
    "NotificationValidationError",
    "create_app",
    "parse_superseded_reason",
    "require_expected_version",
]
