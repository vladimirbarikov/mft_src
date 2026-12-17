# pylint: disable=wrong-import-position
"""
BP Upload API module for secure Breakpoint Excel file uploads with streaming (no disk save).

This module provides a Flask-based REST API for uploading Breakpoint Excel
files. All upload processing logic (validation, virus scanning via ClamAV,
Airflow DAG triggering, metadata storage) is implemented once in the
BaseUploadAPI base class (endpoints/base_upload_api.py) — this module only
configures the service via the BPUploadAPI class attributes and wires the
Flask endpoints.

Endpoints:
    GET /api/bp/upload/health - Health check for monitoring
    POST /api/bp/upload/upload-bp-excel - Main file upload endpoint (admin, editor only)
    GET /api/bp/upload/file/<file_id> - Get file metadata by ID (authenticated users)
    GET /api/bp/upload/file/<file_id>/status - Check DAG progress and get
        applied / loaded-not-applied / failed breakpoint reports

Environment Variables:
    FLASK_SECRET_KEY: Secret key for Flask sessions (required)
    FLASK_HOST: Host to bind the server (default: 0.0.0.0)
    BP_UPLOAD_API_PORT: Port to bind the server (default: 5005)
    FLASK_DEBUG: Debug mode (default: false)
    BP_DAG_ID: DAG ID to trigger after upload (default: bp_etl_pipeline)
    FIXED_SHEET_NAME: Required sheet name (default: breakpoint)
    RATE_LIMIT: Rate limit string (default: 10 per minute)
    RATE_LIMIT_STORAGE_URL: Rate limit storage (default: memory://)
    (plus all shared variables of base_upload_api.py)

Usage Example:
    ```python
    from endpoints.upload.bp_upload_api import create_app

    app = create_app()
    app.run(host='0.0.0.0', port=5005)

    # Upload via curl:
    # curl -X POST -F file=@bp_data.xlsx http://localhost:5005/api/bp/upload/upload-bp-excel

Version: 2.1.0
Compatibility: Python 3.14.4+, Flask 6.0.2+
Maintainer: PLD Engineering Center
Created: 2026-11-26
Last Modified: 2026-12-17
License: MIT
Status: Production Ready
"""
# Standard library imports
import json
import sys
import os
from functools import wraps
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

# Third-party imports
from flask import Blueprint, Flask, jsonify
from flask_cors import CORS
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
from dotenv import load_dotenv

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
from endpoints.auth import jwt_required, role_required, ROLES
from endpoints.upload.base_upload_api import BaseUploadAPI

# Logger setup
logger = get_logger(__name__)

# ========== CONFIGURATION ==========
FLASK_SECRET_KEY = os.getenv('FLASK_SECRET_KEY')
if not FLASK_SECRET_KEY:
    raise RuntimeError("FLASK_SECRET_KEY must be set in .env file")

FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
FLASK_PORT = int(os.getenv('BP_UPLOAD_API_PORT', '5005'))
FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'

# Rate limiting settings
RATE_LIMIT = os.getenv('RATE_LIMIT', '10 per minute')
RATE_LIMIT_STORAGE_URL = os.getenv('RATE_LIMIT_STORAGE_URL', 'memory://')


# ========== API CLASS ==========
class BPUploadAPI(BaseUploadAPI):
    """
    Upload API for Breakpoint Excel files.

    Triggers bp_etl_pipeline and exposes asynchronous processing results.
    The file status endpoint groups breakpoints into applied, loaded without
    application, and failed according to actual load_bp_data XCom results.
    """

    API_NAME = 'bp'
    SERVICE_NAME = 'BP Upload API'
    DAG_ID_ENV_VAR = 'BP_DAG_ID'
    DEFAULT_DAG_ID = 'bp_etl_pipeline'
    DEFAULT_FIXED_SHEET_NAME = 'breakpoint'

    def process_upload(self) -> Tuple[Dict[str, Any], int]:
        """Upload the file and return a link to the asynchronous result."""
        response_data, status_code = super().process_upload()

        if response_data.get('dag_triggered'):
            file_id = response_data.get('file', {}).get('unique_id')
            response_data['message'] = (
                'Файл принят. bp_etl_pipeline запущен. '
                'Результат обработки доступен по status_url.'
            )
            response_data['processing_status'] = 'running'

            if file_id:
                response_data['status_url'] = (
                    f'/api/bp/upload/file/{file_id}/status'
                )

        return response_data, status_code

    @staticmethod
    def _build_breakpoint_report(
        load_results: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Group actual loader results by their application outcome."""
        applied = []
        loaded_not_applied = []
        failed = []

        breakpoint_results = load_results.get('breakpoint_results', {})

        for bp_no, result in breakpoint_results.items():
            status = str(result.get('status') or 'no data').lower()
            item = {
                'bp_no': bp_no,
                'status': status,
            }

            if not result.get('success'):
                error = result.get('error') or 'Неизвестная ошибка'
                item['message'] = (
                    f'Breakpoint {bp_no} не загружен, изменения не '
                    f'применены. Ошибка: {error}'
                )
                failed.append(item)
                continue

            if result.get('applied'):
                item['message'] = (
                    f'Breakpoint {bp_no} загружен, изменения применены '
                    f'в базе: статус Closed.'
                )
                applied.append(item)
            elif status == 'approved':
                item['message'] = (
                    f'Breakpoint {bp_no} загружен, изменения не применены: '
                    f'статус Approved. Для применения опубликуй и закрой '
                    f'breakpoint через bp_modify_api.'
                )
                loaded_not_applied.append(item)
            elif status == 'published':
                item['message'] = (
                    f'Breakpoint {bp_no} загружен, изменения не применены: '
                    f'статус Published. Для применения закрой breakpoint '
                    f'через bp_modify_api.'
                )
                loaded_not_applied.append(item)
            else:
                item['message'] = (
                    f'Breakpoint {bp_no} загружен, изменения не применены: '
                    f'статус {status}.'
                )
                loaded_not_applied.append(item)

        return {
            'applied_breakpoints': applied,
            'loaded_not_applied_breakpoints': loaded_not_applied,
            'failed_breakpoints': failed,
            'summary': {
                'applied': len(applied),
                'loaded_not_applied': len(loaded_not_applied),
                'failed': len(failed),
            },
        }

    def get_file_status_data(
        self,
        file_id: str,
    ) -> Tuple[Dict[str, Any], int]:
        """Return file metadata, DAG progress and the actual BP report."""
        response_data, status_code = super().get_file_status_data(file_id)
        if status_code != 200:
            return response_data, status_code

        metadata = response_data['metadata']
        dag_run_id = metadata.get('dag_run_id')

        if not dag_run_id:
            response_data['processing_status'] = 'not_triggered'
            response_data['message'] = (
                'DAG не был запущен. Загрузка и применение breakpoint '
                'не выполнялись.'
            )
            return response_data, 200

        dag_run, raw_results = self.get_airflow_task_result(
            dag_run_id=dag_run_id,
            task_id='load_bp_data',
        )

        if dag_run is None:
            response_data.update({
                'processing_status': 'unknown',
                'dag_run_id': dag_run_id,
                'message': (
                    'Не удалось получить состояние обработки из Airflow. '
                    'Повтори запрос статуса позже.'
                ),
            })
            return response_data, 503

        dag_state = str(dag_run.get('state') or 'unknown').lower()
        response_data['dag_run_id'] = dag_run_id
        response_data['processing_status'] = dag_state

        load_results = raw_results
        if isinstance(raw_results, str):
            try:
                load_results = json.loads(raw_results)
            except json.JSONDecodeError:
                logger.error(
                    "Invalid JSON in load_bp_data XCom for DAG Run %s",
                    dag_run_id,
                )
                load_results = None

        if not isinstance(load_results, dict):
            if dag_state == 'failed':
                message = (
                    'bp_etl_pipeline завершился с ошибкой. Детальный '
                    'отчёт load_bp_data недоступен.'
                )
            elif dag_state == 'success':
                message = (
                    'bp_etl_pipeline завершён, но отчёт load_bp_data '
                    'пока недоступен.'
                )
            else:
                message = (
                    'Файл обрабатывается. Результат по breakpoint пока '
                    'недоступен.'
                )

            response_data['message'] = message
            response_data['result_available'] = False
            return response_data, 200

        report = self._build_breakpoint_report(load_results)
        response_data.update(report)
        response_data['result_available'] = True

        summary = report['summary']
        if summary['failed']:
            response_data['processing_status'] = 'completed_with_errors'
        elif dag_state == 'success':
            response_data['processing_status'] = 'success'

        response_data['message'] = (
            f"Обработка breakpoint завершена: применено — "
            f"{summary['applied']}, только загружено без применения — "
            f"{summary['loaded_not_applied']}, с ошибками — "
            f"{summary['failed']}."
        )
        return response_data, 200


# Singleton: keeps the file metadata store alive between requests
upload_api = BPUploadAPI()

# ========== CREATING BLUEPRINT ==========
upload_bp = Blueprint('bp_upload', __name__, url_prefix='/api/bp/upload')

# ========== RATE LIMITING SETUP ==========
limiter = Limiter(
    key_func=get_remote_address,
    storage_uri=RATE_LIMIT_STORAGE_URL,
    default_limits=["200 per day", "50 per hour"],
    strategy="fixed-window"
)


def rate_limit(limit_string: Optional[str] = None):
    """
    Decorator factory for applying rate limits to endpoints.

    Wraps Flask routes with Flask-Limiter's rate limiting functionality.

    Args:
        limit_string (Optional[str]): Rate limit string (e.g., 10 per minute).
                                    If None, uses default RATE_LIMIT setting.

    Returns:
        Callable: Decorated function with rate limiting applied

    Example:
        >>> @rate_limit('5 per minute')
        ... def my_endpoint():
        ...     return jsonify({'message': 'ok'})
    """
    def decorator(f):
        @wraps(f)
        def wrapped(*args, **kwargs):
            return limiter.limit(limit_string or RATE_LIMIT)(f)(*args, **kwargs)
        return wrapped
    return decorator


# ========== API ENDPOINTS ==========
@upload_bp.route('/health', methods=['GET'])
def health_check():
    """
    Health check endpoint for monitoring and container orchestration.

    Returns:
        Response: JSON with service status, environment, streaming mode flag
            and ClamAV availability

    HTTP Status:
        - 200: Service is healthy

    Example:
        >>> response = requests.get('http://localhost:5005/api/bp/upload/health')
        >>> response.json()
        {
            'status': 'healthy',
            'service': 'BP Upload API',
            'streaming_mode': True,
            'dag_id': 'bp_etl_pipeline',
            'clamav_available': True,
            ...
        }
    """
    return jsonify(upload_api.get_health_data()), 200


@upload_bp.route('/upload-bp-excel', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
def upload_bp_excel():
    """
    Main endpoint for secure Breakpoint Excel file upload with streaming (no disk save).

    BPUploadAPI.process_upload() extends the shared upload pipeline with
    an asynchronous processing status and a status_url for retrieving the
    final breakpoint application report.

    Returns:
        Response: JSON with:
            - message: Success/failure message
            - file: File metadata (safe_filename, original, size, hash, etc.)
            - dag_triggered: Boolean indicating DAG trigger status
            - dag: DAG run response if successful
            - warning/dag_error: Optional warnings if DAG trigger fails
            - processing_status: Initial asynchronous state ('running')
            - status_url: URL for retrieving DAG progress and BP results

    HTTP Status:
        - 200: Complete success
        - 207: Partial success (file validated but DAG not triggered)
        - 400: Validation error or virus detected
        - 413: File too large
        - 500: Server error

    Rate Limited: Yes (configured by RATE_LIMIT)

    Example:
        >>> response = requests.post(
        ...     'http://localhost:5005/api/bp/upload/upload-bp-excel',
        ...     files={'file': ('bp_data.xlsx', open('bp_data.xlsx', 'rb'))}
        ... )
    """
    response_data, status_code = upload_api.process_upload()
    return jsonify(response_data), status_code


@upload_bp.route('/file/<file_id>', methods=['GET'])
@jwt_required
def get_file_info(file_id: str):
    """
    Retrieve metadata for a previously uploaded file by ID.

    Args:
        file_id (str): Unique identifier returned from upload

    Returns:
        Response: JSON with file metadata if found

    HTTP Status:
        - 200: File found, metadata returned
        - 404: File ID not found or expired
    """
    response_data, status_code = upload_api.get_file_metadata(file_id)
    return jsonify(response_data), status_code


@upload_bp.route('/file/<file_id>/status', methods=['GET'])
@jwt_required
def get_file_status(file_id: str):
    """
    Check if an uploaded file still exists (always true in streaming mode).

    Args:
        file_id (str): Unique identifier returned from upload

    Returns:
        Response: JSON with:
            - file_id: Requested file ID
            - exists: Whether upload metadata is available
            - metadata: File metadata including dag_run_id
            - processing_status: queued/running/success/failed or
              completed_with_errors
            - applied_breakpoints: successfully loaded Closed breakpoints
            - loaded_not_applied_breakpoints: Approved/Published breakpoints
            - failed_breakpoints: breakpoints with loading errors
            - summary: counters for each result category
            - message: user-facing processing result

    HTTP Status:
        - 200: Current status or completed report returned
        - 404: File ID not found in metadata store
        - 503: Airflow status temporarily unavailable
    """
    response_data, status_code = upload_api.get_file_status_data(file_id)
    return jsonify(response_data), status_code


# ========== FLASK APP SETUP ==========
def create_app():
    """
    Create and configure the Flask application instance.

    Sets up:
    - Secret key for sessions
    - Maximum content length
    - CORS for Browser Security Policy
    - Blueprint registration
    - Rate limiter initialization
    - Security headers for production

    Returns:
        Flask: Configured Flask application instance

    Example:
        >>> app = create_app()
        >>> app.run(host='0.0.0.0', port=5005, debug=True)
    """
    flask_app = Flask(__name__)
    flask_app.secret_key = FLASK_SECRET_KEY
    flask_app.config['MAX_CONTENT_LENGTH'] = upload_api.max_file_size

    CORS(flask_app)

    @flask_app.after_request
    def add_security_headers(response):
        if upload_api.is_production:
            response.headers.add('X-Content-Type-Options', 'nosniff')
            response.headers.add('X-Frame-Options', 'DENY')
            response.headers.add('X-XSS-Protection', '1; mode=block')
        return response

    flask_app.register_blueprint(upload_bp)
    limiter.init_app(flask_app)

    logger.info("BP Upload API started in STREAMING mode (no disk save)")
    return flask_app


app = create_app()

if __name__ == '__main__':
    logger.info("=" * 60)
    logger.info("Starting BP Upload API in STREAMING MODE (no disk save)")
    logger.info("Files are processed in memory only")
    logger.info("=" * 60)
    app.run(host=FLASK_HOST, port=FLASK_PORT, debug=FLASK_DEBUG, threaded=True)
