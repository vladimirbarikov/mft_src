# pylint: disable=wrong-import-position
"""
MFT Upload API module for secure Excel file uploads with streaming (no disk save).

This module provides a Flask-based REST API for uploading Material Flow Table
Excel files. All upload processing logic (validation, virus scanning via ClamAV,
Airflow DAG triggering, metadata storage) is implemented once in the
BaseUploadAPI base class (endpoints/base_upload_api.py) — this module only
configures the service via the MFTUploadAPI class attributes and wires the
Flask endpoints.

Endpoints:
    GET /api/mft/upload/health - Health check for monitoring
    POST /api/mft/upload/upload-mft-excel - Main file upload endpoint (admin, editor only)
    GET /api/mft/upload/file/<file_id> - Get file metadata by ID (authenticated users)
    GET /api/mft/upload/file/<file_id>/status - Check file existence status (authenticated users)

Environment Variables:
    FLASK_SECRET_KEY: Secret key for Flask sessions (required)
    FLASK_HOST: Host to bind the server (default: 0.0.0.0)
    MFT_UPLOAD_API_PORT: Port to bind the server (default: 5000)
    FLASK_DEBUG: Debug mode (default: false)
    MFT_DAG_ID: DAG ID to trigger after upload (default: mft_etl_pipeline)
    FIXED_SHEET_NAME: Required sheet name (default: mft)
    RATE_LIMIT: Rate limit string (default: 10 per minute)
    RATE_LIMIT_STORAGE_URL: Rate limit storage (default: memory://)
    (plus all shared variables of base_upload_api.py)

Usage Example:
    ```python
    from endpoints.upload.mft_upload_api import create_app

    app = create_app()
    app.run(host='0.0.0.0', port=5002)

    # Upload via curl:
    # curl -X POST -F file=@data.xlsx http://localhost:5002/api/mft/upload/upload-mft-excel

Version: 3.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+
Maintainer: PLD Engineering Center
Created: 2026-02-26
Last Modified: 2026-11-27
License: MIT
Status: Production Ready
"""
# Standard library imports
import sys
import os
from functools import wraps
from pathlib import Path
from typing import Optional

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
FLASK_PORT = int(os.getenv('MFT_UPLOAD_API_PORT', '5000'))
FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'

# Rate limiting settings
RATE_LIMIT = os.getenv('RATE_LIMIT', '10 per minute')
RATE_LIMIT_STORAGE_URL = os.getenv('RATE_LIMIT_STORAGE_URL', 'memory://')


# ========== API CLASS ==========
class MFTUploadAPI(BaseUploadAPI):
    """
    Upload API for Material Flow Table Excel files.

    Inherits the complete upload pipeline from BaseUploadAPI and only
    overrides the service-specific configuration:
        - Triggers the mft_etl_pipeline DAG (env MFT_DAG_ID)
        - Requires the 'mft' sheet in the uploaded workbook
    """

    API_NAME = 'mft'
    SERVICE_NAME = 'MFT Upload API'
    DAG_ID_ENV_VAR = 'MFT_DAG_ID'
    DEFAULT_DAG_ID = 'mft_etl_pipeline'
    DEFAULT_FIXED_SHEET_NAME = 'mft'


# Singleton: keeps the file metadata store alive between requests
upload_api = MFTUploadAPI()

# ========== CREATING BLUEPRINT ==========
upload_bp = Blueprint('mft_upload', __name__, url_prefix='/api/mft/upload')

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
        >>> response = requests.get('http://localhost:5002/api/mft/upload/health')
        >>> response.json()
        {
            'status': 'healthy',
            'service': 'MFT Upload API',
            'streaming_mode': True,
            'dag_id': 'mft_etl_pipeline',
            'clamav_available': True,
            ...
        }
    """
    return jsonify(upload_api.get_health_data()), 200


@upload_bp.route('/upload-mft-excel', methods=['POST'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
def upload_mft_excel():
    """
    Main endpoint for secure MFT Excel file upload with streaming (no disk save).

    The entire processing pipeline (validation, ClamAV scan, Excel content
    validation, metadata storage, mft_etl_pipeline DAG trigger) is implemented
    in BaseUploadAPI.process_upload().

    Returns:
        Response: JSON with:
            - message: Success/failure message
            - file: File metadata (safe_filename, original, size, hash, etc.)
            - dag_triggered: Boolean indicating DAG trigger status
            - dag: DAG run response if successful
            - warning/dag_error: Optional warnings if DAG trigger fails

    HTTP Status:
        - 200: Complete success
        - 207: Partial success (file validated but DAG not triggered)
        - 400: Validation error or virus detected
        - 413: File too large
        - 500: Server error

    Rate Limited: Yes (configured by RATE_LIMIT)

    Example:
        >>> response = requests.post(
        ...     'http://localhost:5002/api/mft/upload/upload-mft-excel',
        ...     files={'file': ('data.xlsx', open('data.xlsx', 'rb'))}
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
            - exists: Always True (files are processed in memory)
            - metadata: Complete metadata if file exists

    HTTP Status:
        - 200: Check completed
        - 404: File ID not found in metadata store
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
        >>> app.run(host='0.0.0.0', port=5002, debug=True)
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

    logger.info("MFT Upload API started in STREAMING mode (no disk save)")
    return flask_app


app = create_app()

if __name__ == '__main__':
    logger.info("=" * 60)
    logger.info("Starting MFT Upload API in STREAMING MODE (no disk save)")
    logger.info("Files are processed in memory only")
    logger.info("=" * 60)
    app.run(host=FLASK_HOST, port=FLASK_PORT, debug=FLASK_DEBUG, threaded=True)
