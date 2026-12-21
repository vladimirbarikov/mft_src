# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position
"""
Base Upload API Module for Material Flow Table Database.

This module provides a base class with common functionality for all upload APIs:
- Streaming file upload processing (no disk save)
- Virus scanning via ClamAV integration (stream-based)
- Excel content validation (.xlsx and .xls) with macro detection
- Memory-based validation without temporary file creation
- Thread-safe file metadata storage with auto-cleanup
- Automatic DAG triggering in Apache Airflow with base64-encoded file content
- Health check and file metadata helpers
- DAG Run ID persistence in uploaded-file metadata
- Airflow DAG Run status retrieval through the Flask API
- Task result retrieval from the XCom return_value entry

The BaseUploadAPI class is designed to be inherited by specific upload APIs:
    - MFTUploadAPI: Material Flow Table Excel uploads (sheet 'mft',
      triggers mft_etl_pipeline)
    - BPUploadAPI: Breakpoint Excel uploads (sheet 'breakpoint',
      triggers bp_etl_pipeline)

Inheritance Pattern:
    Service-specific differences are expressed through class attributes,
    which heirs override:
        - API_NAME: short service identifier ('mft' / 'bp')
        - SERVICE_NAME: human-readable service name for logs
        - DAG_ID_ENV_VAR: environment variable with the DAG ID to trigger
        - DEFAULT_DAG_ID: fallback DAG ID if the env var is not set
        - DEFAULT_FIXED_SHEET_NAME: required Excel sheet name if
          FIXED_SHEET_NAME env var is not set

    Everything else (validation, virus scanning, DAG triggering, metadata
    storage, upload request processing) is implemented once in this base
    class.

Architecture:
    The class follows a streaming-first approach:
    1. File is read directly into memory as bytes
    2. Virus scanning performed on the byte stream
    3. Excel validation done from memory using BytesIO
    4. File content encoded as base64 for DAG transmission
    5. No file system operations except for xls macro detection (temp file)

Environment Variables:
    FLASK_ENV: Environment (development/production)
    AIRFLOW_API_URL: Airflow API endpoint URL (default: http://airflow-apiserver:8080)
    AIRFLOW_USER: Airflow username for JWT authentication (default: admin)
    AIRFLOW_PASSWORD: Airflow password for JWT authentication (default: airflow)
    <DAG_ID_ENV_VAR>: DAG ID to trigger after upload (per heir)
    MAX_FILE_SIZE_MB: Maximum allowed file size in MB (default: 5)
    ALLOWED_EXCEL_EXTENSIONS: Comma-separated extensions (default: .xlsx,.xls)
    FIXED_SHEET_NAME: Required sheet name (default: per heir)
    IGNORE_OTHER_SHEETS: Ignore additional sheets (default: true)
    MAX_EXCEL_ROWS: Maximum rows per sheet (default: 1000000)
    MAX_EXCEL_COLS: Maximum columns per sheet (default: 1000)

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 6.0.2+
Maintainer: PLD Engineering Center
Created: 2026-11-27
Last Modified: 2026-12-17
License: MIT
Status: Production Ready
"""
# Standard library imports
import base64
import io
import hashlib
import sys
import os
import tempfile
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock
from typing import Tuple, Optional, Dict, Any
from urllib.parse import quote
import zoneinfo

# Third-party imports
import requests
import xlrd
import openpyxl
from oletools.olevba import VBA_Parser
from flask import request
from dotenv import load_dotenv
from openpyxl.utils import exceptions as openpyxl_exceptions

# The relative path to the root project directory
try:
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
except NameError:
    # If __file__ is not defined (in exec() or interactive mode)
    PROJECT_ROOT = Path("/opt/airflow")

# Add the project path to sys.path
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Load environment variables
env_path = PROJECT_ROOT / '.env'
load_dotenv(dotenv_path=env_path)

# Local imports
from config import get_logger
from config.clamav_service import clamav_scanner

# Logger setup
logger = get_logger(__name__)


# ========== THREAD-SAFE STORAGE FOR FILE METADATA ==========
class FileMetadataStore:
    """
    Thread-safe storage for file metadata with automatic expiration.

    Provides thread-safe in-memory dictionary-like store for file metadata
    with timestamp-based expiration. Automatically removes entries older
    than the specified retention period when accessed or during cleanup.

    This class eliminates the need for disk-based persistence while maintaining
    metadata for uploaded files during their retention period.

    Attributes:
        retention_hours (int): Number of hours to retain metadata entries.
                            Defaults to 24 hours.
        _store (Dict[str, Dict[str, Any]]): Internal metadata storage.
        _lock (Lock): Thread lock for safe concurrent access.

    Methods:
        add: Add file metadata with current timestamp
        get: Retrieve metadata if not expired
        cleanup_expired: Remove expired entries and return count

    Example:
        >>> store = FileMetadataStore(retention_hours=24)
        >>> store.add('file123', {'name': 'data.xlsx', 'size': 1024})
        >>> metadata = store.get('file123')
        >>> if metadata:
        ...     print(f"File: {metadata['name']}")
    """

    def __init__(self, retention_hours: int = 24):
        """
        Initialize the metadata store with retention period.

        Args:
            retention_hours (int): Number of hours to retain metadata entries.
                                Defaults to 24 hours.
        """
        self._store: Dict[str, Dict[str, Any]] = {}
        self._lock = Lock()
        self.retention_hours = retention_hours

    def add(self, file_id: str, metadata: Dict[str, Any]) -> None:
        """
        Add file metadata to the store with current timestamp.

        Args:
            file_id (str): Unique identifier for the file
            metadata (Dict[str, Any]): File metadata dictionary to store

        Note:
            Automatically adds timestamp and file_id keys to metadata
        """
        with self._lock:
            metadata['timestamp'] = datetime.now().isoformat()
            metadata['file_id'] = file_id
            self._store[file_id] = metadata

    def get(self, file_id: str) -> Optional[Dict[str, Any]]:
        """
        Retrieve file metadata if it exists and hasn't expired.

        Args:
            file_id (str): Unique identifier for the file

        Returns:
            Optional[Dict[str, Any]]: Metadata dictionary if found and not expired,
                                    None otherwise

        Note:
            Automatically removes expired entries when accessed
        """
        with self._lock:
            metadata = self._store.get(file_id)
            if metadata:
                timestamp = datetime.fromisoformat(metadata['timestamp'])
                if datetime.now() - timestamp < timedelta(hours=self.retention_hours):
                    return metadata
                del self._store[file_id]
            return None

    def cleanup_expired(self) -> int:
        """
        Remove all expired metadata entries from the store.

        Returns:
            int: Number of expired entries removed

        Note:
            Called automatically by background thread or manually for maintenance
        """
        with self._lock:
            expired = []
            now = datetime.now()
            for file_id, metadata in self._store.items():
                timestamp = datetime.fromisoformat(metadata['timestamp'])
                if now - timestamp >= timedelta(hours=self.retention_hours):
                    expired.append(file_id)
            for file_id in expired:
                del self._store[file_id]
            return len(expired)


# ========== BASE UPLOAD API CLASS ==========
class BaseUploadAPI:
    """
    Base class for all upload APIs.

    Provides the complete upload processing pipeline:
        1. Basic validation (file presence, size, extension)
        2. Read file into memory
        3. Virus scan via ClamAV stream (if available)
        4. Generate unique filename
        5. Excel content validation from memory (macros, encryption, structure)
        6. Store metadata in memory
        7. Trigger Airflow DAG with base64-encoded content
           and store the returned dag_run_id in file metadata

    Designed to be inherited by specific upload API classes. Heirs override
    the class attributes below to configure their service.

    Attributes:
        API_NAME (str): Short service identifier ('mft' / 'bp')
        SERVICE_NAME (str): Human-readable service name for logs
        DAG_ID_ENV_VAR (str): Environment variable with the DAG ID
        DEFAULT_DAG_ID (str): Fallback DAG ID if the env var is not set
        DEFAULT_FIXED_SHEET_NAME (str): Required Excel sheet name if
            FIXED_SHEET_NAME env var is not set
        metadata_store (FileMetadataStore): Shared metadata storage

    Usage:
        class MFTUploadAPI(BaseUploadAPI):
            API_NAME = 'mft'
            SERVICE_NAME = 'MFT Upload API'
            DAG_ID_ENV_VAR = 'MFT_DAG_ID'
            DEFAULT_DAG_ID = 'mft_etl_pipeline'
            DEFAULT_FIXED_SHEET_NAME = 'mft'

        upload_api = MFTUploadAPI()  # module-level singleton
    """

    # Service-specific configuration — override in subclasses
    API_NAME = 'base'
    SERVICE_NAME = 'Base Upload API'
    DAG_ID_ENV_VAR = 'DAG_ID'
    DEFAULT_DAG_ID = ''
    DEFAULT_FIXED_SHEET_NAME = ''

    def __init__(self):
        """
        Initialize the upload API with configuration from environment.

        Reads all shared configuration from environment variables, using
        the heir's class attributes as service-specific defaults.
        """
        self.moscow_tz = zoneinfo.ZoneInfo("Europe/Moscow")

        # Flask environment
        self.flask_env = os.getenv('FLASK_ENV', 'development')
        self.is_production = self.flask_env == 'production'

        # Airflow configuration
        self.airflow_api_url = os.getenv(
            'AIRFLOW_API_URL', 'http://airflow-apiserver:8080'
        )
        self.airflow_user = os.getenv('AIRFLOW_USER', 'admin')
        self.airflow_password = os.getenv('AIRFLOW_PASSWORD', 'airflow')
        self.dag_id = os.getenv(self.DAG_ID_ENV_VAR, self.DEFAULT_DAG_ID)

        # File upload settings
        self.max_file_size_mb = int(os.getenv('MAX_FILE_SIZE_MB', '5'))
        self.max_file_size = self.max_file_size_mb * 1024 * 1024

        # Excel validation settings
        self.max_excel_rows = int(os.getenv('MAX_EXCEL_ROWS', '1000000'))
        self.max_excel_cols = int(os.getenv('MAX_EXCEL_COLS', '1000'))
        extensions_str = os.getenv('ALLOWED_EXCEL_EXTENSIONS', '.xlsx,.xls')
        self.allowed_excel_extensions = set(extensions_str.split(','))
        self.fixed_sheet_name = os.getenv(
            'FIXED_SHEET_NAME', self.DEFAULT_FIXED_SHEET_NAME
        )
        self.ignore_other_sheets = \
            os.getenv('IGNORE_OTHER_SHEETS', 'true').lower() == 'true'

        # Thread-safe metadata storage. The store lives on the instance,
        # and each heir module creates exactly one module-level singleton,
        # so metadata survives across requests.
        self.metadata_store = FileMetadataStore(retention_hours=24)

        logger.info(
            "%s initialized successfully (DAG: %s, sheet: '%s')",
            self.__class__.__name__, self.dag_id, self.fixed_sheet_name
        )

    # ========================================================================
    # EXCEL VALIDATION (FROM MEMORY)
    # ========================================================================

    def _validate_xlsx_from_bytes(
            self,
            file_content: bytes,
            file_info: Dict
        ) -> Tuple[bool, str, Optional[Dict]]:
        """
        Validate .xlsx file format, structure, and content from memory (bytes).

        Performs comprehensive validation of Excel 2007+ (.xlsx) files entirely
        from memory without creating any temporary files:
        - Macro detection via VBA archive inspection (rejects files with macros)
        - Required sheet existence check
        - Row and column count limits validation
        - Optional ignoring of additional sheets

        Args:
            file_content (bytes): Raw file content as bytes
            file_info (Dict): Dictionary to populate with file metadata

        Returns:
            Tuple[bool, str, Optional[Dict]]:
                - bool: True if validation passed, False otherwise
                - str: Error message if validation failed, empty string otherwise
                - Optional[Dict]: Updated file_info with validation results

        Raises:
            openpyxl_exceptions.InvalidFileException: If file is corrupted or invalid
            Exception: For unexpected errors during validation

        Example:
            >>> is_valid, error, info = api._validate_xlsx_from_bytes(content, {})
            >>> if is_valid:
            ...     print(f"Valid file with {info['total_rows']} rows")
        """
        wb = None
        try:
            file_stream = io.BytesIO(file_content)
            wb = openpyxl.load_workbook(file_stream, read_only=True, data_only=True)

            if hasattr(wb, 'vba_archive') and wb.vba_archive:
                file_info['has_macros'] = True
                return False, "Excel files with macros are not allowed", None

            if self.fixed_sheet_name not in wb.sheetnames:
                return False, f"Required sheet '{self.fixed_sheet_name}' not found", None

            sheet = wb[self.fixed_sheet_name]
            row_count = 0
            col_count = 0

            for row in sheet.iter_rows():
                row_count += 1
                col_count = max(col_count, len(row))
                if row_count > self.max_excel_rows:
                    return False, f"Sheet exceeds maximum rows ({self.max_excel_rows})", None
                if col_count > self.max_excel_cols:
                    return False, f"Sheet exceeds maximum columns ({self.max_excel_cols})", None

            file_info['sheets'].append({'name': self.fixed_sheet_name, 'rows': row_count, 'cols': col_count})
            file_info['total_rows'] = row_count
            file_info['total_cols'] = col_count

            if len(wb.sheetnames) > 1 and self.ignore_other_sheets:
                other_sheets = [s for s in wb.sheetnames if s != self.fixed_sheet_name]
                logger.info("Additional sheets ignored: %s", other_sheets)

            return True, "", file_info

        except openpyxl_exceptions.InvalidFileException:
            return False, "Invalid Excel file format or encrypted/corrupted", None
        except Exception as e:
            logger.error("Error reading Excel from memory: %s", str(e), exc_info=True)
            return False, f"Failed to read Excel: {str(e)}", None
        finally:
            if wb:
                wb.close()

    def _validate_xls_from_bytes(
            self,
            file_content: bytes,
            file_info: Dict
        ) -> Tuple[bool, str, Optional[Dict]]:
        """
        Validate legacy .xls file format, structure, and content from memory (bytes).

        Performs comprehensive validation of Excel 97-2003 (.xls) files:
        - VBA macro detection using oletools (rejects files with macros)
        - Requires temporary file creation due to oletools limitation
        - Password/encryption detection (rejects encrypted files)
        - Required sheet existence check
        - Row and column count limits validation

        Note:
            A temporary file is created for macro detection because the oletools
            library requires a file path and does not support streaming input.
            This temporary file is automatically deleted after validation.

        Args:
            file_content (bytes): Raw file content as bytes
            file_info (Dict): Dictionary to populate with file metadata

        Returns:
            Tuple[bool, str, Optional[Dict]]:
                - bool: True if validation passed, False otherwise
                - str: Error message if validation failed, empty string otherwise
                - Optional[Dict]: Updated file_info with validation results

        Raises:
            xlrd.biffh.XLRDError: If file is encrypted or corrupted
            ImportError: If oletools is not installed
            Exception: For unexpected errors during validation

        Example:
            >>> is_valid, error, info = api._validate_xls_from_bytes(content, {})
            >>> if is_valid:
            ...     print(f"Valid .xls file with {info['total_rows']} rows")
        """
        vba_parser = None
        try:
            # Check macros (requires temp file for oletools)
            try:
                with tempfile.NamedTemporaryFile(suffix='.xls', delete=True) as tmp_file:
                    tmp_file.write(file_content)
                    tmp_file.flush()
                    vba_parser = VBA_Parser(tmp_file.name)
                    if vba_parser.detect_vba_macros():
                        return False, "Excel files with macros are not allowed", None
                    vba_parser.close()
                    vba_parser = None
            except ImportError:
                return False, "Security verification unavailable for .xls files", None
            except Exception as e:
                logger.error("Macro check failed: %s", str(e))
                return False, "Failed to verify file security", None

            # Validate structure from memory
            with open(os.devnull, 'w', encoding='utf-8') as null_file:
                wb = xlrd.open_workbook(
                    file_contents=file_content,
                    formatting_info=False,
                    logfile=null_file
                )

            if self.fixed_sheet_name not in wb.sheet_names():
                return False, f"Required sheet '{self.fixed_sheet_name}' not found", None

            sheet = wb.sheet_by_name(self.fixed_sheet_name)
            row_count = sheet.nrows
            col_count = sheet.ncols

            if row_count > self.max_excel_rows:
                return False, f"Sheet exceeds maximum rows ({self.max_excel_rows})", None
            if col_count > self.max_excel_cols:
                return False, f"Sheet exceeds maximum columns ({self.max_excel_cols})", None

            file_info['sheets'].append({'name': self.fixed_sheet_name, 'rows': row_count, 'cols': col_count})
            file_info['total_rows'] = row_count
            file_info['total_cols'] = col_count

            if len(wb.sheet_names()) > 1 and self.ignore_other_sheets:
                other_sheets = [s for s in wb.sheet_names() if s != self.fixed_sheet_name]
                logger.info("Additional sheets ignored: %s", other_sheets)

            return True, "", file_info

        except xlrd.biffh.XLRDError as e:
            if 'encrypt' in str(e).lower() or 'password' in str(e).lower():
                return False, "Encrypted Excel files are not allowed", None
            return False, f"Invalid Excel file: {str(e)}", None
        except Exception as e:
            logger.error("Error reading Excel from memory: %s", str(e), exc_info=True)
            return False, f"Failed to read Excel: {str(e)}", None
        finally:
            if vba_parser:
                try:
                    vba_parser.close()
                except Exception:
                    pass

    def validate_excel_content_from_bytes(
            self,
            file_content: bytes
        ) -> Tuple[bool, str, Optional[Dict]]:
        """
        Main entry point for Excel file content validation from memory (bytes).

        Orchestrates the validation process based on file signature detection:
        - .xlsx files (ZIP signature): Routes to _validate_xlsx_from_bytes
        - .xls files (OLE signature): Routes to _validate_xls_from_bytes

        Also calculates SHA-256 hash of the file for integrity verification.

        Args:
            file_content (bytes): Raw file content as bytes

        Returns:
            Tuple[bool, str, Optional[Dict]]:
                - bool: True if validation passed, False otherwise
                - str: Error message if validation failed, empty string otherwise
                - Optional[Dict]: File metadata including sheets, rows, columns, hash

        Example:
            >>> is_valid, error, info = api.validate_excel_content_from_bytes(content)
            >>> if is_valid:
            ...     print(f"Valid {info['format']} file with {info['total_rows']} rows")
        """
        try:
            file_info = {
                'sheets': [],
                'total_rows': 0,
                'total_cols': 0,
                'has_macros': False,
                'is_encrypted': False,
                'file_hash': None,
                'format': 'unknown'
            }

            # Calculate hash
            sha256_hash = hashlib.sha256()
            sha256_hash.update(file_content)
            file_info['file_hash'] = sha256_hash.hexdigest()

            # Detect format from signature
            if len(file_content) >= 4:
                if file_content[:4] == b'PK\x03\x04':
                    file_info['format'] = 'xlsx'
                    return self._validate_xlsx_from_bytes(file_content, file_info)
                elif file_content[:4] == b'\xD0\xCF\x11\xE0':
                    file_info['format'] = 'xls'
                    return self._validate_xls_from_bytes(file_content, file_info)
                else:
                    return False, "Unsupported or invalid Excel file format", None
            else:
                return False, "File is too small or empty", None

        except MemoryError:
            return False, "File too large to process in memory", None
        except Exception as e:
            logger.error("Excel validation error: %s", str(e), exc_info=True)
            return False, f"Excel validation failed: {str(e)}", None

    # ========================================================================
    # FILE VALIDATION
    # ========================================================================

    def validate_file(self, file) -> Tuple[bool, str, Optional[Dict], int]:
        """
        Perform basic file validation before content processing.

        Checks:
        - File existence and non-empty filename
        - File extension against allowed Excel formats
        - File size against max_file_size limit
        - Content-Length header consistency

        Args:
            file: File object from Flask request.files

        Returns:
            Tuple[bool, str, Optional[Dict], int]:
                - bool: True if validation passed, False otherwise
                - str: Error message if validation failed, empty string otherwise
                - Optional[Dict]: Basic file info (extension, original filename)
                - int: HTTP status code appropriate for the result

        HTTP Status Codes:
            - 200: Validation passed
            - 400: Bad request (no file, invalid extension)
            - 413: File too large

        Example:
            >>> is_valid, error, info, status = api.validate_file(request.files['file'])
            >>> if not is_valid:
            ...     return jsonify({'error': error}), status
        """
        if not file or not file.filename:
            return False, "No file provided", None, 400

        file_ext = Path(file.filename).suffix.lower()
        if file_ext not in self.allowed_excel_extensions:
            return False, f"Only Excel files allowed: {', '.join(self.allowed_excel_extensions)}", None, 400

        # Check size
        content_length = None
        if hasattr(file, 'content_length') and file.content_length:
            content_length = file.content_length
        elif hasattr(request, 'content_length') and request.content_length:
            content_length = request.content_length

        if content_length and content_length > self.max_file_size:
            return False, f"File too large. Max: {self.max_file_size_mb} MB", None, 413

        return True, "", {'extension': file_ext, 'original_filename': file.filename}, 200

    def generate_unique_filename(self, original_filename: str) -> Tuple[str, str, str]:
        """
        Generate a unique, sanitized filename with timestamp and UUID.

        Creates a filename in format: {sanitized_base}_{timestamp}_{unique_id}{extension}

        Args:
            original_filename (str): Original filename from upload

        Returns:
            Tuple[str, str, str]:
                - str: Safe unique filename
                - str: Timestamp string (YYYYMMDD_HHMMSS format)
                - str: Unique ID (first 8 chars of UUID4 hex)

        Example:
            >>> safe_name, ts, uid = api.generate_unique_filename('My File@2.xlsx')
            >>> print(safe_name)  # My_File_2_20261127_143015_a1b2c3d4.xlsx
        """
        moscow_time = datetime.now(self.moscow_tz)
        timestamp = moscow_time.strftime('%Y%m%d_%H%M%S')
        unique_id = uuid.uuid4().hex[:8]
        file_ext = Path(original_filename).suffix
        base_name = Path(original_filename).stem
        safe_base = "".join(c for c in base_name if c.isalnum() or c in (' ', '-', '_')).rstrip()
        if not safe_base:
            safe_base = "file"
        safe_filename = f"{safe_base}_{timestamp}_{unique_id}{file_ext}"
        return safe_filename, timestamp, unique_id

    # ========================================================================
    # AIRFLOW DAG TRIGGER
    # ========================================================================

    def trigger_airflow_dag(
            self,
            file_info: Dict[str, Any],
            file_content_b64: str
        ) -> Tuple[bool, Optional[Dict]]:
        """
        Trigger Airflow DAG with file content via REST API v2 using JWT authentication.

        This method implements the authentication flow required by Airflow 3.0.6:
        1. First obtains a JWT access token using username/password via the /auth/token endpoint
        2. Then uses the token to trigger the DAG via the /api/v2/dags/{dag_id}/dagRuns endpoint

        Unlike traditional file-based triggers, this method passes the entire file
        content as base64-encoded data, eliminating the need for shared file volumes.

        Args:
            file_info (Dict[str, Any]): Complete file metadata including:
                - safe_filename (str): Unique filename for storage
                - original_filename (str): Original uploaded filename
                - file_hash (str): SHA-256 hash of the file
                - file_size (int): Size in bytes
                - format (str): Excel format (xlsx/xls)
                - sheets (List[Dict]): List of sheet information
                    - name (str): Sheet name
                    - rows (int): Number of rows in sheet
                    - cols (int): Number of columns in sheet
                - total_rows (int): Total row count across all sheets
                - timestamp (str): Timestamp of upload
                - unique_id (str): Unique identifier for this upload
            file_content_b64 (str): Base64-encoded file content

        Returns:
            Tuple[bool, Optional[Dict]]:
                - bool: True if DAG triggered successfully, False otherwise
                - Optional[Dict]: On success - DAG run response containing:
                    - dag_run_id (str): ID of the triggered DAG run
                    - dag_id (str): ID of the DAG
                    - state (str): Initial state of the run (usually 'running')
                  On failure - error details containing:
                    - error (str): Error message
                    - details (str, optional): Additional error details from Airflow
                    - status_code (int, optional): HTTP status code if applicable

        Environment Variables Required:
            - AIRFLOW_API_URL: Base URL of Airflow API server
            - AIRFLOW_USER: Username for Airflow authentication
            - AIRFLOW_PASSWORD: Password for Airflow authentication
            - <DAG_ID_ENV_VAR>: ID of the DAG to trigger (per heir)

        Timeouts:
            - JWT token request: 15 seconds
            - DAG trigger request: 30 seconds
        """
        try:
            # 1. Get JWT token using username/password
            # IMPORTANT: In Airflow 3.0.6 with FAB Auth Manager, token endpoint is /auth/token
            # NOT /api/v2/auth/token
            token_url = f"{self.airflow_api_url}/auth/token"
            logger.info("Requesting JWT token from: %s", token_url)

            token_response = requests.post(
                token_url,
                json={"username": self.airflow_user, "password": self.airflow_password},
                timeout=15
            )

            logger.info("Token response status: %d", token_response.status_code)

            # Check if token request was successful
            if token_response.status_code not in (200, 201):
                logger.error(
                    "Token request failed: %d - %s",
                    token_response.status_code,
                    token_response.text
                )
                return False, {
                    "error": "JWT token generation failed",
                    "details": token_response.text,
                    "status_code": token_response.status_code
                }

            # Extract access_token from response
            token_data = token_response.json()
            logger.info("Token response keys: %s", list(token_data.keys()) if token_data else 'empty')

            # Airflow 3.0.6 returns token in the format: {"access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."}
            # But also handle other possible formats for compatibility
            jwt_token = (
                token_data.get('access_token') or
                token_data.get('token') or
                token_data.get('jwt')
            )

            if not jwt_token:
                logger.error("No token found in response: %s", token_data)
                return False, {
                    "error": "No access_token in JWT response",
                    "details": token_data
                }

            logger.info("JWT token obtained successfully (length: %d chars)", len(jwt_token))

            # 2. Prepare DAG trigger request
            dag_url = f"{self.airflow_api_url}/api/v2/dags/{self.dag_id}/dagRuns"
            headers = {
                "Authorization": f"Bearer {jwt_token}",
                "Content-Type": "application/json"
            }

            # In Airflow 3.0.6, 'logical_date' is required for manual DAG runs
            current_time = datetime.now(self.moscow_tz)
            logical_date = current_time.isoformat()

            # Prepare payload with file information AND required logical_date
            dag_payload = {
                "logical_date": logical_date,  # REQUIRED in Airflow 3.0.6+
                "conf": {
                    "file_info": file_info,
                    "file_content": file_content_b64
                }
            }

            # 3. Trigger the DAG
            logger.info("Triggering DAG: %s at %s", self.dag_id, dag_url)
            logger.info("Payload: %s", dag_payload)  # Log payload for debugging (consider removing in production)

            dag_response = requests.post(
                dag_url,
                json=dag_payload,
                headers=headers,
                timeout=30
            )

            logger.info("DAG trigger response status: %d", dag_response.status_code)

            # Check if DAG trigger was successful
            if dag_response.status_code in (200, 201):  # 201 Created is also valid
                logger.info("DAG triggered successfully for file: %s", file_info.get('safe_filename', 'unknown'))
                return True, dag_response.json()
            else:
                logger.error(
                    "DAG trigger failed: %d - %s",
                    dag_response.status_code,
                    dag_response.text
                )
                return False, {
                    "error": f"DAG trigger failed with status {dag_response.status_code}",
                    "details": dag_response.text,
                    "status_code": dag_response.status_code
                }

        except requests.exceptions.Timeout as e:
            logger.error("Timeout connecting to Airflow API: %s", str(e))
            return False, {
                "error": "Timeout connecting to Airflow API",
                "details": str(e)
            }
        except requests.exceptions.ConnectionError as e:
            logger.error("Connection error to Airflow API: %s", str(e))
            return False, {
                "error": "Connection error to Airflow API",
                "details": str(e)
            }
        except requests.exceptions.RequestException as e:
            logger.error("Request error: %s - %s", type(e).__name__, str(e))
            return False, {
                "error": f"Request error: {type(e).__name__}",
                "details": str(e)
            }
        except ValueError as e:
            # This catches JSON decode errors
            logger.error("Invalid JSON response from Airflow API: %s", str(e))
            return False, {
                "error": "Invalid response from Airflow API",
                "details": str(e)
            }
        except Exception as e:
            # Catch any other unexpected exceptions
            logger.error(
                "Unexpected error: %s - %s",
                type(e).__name__,
                str(e),
                exc_info=True
            )
            return False, {
                "error": f"Unexpected error: {type(e).__name__}",
                "details": str(e)
            }

    def _get_airflow_jwt(self) -> str:
        """Return an Airflow JWT for read-only status requests."""
        token_response = requests.post(
            f"{self.airflow_api_url}/auth/token",
            json={
                "username": self.airflow_user,
                "password": self.airflow_password,
            },
            timeout=15,
        )

        if token_response.status_code not in (200, 201):
            raise RuntimeError(
                f"Airflow authentication failed: "
                f"HTTP {token_response.status_code}"
            )

        token_data = token_response.json()
        jwt_token = (
            token_data.get('access_token')
            or token_data.get('token')
            or token_data.get('jwt')
        )
        if not jwt_token:
            raise RuntimeError("No access token in Airflow response")

        return jwt_token

    def get_airflow_task_result(
        self,
        dag_run_id: str,
        task_id: str,
    ) -> Tuple[Optional[Dict[str, Any]], Any]:
        """
        Return the DAG Run state and a task's XCom return_value.

        Returns:
            Tuple of (dag_run_data, xcom_value). xcom_value is None when
            the task has not published its result yet.
        """
        try:
            jwt_token = self._get_airflow_jwt()
            headers = {"Authorization": f"Bearer {jwt_token}"}

            dag_run_url = (
                f"{self.airflow_api_url}/api/v2/dags/"
                f"{quote(self.dag_id, safe='')}/dagRuns/"
                f"{quote(dag_run_id, safe='')}"
            )
            dag_response = requests.get(
                dag_run_url,
                headers=headers,
                timeout=15,
            )
            if dag_response.status_code != 200:
                raise RuntimeError(
                    f"Cannot read DAG Run: HTTP "
                    f"{dag_response.status_code}"
                )

            dag_run_data = dag_response.json()
            if not isinstance(dag_run_data, dict):
                raise ValueError("Invalid DAG Run response format")

            xcom_url = (
                f"{dag_run_url}/taskInstances/"
                f"{quote(task_id, safe='')}/xcomEntries/return_value"
            )
            xcom_response = requests.get(
                xcom_url,
                headers=headers,
                timeout=15,
            )

            # The task has not produced return_value yet.
            if xcom_response.status_code == 404:
                return dag_run_data, None

            if xcom_response.status_code != 200:
                raise RuntimeError(
                    f"Cannot read task XCom: HTTP "
                    f"{xcom_response.status_code}"
                )

            xcom_data = xcom_response.json()
            if not isinstance(xcom_data, dict):
                raise ValueError("Invalid XCom response format")

            return dag_run_data, xcom_data.get('value')

        except (
            requests.exceptions.RequestException,
            RuntimeError,
            ValueError,
        ) as exc:
            logger.error(
                "Failed to read Airflow task result for DAG Run %s: %s",
                dag_run_id,
                exc,
                exc_info=True,
            )
            return None, None

    # ========================================================================
    # UPLOAD REQUEST PROCESSING
    # ========================================================================

    def process_upload(self) -> Tuple[Dict[str, Any], int]:
        """
        Process an Excel file upload request entirely in memory.

        Comprehensive upload process:
        1. Basic validation (file presence, size, extension)
        2. Read file into memory
        3. Virus scan via ClamAV stream (if available)
        4. Generate unique filename
        5. Excel content validation from memory (macros, encryption, structure)
        6. Store metadata in memory
        7. Trigger Airflow DAG with base64-encoded content

        Expects the current Flask request to contain a 'file' field in
        request.files (multipart/form-data).

        Returns:
            Tuple[Dict[str, Any], int]:
                - Dict: Response payload with:
                    - message: Success/failure message
                    - file: File metadata (safe_filename, original, size, hash, etc.)
                    - dag_triggered: Boolean indicating DAG trigger status
                    - dag: DAG run response if successful
                    - warning/dag_error: Optional warnings if DAG trigger fails
                    - The stored file metadata additionally contains
                      dag_run_id, dag_id and processing_status after a
                      successful DAG trigger
                - int: HTTP status code:
                    - 200: Complete success
                    - 207: Partial success (file validated but DAG not triggered)
                    - 400: Validation error or virus detected
                    - 413: File too large
                    - 500: Server error
        """
        start_time = time.time()

        try:
            if 'file' not in request.files:
                return {'error': 'No file provided'}, 400

            file = request.files['file']
            if not file.filename:
                return {'error': 'No file selected'}, 400

            # Validate
            is_valid, error_msg, file_info, status_code = self.validate_file(file)
            if not is_valid:
                return {'error': error_msg}, status_code

            # Initialize file_info if None
            if file_info is None:
                file_info = {}

            # Read into memory
            file_content = file.read()
            file_content_b64 = base64.b64encode(file_content).decode('utf-8')

            logger.info("File encoded to base64: %d chars", len(file_content_b64))

            file_size = len(file_content)

            # Virus scan
            if clamav_scanner.is_available():
                is_clean, scan_result = clamav_scanner.scan_stream(file_content, file.filename)
                if not is_clean:
                    logger.error("VIRUS DETECTED: %s", scan_result)
                    return {'error': 'File rejected: virus detected', 'virus': scan_result}, 400

            # Generate unique filename
            safe_filename, timestamp, unique_id = self.generate_unique_filename(file.filename)

            # Validate Excel from memory
            is_valid_content, content_error, content_info = \
                self.validate_excel_content_from_bytes(file_content)
            if not is_valid_content:
                return {'error': content_error}, 400

            # Check if content_info is not None before update
            if content_info:
                file_info.update(content_info)

            # Prepare metadata (NO FILE PATHS!)
            file_metadata = {
                'safe_filename': safe_filename,
                'timestamp': timestamp,
                'unique_id': unique_id,
                'original_filename': file.filename,
                'file_size': file_size,
                'file_hash': file_info.get('file_hash'),
                'sheets': file_info.get('sheets', []),
                'total_rows': file_info.get('total_rows', 0),
                'has_macros': file_info.get('has_macros', False),
                'format': file_info.get('format', 'unknown'),
                'upload_duration_ms': int((time.time() - start_time) * 1000)
            }

            # Store metadata
            self.metadata_store.add(unique_id, file_metadata)

            # Trigger DAG
            dag_success, dag_response = self.trigger_airflow_dag(file_metadata, file_content_b64)

            if dag_success and dag_response:
                file_metadata['dag_run_id'] = dag_response.get('dag_run_id')
                file_metadata['dag_id'] = dag_response.get(
                    'dag_id', self.dag_id
                )
                file_metadata['processing_status'] = dag_response.get(
                    'state', 'running'
                )
                # Update the existing entry with the triggered DAG Run ID.
                self.metadata_store.add(unique_id, file_metadata)

            response_data = {
                'message': 'File uploaded successfully (streaming mode)',
                'file': {
                    'safe_filename': safe_filename,
                    'original_filename': file.filename,
                    'file_size': file_size,
                    'upload_time': timestamp,
                    'unique_id': unique_id,
                    'sheets': file_info.get('sheets', []),
                    'total_rows': file_info.get('total_rows', 0),
                    'format': file_info.get('format', 'unknown'),
                    'file_hash': file_info.get('file_hash')
                },
                'dag_triggered': dag_success
            }

            if dag_success:
                response_data['dag'] = dag_response
                return response_data, 200

            response_data['warning'] = 'File uploaded but DAG trigger failed'
            response_data['dag_error'] = dag_response
            return response_data, 207

        except MemoryError:
            return {'error': 'File too large to process'}, 413
        except Exception as e:
            logger.error("Upload failed: %s", str(e), exc_info=True)
            return {'error': f'Upload failed: {str(e)}'}, 500

    # ========================================================================
    # HEALTH AND METADATA HELPERS
    # ========================================================================

    def get_health_data(self) -> Dict[str, Any]:
        """
        Build the health check payload for monitoring and container orchestration.

        Returns:
            Dict[str, Any]: Dictionary with:
                - status: healthy if service is operational
                - service: Service display name
                - timestamp: Current ISO timestamp
                - environment: Current environment (development/production)
                - streaming_mode: Always True (indicates no disk persistence)
                - dag_id: DAG that will be triggered after upload
                - clamav_available: ClamAV service status
        """
        return {
            'status': 'healthy',
            'service': self.SERVICE_NAME,
            'timestamp': datetime.now().isoformat(),
            'environment': self.flask_env,
            'streaming_mode': True,
            'dag_id': self.dag_id,
            'clamav_available': clamav_scanner.is_available()
        }

    def get_file_metadata(self, file_id: str) -> Tuple[Dict[str, Any], int]:
        """
        Retrieve metadata for a previously uploaded file by ID.

        Args:
            file_id (str): Unique identifier returned from upload

        Returns:
            Tuple[Dict[str, Any], int]:
                - Dict: File metadata payload or error message
                - int: HTTP status code (200 if found, 404 otherwise)
        """
        metadata = self.metadata_store.get(file_id)
        if metadata:
            return {'file': metadata}, 200
        return {'error': 'File not found or expired'}, 404

    def get_file_status_data(self, file_id: str) -> Tuple[Dict[str, Any], int]:
        """
        Check if an uploaded file still exists (always true in streaming mode).

        Args:
            file_id (str): Unique identifier returned from upload

        Returns:
            Tuple[Dict[str, Any], int]:
                - Dict: Dictionary with:
                    - file_id: Requested file ID
                    - exists: Always True (files are processed in memory)
                    - metadata: Complete metadata if file exists
                - int: HTTP status code (200 if found, 404 otherwise)
        """
        metadata = self.metadata_store.get(file_id)
        if not metadata:
            return {'error': 'File not found'}, 404
        return {
            'file_id': file_id,
            'exists': True,
            'metadata': metadata
        }, 200


# ============================================================================
# PUBLIC INTERFACE
# ============================================================================

__all__ = [
    'BaseUploadAPI',
    'FileMetadataStore',
]
