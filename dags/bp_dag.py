# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position

"""
Orchestrating ETL Pipeline DAG for Material Flow Table Database.

This module defines a comprehensive Airflow DAG that orchestrates a complete
ETL (Extract, Transform, Load) pipeline for technical changes of parts data (Breakpoint).
The pipeline processes Excel-based technical changes of parts data, transforms it, 
and loads it into a PostgreSQL database with proper referential integrity.

Version: 2.2.1
Compatibility: Python 3.14.4+, Apache Airflow 3.0.6+
Maintainer: PLD Engineering Center
Created: 2026-08-04
Last Modified: 2026-12-17
Status: Production Ready
License: MIT
"""
# Standard library imports
import base64
from pathlib import Path
import sys
from datetime import datetime, timedelta
from polars import DataFrame
import pytz

# Third-party imports
# import polars as pl
from airflow.exceptions import AirflowSkipException
from airflow.sdk import DAG, dag, task, get_current_context


# The relative path to the root project directory
try:
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
except NameError:
    # If __file__ is not defined (in exec() or interactive mode)
    PROJECT_ROOT = Path("/opt/airflow")

# Add the project path to sys.path
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Local imports
from config import get_logger

# Logger setup
logger = get_logger(__name__)

# Timezone setup
moscow_tz = pytz.timezone('Europe/Moscow')

# DAG configuration
@dag(
    dag_id="bp_etl_pipeline",
    schedule=None,
    start_date=datetime(2026, 2, 7, tzinfo=moscow_tz),
    end_date=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        'owner': 'airflow',
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
        'depends_on_past': False,
    },
    tags=['etl', 'manufacturing', 'postgres', 'triggered']
)

def bp_etl_pipeline():
    """
    Breakpoint ETL pipeline triggered by file upload API.
        
    Triggered automatically after successful file upload via upload-bp-excel endpoint.
    Processes Excel files containing Breakpoint data with comprehensive validation.
    """
    # ========== EXTRACT PHASE ==========
    # Extract data for main Dataframe
    @task(task_id="extract_main_data")
    def extract_main_data() -> str:
        """
        Task extracts raw main data from Excel content provided by upload API.

        Receives base64-encoded file content from upload_api via DAG run conf,
        decodes it to bytes, and creates the main Polars DataFrame.
        All processing is done in memory - no disk I/O.
        """
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        from dags.common.serializer import serialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.extractor import create_main_df  # pylint: disable=import-outside-toplevel

        context = get_current_context()

        dag_run = context.get('dag_run')
        if not dag_run or not dag_run.conf:
            error_msg = "No configuration provided. DAG must be triggered with file information."
            logger.error(error_msg)
            raise AirflowSkipException(error_msg)

        conf = dag_run.conf

        # Logging metadata from upload_api
        logger.info("=" * 60)
        logger.info("PROCESSING FILE FROM UPLOAD API (STREAMING MODE)")
        logger.info("=" * 60)
        logger.info("File ID: %s", conf.get('unique_id', 'N/A'))
        logger.info("Original filename: %s", conf.get('original_filename', 'N/A'))
        logger.info("Upload timestamp: %s", conf.get('upload_timestamp', 'N/A'))
        logger.info("File hash: %s", conf.get('file_hash', 'N/A'))
        logger.info("Total rows: %s", conf.get('total_rows', 'N/A'))
        logger.info("File format: %s", conf.get('file_format', 'N/A'))
        logger.info("File size: %s bytes", conf.get('file_size', 'N/A'))

        # Get the file content from the configuration (base64 encoded)
        file_content_b64 = conf.get('file_content')
        if not file_content_b64:
            error_msg = "No file_content provided in DAG run configuration"
            logger.error(error_msg)
            raise ValueError(error_msg)

        # Decode base64 to bytes
        try:
            file_content = base64.b64decode(file_content_b64)
            logger.info("Successfully decoded file content: %d bytes", len(file_content))
        except Exception as e:
            logger.error("Failed to decode base64 file content: %s", str(e))
            raise ValueError(f"Invalid base64 file content: {str(e)}") from e

        # Saving metadata in XCom for future tasks
        ti = context.get('ti')
        if ti:
            ti.xcom_push(key='file_metadata', value=conf)
        else:
            logger.warning("Could not get task instance from context")

        logger.info("Extracting main data from memory (streaming mode)")

        # Pass bytes directly to create_main_df (streaming mode, fixed sheet)
        main_df = create_main_df(file_content, sheet_name='breakpoint')

        logger.info(
            "Successfully extracted main data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            main_df.height,
            main_df.width,
            ', '.join(main_df.columns),
        )

        serialized_main_df = serialize_df(main_df)

        logger.debug(
            "Serialized main data to %d bytes.",
            len(serialized_main_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_main_df_b64 = base64.b64encode(serialized_main_df).decode('utf-8')
        logger.debug(
            "Encoded serialized data to base64: %d chars.",
            len(serialized_main_df_b64)
        )

        return serialized_main_df_b64


    # Extract data for core entity tables.
    @task(task_id="extract_breakpoint_data")
    def extract_breakpoint_data(
        serialized_main_df_b64: str
    ) -> str:
        """Task extracts raw breakpoint-specific data"""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        from config.columns_config import BREAKPOINT_COLS  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.extractor import create_specialized_df  # pylint: disable=import-outside-toplevel

        logger.info(
            "Extracting breakpoint data..."
        )
        # Decoding base64 → bytes
        serialized_main_df = base64.b64decode(serialized_main_df_b64)

        # Deserialize the DataFrame from bytes
        main_df = deserialize_df(serialized_main_df)

        raw_breakpoint_df: DataFrame = create_specialized_df(main_df, BREAKPOINT_COLS)

        logger.info(
            "Successfully extracted breakpoint data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            raw_breakpoint_df.height,
            raw_breakpoint_df.width,
            ', '.join(raw_breakpoint_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_raw_breakpoint_df = serialize_df(raw_breakpoint_df)
        logger.debug(
            "Serialized breakpoint data to %d bytes.",
            len(serialized_raw_breakpoint_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_raw_breakpoint_df_b64 = base64.b64encode(serialized_raw_breakpoint_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_raw_breakpoint_df_b64))

        return serialized_raw_breakpoint_df_b64


    @task(task_id="extract_parts_before_data")
    def extract_parts_before_data(
        serialized_main_df_b64: str
    ) -> str:
        """Task extracts raw parts-before-specific data"""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        from config.columns_config import PART_BEFORE_COLS  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.extractor import create_specialized_df  # pylint: disable=import-outside-toplevel

        logger.info(
            "Extracting parts-before data..."
        )
        # Decoding base64 → bytes
        serialized_main_df = base64.b64decode(serialized_main_df_b64)

        # Deserialize the DataFrame from bytes
        main_df = deserialize_df(serialized_main_df)

        raw_parts_before_df: DataFrame = create_specialized_df(main_df, PART_BEFORE_COLS)

        logger.info(
            "Successfully extracted parts-before data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            raw_parts_before_df.height,
            raw_parts_before_df.width,
            ', '.join(raw_parts_before_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_raw_parts_before_df = serialize_df(raw_parts_before_df)
        logger.debug(
            "Serialized parts-before data to %d bytes.",
            len(serialized_raw_parts_before_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_raw_parts_before_df_b64 = base64.b64encode(serialized_raw_parts_before_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_raw_parts_before_df_b64))

        return serialized_raw_parts_before_df_b64


    @task(task_id="extract_parts_after_data")
    def extract_parts_after_data(
        serialized_main_df_b64: str
    ) -> str:
        """Task extracts raw parts-after-specific data"""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        from config.columns_config import PART_AFTER_COLS  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.extractor import create_specialized_df  # pylint: disable=import-outside-toplevel

        logger.info(
            "Extracting parts-after data..."
        )
        # Decoding base64 → bytes
        serialized_main_df = base64.b64decode(serialized_main_df_b64)

        # Deserialize the DataFrame from bytes
        main_df = deserialize_df(serialized_main_df)

        raw_parts_after_df: DataFrame = create_specialized_df(main_df, PART_AFTER_COLS)

        logger.info(
            "Successfully extracted parts-after data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            raw_parts_after_df.height,
            raw_parts_after_df.width,
            ', '.join(raw_parts_after_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_raw_parts_after_df = serialize_df(raw_parts_after_df)
        logger.debug(
            "Serialized parts-after data to %d bytes.",
            len(serialized_raw_parts_after_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_raw_parts_after_df_b64 = base64.b64encode(serialized_raw_parts_after_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_raw_parts_after_df_b64))

        return serialized_raw_parts_after_df_b64


    # Extract data for junction tables (many-to-many relationships)
    @task(task_id="extract_parts_to_breakpoint_data")
    def extract_parts_to_breakpoint_data(
        serialized_main_df_b64: str
    ) -> str:
        """Task extracts raw parts-to-breakpoint-specific data"""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        from config.columns_config import PART_TO_BREAKPOINT_COLS  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.extractor import create_specialized_df  # pylint: disable=import-outside-toplevel

        logger.info(
            "Extracting parts-to-breakpoint-specific data..."
        )
        # Decoding base64 → bytes
        serialized_main_df = base64.b64decode(serialized_main_df_b64)

        # Deserialize the DataFrame from bytes
        main_df = deserialize_df(serialized_main_df)

        raw_parts_to_breakpoint_df: DataFrame = create_specialized_df(main_df, PART_TO_BREAKPOINT_COLS)

        logger.info(
            "Successfully extracted parts-to-breakpoint data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            raw_parts_to_breakpoint_df.height,
            raw_parts_to_breakpoint_df.width,
            ', '.join(raw_parts_to_breakpoint_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_raw_parts_to_breakpoint_df = serialize_df(raw_parts_to_breakpoint_df)
        logger.debug(
            "Serialized parts-to-breakpoint data to %d bytes.",
            len(serialized_raw_parts_to_breakpoint_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_raw_parts_to_breakpoint_df_b64 = base64.b64encode(serialized_raw_parts_to_breakpoint_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_raw_parts_to_breakpoint_df_b64))

        return serialized_raw_parts_to_breakpoint_df_b64


    # ========== TRANSFORM PHASE ==========
    # Transform data for core entity tables.
    @task(task_id="transform_breakpoint_data")
    def transform_breakpoint_data(
        serialized_raw_breakpoint_df_b64: str
    ) -> str:
        """Transform breakpoint data with text cleaning, ENUM validation and deduplication."""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        import polars as pl  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.transformer import (  # pylint: disable=import-outside-toplevel
            columns_to_lowercase,
            convert_to_string,
            basic_clean_text,
        )
        from dags.common.enum_validator import enum_validate_all  # pylint: disable=import-outside-toplevel

        logger.info(
            "Transforming breakpoint data..."
        )

        # Decoding base64 → bytes
        serialized_raw_breakpoint_df = base64.b64decode(serialized_raw_breakpoint_df_b64)

        # Deserialize the DataFrame from bytes
        breakpoint_df = deserialize_df(serialized_raw_breakpoint_df)

        # Drop rows where all values are missing/NaN
        breakpoint_df = breakpoint_df.filter(pl.any_horizontal(pl.all().is_not_null()))

        str_cols = [
            'BP_NO',
            'BATCH_PLAN',
            'BATCH_FACT',
            'BATCH_FEEDBACK',
            'DESCRIPTION',
            'SOLUTION',
            'COMMENTS',
        ]

        # Free-text columns keep Cyrillic as-is (Russian feedback/notes);
        # identifiers (bp_no, batch_plan, batch_fact) keep the mapping
        free_text_cols = {'BATCH_FEEDBACK', 'DESCRIPTION', 'SOLUTION', 'COMMENTS'}

        # Apply converting and basic cleaning text (basic_clean_text keeps hyphens)
        for col in str_cols:
            breakpoint_df = convert_to_string(breakpoint_df, col)
            breakpoint_df = basic_clean_text(
                breakpoint_df, col, map_cyrillic=col not in free_text_cols
            )

        # ENUM columns: only convert + basic cleaning (validation below)
        for col in ['STATUS', 'BOM_PRODUCT_CODE']:
            breakpoint_df = convert_to_string(breakpoint_df, col)
            breakpoint_df = basic_clean_text(breakpoint_df, col)

        # CHANGE_DATE → ISO string (parsed by the loader via datetime.fromisoformat)
        breakpoint_df = convert_to_string(breakpoint_df, 'CHANGE_DATE')

        # Convert all column names to lowercase
        transformed_breakpoint_df = columns_to_lowercase(breakpoint_df)

        # Language-split columns (database v2.3.0): the breakpoint_data
        # source file is already translated into Russian
        transformed_breakpoint_df = transformed_breakpoint_df.rename({
            'description': 'description_ru',
            'solution': 'solution_ru',
        })

        # Validate ENUM columns ('status', 'bom_product_code') AFTER cleaning
        transformed_breakpoint_df = enum_validate_all(transformed_breakpoint_df)

        # Breakpoint-level attributes are constant per bp_no → one row per breakpoint
        transformed_breakpoint_df = transformed_breakpoint_df.unique(subset=['bp_no'], keep='first')

        logger.info(
            "Successfully transformed breakpoint data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            transformed_breakpoint_df.height,
            transformed_breakpoint_df.width,
            ', '.join(transformed_breakpoint_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_transformed_breakpoint_df = serialize_df(transformed_breakpoint_df)
        logger.debug(
            "Serialized transformed breakpoint data to %d bytes.",
            len(serialized_transformed_breakpoint_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_transformed_breakpoint_df_b64 = base64.b64encode(serialized_transformed_breakpoint_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_transformed_breakpoint_df_b64))

        return serialized_transformed_breakpoint_df_b64


    @task(task_id="transform_parts_before_data")
    def transform_parts_before_data(
        serialized_raw_parts_before_df_b64: str
    ) -> str:
        """Transform parts-before (old parts) data with cleaning, type conversion and deduplication."""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        import polars as pl  # pylint: disable=import-outside-toplevel
        from config.columns_config import PART_BEFORE_COLS  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.transformer import (  # pylint: disable=import-outside-toplevel
            columns_to_lowercase,
            convert_to_string,
            convert_to_int64,
            convert_to_float,
            basic_clean_text,
            advanced_clean_text,
            pinyin_conversion,
        )
        from dags.common.enum_validator import enum_validate_all  # pylint: disable=import-outside-toplevel

        logger.info(
            "Transforming parts-before data..."
        )

        # Decoding base64 → bytes
        serialized_raw_parts_before_df = base64.b64decode(serialized_raw_parts_before_df_b64)

        # Deserialize the DataFrame from bytes
        parts_before_df = deserialize_df(serialized_raw_parts_before_df)

        # Drop rows where all values are missing/NaN
        parts_before_df = parts_before_df.filter(pl.any_horizontal(pl.all().is_not_null()))

        # Text columns: basic cleaning keeps hyphens (part numbers!);
        # INTERCHANGEABLE / PRODUCTION_PART_DISPOSAL are free text - Cyrillic preserved
        free_text_cols = {'INTERCHANGEABLE', 'PRODUCTION_PART_DISPOSAL'}
        str_cols = [
            'PART_NO_BEFORE',
            'CONFIGURATION',
            'INTERCHANGEABLE',
            'PRODUCTION_PART_DISPOSAL',
        ]
        for col in str_cols:
            parts_before_df = convert_to_string(parts_before_df, col)
            parts_before_df = basic_clean_text(
                parts_before_df, col, map_cyrillic=col not in free_text_cols
            )

        # Supplier name: same normalization chain as mft_dag (shared supplier_data table);
        # map_cyrillic=False protects the basic_clean_text fallback
        parts_before_df = convert_to_string(parts_before_df, 'SUPPLIER_NAME_BEFORE')
        parts_before_df = advanced_clean_text(
            parts_before_df, 'SUPPLIER_NAME_BEFORE', map_cyrillic=False
        )
        parts_before_df = pinyin_conversion(parts_before_df, 'SUPPLIER_NAME_BEFORE')

        # Integer columns (dimensions)
        int_cols = [
            'BOX_LENGTH_BEFORE_MM',
            'BOX_WIDTH_BEFORE_MM',
            'BOX_HEIGHT_BEFORE_MM',
            'PALLET_LENGTH_BEFORE_MM',
            'PALLET_WIDTH_BEFORE_MM',
            'PALLET_HEIGHT_BEFORE_MM',
        ]
        for col in int_cols:
            parts_before_df = convert_to_int64(parts_before_df, col)

        # Float columns (stock quantities, coordinates)
        float_cols = [
            'QUANTITY_PARTS_IN_SS',
            'QUANTITY_BATCHES_IN_SS',
            'SUPPLIER_LATITUDE_BEFORE',
            'SUPPLIER_LONGITUDE_BEFORE',
        ]
        for col in float_cols:
            parts_before_df = convert_to_float(parts_before_df, col)

        # Removing duplicates across all PART_BEFORE_COLS
        transformed_parts_before_df = parts_before_df.unique(subset=PART_BEFORE_COLS, keep='first')

        # Convert all column names to lowercase
        transformed_parts_before_df = columns_to_lowercase(transformed_parts_before_df)

        # Validate ENUM columns ('configuration') AFTER cleaning
        transformed_parts_before_df = enum_validate_all(transformed_parts_before_df)

        logger.info(
            "Successfully transformed parts-before data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            transformed_parts_before_df.height,
            transformed_parts_before_df.width,
            ', '.join(transformed_parts_before_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_transformed_parts_before_df = serialize_df(transformed_parts_before_df)
        logger.debug(
            "Serialized transformed parts-before data to %d bytes.",
            len(serialized_transformed_parts_before_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_transformed_parts_before_df_b64 = base64.b64encode(serialized_transformed_parts_before_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_transformed_parts_before_df_b64))

        return serialized_transformed_parts_before_df_b64


    @task(task_id="transform_parts_after_data")
    def transform_parts_after_data(
        serialized_raw_parts_after_df_b64: str
    ) -> str:
        """Transform parts-after (new parts) data with cleaning, type conversion and deduplication."""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        import polars as pl  # pylint: disable=import-outside-toplevel
        from config.columns_config import PART_AFTER_COLS  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.transformer import (  # pylint: disable=import-outside-toplevel
            columns_to_lowercase,
            convert_to_string,
            convert_to_int64,
            convert_to_float,
            basic_clean_text,
            advanced_clean_text,
            pinyin_conversion,
        )
        from dags.common.enum_validator import enum_validate_all  # pylint: disable=import-outside-toplevel

        logger.info(
            "Transforming parts-after data..."
        )

        # Decoding base64 → bytes
        serialized_raw_parts_after_df = base64.b64decode(serialized_raw_parts_after_df_b64)

        # Deserialize the DataFrame from bytes
        parts_after_df = deserialize_df(serialized_raw_parts_after_df)

        # Drop rows where all values are missing/NaN
        parts_after_df = parts_after_df.filter(pl.any_horizontal(pl.all().is_not_null()))

        # Text columns: basic cleaning keeps hyphens (part numbers, workcenter codes!);
        # free-text columns keep Cyrillic as-is
        free_text_cols = {'PART_NAME_AFTER', 'WORKCENTER_NAME_AFTER', 'COLOR_NAME'}
        str_cols = [
            'PART_NO_AFTER',
            'PART_NAME_AFTER',
            'WORKCENTER_CODE_AFTER',
            'WORKCENTER_NAME_AFTER',
            'COLOR_CODE',
            'COLOR_NAME',
        ]
        for col in str_cols:
            parts_after_df = convert_to_string(parts_after_df, col)
            parts_after_df = basic_clean_text(
                parts_after_df, col, map_cyrillic=col not in free_text_cols
            )

        # ENUM columns: only convert + basic cleaning (validation below)
        enum_cols = [
            'WORKSHOP_CODE_AFTER',
            'WORKSHOP_NAME_AFTER',
            'BOX_TYPE_AFTER',
            'PALLET_TYPE_AFTER',
            'LOCALIZATION_AFTER',
        ]
        for col in enum_cols:
            parts_after_df = convert_to_string(parts_after_df, col)
            parts_after_df = basic_clean_text(parts_after_df, col)

        # Supplier fields: same normalization chain as mft_dag (shared supplier_data table)
        supplier_cols = [
            'SUPPLIER_NAME_AFTER',
            'SUPPLIER_LOCATION_AFTER',
            'SUPPLIER_CITY_AFTER',
            'SUPPLIER_STREET_AFTER',
            'SUPPLIER_BUILDING_AFTER',
        ]
        for col in supplier_cols:
            parts_after_df = convert_to_string(parts_after_df, col)
            # Free text: map_cyrillic=False protects the basic_clean_text fallback
            parts_after_df = advanced_clean_text(parts_after_df, col, map_cyrillic=False)
            parts_after_df = pinyin_conversion(parts_after_df, col)

        # Integer columns (quantities, dimensions, stacking)
        int_cols = [
            'QUANTITY_PER_VEHICLE_AFTER',
            'QUANTITY_PER_BOX_AFTER',
            'BOX_LENGTH_AFTER_MM',
            'BOX_WIDTH_AFTER_MM',
            'BOX_HEIGHT_AFTER_MM',
            'BOX_STACKING_AFTER_UNITS',
            'BOXES_PER_PALLET_AFTER_UNITS',
            'PALLET_LENGTH_AFTER_MM',
            'PALLET_WIDTH_AFTER_MM',
            'PALLET_HEIGHT_AFTER_MM',
            'PALLET_STACKING_AFTER_UNITS',
        ]
        for col in int_cols:
            parts_after_df = convert_to_int64(parts_after_df, col)

        # Float columns (weights, coordinates)
        float_cols = [
            'PART_NET_WEIGHT_AFTER_KG',
            'BOX_NET_WEIGHT_AFTER_KG',
            'PALLET_GROSS_WEIGHT_AFTER_KG',
            'SUPPLIER_LATITUDE_AFTER',
            'SUPPLIER_LONGITUDE_AFTER',
        ]
        for col in float_cols:
            parts_after_df = convert_to_float(parts_after_df, col)

        # Removing duplicates across all PART_AFTER_COLS
        transformed_parts_after_df = parts_after_df.unique(subset=PART_AFTER_COLS, keep='first')

        # Convert all column names to lowercase
        transformed_parts_after_df = columns_to_lowercase(transformed_parts_after_df)

        # Validate ENUM columns AFTER cleaning
        transformed_parts_after_df = enum_validate_all(transformed_parts_after_df)

        logger.info(
            "Successfully transformed parts-after data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            transformed_parts_after_df.height,
            transformed_parts_after_df.width,
            ', '.join(transformed_parts_after_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_transformed_parts_after_df = serialize_df(transformed_parts_after_df)
        logger.debug(
            "Serialized transformed parts-after data to %d bytes.",
            len(serialized_transformed_parts_after_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_transformed_parts_after_df_b64 = base64.b64encode(serialized_transformed_parts_after_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_transformed_parts_after_df_b64))

        return serialized_transformed_parts_after_df_b64


    @task(task_id="transform_part_to_breakpoint_data")
    def transform_part_to_breakpoint_data(
        serialized_raw_parts_to_breakpoint_df_b64: str
    ) -> str:
        """Transform part-to-breakpoint identification columns with cleaning and ENUM validation."""
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        import polars as pl  # pylint: disable=import-outside-toplevel
        from config.columns_config import PART_TO_BREAKPOINT_COLS  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.common.transformer import (  # pylint: disable=import-outside-toplevel
            columns_to_lowercase,
            convert_to_string,
            basic_clean_text,
        )
        from dags.common.enum_validator import enum_validate_all  # pylint: disable=import-outside-toplevel

        logger.info(
            "Transforming parts-to-breakpoint data..."
        )

        # Decoding base64 → bytes
        serialized_raw_ptb_df = base64.b64decode(serialized_raw_parts_to_breakpoint_df_b64)

        # Deserialize the DataFrame from bytes
        ptb_df = deserialize_df(serialized_raw_ptb_df)

        # Drop rows where all values are missing/NaN
        ptb_df = ptb_df.filter(pl.any_horizontal(pl.all().is_not_null()))

        # All columns are strings; ENUM columns (BOM_PRODUCT_CODE, CONFIGURATION)
        # get only basic cleaning (validation below)
        for col in PART_TO_BREAKPOINT_COLS:
            ptb_df = convert_to_string(ptb_df, col)
            ptb_df = basic_clean_text(ptb_df, col)

        # Normalize 'no data' placeholders in identification columns to NULL:
        # the action type (ADD/DELETE/UPDATE/REPLACE) is determined by NULL pattern
        for col in ['PART_NO_BEFORE', 'PART_NO_AFTER', 'BP_NO']:
            ptb_df = ptb_df.with_columns(
                pl.when(pl.col(col) == 'no data')
                .then(None)
                .otherwise(pl.col(col))
                .alias(col)
            )

        # Rows without any part number carry no change → drop
        ptb_df = ptb_df.filter(
            pl.col('PART_NO_BEFORE').is_not_null()
            | pl.col('PART_NO_AFTER').is_not_null()
        )

        # Removing duplicates across all PART_TO_BREAKPOINT_COLS
        transformed_ptb_df = ptb_df.unique(subset=PART_TO_BREAKPOINT_COLS, keep='first')

        # Convert all column names to lowercase
        transformed_ptb_df = columns_to_lowercase(transformed_ptb_df)

        # Validate ENUM columns ('bom_product_code', 'configuration') AFTER cleaning
        transformed_ptb_df = enum_validate_all(transformed_ptb_df)

        logger.info(
            "Successfully transformed parts-to-breakpoint data.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            transformed_ptb_df.height,
            transformed_ptb_df.width,
            ', '.join(transformed_ptb_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_transformed_ptb_df = serialize_df(transformed_ptb_df)
        logger.debug(
            "Serialized transformed parts-to-breakpoint data to %d bytes.",
            len(serialized_transformed_ptb_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_transformed_ptb_df_b64 = base64.b64encode(serialized_transformed_ptb_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_transformed_ptb_df_b64))

        return serialized_transformed_ptb_df_b64


    @task(task_id="assemble_part_to_breakpoint_junction")
    def assemble_part_to_breakpoint_junction(
        serialized_transformed_ptb_df_b64: str,
        serialized_transformed_parts_before_df_b64: str,
        serialized_transformed_parts_after_df_b64: str,
    ) -> str:
        """
        Assemble part_to_breakpoint junction records for the BP loader.

        Joins identification columns (part_to_breakpoint) with old-part
        attributes (parts_before) and new-part attributes (parts_after),
        then renames columns to the bp_loader record contract:
            - workcenter_code_after → workcenter_no_after
            - workshop_code_after   → workshop_after
            - boxes_per_pallet_after_units → box_per_pallet_after
            - part_net_weight_after_kg   → part_weight_kg_after
            - color_code / color_name    → color_code_after / color_name_after
            - box_after / pallet_after   → struct (type, length, width, height)
        """
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        import polars as pl  # pylint: disable=import-outside-toplevel
        from dags.common.serializer import serialize_df, deserialize_df  # pylint: disable=import-outside-toplevel

        logger.info(
            "Assembling part-to-breakpoint junction records..."
        )

        # Deserialize the DataFrames from bytes
        ptb_df = deserialize_df(base64.b64decode(serialized_transformed_ptb_df_b64))
        parts_before_df = deserialize_df(base64.b64decode(serialized_transformed_parts_before_df_b64))
        parts_after_df = deserialize_df(base64.b64decode(serialized_transformed_parts_after_df_b64))

        # Attach new-part attributes by part_no_after (ADD/UPDATE/REPLACE legs)
        junction_df = ptb_df.join(parts_after_df, on='part_no_after', how='left')

        # Attach old-part attributes by part_no_before (DELETE/UPDATE/REPLACE legs).
        # 'configuration' comes from the junction itself; the duplicated column
        # from parts_before gets the '_right' suffix and is dropped below.
        junction_df = junction_df.join(
            parts_before_df.drop('configuration'),
            on='part_no_before',
            how='left',
        )

        # Composite packaging keys as structs (type, length, width, height) —
        # parsed by bp_loader._parse_composite_key (dict interface)
        junction_df = junction_df.with_columns([
            pl.when(
                pl.col('box_type_after').is_not_null()
                & pl.col('box_length_after_mm').is_not_null()
                & pl.col('box_width_after_mm').is_not_null()
                & pl.col('box_height_after_mm').is_not_null()
            ).then(
                pl.struct(
                    pl.col('box_type_after').alias('type'),
                    pl.col('box_length_after_mm').alias('length'),
                    pl.col('box_width_after_mm').alias('width'),
                    pl.col('box_height_after_mm').alias('height'),
                )
            ).otherwise(None).alias('box_after'),
            pl.when(
                pl.col('pallet_type_after').is_not_null()
                & pl.col('pallet_length_after_mm').is_not_null()
                & pl.col('pallet_width_after_mm').is_not_null()
                & pl.col('pallet_height_after_mm').is_not_null()
            ).then(
                pl.struct(
                    pl.col('pallet_type_after').alias('type'),
                    pl.col('pallet_length_after_mm').alias('length'),
                    pl.col('pallet_width_after_mm').alias('width'),
                    pl.col('pallet_height_after_mm').alias('height'),
                )
            ).otherwise(None).alias('pallet_after'),
        ])

        # Rename to the bp_loader record contract
        junction_df = junction_df.rename({
            'workcenter_code_after': 'workcenter_no_after',
            'workshop_code_after': 'workshop_after',
            'boxes_per_pallet_after_units': 'box_per_pallet_after',
            'part_net_weight_after_kg': 'part_weight_kg_after',
            'color_code': 'color_code_after',
            'color_name': 'color_name_after',
        })

        # Final junction record contract (input of bp_loader.load_bp_pipeline)
        junction_df = junction_df.select([
            # Identification
            'part_no_before',
            'part_no_after',
            'bp_no',
            'bom_product_code',
            'configuration',
            # New-part attributes
            'part_name_after',
            'part_weight_kg_after',
            'quantity_per_vehicle_after',
            'supplier_name_after',
            'localization_after',
            'workshop_after',
            'workshop_name_after',
            'workcenter_no_after',
            'workcenter_name_after',
            'color_code_after',
            'color_name_after',
            'box_after',
            'pallet_after',
            'quantity_per_box_after',
            'box_per_pallet_after',
            # Old-part payload (part_to_breakpoint history fields)
            'supplier_name_before',
            'interchangeable',
            'production_part_disposal',
            'quantity_parts_in_ss',
            'quantity_batches_in_ss',
        ])

        logger.info(
            "Successfully assembled junction records.\n"
            "Shape: %d rows, %d columns.\n"
            "Columns: %s.",
            junction_df.height,
            junction_df.width,
            ', '.join(junction_df.columns),
        )

        # Serializing the DataFrame to bytes
        serialized_junction_df = serialize_df(junction_df)
        logger.debug(
            "Serialized junction data to %d bytes.",
            len(serialized_junction_df)
        )

        # Converting bytes → base64 string for XCom
        serialized_junction_df_b64 = base64.b64encode(serialized_junction_df).decode('utf-8')
        logger.debug("Encoded to base64: %d chars", len(serialized_junction_df_b64))

        return serialized_junction_df_b64


    # ========== LOADING PHASE ==========
    # The BP loader processes breakpoints in per-breakpoint transactions:
    # classification (ChangeClassifier) and ID mapping (BPObjectMapper)
    # run inside bp_loader, the DAG only passes the two DataFrames.
    @task(task_id="load_bp_data")
    def load_bp_data(
        serialized_transformed_breakpoint_df_b64: str,
        serialized_junction_df_b64: str,
    ) -> dict:
        """
        Load BP pipeline data according to each breakpoint's status.

        Closed breakpoints are applied automatically. Approved and published
        breakpoints are loaded with inactive staged PartToModel links and do
        not change current production data. Each breakpoint result is logged
        and returned through XCom for bp_upload_api status reporting.

        Per-breakpoint transactions: a failed breakpoint is rolled back
        without affecting the others.
        """
        # The import has been moved to a function in order to:
        #  - Speed up DAG loading (from 30+ seconds to < 2 seconds)
        #  - Reduce the load on the Scheduler
        #  - Reduce memory consumption
        from dags.common.serializer import deserialize_df  # pylint: disable=import-outside-toplevel
        from dags.bp.bp_loader import load_bp_pipeline  # pylint: disable=import-outside-toplevel

        logger.info(
            "Loading BP pipeline data..."
        )

        # Deserializing the DataFrames
        transformed_data = {
            'breakpoint_df': deserialize_df(base64.b64decode(serialized_transformed_breakpoint_df_b64)),
            'junction_df': deserialize_df(base64.b64decode(serialized_junction_df_b64)),
        }

        # Loading with per-breakpoint transactions
        results = load_bp_pipeline(transformed_data=transformed_data, engine=None)

        # User-facing outcome for every breakpoint in the Airflow task log.
        for bp_no, bp_result in results['breakpoint_results'].items():
            user_message = bp_result.get('user_message')
            if user_message:
                logger.info("BP RESULT: %s", user_message)
            elif bp_result.get('error'):
                logger.error(
                    "BP RESULT: breakpoint %s failed; changes were not "
                    "applied. Error: %s",
                    bp_no,
                    bp_result['error'],
                )

        # Logging the results
        logger.info(
            "BP pipeline loading completed.\n"
            "Total breakpoints: %d\n"
            "Successful: %d\n"
            "Failed: %d\n"
            "Actions — ADD: %d, DELETE: %d, UPDATE: %d, REPLACE: %d",
            results['total_breakpoints'],
            results['successful'],
            results['failed'],
            results['total_actions']['ADD'],
            results['total_actions']['DELETE'],
            results['total_actions']['UPDATE'],
            results['total_actions']['REPLACE'],
        )

        return results


    # ========== VALIDATION PHASE ==========
    @task(task_id="validate_bp_results")
    def validate_bp_results(
        load_results: dict,
    ) -> None:
        """
        Task validates BP loading results.

        Raises AirflowException if any breakpoint failed to load, so the
        DAG run is marked as failed and the errors become visible.
        """
        from airflow.exceptions import AirflowException  # pylint: disable=import-outside-toplevel

        for bp_no, bp_result in load_results.get(
            'breakpoint_results', {}
        ).items():
            user_message = bp_result.get('user_message')
            if user_message:
                logger.info("BP RESULT: %s", user_message)
            elif bp_result.get('error'):
                logger.error(
                    "BP RESULT: breakpoint %s failed; changes were not "
                    "applied. Error: %s",
                    bp_no,
                    bp_result['error'],
                )

        failed = load_results.get('failed', 0)
        errors = load_results.get('errors', [])

        if failed > 0:
            for error in errors:
                logger.error(
                    "Breakpoint %s failed: %s",
                    error.get('breakpoint_number'),
                    error.get('error'),
                )
            raise AirflowException(
                f"BP pipeline failed for {failed} of "
                f"{load_results.get('total_breakpoints', 0)} breakpoints"
            )

        logger.info(
            "BP pipeline validation passed: all %d breakpoints loaded successfully.",
            load_results.get('total_breakpoints', 0),
        )


    # ========== PIPELINE ORCHESTRATION ==========
    # EXTRACT PHASE
    # All extract tasks receive data from main_df
    main_task = extract_main_data()

    extract_breakpoint_task = extract_breakpoint_data(main_task)  # type: ignore
    extract_parts_before_task = extract_parts_before_data(main_task)  # type: ignore
    extract_parts_after_task = extract_parts_after_data(main_task)  # type: ignore
    extract_ptb_task = extract_parts_to_breakpoint_data(main_task)  # type: ignore

    # TRANSFORM PHASE
    # Each transform task depends on the corresponding extract task;
    # ENUM validation (enum_validate_all) runs inside the transform tasks
    transform_breakpoint_task = transform_breakpoint_data(extract_breakpoint_task)  # type: ignore
    transform_parts_before_task = transform_parts_before_data(extract_parts_before_task)  # type: ignore
    transform_parts_after_task = transform_parts_after_data(extract_parts_after_task)  # type: ignore
    transform_ptb_task = transform_part_to_breakpoint_data(extract_ptb_task)  # type: ignore

    # Junction assembly: identification columns ⋈ old-part ⋈ new-part attributes
    junction_task = assemble_part_to_breakpoint_junction(
        transform_ptb_task,  # type: ignore
        transform_parts_before_task,  # type: ignore
        transform_parts_after_task,  # type: ignore
    )

    # LOADING PHASE
    # Breakpoints and junction records are loaded together:
    # per-breakpoint transactions inside bp_loader
    load_bp_task = load_bp_data(
        serialized_transformed_breakpoint_df_b64=transform_breakpoint_task,  # type: ignore
        serialized_junction_df_b64=junction_task,  # type: ignore
    )

    # Validation of results
    validate_bp_results(load_bp_task)  # type: ignore


# Instantiate the DAG
BP_ETL_DAG: DAG = bp_etl_pipeline()
