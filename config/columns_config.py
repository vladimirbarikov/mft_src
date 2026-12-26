# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position
"""
Configuration constants for Material Flow Table Database.

This module centralizes Excel column mappings, ETL transformation settings,
API validation rules and shared pagination limits. These constants are used
throughout ETL pipelines and API services to keep data handling consistent.

PIPELINE OVERVIEW:
    - MFT pipeline: static master data (suppliers, parts, boxes, pallets,
      models, configurations, transmissions, colors, workshops, lines)
      and their junction tables.
    - BP pipeline: dynamic data (breakpoints, parts before/after, junctions)
      supporting ADD / DELETE / UPDATE / REPLACE actions.

COLUMN LIST CONVENTIONS:
    - ``*_COLS``          — columns actually extracted and used by the pipeline.
    - ``*_IGNORED_COLS``  — columns present in the Excel file but NOT extracted
                            (calculated in DB, resolved via relationships, or
                            duplicated). Kept here for documentation and for
                            validating "unknown column" warnings.
    - Loaders/mappers MUST read only ``*_COLS`` lists.

CORE ENTITY TABLES COLUMNS (UPPERCASE for Excel extraction):

    SUPPLIER_COLS: Columns for supplier entity table
        - SUPPLIER_NAME, LOCATION, CITY, STREET, BUILDING,
          LATITUDE, LONGITUDE, LOCALIZATION

    PART_COLS: Columns for part entity table
        - PART_NUMBER, PART_NAME, PART_WEIGHT_KG, SUPPLIER_NAME

    BOX_COLS: Columns for box entity table (with dimensions)
        - BOX_TYPE, BOX_WEIGHT_KG, BOX_LENGTH_MM, BOX_WIDTH_MM,
          BOX_HEIGHT_MM, BOX_STACKING

    PALLET_COLS: Columns for pallet entity table (with dimensions)
        - PALLET_TYPE, PALLET_WEIGHT_KG, PALLET_LENGTH_MM, PALLET_WIDTH_MM,
          PALLET_HEIGHT_MM, PALLET_STACKING

    MODEL_COLS: Columns for model entity table
        - BOM_PRODUCT_CODE (maps to ModelData.bom_product_code),
          MODEL_CODE (maps to ModelData.model_code),
          MODEL_NAME

    CONFIGURATION_COLS: Columns for configuration entity table
        - CONFIGURATION

    TRANSMISSION_COLS: Columns for transmission entity table
        - TRANSMISSION (maps to TransmissionData.transmission)

    COLOR_COLS: Columns for color entity table
        - COLOR_CODE, COLOR_NAME

    WORKSHOP_COLS: Columns for workshop entity table
        - WORKSHOP_CODE, WORKSHOP_NAME

    LINE_COLS: Columns for production line entity table
        - LINE_CODE, LINE_NAME, WORKSHOP_CODE

    BREAKPOINT_COLS: Columns for breakpoint entity table (used by pipeline)
        - BP_NO, STATUS, BATCH_PLAN, BATCH_FACT, BATCH_FEEDBACK,
          CHANGE_DATE, BOM_PRODUCT_CODE, DESCRIPTION, SOLUTION, COMMENTS

    BREAKPOINT_IGNORED_COLS: Breakpoint columns NOT extracted
        - NEW_PART_AVAILABLE_DATE, BOM_PRODUCT_NAME,
          CONFIGURATION_FOR_OLD_PARTS_USING_OUT,
          BATCHES_FOR_OLD_PARTS_USING_OUT, TRANSMISSION
          (calculated in DB / resolved via BatchData / duplicated in
          PART_BEFORE_COLS)

    PART_BEFORE_COLS (old parts, used by pipeline):
        - PART_NO_BEFORE, CONFIGURATION,
          QUANTITY_PARTS_IN_SS, QUANTITY_BATCHES_IN_SS,
          INTERCHANGEABLE, PRODUCTION_PART_DISPOSAL,
          BOX_LENGTH_BEFORE_MM, BOX_WIDTH_BEFORE_MM, BOX_HEIGHT_BEFORE_MM,
          PALLET_LENGTH_BEFORE_MM, PALLET_WIDTH_BEFORE_MM,
          PALLET_HEIGHT_BEFORE_MM,
          SUPPLIER_NAME_BEFORE,
          SUPPLIER_LATITUDE_BEFORE, SUPPLIER_LONGITUDE_BEFORE

    PART_BEFORE_IGNORED_COLS: Parts-before columns NOT extracted
        - PART_NAME_BEFORE, PART_NET_WEIGHT_BEFORE_KG,
          QUANTITY_PER_VEHICLE_BEFORE, WORKCENTER_CODE_BEFORE,
          WORKCENTER_NAME_BEFORE, WORKSHOP_CODE_BEFORE, WORKSHOP_NAME_BEFORE,
          QUANTITY_PER_BOX_BEFORE, BOX_TYPE_BEFORE,
          BOX_AREA_BEFORE_M2, BOX_VOLUME_BEFORE_M3,
          BOX_NET_WEIGHT_BEFORE_KG, BOX_STACKING_BEFORE_UNITS,
          BOXES_PER_PALLET_BEFORE_UNITS, PALLET_TYPE_BEFORE,
          PALLET_AREA_BEFORE_M2, PALLET_VOLUME_BEFORE_M3,
          PALLET_GROSS_WEIGHT_BEFORE_KG, PALLET_STACKING_BEFORE_UNITS,
          SUPPLIER_LOCATION_BEFORE, SUPPLIER_CITY_BEFORE,
          SUPPLIER_STREET_BEFORE, SUPPLIER_BUILDING_BEFORE,
          LOCALIZATION_BEFORE, COLOR_CODE, COLOR_NAME

    PART_AFTER_COLS (new parts, used by pipeline):
        - PART_NO_AFTER, PART_NAME_AFTER, PART_NET_WEIGHT_AFTER_KG,
          QUANTITY_PER_VEHICLE_AFTER,
          WORKCENTER_CODE_AFTER, WORKCENTER_NAME_AFTER,
          WORKSHOP_CODE_AFTER, WORKSHOP_NAME_AFTER,
          QUANTITY_PER_BOX_AFTER,
          BOX_TYPE_AFTER, BOX_LENGTH_AFTER_MM, BOX_WIDTH_AFTER_MM,
          BOX_HEIGHT_AFTER_MM, BOX_NET_WEIGHT_AFTER_KG,
          BOX_STACKING_AFTER_UNITS, BOXES_PER_PALLET_AFTER_UNITS,
          PALLET_TYPE_AFTER, PALLET_LENGTH_AFTER_MM, PALLET_WIDTH_AFTER_MM,
          PALLET_HEIGHT_AFTER_MM, PALLET_GROSS_WEIGHT_AFTER_KG,
          PALLET_STACKING_AFTER_UNITS,
          SUPPLIER_NAME_AFTER, SUPPLIER_LOCATION_AFTER,
          SUPPLIER_CITY_AFTER, SUPPLIER_STREET_AFTER,
          SUPPLIER_BUILDING_AFTER,
          SUPPLIER_LATITUDE_AFTER, SUPPLIER_LONGITUDE_AFTER,
          LOCALIZATION_AFTER, COLOR_CODE, COLOR_NAME

    PART_AFTER_IGNORED_COLS: Parts-after columns NOT extracted
        - BOX_AREA_AFTER_M2, BOX_VOLUME_AFTER_M3,
          PALLET_AREA_AFTER_M2, PALLET_VOLUME_AFTER_M3
          (calculated in DB)

JUNCTION TABLES COLUMNS (UPPERCASE for Excel extraction):

    PART_TO_BOX_COMPOSITE_COLS: Part-to-box junction (composite key)
        - PART_NUMBER, BOX_TYPE, BOX_LENGTH_MM, BOX_WIDTH_MM,
          BOX_HEIGHT_MM, PART_PER_BOX

    BOX_TO_PALLET_COMPOSITE_COLS: Box-to-pallet junction (composite key)
        - PART_NUMBER, BOX_TYPE, BOX_LENGTH_MM, BOX_WIDTH_MM, BOX_HEIGHT_MM,
          PALLET_TYPE, PALLET_LENGTH_MM, PALLET_WIDTH_MM, PALLET_HEIGHT_MM,
          BOX_PER_PALLET

    PART_TO_MODEL_COLS: Part-to-model junction
        - PART_NUMBER, MODEL_CODE, CONFIGURATION, PART_PER_VEHICLE, LINE_CODE
          (LINE_CODE is a transient field used to build part_to_model_line)

    PART_TO_LINE_COLS: Part-to-line junction
        - PART_NUMBER, LINE_CODE

    PART_TO_COLOR_COLS: Part-to-color junction (M:N)
        - PART_NUMBER, COLOR_CODE

    CONFIGURATION_TO_TRANSMISSION_COLS: Configuration-to-transmission
    allow-list (M:N)
        - CONFIGURATION, TRANSMISSION

    PART_TO_BREAKPOINT_COLS: Part-to-breakpoint junction (change history)
        - PART_NO_BEFORE, PART_NO_AFTER, BP_NO, BOM_PRODUCT_CODE,
          CONFIGURATION
        (other attributes such as INTERCHANGEABLE, PRODUCTION_PART_DISPOSAL,
        QUANTITY_PARTS_IN_SS, QUANTITY_BATCHES_IN_SS are read from
        PART_BEFORE_COLS / PART_AFTER_COLS by the mapper)

MFT PIPELINE CONFIGURATION (for mft_dag.py, mft_mapper.py, mft_loader.py)

    MFT_COMPOSITE_COLUMNS: Composite key types requiring special handling
        - 'box_composite', 'pallet_composite'

    MFT_JUNCTION_REQUIRED: Required columns for MFT pipeline junction tables
        - part_to_box_composite: part_number, box_type, box_length_mm,
          box_width_mm, box_height_mm
        - box_to_pallet_composite: part_number, box_type, box_length_mm,
          box_width_mm, box_height_mm, pallet_type, pallet_length_mm,
          pallet_width_mm, pallet_height_mm
        - part_to_model: part_number, model_code, configuration
        - part_to_line: part_number, line_code
        - part_to_color: part_number, color_code
        - configuration_to_transmission: configuration, transmission

    MFT_JUNCTION_OPTIONAL: Optional columns for MFT pipeline junction tables
        - part_to_box_composite: part_per_box
        - box_to_pallet_composite: box_per_pallet
        - part_to_model: part_per_vehicle
        - part_to_line: (none)
        - part_to_color: (none)
        - configuration_to_transmission: (none)

    MFT_TABLE_REQUIREMENTS: Required columns for MFT pipeline core tables
        - supplier_data, part_data, box_data, pallet_data, model_data,
          workshop_data, line_data, configuration_data, transmission_data,
          color_data

BP PIPELINE CONFIGURATION (for bp_dag.py, bp_mapper.py, bp_loader.py)

    BP_JUNCTION_REQUIRED: Required columns for breakpoint junction table
        - part_to_breakpoint: part_no_before, part_no_after, bp_no,
          bom_product_code, configuration

    BP_JUNCTION_OPTIONAL: Optional columns for breakpoint junction table
        - part_to_breakpoint: interchangeable, production_part_disposal,
          quantity_parts_in_ss, quantity_batches_in_ss

    BP_TABLE_REQUIREMENTS: Required columns for BP pipeline core tables
        (lowercase field names, as produced by the DAG transform phase;
        language-split fields use DB column names — supplier_name_en,
        part_name_ru, line_name_en, color_name_ru, description_ru,
        solution_ru)
        - breakpoint_data, part_data_before, part_data_after

    BP_ACTION_TYPES: Action types for breakpoint changes (uppercase values,
        matching the keys of BP_REQUIRED_FIELDS_BY_ACTION)
        - ADD: new_part_id NOT NULL, old_part_id NULL
        - DELETE: new_part_id NULL, old_part_id NOT NULL
        - UPDATE: new_part_id = old_part_id (same part)
        - REPLACE: Two records (DELETE old + ADD new) in same breakpoint

    BP_REQUIRED_FIELDS_BY_ACTION: Required identification fields for each
        action type (junction record assembled by bp_dag.py transform
        phase from PART_TO_BREAKPOINT_COLS ⋈ PART_BEFORE_COLS ⋈
        PART_AFTER_COLS; attributes are optional for the loader)
        - ADD, DELETE, UPDATE, REPLACE

BP CHECKLIST CONFIGURATION:

    BP_CHECKLIST_STOCK_FIELDS: Canonical stock-location field names used
        by checklist payloads, PartToBreakpoint and version stock snapshots.

    BP_CHECKLIST_BOOLEAN_ANSWER_FIELDS: Boolean checklist answers,
        including generated has_remains/completed fields for every stock.

BP NOTIFICATION CONFIGURATION:

    BP_NOTIFICATION_MANUAL_FIELDS: Maps six editable notification fields
        to synchronized BreakpointData fields; None marks notification-only
        body numbers.

    BP_NOTIFICATION_COPY_FIELDS: Defines business snapshot and document
        fields copied into a replacement version.

    BP_NOTIFICATION_MANUAL_TEXT_LIMITS: Limits nullable manual strings.
        The section contains no ORM imports and no derived database metadata.

        BP_NOTIFICATION_DOCUMENT_EXTENSIONS: Allowed document extensions by
        notification document field. Source files are Excel documents;
        approved and feedback files are PDF documents.

    BP_NOTIFICATION_MAX_DOCUMENT_SIZE: Maximum uploaded document size in bytes.

PRODUCTION PLAN UPLOAD CONFIGURATION:

    PRODUCTION_PLAN_FIXED_COLUMNS: Maps fixed Excel headers in row 3
        to internal field names. Model Code is used for ModelData lookup;
        Model contains an abbreviated BOM product code for cross-validation.

    PRODUCTION_PLAN_WORKSHOPS: Maps Excel sheet prefixes to workshop
        codes and names. Only welding, painting and assembly are supported.

    PRODUCTION_PLAN_EXPECTED_SHEETS: Twelve required monthly sheets:
        workshop × flow direction (in/out) × line group (A/B).

    PRODUCTION_PLAN_CONFIGURATION_ALIASES: Maps English and bilingual
        Excel configuration values to CONFIGURATION_ENUM. Chinese trim
        labels are presentation metadata and are never stored in the DB.

    PRODUCTION_PLAN_BOM_PRODUCT_CODES: Maps abbreviated Model values
        (A01, A08, B02...) to BOM_PRODUCT_CODE_ENUM.

    PRODUCTION_PLAN_LOGICAL_KEY_FIELDS: Identifies a logical plan line
        for versioning. Quantity, comments and daily values may change
        between versions and are not part of the key.

PRODUCTION PLAN DISPLAY CONFIGURATION:

    PRODUCTION_PLAN_SHEET_DEFINITIONS: Sheet names and their workshop,
        flow-direction and line-group metadata, derived from upload constants.

    PRODUCTION_PLAN_MONTH_NAMES / PRODUCTION_PLAN_MONTH_NAMES_RU:
        English and Russian display names in calendar order.

    PRODUCTION_PLAN_MONTH_ALIASES: Numeric, abbreviated, English and Russian
        month inputs accepted by the display API.

    PRODUCTION_PLAN_YEAR_PERIOD_ALIASES: Inputs selecting the thirteen-month
        yearly view (previous December plus the requested year).

CHANGE CLASSIFICATION CONSTANTS:

    CHANGE_DOMAINS: Change domains
        - supplier, packaging, production, spec, config, color, multi

    CHANGE_NATURES: Change natures
        - business, technical, correction

    FIELD_TO_DOMAIN: Maps field names to change domains (used by classifier)

ENUM COLUMN MAPPING (single source of truth for enum_validator):

    ENUM_COLUMN_MAPPING: Maps ENUM-backed Excel column names (UPPERCASE)
        to ENUM object names in database.py, stored as strings so this
        module stays import-free (avoids circular import with database).
        enum_validator resolves the names via getattr() and registers
        both UPPERCASE and lowercase keys, covering column names before
        and after columns_to_lowercase().
        When a new ENUM-backed column is added to a pipeline, ONLY this
        dictionary needs to be updated.

API PAGINATION CONFIGURATION:
    DEFAULT_PAGE_SIZE: Default number of records returned by paginated APIs.
    MAX_PAGE_SIZE: Maximum allowed page size, protecting API services and
        the database from unbounded result sets.

DATABASE MODEL MAPPING (MFT PIPELINE):

    Core Entity Tables:
        supplier_data        ←→ SUPPLIER_COLS
        part_data            ←→ PART_COLS
        box_data             ←→ BOX_COLS
        pallet_data          ←→ PALLET_COLS
        model_data           ←→ MODEL_COLS
        configuration_data   ←→ CONFIGURATION_COLS
        transmission_data    ←→ TRANSMISSION_COLS
        color_data           ←→ COLOR_COLS
        workshop_data        ←→ WORKSHOP_COLS
        line_data            ←→ LINE_COLS

    Junction Tables:
        part_to_box                   ←→ Used only in MFT pipeline
        box_to_pallet                 ←→ Used only in MFT pipeline
        part_to_model                 ←→ Used only in MFT pipeline
        part_to_line                  ←→ Used only in MFT pipeline
        part_to_color                 ←→ Used only in MFT pipeline
        configuration_to_transmission ←→ Used only in MFT pipeline

DATABASE MODEL MAPPING (BREAKPOINT PIPELINE):

    Core Entity Tables:
        breakpoint_data      ←→ BREAKPOINT_COLS
        parts_before_data    ←→ PART_BEFORE_COLS
        parts_after_data     ←→ PART_AFTER_COLS

    Junction Tables:
        part_to_breakpoint   ←→ Used only in BP pipeline

ARCHITECTURE NOTES:

    MFT Pipeline (ETL Pattern):
        - Static data loading (suppliers, parts, boxes, pallets, models,
          configurations, transmissions, colors, workshops, lines)
        - Core tables are pre-loaded, junction tables only link existing records
        - No creation of new records in core tables
        - Mapper performs only ID lookups, no business logic
        - Loader handles INSERT with ON CONFLICT DO NOTHING
        - Transmission is an INDEPENDENT vehicle dimension (not an attribute
          of ConfigurationData); allowed combinations live in
          configuration_to_transmission
        - Color is an INDEPENDENT dimension linked to PartData via M:N
          (part_to_color)

    BP Pipeline (ETL Pattern):
        - Dynamic data loading (breakpoints, parts before/after, junctions)
        - Core tables may be created or updated during pipeline execution
        - Supports four action types: ADD, DELETE, UPDATE, REPLACE
        - Mapper determines action type based on presence of before/after data
        - Mapper performs ID lookups and creates new records when needed
        - Loader handles INSERT, UPDATE, and soft DELETE operations
        - Versioning: Each part change creates new version in part_data
        - Soft deactivation: Parts are deactivated via is_active=False
          in PartToModel
        - Junction table part_to_breakpoint links old and new part versions
        - Box and pallet records are looked up or created as needed
        - All ID lookups use business keys (part_number,
          supplier_name_en / supplier_name_ch, etc.)
        - ENUM validation handled by enum_validator.py module
        - Cascade: Breakpoint deactivation triggers part deactivation
          via FK relationships
        - INTERCHANGEABLE, PRODUCTION_PART_DISPOSAL, QUANTITY_PARTS_IN_SS,
          QUANTITY_BATCHES_IN_SS are attributes of PartToBreakpoint;
          INTERCHANGEABLE is a String (not Boolean) to allow new statuses
          without schema migration

    LANGUAGE COLUMNS (database v2.3.0):
        Name/description fields are split per language: supplier_name_ch /
        supplier_name_en, part_name_ch / part_name_ru, color_name_ch /
        color_name_ru, line_name_ch / line_name_en, description_ch /
        description_ru, solution_ch / solution_ru. Both DAG pipelines write
        only the _en / _ru variants (their Excel sources are already
        translated); *_ch variants are filled exclusively by
        bp_interaction_api from raw G-BOM files. Excel column names
        (UPPERCASE lists) are unaffected.

Version: 2.10.0
Compatibility: Python 3.14.4
Maintainer: PLD Engineering Center
Created: 2026-02-16
Last Modified: 2026-12-26
License: MIT
Status: Production
"""
# ========== MFT PIPELINE CONFIGURATION =================
# For use in mft_dag.py, mft_mapper.py, and mft_loader.py
# =======================================================

# ========== CORE ENTITY TABLES COLUMNS (UPPERCASE for Excel extraction) ==========
# Supplier entity columns
SUPPLIER_COLS: list[str] = [
    'SUPPLIER_NAME',
    'LOCATION',
    'CITY',
    'STREET',
    'BUILDING',
    'LATITUDE',
    'LONGITUDE',
    'LOCALIZATION',
]

# Part entity columns
PART_COLS: list[str] = [
    'PART_NUMBER',
    'PART_NAME',
    'PART_WEIGHT_KG',
    'SUPPLIER_NAME'
]

# Color entity columns
COLOR_COLS: list[str] = [
    'COLOR_CODE',
    'COLOR_NAME',
]

# Box entity columns (with dimensional composite key)
BOX_COLS: list[str] = [
    'BOX_TYPE',
    'BOX_WEIGHT_KG',
    'BOX_LENGTH_MM',
    'BOX_WIDTH_MM',
    'BOX_HEIGHT_MM',
    'BOX_STACKING',
]

# Pallet entity columns (with dimensional composite key)
PALLET_COLS: list[str] = [
    'PALLET_TYPE',
    'PALLET_WEIGHT_KG',
    'PALLET_LENGTH_MM',
    'PALLET_WIDTH_MM',
    'PALLET_HEIGHT_MM',
    'PALLET_STACKING',
]

# Model entity columns
MODEL_COLS: list[str] = [
    'BOM_PRODUCT_CODE',
    'MODEL_CODE',
    'MODEL_NAME',
]

# Configuration entity columns
CONFIGURATION_COLS: list[str] = [
    'CONFIGURATION',
]

# Transmission entity columns
TRANSMISSION_COLS: list[str] = [
    'TRANSMISSION',
]

# Workshop entity columns
WORKSHOP_COLS: list[str] = [
    'WORKSHOP_CODE',
    'WORKSHOP_NAME',
]

# Production line entity columns
LINE_COLS: list[str] = [
    'LINE_CODE',
    'LINE_NAME',
    'WORKSHOP_CODE',
]

# ========== JUNCTION TABLES COLUMNS (UPPERCASE for Excel extraction) ==========
# Part-to-Box junction columns (composite key includes box dimensions)
PART_TO_BOX_COMPOSITE_COLS: list[str] = [
    'PART_NUMBER',
    'BOX_TYPE',
    'BOX_LENGTH_MM',
    'BOX_WIDTH_MM',
    'BOX_HEIGHT_MM',
    'PART_PER_BOX',
]

# Part-to-Color junction columns (M:N)
PART_TO_COLOR_COLS: list[str] = [
    'PART_NUMBER',
    'COLOR_CODE',
]

# Box-to-Pallet junction columns (composite key includes both box and pallet dimensions)
BOX_TO_PALLET_COMPOSITE_COLS: list[str] = [
    'PART_NUMBER',
    'BOX_TYPE',
    'BOX_LENGTH_MM',
    'BOX_WIDTH_MM',
    'BOX_HEIGHT_MM',
    'PALLET_TYPE',
    'PALLET_LENGTH_MM',
    'PALLET_WIDTH_MM',
    'PALLET_HEIGHT_MM',
    'BOX_PER_PALLET',
]

# Part-to-Model junction columns
PART_TO_MODEL_COLS: list[str] = [
    'PART_NUMBER',
    'MODEL_CODE',
    'CONFIGURATION',
    'PART_PER_VEHICLE',
    'LINE_CODE',
]

# Part-to-Line junction columns
PART_TO_LINE_COLS: list[str] = [
    'PART_NUMBER',
    'LINE_CODE',
]

# Configuration-to-Transmission junction columns (allow-list M:N)
CONFIGURATION_TO_TRANSMISSION_COLS: list[str] = [
    'CONFIGURATION',
    'TRANSMISSION',
]

# Special composite key columns that need custom handling
MFT_COMPOSITE_COLUMNS: set[str] = {'box_composite', 'pallet_composite'}

# Required columns for each junction table type (in lowercase for mapper)
MFT_JUNCTION_REQUIRED: dict[str, list[str]] = {
    'part_to_box_composite': [
        'part_number',
        'box_type',
        'box_length_mm',
        'box_width_mm',
        'box_height_mm'
    ],
    'box_to_pallet_composite': [
        'part_number',
        'box_type',
        'box_length_mm',
        'box_width_mm',
        'box_height_mm',
        'pallet_type',
        'pallet_length_mm',
        'pallet_width_mm',
        'pallet_height_mm'
    ],
    'part_to_model': [
        'part_number',
        'model_code',
        'configuration'
    ],
    'part_to_line': [
        'part_number',
        'line_code'
    ],
    'part_to_color': [
        'part_number',
        'color_code'
    ],
    'configuration_to_transmission': [
        'configuration',
        'transmission'
    ],
}

# Optional columns for each junction table type (in lowercase for mapper)
MFT_JUNCTION_OPTIONAL: dict[str, list[str]] = {
    'part_to_box_composite': ['part_per_box'],
    'box_to_pallet_composite': ['box_per_pallet'],
    'part_to_model': ['part_per_vehicle'],
    'part_to_line': [],
    'part_to_color': [],
    'configuration_to_transmission': [],
}

# Expected columns for each core entity table type (in lowercase for loader)
MFT_TABLE_REQUIREMENTS: dict[str, list[str]] = {
    'supplier_data': [
        'supplier_name_en',
        'location',
        'city',
        'street',
        'building',
        'latitude',
        'longitude',
        'localization'
    ],
    'part_data': [
        'part_number',
        'part_name_ru',
        'part_weight_kg',
        'supplier_id'
    ],
    'box_data': [
        'box_type',
        'box_weight_kg',
        'box_length_mm',
        'box_width_mm',
        'box_height_mm',
        'box_stacking'
    ],
    'pallet_data': [
        'pallet_type',
        'pallet_weight_kg',
        'pallet_length_mm',
        'pallet_width_mm',
        'pallet_height_mm',
        'pallet_stacking'
    ],
    'model_data': [
        'bom_product_code',
        'model_code',
        'model_name'
    ],
    'workshop_data': [
        'workshop_code',
        'workshop_name'
    ],
    'line_data': [
        'line_code',
        'line_name_en',
        'workshop_id'
    ],
    'configuration_data': [
        'configuration'
    ],
    'transmission_data': [
        'transmission'
    ],
    'color_data': [
        'color_code',
        'color_name_ru'
    ],
}


# ========== BP PIPELINE CONFIGURATION ==============
# For use in bp_dag.py, bp_mapper.py and bp_loader.py
# ===================================================

# ========== CORE ENTITY TABLES COLUMNS (UPPERCASE for Excel extraction) ==========
# Breakpoint entity columns (used by pipeline)
BREAKPOINT_COLS: list[str] = [
    'BP_NO',
    'STATUS',
    'BATCH_PLAN',
    'BATCH_FACT',
    'BATCH_FEEDBACK',
    'CHANGE_DATE',
    'BOM_PRODUCT_CODE',
    'DESCRIPTION',
    'SOLUTION',
    'COMMENTS',
]

# Breakpoint columns present in Excel but NOT extracted by the pipeline
# (calculated in DB, resolved via relationships, or not stored in schema)
BREAKPOINT_IGNORED_COLS: list[str] = [
    'NEW_PART_AVAILABLE_DATE',
    'BOM_PRODUCT_NAME',
    'CONFIGURATION_FOR_OLD_PARTS_USING_OUT',
    'BATCHES_FOR_OLD_PARTS_USING_OUT',
    'TRANSMISSION',
]

# Parts before (old parts) entity columns (used by pipeline)
PART_BEFORE_COLS: list[str] = [
    'PART_NO_BEFORE',
    'CONFIGURATION',
    'QUANTITY_PARTS_IN_SS',
    'QUANTITY_BATCHES_IN_SS',
    'INTERCHANGEABLE',
    'BOX_LENGTH_BEFORE_MM',
    'BOX_WIDTH_BEFORE_MM',
    'BOX_HEIGHT_BEFORE_MM',
    'PALLET_LENGTH_BEFORE_MM',
    'PALLET_WIDTH_BEFORE_MM',
    'PALLET_HEIGHT_BEFORE_MM',
    'PRODUCTION_PART_DISPOSAL',
    'SUPPLIER_NAME_BEFORE',
    'SUPPLIER_LATITUDE_BEFORE',
    'SUPPLIER_LONGITUDE_BEFORE',
]

# Parts-before columns present in Excel but NOT extracted by the pipeline
# (calculated in DB, resolved via relationships, or duplicated)
PART_BEFORE_IGNORED_COLS: list[str] = [
    'PART_NAME_BEFORE',
    'PART_NET_WEIGHT_BEFORE_KG',
    'QUANTITY_PER_VEHICLE_BEFORE',
    'WORKCENTER_CODE_BEFORE',
    'WORKCENTER_NAME_BEFORE',
    'WORKSHOP_CODE_BEFORE',
    'WORKSHOP_NAME_BEFORE',
    'QUANTITY_PER_BOX_BEFORE',
    'BOX_TYPE_BEFORE',
    'BOX_AREA_BEFORE_M2',
    'BOX_VOLUME_BEFORE_M3',
    'BOX_NET_WEIGHT_BEFORE_KG',
    'BOX_STACKING_BEFORE_UNITS',
    'BOXES_PER_PALLET_BEFORE_UNITS',
    'PALLET_TYPE_BEFORE',
    'PALLET_AREA_BEFORE_M2',
    'PALLET_VOLUME_BEFORE_M3',
    'PALLET_GROSS_WEIGHT_BEFORE_KG',
    'PALLET_STACKING_BEFORE_UNITS',
    'SUPPLIER_LOCATION_BEFORE',
    'SUPPLIER_CITY_BEFORE',
    'SUPPLIER_STREET_BEFORE',
    'SUPPLIER_BUILDING_BEFORE',
    'LOCALIZATION_BEFORE',
    'COLOR_CODE',
    'COLOR_NAME',
]

# Parts after (new parts) entity columns (used by pipeline)
PART_AFTER_COLS: list[str] = [
    'PART_NO_AFTER',
    'PART_NAME_AFTER',
    'PART_NET_WEIGHT_AFTER_KG',
    'QUANTITY_PER_VEHICLE_AFTER',
    'WORKCENTER_CODE_AFTER',
    'WORKCENTER_NAME_AFTER',
    'WORKSHOP_CODE_AFTER',
    'WORKSHOP_NAME_AFTER',
    'QUANTITY_PER_BOX_AFTER',
    'BOX_TYPE_AFTER',
    'BOX_LENGTH_AFTER_MM',
    'BOX_WIDTH_AFTER_MM',
    'BOX_HEIGHT_AFTER_MM',
    'BOX_NET_WEIGHT_AFTER_KG',
    'BOX_STACKING_AFTER_UNITS',
    'BOXES_PER_PALLET_AFTER_UNITS',
    'PALLET_TYPE_AFTER',
    'PALLET_LENGTH_AFTER_MM',
    'PALLET_WIDTH_AFTER_MM',
    'PALLET_HEIGHT_AFTER_MM',
    'PALLET_GROSS_WEIGHT_AFTER_KG',
    'PALLET_STACKING_AFTER_UNITS',
    'SUPPLIER_NAME_AFTER',
    'SUPPLIER_LOCATION_AFTER',
    'SUPPLIER_CITY_AFTER',
    'SUPPLIER_STREET_AFTER',
    'SUPPLIER_BUILDING_AFTER',
    'SUPPLIER_LATITUDE_AFTER',
    'SUPPLIER_LONGITUDE_AFTER',
    'LOCALIZATION_AFTER',
    'COLOR_CODE',
    'COLOR_NAME',
]

# Parts-after columns present in Excel but NOT extracted by the pipeline
# (calculated in DB from dimensions/weights)
PART_AFTER_IGNORED_COLS: list[str] = [
    'BOX_AREA_AFTER_M2',
    'BOX_VOLUME_AFTER_M3',
    'PALLET_AREA_AFTER_M2',
    'PALLET_VOLUME_AFTER_M3',
]

# ========== JUNCTION TABLES COLUMNS (UPPERCASE for Excel extraction) ==========
# Part-to-Breakpoints junction columns
PART_TO_BREAKPOINT_COLS: list[str] = [
    'PART_NO_BEFORE',               # old_part_id lookup
    'PART_NO_AFTER',                # new_part_id lookup
    'BP_NO',                        # breakpoint_id lookup
    'BOM_PRODUCT_CODE',             # model_id lookup
    'CONFIGURATION',                # configuration_id lookup
]

# ========== BP JUNCTION CONFIGURATION ==========
# Required columns for breakpoint junction table (in lowercase for mapper)
BP_JUNCTION_REQUIRED: dict[str, list[str]] = {
    'part_to_breakpoint': [
        'part_no_before',
        'part_no_after',
        'bp_no',
        'bom_product_code',
        'configuration',
    ]
}

# Optional columns for breakpoint junction table (in lowercase for mapper)
BP_JUNCTION_OPTIONAL: dict[str, list[str]] = {
    'part_to_breakpoint': [
        'interchangeable',
        'production_part_disposal',
        'quantity_parts_in_ss',
        'quantity_batches_in_ss',
    ]
}

# ========== BP TABLE REQUIREMENTS ==========
# Expected fields for each record type (lowercase, as produced by the
# bp_dag.py transform phase). Language-split fields use DB column names:
# supplier_name_en, part_name_ru, line_name_en, color_name_ru,
# description_ru, solution_ru (bp_dag sources are already translated;
# *_ch variants are filled only by bp_interaction_api).
BP_TABLE_REQUIREMENTS: dict[str, list[str]] = {
    'breakpoint_data': [
        'bp_no',
        'status',
        'batch_plan',
        'batch_fact',
        'batch_feedback',
        'change_date',
        'bom_product_code',
        'description_ru',
        'solution_ru',
        'comments',
    ],
    'part_data_before': [
        'part_number',
        'configuration',
        'quantity_parts_in_ss',
        'quantity_batches_in_ss',
        'interchangeable',
        'box_length_mm',
        'box_width_mm',
        'box_height_mm',
        'pallet_length_mm',
        'pallet_width_mm',
        'pallet_height_mm',
        'production_part_disposal',
        'supplier_name_en',
        'latitude',
        'longitude',
    ],
    'part_data_after': [
        'part_number',
        'part_name_ru',
        'part_weight_kg',
        'part_per_vehicle',
        'line_code',
        'line_name_en',
        'workshop_code',
        'workshop_name',
        'part_per_box',
        'box_type',
        'box_length_mm',
        'box_width_mm',
        'box_height_mm',
        'box_weight_kg',
        'box_stacking',
        'box_per_pallet',
        'pallet_type',
        'pallet_length_mm',
        'pallet_width_mm',
        'pallet_height_mm',
        'pallet_weight_kg',
        'pallet_stacking',
        'supplier_name_en',
        'location',
        'city',
        'street',
        'building',
        'latitude',
        'longitude',
        'localization',
        'color_code',
        'color_name_ru',
    ]
}

# ========== BP ACTION TYPES ==========
# Action types for breakpoint changes
BP_ACTION_TYPES: dict[str, str] = {
    'ADD': 'ADD',           # new_part_id NOT NULL, old_part_id NULL
    'DELETE': 'DELETE',     # new_part_id NULL, old_part_id NOT NULL
    'UPDATE': 'UPDATE',     # new_part_id = old_part_id (same part)
    'REPLACE': 'REPLACE'    # Two records (DELETE old + ADD new) in same breakpoint
}

# ========== BP REQUIRED FIELDS BY ACTION ==========
# Required identification fields for each action type (junction record
# assembled by bp_dag.py transform phase). Attributes (supplier, workshop,
# packaging, etc.) are optional: the loader creates relationships only
# when the corresponding data is present in the record.
BP_REQUIRED_FIELDS_BY_ACTION: dict[str, list[str]] = {
    'ADD': [
        'part_no_after',
        'bp_no',
        'bom_product_code',
        'configuration',
    ],
    'DELETE': [
        'part_no_before',
        'bp_no',
        'bom_product_code',
        'configuration',
    ],
    'UPDATE': [
        'part_no_before',
        'part_no_after',
        'bp_no',
        'bom_product_code',
        'configuration',
    ],
    'REPLACE': [
        'part_no_before',
        'part_no_after',
        'bp_no',
        'bom_product_code',
        'configuration',
    ],
}


# ============================================================================
# BP INTERACTION (G-BOM + packing list) — endpoints/interaction/gbom_parser.py
# ============================================================================

# G-BOM header (row 1) -> draft key. Columns not listed here are ignored
# by design (Part Name(ENG), Supplier ID, Process route Code/Name, ...).
GBOM_COLUMN_MAPPING = {
    'Part No.': 'part_number',
    'Part Name(CHN)': 'part_name_ch',
    'Update Type': 'update_type',
    # side marker: 'Before Change' / 'After Change'; wins over Update Type
    'Change': 'change_marker',
    'BOM Product': 'bom_product_code',
    'Quantity': 'part_per_vehicle',
    'Supplier Name': 'supplier_names_raw',
    'Change Order No.': 'change_order_no',
    'MCO No.': 'mco_no',
    'Change Description': 'description_ch',
    'Solution': 'solution_raw',
    'Production Part Disposal': 'production_part_disposal',
    'Interchangeable': 'interchangeable',
    'In Stock': 'batch_plan',
    'Color Code': 'color_code',
    'Color Name': 'color_name',
    'Workcenter No.': 'line_code',
    'Workcenter Name': 'workcenter_name_raw',
    'New Part Available Date': 'new_part_available_date',
}

# Packing list: (Chinese header row 1, English header row 2, key, level).
# level='pallet' columns are vertically merged -> forward-filled per section.
PACKING_LIST_COLUMNS = (
    ('零部件号码', 'Part No.', 'part_number', 'row'),
    ('单个零部件净重', 'Unit net weight', 'unit_net_weight_kg', 'row'),
    ('包装单元尺寸', 'Pallet Size', 'pallet_size', 'pallet'),
    ('包装单元毛重', 'pallet G/W', 'pallet_gross_weight_kg', 'pallet'),
    ('纸箱尺寸', 'Box Size', 'box_size', 'row'),
    ('纸箱装入数量', "Parts Q'ty-Box", 'parts_per_box', 'row'),
    ('纸箱数量', "Box Q'ty", 'boxes_per_pallet', 'row'),
    ('批次号', 'Batch NO.', 'batch_no', 'pallet'),
)
PACKING_LIST_SHEET_NAME = '分箱'


# ============================================================================
# BP CHECKLIST — endpoints/base_bp_check_list.py
# ============================================================================

BP_CHECKLIST_STOCK_FIELDS = (
    'stock_1001',
    'stock_1002',
    'stock_1005',
    'stock_3029',
    'stock_1003',
    'stock_1604',
    'stock_assembly_kit',
    'stock_welding_kit',
    'stock_assembly_buffer',
    'stock_welding_buffer',
)

BP_CHECKLIST_BOOLEAN_ANSWER_FIELDS = (
    'part_number_changed',
    'bom_replaced_parts',
    'bom_replaced_parts_confirmed',
    'bom_new_parts',
    'bom_new_parts_confirmed',
    'bom_old_parts',
    'bom_old_parts_confirmed',
    'disposal_by_localization',
    'checklist_interchangeable',
    'require_disposal',
    'impossible_disposal',
    'package_size_changed',
    'package_size_storage_adjustment',
    'package_size_storage_confirmed',
    'package_size_delivery_adjustment',
    'package_size_delivery_confirmed',
    'package_capacity_changed',
    'package_capacity_storage_adjustment',
    'package_capacity_storage_confirmed',
    'package_capacity_delivery_adjustment',
    'package_capacity_delivery_confirmed',
    'station_changed',
    'station_delivery_adjustment',
    'station_delivery_confirmed',
) + tuple(
    f'{stock_field}_{suffix}'
    for stock_field in BP_CHECKLIST_STOCK_FIELDS
    for suffix in ('has_remains', 'completed')
)

BP_CHECKLIST_TEXT_ANSWER_FIELDS = (
    "bom_replaced_parts_comment",
    "bom_new_parts_comment",
    "bom_old_parts_comment",
    "package_size_storage_comment",
    "package_size_delivery_comment",
    "package_capacity_storage_comment",
    "package_capacity_delivery_comment",
    "station_delivery_comment",
    "staff_change_wl",
    "staff_change_dl",
    "equipment_change_wl",
    "equipment_change_dl",
)


# ============================================================================
# BP NOTIFICATION CONFIGURATION
# ============================================================================

# Notification manual field -> synchronized BreakpointData field.
# None means the value exists only in NotificationData.
BP_NOTIFICATION_MANUAL_FIELDS = {
    "batch_fact": "batch_fact",
    "breakpoint_date_fact": "breakpoint_date_fact",
    "body_number_plan": None,
    "batch_feedback": "batch_feedback",
    "breakpoint_date_feedback": "breakpoint_date_feedback",
    "body_number_feedback": None,
}

# Business snapshot and document fields copied into a replacement version.
BP_NOTIFICATION_COPY_FIELDS: tuple[str, ...] = (
    "batch_plan",
    "batch_fact",
    "batch_feedback",
    "breakpoint_date_plan",
    "breakpoint_date_fact",
    "breakpoint_date_feedback",
    "description_ch",
    "description_ru",
    "solution_ch",
    "solution_ru",
    "unproduced_batches_note",
    "safety_stock_note",
    "body_number_plan",
    "body_number_feedback",
    "source_file",
    "approved_file",
    "feedback_file",
)

BP_NOTIFICATION_MANUAL_TEXT_LIMITS: dict[str, int] = {
    "batch_fact": 10,
    "body_number_plan": 100,
    "batch_feedback": 100,
    "body_number_feedback": 100,
}

BP_NOTIFICATION_DOCUMENT_EXTENSIONS = {
    "source_file": frozenset((".xlsx", ".xls")),
    "approved_file": frozenset((".pdf",)),
    "feedback_file": frozenset((".pdf",)),
}

BP_NOTIFICATION_MAX_DOCUMENT_SIZE = 5 * 1024 * 1024


# ============================================================================
# PRODUCTION PLAN UPLOAD — endpoints/upload/production_plan_upload_api.py
# ============================================================================

# Fixed headers in Excel row 3 -> internal field names.
PRODUCTION_PLAN_FIXED_COLUMNS = {
    'Batch': 'batch',
    'Date': 'batch_date',
    'Model': 'model_alias',
    'Model Code': 'model_code',
    'Engine': 'engine_code',
    'Transmission': 'transmission',
    'Configuration': 'configuration_raw',
    'Quantity': 'quantity',
    'Comment': 'comments',
}

PRODUCTION_PLAN_HEADER_ROW = 3
PRODUCTION_PLAN_PERIOD_ROW = 4
PRODUCTION_PLAN_FIRST_DATA_ROW = 9
PRODUCTION_PLAN_FIRST_DAY_COLUMN = 10  # J: day 1
PRODUCTION_PLAN_LAST_DAY_COLUMN = 40   # AN: day 31
PRODUCTION_PLAN_TOTAL_COLUMN = 41      # AO: monthly formula total
PRODUCTION_PLAN_TOTAL_HEADER = 'Total'

# Rows 5–8 belong to another API and must never become plan records.
PRODUCTION_PLAN_IGNORED_SUMMARY_ROWS = {
    5: 'FACT (MES)',
    6: 'PLAN',
    7: 'CORRECTION',
    8: 'TOTAL',
}

# Sheet prefix -> (workshop_code, workshop_name).
PRODUCTION_PLAN_WORKSHOPS = {
    'WELD': ('weld', 'welding'),
    'PAINT': ('paint', 'painting'),
    'AS': ('as', 'assembly'),
}

PRODUCTION_PLAN_FLOW_DIRECTIONS = ('in', 'out')
PRODUCTION_PLAN_LINE_GROUPS = ('A', 'B')

PRODUCTION_PLAN_EXPECTED_SHEETS = tuple(
    f'{workshop}_{flow_direction}_{line_group}'
    for workshop in PRODUCTION_PLAN_WORKSHOPS
    for flow_direction in PRODUCTION_PLAN_FLOW_DIRECTIONS
    for line_group in PRODUCTION_PLAN_LINE_GROUPS
)

PRODUCTION_PLAN_MONTHS = {
    'january': 1,
    'february': 2,
    'march': 3,
    'april': 4,
    'may': 5,
    'june': 6,
    'july': 7,
    'august': 8,
    'september': 9,
    'october': 10,
    'november': 11,
    'december': 12,
}

# Excel Model -> canonical BOM_PRODUCT_CODE_ENUM value.
PRODUCTION_PLAN_BOM_PRODUCT_CODES = {
    'A01': 'a01g-r-bom',
    'A08': 'a08-r-bom',
    'B02': 'b02-r-bom',
    'B04': 'b04-r-bom',
    'B06': 'b06-r-bom',
    'B16': 'b16-r-bom',
}

# Keys are compared after trimming, whitespace normalization and casefold().
# Only canonical English values reach ConfigurationData/ProductionPlanData.
PRODUCTION_PLAN_CONFIGURATION_ALIASES = {
    'comfort': 'comfort',
    'comfort低配': 'comfort',
    'elite': 'elite',
    'elite中配': 'elite',
    'elite低配': 'elite',
    'tech plus': 'tech plus',
    'tech plus顶配': 'tech plus',
    'tech+': 'tech plus',
    'tech+高配': 'tech plus',
    'premium': 'premium',
    'premium中配': 'premium',
    'premium高配': 'premium',
    's version': 's version',
    's版 s version': 's version',
    'no data': 'no data',
}

# TransmissionData.transmission is a string, not an ENUM.
# These aliases cover values present in plan_fact_шаблон.xlsx.
PRODUCTION_PLAN_TRANSMISSION_ALIASES = {
    '4x2': '4x2',
    '4x4': '4x4',
    '6mt': '6MT',
    '6mt两驱': '6MT',
}

# Natural identity of one logical plan line across upload versions.
# quantity, comments and daily quantities are deliberately excluded.
PRODUCTION_PLAN_LOGICAL_KEY_FIELDS = (
    'batch',
    'batch_date',
    'workshop_id',
    'flow_direction',
    'line_group',
    'model_id',
    'configuration_id',
    'engine_id',
    'transmission_id',
)


# ============================================================================
# PRODUCTION PLAN DISPLAY — endpoints/display/production_plan_display_api.py
# ============================================================================

# (sheet_name, workshop_code, flow_direction, line_group).
PRODUCTION_PLAN_SHEET_DEFINITIONS = tuple(
    (f'{workshop}_{flow_direction}_{line_group}',
     workshop, flow_direction, line_group)
    for workshop in PRODUCTION_PLAN_WORKSHOPS
    for flow_direction in PRODUCTION_PLAN_FLOW_DIRECTIONS
    for line_group in PRODUCTION_PLAN_LINE_GROUPS
)

PRODUCTION_PLAN_MONTH_NAMES = (
    'January', 'February', 'March', 'April', 'May', 'June',
    'July', 'August', 'September', 'October', 'November', 'December',
)
PRODUCTION_PLAN_MONTH_NAMES_RU = (
    'Январь', 'Февраль', 'Март', 'Апрель', 'Май', 'Июнь',
    'Июль', 'Август', 'Сентябрь', 'Октябрь', 'Ноябрь', 'Декабрь',
)
PRODUCTION_PLAN_MONTH_ALIASES = {
    alias: number
    for number, names in enumerate((
        ('january', 'jan', 'январь', 'января'),
        ('february', 'feb', 'февраль', 'февраля'),
        ('march', 'mar', 'март', 'марта'),
        ('april', 'apr', 'апрель', 'апреля'),
        ('may', 'май', 'мая'),
        ('june', 'jun', 'июнь', 'июня'),
        ('july', 'jul', 'июль', 'июля'),
        ('august', 'aug', 'август', 'августа'),
        ('september', 'sep', 'сентябрь', 'сентября'),
        ('october', 'oct', 'октябрь', 'октября'),
        ('november', 'nov', 'ноябрь', 'ноября'),
        ('december', 'dec', 'декабрь', 'декабря'),
    ), start=1)
    for alias in names
}
PRODUCTION_PLAN_YEAR_PERIOD_ALIASES = {
    'all', 'year', 'fullyear', 'год', 'весьгод', 'весь год',
}


# ============================================================================
# CHANGE CLASSIFICATION CONSTANTS
# ============================================================================

# Change Domains
CHANGE_DOMAINS: dict[str, str] = {
    'SUPPLIER': 'supplier',
    'PACKAGING': 'packaging',
    'PRODUCTION': 'production',
    'SPEC': 'spec',
    'CONFIG': 'config',
    'COLOR': 'color',
    'MULTI': 'multi',
}

# Change Natures
CHANGE_NATURES: dict[str, str] = {
    'BUSINESS': 'business',
    'TECHNICAL': 'technical',
    'CORRECTION': 'correction',
}

# Field to Domain mapping (used by classifier)
FIELD_TO_DOMAIN: dict[str, str] = {
    # Supplier
    'supplier_name_ch': CHANGE_DOMAINS['SUPPLIER'],
    'supplier_name_en': CHANGE_DOMAINS['SUPPLIER'],
    'localization': CHANGE_DOMAINS['SUPPLIER'],
    'latitude': CHANGE_DOMAINS['SUPPLIER'],
    'longitude': CHANGE_DOMAINS['SUPPLIER'],
    'location': CHANGE_DOMAINS['SUPPLIER'],
    'city': CHANGE_DOMAINS['SUPPLIER'],
    'street': CHANGE_DOMAINS['SUPPLIER'],
    'building': CHANGE_DOMAINS['SUPPLIER'],

    # Packaging
    'box_type': CHANGE_DOMAINS['PACKAGING'],
    'box_length_mm': CHANGE_DOMAINS['PACKAGING'],
    'box_width_mm': CHANGE_DOMAINS['PACKAGING'],
    'box_height_mm': CHANGE_DOMAINS['PACKAGING'],
    'box_weight_kg': CHANGE_DOMAINS['PACKAGING'],
    'box_stacking': CHANGE_DOMAINS['PACKAGING'],
    'pallet_type': CHANGE_DOMAINS['PACKAGING'],
    'pallet_length_mm': CHANGE_DOMAINS['PACKAGING'],
    'pallet_width_mm': CHANGE_DOMAINS['PACKAGING'],
    'pallet_height_mm': CHANGE_DOMAINS['PACKAGING'],
    'pallet_weight_kg': CHANGE_DOMAINS['PACKAGING'],
    'pallet_stacking': CHANGE_DOMAINS['PACKAGING'],
    'box_per_pallet': CHANGE_DOMAINS['PACKAGING'],
    'part_per_box': CHANGE_DOMAINS['PACKAGING'],

    # Production
    'line_code': CHANGE_DOMAINS['PRODUCTION'],
    'line_name_ch': CHANGE_DOMAINS['PRODUCTION'],
    'line_name_en': CHANGE_DOMAINS['PRODUCTION'],
    'workshop_code': CHANGE_DOMAINS['PRODUCTION'],
    'workshop_name': CHANGE_DOMAINS['PRODUCTION'],
    'production_part_disposal': CHANGE_DOMAINS['PRODUCTION'],

    # Specification
    'part_name_ch': CHANGE_DOMAINS['SPEC'],
    'part_name_ru': CHANGE_DOMAINS['SPEC'],
    'part_weight_kg': CHANGE_DOMAINS['SPEC'],
    'interchangeable': CHANGE_DOMAINS['SPEC'],

    # Configuration
    'configuration': CHANGE_DOMAINS['CONFIG'],
    'transmission': CHANGE_DOMAINS['CONFIG'],
    'part_per_vehicle': CHANGE_DOMAINS['CONFIG'],

    # Color
    'color_code': CHANGE_DOMAINS['COLOR'],
    'color_name_ch': CHANGE_DOMAINS['COLOR'],
    'color_name_ru': CHANGE_DOMAINS['COLOR'],
}


# ============================================================================
# ENUM COLUMN MAPPING (single source of truth for enum_validator)
# ============================================================================
# Maps ENUM-backed Excel column names (UPPERCASE) to ENUM object names
# in database.py (as strings, to keep this module import-free).
# enum_validator resolves names via getattr() and lowercases the keys,
# so both 'LOCALIZATION' and 'localization' are covered.
ENUM_COLUMN_MAPPING: dict[str, str] = {
    # MFT pipeline
    'LOCALIZATION': 'LOCALIZATION_ENUM',
    'BOX_TYPE': 'PACKAGING_TYPE_ENUM',
    'PALLET_TYPE': 'PACKAGING_TYPE_ENUM',
    'BOM_PRODUCT_CODE': 'BOM_PRODUCT_CODE_ENUM',
    'MODEL_NAME': 'MODEL_NAMES_ENUM',
    'WORKSHOP_CODE': 'WORKSHOP_CODES_ENUM',
    'WORKSHOP_NAME': 'WORKSHOP_NAMES_ENUM',
    'CONFIGURATION': 'CONFIGURATION_ENUM',
    # BP pipeline
    'STATUS': 'BREAKPOINT_STATUS_ENUM',
    'LOCALIZATION_AFTER': 'LOCALIZATION_ENUM',
    'BOX_TYPE_AFTER': 'PACKAGING_TYPE_ENUM',
    'PALLET_TYPE_AFTER': 'PACKAGING_TYPE_ENUM',
    'WORKSHOP_CODE_AFTER': 'WORKSHOP_CODES_ENUM',
    'WORKSHOP_NAME_AFTER': 'WORKSHOP_NAMES_ENUM',
}


# ==============================================================================
# API PAGINATION CONFIGURATION
# ==============================================================================

DEFAULT_PAGE_SIZE = 100
MAX_PAGE_SIZE = 500
