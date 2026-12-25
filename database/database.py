# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position
"""
Database Models Module for Material Flow Table Database with SQLAlchemy ORM.

DATABASE ENUM TYPES, MODELS AND TABLES:
1. ENUM TYPES:
    - LOCALIZATION_ENUM:
        - yes/no - Local or foreign supplier.
        - no data - if no information about Localization status.
    - PACKAGING_TYPE_ENUM:
        - returnable/non-returnable - Packaging type.
        - no data - if no information about Packaging type.
    - BOM_PRODUCT_CODE_ENUM:
        - a01g-r-bom, a08-r-bom, b02-r-bom, b04-r-bom, b06-r-bom, b16-r-bom - BOM product codes.
        - no data - if no information about BOM product.
    - MODEL_NAMES_ENUM:
        - jolion, h3, f7, f7x, dargo, h7 - Model names.
        - no data - if no information about Model name.
    - WORKSHOP_CODES_ENUM:
        - as, comp, paint, weld, stamp, en, nb, tr, ch - Workshop codes.
        - no data - if no information about Workshop code.
    - WORKSHOP_NAMES_ENUM:
        - assembly, component, painting, welding, stamping, engine,
          nobo, transmission, chassis - Workshop names.
        - no data - if no information about Workshop name.
    - CONFIGURATION_ENUM:
        - comfort, elite, tech-plus, premium, s_version - Vehicle assembly levels.
        - no data - if no information about Configuration level.
    - BREAKPOINT_STATUS_ENUM:
        - approved, published, closed - Breakpoint execution statuses.
        - no data - if no information about status.
    - FLOW_DIRECTION_ENUM:
        - in, out - Workshop flow direction (in / out).
    - PRODUCTION_PLAN_LINE_GROUP_ENUM:
        - A/B - Production line group from the Excel sheet name.

2. CORE ENTITY TABLES:
    - supplier_data                     - Information about component suppliers
    - part_data                         - Data about automotive components (parts)
    - box_data                          - Packaging box specifications
    - pallet_data                       - Pallet (platform) specifications
    - model_data                        - Vehicle models (bom_product_code + model_code)
    - configuration_data                - Vehicle configuration types (comfort, elite, etc.)
    - transmission_data                 - Transmission / drivetrain specifications (4x4, 4x2, etc.)
    - color_data                        - Color master data (for parts)
    - engine_data                       - Engine specifications (GW4B15L, etc.)
    - workshop_data                     - Production workshops
    - line_data                         - Production lines
    - breakpoint_data                   - Technical changes (breakpoints)
    - breakpoint_checklist_data         - Versioned breakpoint checklist answers
    - breakpoint_checklist_stock_data   - Immutable stock snapshots per checklist version
    - notification_data                 - Versioned breakpoint switch notifications
    - notification_part_data            - Immutable part snapshots per notification version
    - batch_data                        - Production batches (from configuration Excel)
    - department_data                   - Company departments
    - user_role_data                    - Application-level roles (mapped to PostgreSQL roles)
    - user_data                         - Application user accounts
    - production_plan_data              - Production plan records (one row per Excel line)
    - production_plan_day_data          - Daily breakdown of a production plan record

3. JUNCTION TABLES:
    - part_to_box                - Parts ↔ Boxes (with quantity per box)
    - box_to_pallet              - Parts ↔ Boxes ↔ Pallets (with boxes per pallet)
    - part_to_model              - Parts ↔ Models ↔ Configurations
    - part_to_model_line         - Line-specific part quantities per vehicle
    - part_to_line               - Parts ↔ Production lines
    - part_to_color              - Parts ↔ Colors (M:N)
    - part_to_supplier           - Parts ↔ Suppliers (M:N, dual sourcing; v2.4.0)
    - part_to_breakpoint         - Part version history through breakpoints
    - configuration_to_transmission - SOFT allow-list of (configuration, transmission) combinations
    - batch_to_vehicle           - Allowed vehicle combinations for a batch
                                   (M:N: batch ↔ model ↔ configuration ↔ transmission ↔ engine)

STORED INFORMATION:

1. SUPPLIERS (supplier_data):
   - Basic data: identifier, name, location
   - Address: city, street, building
   - Geographic coordinates: latitude, longitude (optional, validated to Earth range)
   - Localization: yes/no (local/foreign supplier)

2. PARTS (part_data):
   - Identifiers: PART_ID, PART_NUMBER
   - Description: name, weight (kg) with CheckConstraint (>= 0)
   - Drawing/photo: optional binary file (image or PDF)
   - Suppliers: M:N via part_to_supplier (dual sourcing); part_data.supplier_id = primary supplier (transition)
   - Color: M:N via part_to_color (one part may exist in several colors)
   - Versioning: original_part_id, version_number
   - Soft delete support: deactivated_by_breakpoint_id, computed is_active
   - deactivated_by_breakpoint_id: References breakpoint that caused deactivation (SET NULL on delete)

3. PACKAGING (box_data, pallet_data):
   - Packaging type: returnable/non-returnable/no data
   - Dimensions: length, width, height (mm) with CheckConstraint (> 0)
   - Calculated parameters: volume (m³), area (m²)
   - Weight and maximum stacking capability with CheckConstraint (>= 0)
   - Automatic packaging number generation: 'R/N/no_d L-W-H' format
   - Real-time calculation via database triggers (Computed fields)
   - UniqueConstraint on (type, length, width, height) to prevent duplicates

4. ENGINES (engine_data):
   - Engine code (GW4B15L, GW4G15N, ..., no data) — unique
   - Optional attributes: name, displacement (cc), power (hp), fuel type
   - Soft-disable flag (is_active)
   - Independent vehicle dimension

5. TRANSMISSIONS (transmission_data):
   - Transmission code (4x4, 4x2, ..., no data) — unique
   - Soft-disable flag (is_active)
   - Independent vehicle dimension: allowed combinations with configurations
     are stored in configuration_to_transmission (SOFT allow-list, not FK-enforced)
   - NOTE: transmission_name removed; 'transmission' is the sole business key

6. COLORS (color_data):
   - Color code (e.g. color code from Excel) — unique
   - Color name (human-readable) — unique
   - Linked to parts via part_to_color (M:N)
   - In the BP pipeline only the AFTER part provides a color
     (the BEFORE part has no color yet; the DB accumulates colors over time)

7. PRODUCTION (workshop_data, line_data):
   - Workshops: code (as, comp, paint, etc.) and name
   - Lines: code, name, workshop affiliation (ForeignKey with RESTRICT on delete)

8. VEHICLE MODELS (model_data):
   - BOM product codes: a01g-r-bom, a08-r-bom, b02-r-bom, b04-r-bom,
     b06-r-bom, b16-r-bom, no data
   - Model codes (e.g. CC6460AB26B) — unique business key of a model variant
   - Model names: jolion, h3, f7, f7x, dargo, h7, no data
   - NOTE: bom_product_code is NOT unique: one BOM product code may have several
     model_code variants (e.g. A01G-R-BOM → CC7150BA24C, CC6450BA26B, ...)
   - Uniqueness is guaranteed by model_code

9. BATCHES (batch_data, batch_to_vehicle):
   - Batch code (letters only: RAS, RAN, ...) — unique business key
   - Total quantity of vehicles in the batch (independent of variant split)
   - Allowed vehicle combinations stored in batch_to_vehicle:
     (batch, model, configuration, transmission, engine)
   - One batch may be produced in several combinations
     (e.g. RAS with GW4B15D and with GW4B15L)
   - Batch data is typically loaded once from configuration Excel
     (2026-07-06_configuration.xlsx) and then maintained via API

10. TECHNICAL CHANGES (breakpoint_data):
    - Breakpoint number (unique, mandatory); dates: breakpoint_date_plan/_fact/_feedback
      (all nullable until known, v2.4.0)
    - Entry date into the system (auto-generated)
    - Batch information (plan / fact / feedback)
    - Description of change and solution
    - Free-text comments (from Excel)
    - Classification: change_domain (supplier, packaging, production, spec,
      config, color, multi) and change_nature (business, technical, correction)

11. CHANGE HISTORY (part_to_breakpoint):
    - Links part versions through technical changes (breakpoints)
    - Each change is specific to a model AND configuration
    - Type of change determined by presence of IDs:
         * ADD: new_part_id IS NOT NULL, old_part_id IS NULL
         * DELETE: new_part_id IS NULL, old_part_id IS NOT NULL
         * UPDATE: new_part_id = old_part_id (same part)
         * REPLACE: Two records (DELETE old + ADD new) in same breakpoint
    - All part data accessed through relationships to part_data
    - Composite primary key: (new_part_id, old_part_id, breakpoint_id,
      model_id, configuration_id)
    - Additional attributes:
         * interchangeable: free-form String (yes / no /
           "new can replace old, but old can't replace new" / ...)
         * production_part_disposal: whether old part can still be used in production
         * stock_1001: parts in transit
         * stock_1002: parts at container terminal
         * stock_1003: central warehouse
         * stock_1005: safety stock in containers
         * stock_1604: defective parts
         * stock_3029: safety stock on racks (maps from Excel QUANTITY_PARTS_IN_SS)
    - stock_* fields use Numeric(12, 3) to support both discrete parts (pcs)
      and bulk materials (kg, l)
    - stock_* fields are filled either by the BP pipeline (from Excel) or by
      the interactive monitoring checklist (breakpoint_refactoring_api.py)

12. USERS (department_data, user_role_data, user_data):
    - Departments: code and name (unique), soft-disable flag
    - Roles: application role_code (admin | editor | viewer), human-readable
      role_name, and pg_role_name (actual PostgreSQL role provisioned by
      user_roles.py: mft_admin / mft_editor / mft_viewer)
    - Users: username, email (both unique), full_name, hashed_password,
      role_id (FK, RESTRICT), department_id (FK, RESTRICT, optional),
      is_active flag, last_login_at, created_at, updated_at
    - NOTE: user_data stores APPLICATION users; their SQL privileges come
      from the PostgreSQL role referenced via role_id -> pg_role_name.
      The PostgreSQL role itself is managed by user_roles.py.

13. PRODUCTION PLAN (production_plan_data, production_plan_day_data):
    - One record per Excel line: batch, batch_date, workshop, flow_direction,
      line_group, model, configuration, engine, transmission, quantity,
      comments, created_by
    - line_group identifies production line A/B from the Excel sheet name
    - Daily breakdown (day 1..31 in Excel) stored in production_plan_day_data
      as separate rows: (plan_id, plan_date, planned_quantity)
    - quantity is the full batch size; total_planned_quantity is the SQL-
      computed monthly sum of daily planned quantities
    - NO hard allow-list of (model, configuration, engine, transmission):
      ProductionPlanData is the source of truth for which combinations exist.
      Application may warn about "new" combinations based on history.
    - batch is NOT unique: the same batch may appear in several records
      (carry-over to another day, partial production, multiple workshops)

14. BREAKPOINT CHECKLIST (
        breakpoint_checklist_data,
        breakpoint_checklist_stock_data
    ):
    - One-to-many with breakpoint_data: one BP has multiple checklist versions
    - Exactly one version per breakpoint has is_current = TRUE
    - Version numbers are unique within each breakpoint and start at 1
    - Every modification creates a new active version; the previous version
      becomes inactive and receives superseded_by_checklist_id
    - Inactive versions are read-only
    - Workflow for each persisted version: in_progress → completed
    - Stock quantities are copied into breakpoint_checklist_stock_data for
      every version, so historical versions retain their original snapshots
    - Current stock quantities in part_to_breakpoint remain the operational
      values and are not a source of historical checklist snapshots
    - Mirrors the 5 sections of bp_data_table.html:
        * Section 1: Part number changes
        * Section 2: Package size changes
        * Section 3: Package capacity changes
        * Section 4: Installation station changes
        * Section 5: Personnel and equipment load
    - checklist_completed_at / checklist_completed_by_user_id are filled
      when a particular version is completed
    - All answer fields nullable: NULL means "not answered yet"
    - "confirmed" flags default False (task not done yet)

15. BREAKPOINT NOTIFICATIONS (notification_data, notification_part_data):
    - One-to-many with breakpoint_data (one BP owns multiple versions)
    - Exactly one active version per breakpoint (is_current = TRUE)
    - version_number is unique within breakpoint_id
    - notification_status: in_progress | completed
    - notification_date: creation date of the particular version
    - batch_plan, descriptions, solutions and stock notes are immutable snapshots
    - body_number_plan / body_number_feedback: manual body identifiers
    - notification_part_data stores immutable old/new part rows, line-specific
      quantities, work centers, suppliers and change attributes
    - unproduced_batches_note: aggregated unproduced batches from monitoring
    - safety_stock_note: stock_3029 quantities grouped by old part
    - source_file: original source Excel document downloaded from G-BOM
    - approved_file: signed notification document in PDF format
    - feedback_file: production feedback document in PDF format
    - Documents are optional and stored as binary data (BYTEA)
    - File format, size and antivirus checks are performed at application layer
    - created_at / updated_at: technical record timestamps
    - created_by_user_id / updated_by_user_id: record audit users

IMPLEMENTATION FEATURES:
    - UUID format: 32 hexadecimal characters + 4 hyphens = 36 characters total
    - Automatic ID generation with prefixes:
        SUP_, PRT_, BOX_, PLT_, MDL_, CFG_, TRN_, CLR_, WSP_, LNE_, BPT_,
        NTF_, NPD_, BCH_, CHK_, CSD_, ENG_, DEP_, ROL_, USR_, PLN_, PLD_
    - All ID fields use format: PREFIX_ + UUID = 40 characters total
    - Business rule validation through CheckConstraint:
        * Positive values for dimensions, weights, quantities
        * Non-negative values for stacking heights
        * Latitude/longitude within Earth ranges
    - Enum type support for categorized data (including 'no data' fallbacks)
    - Unique constraints for dimension combinations (box/pallet)
    - Complete bidirectional relationship mapping with back_populates
    - Real-time calculation of packaging volume/area via SQLAlchemy Computed fields
    - Automatic packaging number generation via SQLAlchemy Computed expressions
    - Composite foreign keys with RESTRICT/CASCADE/SET NULL rules:
        * RESTRICT: Prevents deletion of referenced records with dependencies
        * CASCADE: Automatically deletes child records when parent deleted
        * SET NULL: Sets foreign key to NULL when referenced record deleted
    - Comprehensive indexing strategy including GIN for text search
    - Optimized lazy loading strategies:
        * selectin: Used for collections to avoid N+1 queries
        * joined: Used for single relationships when always needed
        * select: Default lazy loading for less frequently accessed relationships
    - Soft-delete pattern for master data (is_active flags) to preserve history
    - 'no data' seed records in engine_data / transmission_data as fallback
      for unknown values (NOT NULL FKs on production_plan_data)
    - Module-level separation:
        * database.py — ORM models (this module)
        * user_roles.py — PostgreSQL role management
    - Two-level role model:
        * user_role_data (application roles, this module)
        * pg_role_name (PostgreSQL roles, managed by user_roles.py)

RELATIONSHIP STRUCTURE:
    - Supplier (M) ↔ (N) Part (via part_to_supplier) (N) ↔ (N) Box (N) ↔ (N) Pallet
    - Part (N) ↔ (N) Model (with Configuration)
    - Part (N) ↔ (N) Color
    - Part (N) ↔ (N) Line (N) ↔ (1) Workshop
    - Part (N) ↔ (N) Breakpoint (change history) with model+configuration versions
    - Breakpoint (1) ↔ (N) BreakpointChecklist (versions, cascade delete)
    - BreakpointChecklist (1) ↔ (N) BreakpointChecklistStockData
      (stock snapshots, cascade delete)
    - Breakpoint (1) ↔ (N) Notification (versions, cascade delete)
    - Notification (1) ↔ (N) NotificationPartData
      (immutable part snapshots, cascade delete)
    - PartToModel (1) ↔ (N) PartToModelLine
      (line-specific quantities, cascade delete)
    - Each PartToBreakpoint links new_part and old_part versions for a specific
      model and configuration
    - Configuration (1) ↔ (N) PartToModel (N) ↔ (1) Model
    - Configuration (N) ↔ (N) Transmission (via configuration_to_transmission)
    - Model (1) ↔ (N) PartToBreakpoint (N) ↔ (1) Part (model-specific changes)
    - Model (1) ↔ (N) BatchToVehicle (N) ↔ (1) Configuration
    - Model (1) ↔ (N) BatchToVehicle (N) ↔ (1) Transmission
    - Model (1) ↔ (N) BatchToVehicle (N) ↔ (1) Engine
    - Supplier (1) ↔ (N) PartToBreakpoint (supplier change history)
    - Line (1) ↔ (N) PartToBreakpoint (line change history)
    - Department (1) ↔ (N) User (N) ↔ (1) UserRole
    - User (1) ↔ (N) ProductionPlan (created_by audit)
    - Workshop (1) ↔ (N) ProductionPlan (N) ↔ (1) Model
    - Configuration (1) ↔ (N) ProductionPlan (N) ↔ (1) Engine
    - Engine (1) ↔ (N) ProductionPlan (N) ↔ (1) Transmission
    - ProductionPlan (1) ↔ (N) ProductionPlanDay

CHANGE TRACKING (PartToBreakpoint):
    - Composite PK: (new_part_id, old_part_id, breakpoint_id, model_id,
      configuration_id)
    - new_part_id/old_part_id: References part_data versions
    - breakpoint_id: References breakpoint_data
    - model_id: References model_data (model-specific change)
    - configuration_id: References configuration_data (configuration-specific change)
    - Type of change determined by presence of IDs:
        * ADD: new_part_id NOT NULL, old_part_id NULL
        * DELETE: new_part_id NULL, old_part_id NOT NULL
        * UPDATE: new_part_id = old_part_id
        * REPLACE: Two records per breakpoint
    - Additional attributes: interchangeable, production_part_disposal, stock_*

DATABASE CONSTRAINTS SUMMARY:
    - Check Constraints:
        * part_weight_kg >= 0
        * box_weight_kg >= 0, box_length_mm > 0, box_width_mm > 0,
          box_height_mm > 0, box_stacking >= 0
        * pallet_weight_kg >= 0, pallet_length_mm > 0, pallet_width_mm > 0,
          pallet_height_mm > 0, pallet_stacking >= 0
        * part_per_box > 0 (or NULL), box_per_pallet > 0 (or NULL),
          part_per_vehicle > 0 (or NULL)
        * latitude BETWEEN -90 AND 90 (or NULL)
        * longitude BETWEEN -180 AND 180 (or NULL)
        * engine displacement_cc > 0 (or NULL), power_hp > 0 (or NULL)
        * production_plan_data.quantity >= 0
        * production_plan_day_data.planned_quantity >= 0
    - Unique Constraints:
        * supplier_name_ch, supplier_name_en (each unique, at least one required)
        * (part_number, version_number) on part_data
        * (box_type, box_length_mm, box_width_mm, box_height_mm) on box_data
        * (pallet_type, pallet_length_mm, pallet_width_mm, pallet_height_mm) on pallet_data
        * bom_product_code (no UNIQUE constraint — multiple model_code per BOM allowed)
        * model_code, model_name on model_data
        * configuration on configuration_data
        * transmission on transmission_data
        * color_code, color_name_ch, color_name_ru on color_data
        * engine_code on engine_data
        * workshop_code, workshop_name on workshop_data
        * line_code on line_data
        * breakpoint_number on breakpoint_data
        * (breakpoint_id, version_number) on breakpoint_checklist_data
        * one active checklist version per breakpoint via partial unique index
        * (breakpoint_id, version_number) on notification_data
        * one active notification version per breakpoint via partial unique index
        * (notification_id, part_to_breakpoint_id) on notification_part_data
        * (part_id, model_id, configuration_id, line_id) on part_to_model_line
        * batch_code on batch_data
        * (new_part_id, breakpoint_id, model_id, configuration_id) on part_to_breakpoint
        * department_code, department_name on department_data
        * role_code, role_name, pg_role_name on user_role_data
        * username, email on user_data
        * (plan_id, plan_date) on production_plan_day_data
    - NOT UNIQUE by design:
        * production_plan_data.batch (may repeat across records)
        * production_plan_data.(batch, batch_date) (may repeat within a day)
        * model_data.bom_product_code (one BOM may have several model variants)

Version: 2.7.0
Compatibility: Python 3.14.4+, SQLAlchemy 1.4.54+, PostgreSQL 13+
Maintainer: PLD Engineering Center
Created: 2026-01-16
Last Modified: 2026-12-25
License: MIT
Status: Production
"""
# Third-party imports
from sqlalchemy import (
    CheckConstraint, Column, Computed, Date, DateTime, Enum as SqlEnum,
    ForeignKey, ForeignKeyConstraint, func, Index, select, text,
    UniqueConstraint
)
from sqlalchemy.types import (
    Boolean, Integer, LargeBinary, Numeric, String, SmallInteger, Text
)
from sqlalchemy.orm import (
    column_property,
    declarative_base,
    relationship,
)

# Base class for tables (created by Base.metadata.create_all)
Base = declarative_base()

# Base class for views (read-only; NOT created by create_all)
ViewBase = declarative_base()

# ========== ENUM TYPES ==========
LOCALIZATION_ENUM = SqlEnum(
    'yes', 'no', 'no data',
    name='localization'
)

PACKAGING_TYPE_ENUM = SqlEnum(
    'returnable', 'non-returnable', 'no data',
    name='packaging_type'
)

BOM_PRODUCT_CODE_ENUM = SqlEnum(
    'a01g-r-bom', 'a08-r-bom', 'b02-r-bom', 'b04-r-bom', 'b06-r-bom', 'b16-r-bom', 'no data',
    name='bom_product_code'
)

MODEL_NAMES_ENUM = SqlEnum(
    'jolion', 'h3', 'f7', 'f7x', 'dargo', 'h7', 'no data',
    name='model_name'
)

WORKSHOP_CODES_ENUM = SqlEnum(
    'as', 'comp', 'paint', 'weld', 'stamp', 'en', 'nb', 'tr', 'ch', 'no data',
    name='workshop_code'
)

WORKSHOP_NAMES_ENUM = SqlEnum(
    'assembly', 'component', 'painting', 'welding', 'stamping', 'engine', 'nobo', 'transmission', 'chassis', 'no data',
    name='workshop_name'
)

CONFIGURATION_ENUM = SqlEnum(
    'comfort', 'elite', 'tech plus', 'premium', 's version', 'no data',
    name='configuration_type'
)

BREAKPOINT_STATUS_ENUM = SqlEnum(
    'approved', 'published', 'closed', 'no data',
    name='breakpoint_status'
)

FLOW_DIRECTION_ENUM = SqlEnum(
    'in', 'out',
    name='flow_direction'
)

PRODUCTION_PLAN_LINE_GROUP_ENUM = SqlEnum(
    'A', 'B',
    name='production_plan_line_group'
)

# ========== CORE ENTITY TABLES ==========
class SupplierData(Base):
    '''
    Model defines a table for storing supplier's information.
    '''
    __tablename__ = 'supplier_data'
    __table_args__ = (
        CheckConstraint(
            'supplier_name_ch IS NOT NULL OR supplier_name_en IS NOT NULL',
            name='chk_supplier_name_present'
        ),
        CheckConstraint(
            'latitude IS NULL OR (latitude BETWEEN -90 AND 90)',
            name='chk_supplier_latitude_range'
        ),
        CheckConstraint(
            'longitude IS NULL OR (longitude BETWEEN -180 AND 180)',
            name='chk_supplier_longitude_range'
        ),
        Index('idx_supplier_name_ch', 'supplier_name_ch'),
        Index('idx_supplier_name_en', 'supplier_name_en'),
        Index('idx_supplier_city', 'city'),
        Index('idx_supplier_localization', 'localization'),
        {
            'comment': """
            PURPOSE: Automotive component suppliers master data
            ---
            COLUMN DESCRIPTION:
            - supplier_id: Unique system identifier (SUP_ + 36-character UUID)
            - supplier_name_ch: Original legal entity name in Chinese (BP pipeline)
            - supplier_name_en: Official legal entity name in English (MFT pipeline)
            - location/city/street/building: Complete address
            - latitude: Geographic latitude in decimal degrees (-90..+90)
            - longitude: Geographic longitude in decimal degrees (-180..+180)
            - localization: 'yes'=local, 'no'=foreign (affects customs)
            ---
            RELATIONSHIPS:
            - Suppliers ↔ parts: M:N via part_to_supplier (dual sourcing, v2.4.0);
              'parts' = primary-supplier view (transition)
            ---
            BUSINESS RULES:
            - City is mandatory for logistics planning
            - Localization affects duty calculations
            - Supplier ID is immutable
            - Coordinates optional; when present, validated to valid Earth ranges
            - Coordinates used for logistics route optimization and map display
            - Numeric(9,6) gives ~11 cm precision — sufficient for logistics
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    supplier_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'SUP_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    supplier_name_ch = Column(
        String(200),
        unique=True,
        nullable=True,
        comment="Original supplier name in Chinese (from BP G-BOM 'Supplier Name')"
    )
    supplier_name_en = Column(
        String(200),
        unique=True,
        nullable=True,
        comment="Official supplier name in English (from MFT Excel SUPPLIER_NAME)"
    )
    location = Column(
        String(50),
        nullable=True
    )
    city = Column(
        String(50),
        nullable=True
    )
    street = Column(
        String(100),
        nullable=True
    )
    building = Column(
        String(10),
        nullable=True
    )
    latitude = Column(
        Numeric(9, 6),
        nullable=True
    )
    longitude = Column(
        Numeric(9, 6),
        nullable=True
    )
    localization = Column(
        LOCALIZATION_ENUM,
        nullable=False
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    parts = relationship(
        'PartData',
        back_populates='supplier',
        lazy='selectin'
    )
    part_links = relationship(
        'PartToSupplier',
        back_populates='supplier',
        lazy='select'
    )
    breakpoint_changes = relationship(
        'PartToBreakpoint',
        foreign_keys='PartToBreakpoint.supplier_id',
        back_populates='supplier',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )

class PartData(Base):
    '''
    Model defines a table for storing component's information.
    '''
    __tablename__ = 'part_data'
    __table_args__ = (
        Index('idx_part_number', 'part_number'),
        Index('idx_part_name_ch', 'part_name_ch'),
        Index('idx_part_weight', 'part_weight_kg'),
        Index('idx_part_supplier_id', 'supplier_id'),
        Index('idx_part_deactivated', 'deactivated_by_breakpoint_id'),
        UniqueConstraint('part_number', 'version_number', name='uq_part_number_version'),
        {
            'comment': """
            PURPOSE: Automotive component master data with versioning support
            ---
            COLUMN DESCRIPTION:
            - part_id: Unique system identifier (PRT_ + 36-character UUID)
            - part_number: Business number (99999AAA999 format)
            - part_name_ch: Original Chinese name (BP)
            - part_name_ru: Russian translation (MFT, user)
            - part_weight_kg: Weight in kilograms (precision 0.01)
            - part_drawing: Optional binary photo or PDF drawing of the part
            - supplier_id: References supplier_data
            - is_active: Computed property - True if part has at least one active model association
            - deactivated_by_breakpoint_id: Which breakpoint caused deactivation
              (deactivated_at is computed from breakpoint dates)
            - original_part_id: First version of this part (for grouping versions)
            - version_number: Version number (1, 2, 3, ...)
            ---
            RELATIONSHIPS:
            - Many-to-Many with: ModelData, LineData, BoxData, BreakpointData
            - Many-to-Many with: SupplierData (via part_to_supplier, v2.4.0); supplier_id = primary supplier (transition)
            ---
            BUSINESS RULES:
            - Part number follows corporate standard
            - Weight critical for logistics costing
            - supplier_id holds the primary supplier; the full list (dual sourcing) lives in part_to_supplier
            - Parts are never physically deleted, only deactivated (soft delete)
            - Historical data in part_to_breakpoint remains valid
            - deactivated_at is ALWAYS derived from COALESCE(breakpoint_date_fact, breakpoint_date_plan)
            - Single source of truth: breakpoint_data breakpoint dates
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    part_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'PRT_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    part_number = Column(
        String(50),
        nullable=False,
        comment="Business number; not unique — one part_number has many versions "
                "(uniqueness is enforced on (part_number, version_number))"
    )
    part_name_ch = Column(
        String(100),
        nullable=True,
        comment="Original part name in Chinese (from BP G-BOM 'Part Name(CHN)')"
    )
    part_name_ru = Column(
        String(100),
        nullable=True,
        comment="Russian translation of the part name "
                "(from MFT Excel PART_NAME or user input)"
    )
    part_weight_kg = Column(
        Numeric(5, 2),
        CheckConstraint('part_weight_kg >= 0'),
        nullable=True
    )
    part_drawing = Column(
        LargeBinary,
        nullable=True,
        comment="Optional binary photo or PDF drawing of the part"
    )
    supplier_id = Column(
        String(40),
        ForeignKey('supplier_data.supplier_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Primary supplier (transition period); the complete supplier list "
                "including dual sourcing is in part_to_supplier"
    )
    # Versioning fields
    deactivated_by_breakpoint_id = Column(
        String(40),
        ForeignKey('breakpoint_data.breakpoint_id', ondelete='SET NULL'),
        nullable=True,
        comment="References the breakpoint that caused deactivation. "
                "Deactivation date is derived from COALESCE(breakpoint_date_fact, breakpoint_date_plan)"
    )
    original_part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='SET NULL'),
        nullable=True,
        comment="First version ID for grouping all versions of the same part"
    )
    version_number = Column(
        Integer,
        nullable=False,
        default=1,
        comment="Version number (starts at 1 for original)"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    supplier = relationship(
        'SupplierData',
        back_populates='parts',
        lazy='joined'
    )
    suppliers = relationship(
        'PartToSupplier',
        back_populates='part',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    boxes = relationship(
        'PartToBox',
        back_populates='part',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    models = relationship(
        'PartToModel',
        back_populates='part',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    lines = relationship(
        'PartToLine',
        back_populates='part',
        lazy='select',
        cascade='all, delete-orphan'
    )
    box_pallet_combinations = relationship(
        'BoxToPallet',
        back_populates='part',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    colors = relationship(
        'PartToColor',
        back_populates='part',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    new_versions = relationship(
        'PartToBreakpoint',
        foreign_keys='PartToBreakpoint.new_part_id',
        back_populates='new_part',
        lazy='select'
    )
    old_versions = relationship(
        'PartToBreakpoint',
        foreign_keys='PartToBreakpoint.old_part_id',
        back_populates='old_part',
        lazy='select'
    )
    deactivation_breakpoint = relationship(
        'BreakpointData',
        foreign_keys=[deactivated_by_breakpoint_id],
        lazy='joined',
        back_populates='deactivated_parts'
    )
    original_part = relationship(
        'PartData',
        remote_side=[part_id],
        foreign_keys=[original_part_id],
        lazy='joined'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )
    # Properties
    @property
    def deactivated_at(self):
        """
        Part deactivation date.
        
        ALWAYS taken from breakpoint_data: COALESCE(breakpoint_date_fact, breakpoint_date_plan),
        which guarantees a single source of truth.
        
        Returns:
            datetime or None: The effective date of the breakpoint
                             that deactivated the part
        """
        if self.deactivated_by_breakpoint_id and self.deactivation_breakpoint:
            bp = self.deactivation_breakpoint
            return bp.breakpoint_date_fact or bp.breakpoint_date_plan
        return None

    @property
    def is_active(self):
        """
        Part is active if there is at least one active connection to a model.
        
        Note: A part can be active for some models and inactive for others.
        """
        return any(model.is_active for model in self.models)

    @property
    def deactivated_by(self):
        """
        Returns the BreakpointData object that caused the deactivation.
        
        Returns:
            BreakpointData or None: The breakpoint that caused deactivation
        """
        return self.deactivation_breakpoint

    @property
    def is_fully_deactivated(self):
        """
        Checks if the part is fully deactivated (for all models).
        
        Returns:
            bool: True if there are no active connections to models
        """
        return not self.is_active

    @property
    def active_models(self):
        """List of models for which the part is active"""
        return [model for model in self.models if model.is_active]

    @property
    def inactive_models(self):
        """List of models for which the part is inactive"""
        return [model for model in self.models if not model.is_active]

    @property
    def deactivation_info(self):
        """
        Complete deactivation information.
        
        Returns:
            dict: Contains breakpoint, date and reason for deactivation
        """
        if not self.deactivated_by_breakpoint_id:
            return None

        return {
            'breakpoint_id': self.deactivated_by_breakpoint_id,
            'breakpoint_number': self.deactivation_breakpoint.breakpoint_number if self.deactivation_breakpoint else None,
            'deactivated_at': self.deactivated_at,
            'breakpoint_status': self.deactivation_breakpoint.breakpoint_status if self.deactivation_breakpoint else None,
            'description_ch': self.deactivation_breakpoint.description_ch if self.deactivation_breakpoint else None,
            'description_ru': self.deactivation_breakpoint.description_ru if self.deactivation_breakpoint else None,
            'solution_ch': self.deactivation_breakpoint.solution_ch if self.deactivation_breakpoint else None,
            'solution_ru': self.deactivation_breakpoint.solution_ru if self.deactivation_breakpoint else None,
        }


class BoxData(Base):
    '''
    Model defines a table for storing box's information.
    '''
    __tablename__ = 'box_data'
    __table_args__ = (
        Index('idx_box_number', 'box_number'),
        Index('idx_box_type', 'box_type'),
        Index('idx_box_dimensions',
              'box_length_mm', 'box_width_mm', 'box_height_mm'),
        UniqueConstraint('box_type', 'box_length_mm', 'box_width_mm', 'box_height_mm',
                         name='unique_box_dimensions'),
        {
            'comment': """
            PURPOSE: Packaging specifications for logistics
            ---
            COLUMN DESCRIPTION:
            - box_id: Unique system identifier (BOX_ + 36-character UUID)
            - box_number: Auto-generated from type and dimensions (R/N L-W-H)
            - box_type: 'returnable' or 'non-returnable'
            - Dimensions: Length/Width/Height in mm
            - box_vol_m3/box_area_m2: Calculated from dimensions
            - box_stacking: Max safe box stacking height
            ---
            RELATIONSHIPS:
            - Many-to-Many with: PartData (via part_to_box)
            - Many-to-Many with: PalletData (via box_to_pallet)
            ---
            BUSINESS RULES:
            - Standard sizes:
                - 400x300x200mm - Small electronic components
                - 600x400x300mm - Middle nodes (sensors, control units)
                - 800x600x400mm - Large parts (headlights, seats)
                - 1200x800x600mm - Very large components (doors, hoods)
            - Dimensions in 5mm increments
            - Volume/area auto-calculated on insert/update
            - Box number auto-generated from type and dimensions
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    box_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'BOX_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    box_type = Column(
        PACKAGING_TYPE_ENUM,
        nullable=False
    )
    box_weight_kg = Column(
        Numeric(5, 2),
        CheckConstraint('box_weight_kg >= 0'),
        nullable=True
    )
    box_length_mm = Column(
        SmallInteger,
        CheckConstraint('box_length_mm > 0'),
        nullable=True
    )
    box_width_mm = Column(
        SmallInteger,
        CheckConstraint('box_width_mm > 0'),
        nullable=True
    )
    box_height_mm = Column(
        SmallInteger,
        CheckConstraint('box_height_mm > 0'),
        nullable=True
    )
    box_number = Column(String(50), Computed(
        """
        CASE
            WHEN box_type IS NOT NULL
                AND box_length_mm IS NOT NULL
                AND box_width_mm IS NOT NULL
                AND box_height_mm IS NOT NULL
            THEN 
                CASE 
                    WHEN box_type = 'returnable' THEN 'R ' || 
                        box_length_mm::text || '-' ||
                        box_width_mm::text || '-' ||
                        box_height_mm::text
                    WHEN box_type = 'non-returnable' THEN 'N ' ||
                        box_length_mm::text || '-' ||
                        box_width_mm::text || '-' ||
                        box_height_mm::text
                    WHEN box_type = 'no data' THEN 'no_d ' ||
                        box_length_mm::text || '-' ||
                        box_width_mm::text || '-' ||
                        box_height_mm::text
                    ELSE NULL
                END
            ELSE NULL
        END
        """
        ), nullable=True
    )
    box_vol_m3 = Column(Numeric(8, 4), Computed(
        """
        CASE
            WHEN box_length_mm IS NOT NULL
                 AND box_width_mm IS NOT NULL
                 AND box_height_mm IS NOT NULL
            THEN ROUND(
                (box_length_mm::numeric / 1000.0) *
                (box_width_mm::numeric / 1000.0) *
                (box_height_mm::numeric / 1000.0), 4
            )
            ELSE NULL
        END
        """
        ), nullable=True
    )
    box_area_m2 = Column(Numeric(8, 4), Computed(
        """
        CASE
            WHEN box_length_mm IS NOT NULL
                 AND box_width_mm IS NOT NULL
            THEN ROUND(
                (box_length_mm::numeric / 1000.0) *
                (box_width_mm::numeric / 1000.0), 4
            )
            ELSE NULL
        END
        """
        ), nullable=True
    )
    box_stacking = Column(
        SmallInteger,
        CheckConstraint('box_stacking >= 0'),
        nullable=True
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    parts = relationship(
        'PartToBox',
        back_populates='box',
        lazy='select'
    )
    pallets = relationship(
        'BoxToPallet',
        back_populates='box',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class PalletData(Base):
    '''
    Model defines a table for storing pallet's information.
    '''
    __tablename__ = 'pallet_data'
    __table_args__ = (
        Index('idx_pallet_number', 'pallet_number'),
        Index('idx_pallet_type', 'pallet_type'),
        Index('idx_pallet_dimensions',
              'pallet_length_mm', 'pallet_width_mm', 'pallet_height_mm'),
        UniqueConstraint('pallet_type', 'pallet_length_mm', 'pallet_width_mm', 'pallet_height_mm',
                         name='unique_pallet_dimensions'),
        {
            'comment': """
            PURPOSE: Pallet specifications for logistics
            ---
            COLUMN DESCRIPTION:
            - pallet_id: Unique system identifier (PLT_ + 36-character UUID)
            - pallet_number: Auto-generated from type and dimensions (R/N L-W-H)
            - pallet_type: 'returnable' or 'non-returnable'
            - Dimensions: Length/Width/Height in mm
            - pallet_vol_m3/pallet_area_m2: Calculated from dimensions
            - pallet_stacking: Max safe pallet stacking height
            ---
            RELATIONSHIPS:
            - Many-to-Many with: BoxData (via box_to_pallet)
            ---
            BUSINESS RULES:
            - Standard sizes:
                - 1200x800mm - Euro
                - 1200x1000mm - Industrial
            - Dimensions in 10mm increments
            - Volume/area auto-calculated on insert/update
            - Pallet number auto-generated from type and dimensions
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    pallet_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'PLT_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    pallet_type = Column(
        PACKAGING_TYPE_ENUM,
        nullable=False
    )
    pallet_weight_kg = Column(
        Numeric(5, 2),
        CheckConstraint('pallet_weight_kg >= 0'),
        nullable=True
    )
    pallet_length_mm = Column(
        SmallInteger,
        CheckConstraint('pallet_length_mm > 0'),
        nullable=True
    )
    pallet_width_mm = Column(
        SmallInteger,
        CheckConstraint('pallet_width_mm > 0'),
        nullable=True
    )
    pallet_height_mm = Column(
        SmallInteger,
        CheckConstraint('pallet_height_mm > 0'),
        nullable=True
    )
    pallet_number = Column(String(50), Computed(
        """
        CASE
            WHEN pallet_type IS NOT NULL
                AND pallet_length_mm IS NOT NULL
                AND pallet_width_mm IS NOT NULL
                AND pallet_height_mm IS NOT NULL
            THEN 
                CASE 
                    WHEN pallet_type = 'returnable' THEN 'R ' || 
                        pallet_length_mm::text || '-' ||
                        pallet_width_mm::text || '-' ||
                        pallet_height_mm::text
                    WHEN pallet_type = 'non-returnable' THEN 'N ' ||
                        pallet_length_mm::text || '-' ||
                        pallet_width_mm::text || '-' ||
                        pallet_height_mm::text
                    WHEN pallet_type = 'no data' THEN 'no_d ' ||
                        pallet_length_mm::text || '-' ||
                        pallet_width_mm::text || '-' ||
                        pallet_height_mm::text
                    ELSE NULL
                END
            ELSE NULL
        END
        """
        ), nullable=True
    )
    pallet_vol_m3 = Column(Numeric(8, 4), Computed(
        """
        CASE
            WHEN pallet_length_mm IS NOT NULL
                 AND pallet_width_mm IS NOT NULL
                 AND pallet_height_mm IS NOT NULL
            THEN ROUND(
                (pallet_length_mm::numeric / 1000.0) *
                (pallet_width_mm::numeric / 1000.0) *
                (pallet_height_mm::numeric / 1000.0), 4
            )
            ELSE NULL
        END
        """
        ), nullable=True
    )
    pallet_area_m2 = Column(Numeric(8, 4), Computed(
        """
        CASE
            WHEN pallet_length_mm IS NOT NULL
                 AND pallet_width_mm IS NOT NULL
            THEN ROUND(
                (pallet_length_mm::numeric / 1000.0) *
                (pallet_width_mm::numeric / 1000.0), 4
            )
            ELSE NULL
        END
        """
        ), nullable=True
    )
    pallet_stacking = Column(
        SmallInteger,
        CheckConstraint('pallet_stacking >= 0'),
        nullable=True
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    boxes = relationship(
        'BoxToPallet',
        back_populates='pallet',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class ModelData(Base):
    '''
    Model defines a table for storing model's information.
    '''
    __tablename__ = 'model_data'
    __table_args__ = (
        Index('idx_model_code', 'model_code'),
        Index('idx_model_name', 'model_name'),
        Index('idx_model_bom_product_code', 'bom_product_code'),
        {
            'comment': """
            PURPOSE: Vehicle model master data
            ---
            COLUMN DESCRIPTION:
            - model_id: Unique system identifier (MDL_ + 36-character UUID)
            - bom_product_code: Code from BOM (Bill of Materials),
              e.g. a01g-r-bom, a08-r-bom, b02-r-bom
            - model_code: Unique model variant code (e.g. CC6460AB26B)
            - model_name: Marketing names (Jolion, H3, etc.)
            ---
            RELATIONSHIPS:
            - Many-to-Many with: PartData (via part_to_model)
            ---
            BUSINESS RULES:
            - Model codes follow platform-generation-variant pattern
            - Used for BOM (Bill of Materials) configuration
            - bom_product_code is NOT unique: one BOM product code may have
              several model_code variants
            - Uniqueness of a model variant is guaranteed by model_code
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    model_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'MDL_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    bom_product_code = Column(
        BOM_PRODUCT_CODE_ENUM,
        nullable=False
        )
    model_code = Column(
        String(15),
        unique=True,
        nullable=False
    )
    model_name = Column(
        MODEL_NAMES_ENUM,
        nullable=False
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    parts = relationship(
        'PartToModel',
        back_populates='model',
        lazy='select'
    )
    breakpoint_changes = relationship(
        'PartToBreakpoint',
        foreign_keys='PartToBreakpoint.model_id',
        back_populates='model',
        lazy='select'
    )
    production_plans = relationship(
        'ProductionPlanData',
        back_populates='model',
        lazy='select'
    )
    batch_vehicles = relationship(
        'BatchToVehicle',
        back_populates='model',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class ConfigurationData(Base):
    '''
    Model defines a table for storing configuration types.
    '''
    __tablename__ = 'configuration_data'
    __table_args__ = (
        Index('idx_configuration', 'configuration'),
        {
            'comment': """
            PURPOSE: Configuration types master data
            ---
            COLUMN DESCRIPTION:
            - configuration_id: Unique system identifier (CFG_ + 36-character UUID)
            - configuration: Configuration name (comfort, elite, tech_plus, premium)
            RELATIONSHIPS:
            - Many-to-Many with: TransmissionData (via configuration_to_transmission)
              Defines which transmissions are allowed for this configuration.
            - Many-to-Many with: PartData (via part_to_model)
            - One-to-Many with: ProductionPlanData (each batch picks one configuration)
            ---
            ---
            BUSINESS RULES:
            - Configuration names are unique
            - Used across all vehicle models
            - Affects part consumption per vehicle
            - Transmission is an INDEPENDENT dimension of a vehicle, NOT an
              attribute of ConfigurationData. The allowed combinations are
              defined in configuration_to_transmission (M:N).
            - The actual combination used by a specific batch is stored in
              ProductionPlanData (configuration_id + transmission_id)
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    configuration_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'CFG_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    configuration = Column(
        CONFIGURATION_ENUM,
        unique=True,
        nullable=False
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part_models = relationship(
        'PartToModel',
        back_populates='configuration'
    )
    allowed_transmissions = relationship(
        'ConfigurationToTransmission',
        back_populates='configuration',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    production_plans = relationship(
        'ProductionPlanData',
        back_populates='configuration',
        lazy='select'
    )
    breakpoint_changes = relationship(
        'PartToBreakpoint',
        back_populates='configuration',
        lazy='select'
    )
    batch_vehicles = relationship(
        'BatchToVehicle',
        back_populates='configuration',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class EngineData(Base):
    '''
    Model defines a table for storing engine specifications.
    '''
    __tablename__ = 'engine_data'
    __table_args__ = (
        Index('idx_engine_code', 'engine_code'),
        {
            'comment': """
            PURPOSE: Engine master data
            ---
            COLUMN DESCRIPTION:
            - engine_id: Unique system identifier (ENG_ + 36-character UUID)
            - engine_code: Engine code (GW4B15L, GW4G15N, ..., no data)
            - engine_name: Human-readable name (optional)
            - displacement_cc: Engine displacement in cubic centimeters
            - power_hp: Maximum power in horsepower
            - fuel_type: Fuel type (petrol, diesel, hybrid, electric)
            - is_active: Soft-disable flag
            ---
            RELATIONSHIPS:
            - One engine is used in many production plans
              (1:N with ProductionPlanData)
            ---
            BUSINESS RULES:
            - Engine codes are unique
            - 'no data' engine exists as fallback for unknown engines
            - Engines are never physically deleted (is_active=False)
            - Engine is an INDEPENDENT dimension of a vehicle:
              the same engine can be installed on different models,
              configurations and drivetrains
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    engine_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'ENG_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    engine_code = Column(
        String(50),
        unique=True,
        nullable=False,
        comment="Engine code (e.g. GW4B15L, GW4G15N, no data)"
    )
    engine_name = Column(
        String(200),
        nullable=True
    )
    displacement_cc = Column(
        Integer,
        CheckConstraint(
            'displacement_cc IS NULL OR displacement_cc > 0',
            name='chk_engine_displacement'
        ),
        nullable=True
    )
    power_hp = Column(
        SmallInteger,
        CheckConstraint(
            'power_hp IS NULL OR power_hp > 0',
            name='chk_engine_power'
        ),
        nullable=True
    )
    fuel_type = Column(
        String(20),
        nullable=True,
        comment="Fuel type: petrol, diesel, hybrid, electric"
    )
    is_active = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true')
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    production_plans = relationship(
        'ProductionPlanData',
        back_populates='engine',
        lazy='select'
    )
    batch_vehicles = relationship(
        'BatchToVehicle',
        back_populates='engine',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class TransmissionData(Base):
    '''
    Model defines a table for storing transmission / drivetrain specifications.
    '''
    __tablename__ = 'transmission_data'
    __table_args__ = (
        Index('idx_transmission', 'transmission'),
        {
            'comment': """
            PURPOSE: Transmission / drivetrain master data
            ---
            COLUMN DESCRIPTION:
            - transmission_id: Unique system identifier (TRN_ + 36-character UUID)
            - transmission: Transmission code (4x4, 4x2, no data)
            - drive_type: Drivetrain type (full-time, part-time, on-demand)
            - is_active: Soft-disable flag
            ---
            RELATIONSHIPS:
            - Many-to-Many with: ConfigurationData (via configuration_to_transmission)
              Defines which configurations are allowed for this transmission.
            - One-to-Many with: ProductionPlanData (each batch picks one transmission)
            ---
            BUSINESS RULES:
            - Transmission codes are unique
            - 'no data' transmission exists as fallback for unknown values
            - Transmissions are never physically deleted (is_active=False)
            - Transmission is an INDEPENDENT dimension of a vehicle, NOT an
              attribute of ConfigurationData. Combinations premium+4x4 and
              premium+4x2 are distinct vehicles with potentially different BOMs.
            - Allowed combinations are managed in configuration_to_transmission
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    transmission_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'TRN_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    transmission = Column(
        String(20),
        unique=True,
        nullable=False,
        comment="Transmission (e.g. 4x4, 4x2, no data)"
    )
    is_active = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true')
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    allowed_configurations = relationship(
        'ConfigurationToTransmission',
        back_populates='transmission',
        lazy='selectin'
    )
    production_plans = relationship(
        'ProductionPlanData',
        back_populates='transmission',
        lazy='select'
    )
    batch_vehicles = relationship(
        'BatchToVehicle',
        back_populates='transmission',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class BatchData(Base):
    '''
    Model defines a table for storing production batch master data.
    '''
    __tablename__ = 'batch_data'
    __table_args__ = (
        Index('idx_batch_code', 'batch_code'),
        {
            'comment': """
            PURPOSE: Production batch master data (from configuration Excel)
            ---
            COLUMN DESCRIPTION:
            - batch_id: Unique system identifier (BCH_ + 36-character UUID)
            - batch_code: Batch code from Excel (letters only: RAS, RAN, ...).
              Unique across the whole table.
            - quantity_vehicle_in_batch: Total number of vehicles in the batch
              (independent of how they are split across variants)
            ---
            RELATIONSHIPS:
            - One batch has one or more allowed vehicle combinations
              (1:N with BatchToVehicle)
            ---
            BUSINESS RULES:
            - batch_code is UNIQUE (e.g. RAS always denotes the same variant)
            - The full sequence (RAS2026, RAS2027, ...) is generated externally
              and is NOT stored here
            - One batch may be produced in several vehicle combinations
              (e.g. RAS with GW4B15D and with GW4B15L)
            - quantity_vehicle_in_batch is the total for the whole batch,
              not per combination
            ---
            AUDIT:
            - created_at, updated_at, created_by_user_id, updated_by_user_id
            """
        },
    )
    batch_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'BCH_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    batch_code = Column(
        String(20),
        unique=True,
        nullable=False,
        comment="Batch code from Excel (letters only: RAS, RAN, ...)"
    )
    quantity_vehicle_in_batch = Column(
        Integer,
        nullable=True,
        comment="Total number of vehicles in the batch (independent of variant split)"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    vehicles = relationship(
        'BatchToVehicle',
        back_populates='batch',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class ColorData(Base):
    '''
    Model defines a table for storing color master data.
    '''
    __tablename__ = 'color_data'
    __table_args__ = (
        CheckConstraint(
            'color_name_ch IS NOT NULL OR color_name_ru IS NOT NULL',
            name='chk_color_name_present'
        ),
        Index('idx_color_code', 'color_code'),
        Index('idx_color_name_ch', 'color_name_ch'),
        {
            'comment': """
            PURPOSE: Color master data for automotive parts
            ---
            COLUMN DESCRIPTION:
            - color_id: Unique system identifier (CLR_ + 36-character UUID)
            - color_code: Business color code (from Excel COLOR_CODE)
            - color_name_ch: Original Chinese name (BP)
            - color_name_ru: Human-readable color name (MFT, user)
            ---
            RELATIONSHIPS:
            - Many-to-Many with: PartData (via part_to_color)
            ---
            BUSINESS RULES:
            - color_code is unique (business key)
            - color_name_ch and color_name_ru are each unique
            - Color is an INDEPENDENT dimension, not an attribute of PartData
              (one part may exist in several colors)
            - Color is linked to PartData via M:N (part_to_color)
            - In the BP pipeline only the AFTER part provides color
              (the BEFORE part has no color yet; the DB accumulates colors over time)
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    color_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'CLR_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    color_code = Column(
        String(50),
        unique=True,
        nullable=False
    )
    color_name_ch = Column(
        String(200),
        unique=True,
        nullable=True,
        comment="Original color name in Chinese (from BP G-BOM 'Color Name')"
    )
    color_name_ru = Column(
        String(200),
        unique=True,
        nullable=True,
        comment="Russian translation of the color name "
                "(from MFT Excel COLOR_NAME or user input)"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    parts = relationship(
        'PartToColor',
        back_populates='color',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class WorkshopData(Base):
    '''
    Model defines a table for storing workshop's information.
    '''
    __tablename__ = 'workshop_data'
    __table_args__ = (
        Index('idx_workshop_code', 'workshop_code'),
        Index('idx_workshop_name', 'workshop_name'),
        {
            'comment': """
            PURPOSE: Production workshop organization
            ---
            COLUMN DESCRIPTION:
            - workshop_id: Unique system identifier (WSP_ + 36-character UUID)
            - workshop_code: Process codes (AS, COMP, etc.)
            - workshop_name: Full names (Assembly, Component, etc.)
            ---
            RELATIONSHIPS:
            - One workshop contains many lines (1:N with LineData)
            ---
            BUSINESS RULES:
            - Workshops represent manufacturing process steps
            - Codes follow production flow sequence
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    workshop_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'WSP_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    workshop_code = Column(
        WORKSHOP_CODES_ENUM,
        unique=True,
        nullable=False
    )
    workshop_name = Column(
        WORKSHOP_NAMES_ENUM,
        unique=True,
        nullable=False
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    lines = relationship(
        'LineData',
        back_populates='workshop',
        lazy='joined'
    )
    production_plans = relationship(
        'ProductionPlanData',
        back_populates='workshop',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class LineData(Base):
    '''
    Model defines a table for storing line's information.
    '''
    __tablename__ = 'line_data'
    __table_args__ = (
        Index('idx_line_code', 'line_code'),
        Index('idx_line_name_ch', 'line_name_ch'),
        Index('idx_line_workshop_id', 'workshop_id'),
        {
            'comment': """
            PURPOSE: Production line specifications
            ---
            COLUMN DESCRIPTION:
            - line_id: Unique system identifier (LNE_ + 36-character UUID)
            - line_code: Line identifier within workshop
            - line_name_ch / line_name_en: Chinese original and English name (split from one Excel cell)
            - workshop_id: References workshop_data
            ---
            RELATIONSHIPS:
            - Many-to-One with: WorkshopData
            - Many-to-Many with: PartData (via part_to_line)
            ---
            BUSINESS RULES:
            - Each line belongs to exactly one workshop
            - Parts are assigned to specific installation lines
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    line_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'LNE_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    line_code = Column(
        String(10),
        unique=True,
        nullable=False
    )
    line_name_ch = Column(
        String(100),
        nullable=True,
        comment="Original line name in Chinese — text before the parentheses "
                "in BP G-BOM 'Workcenter Name'"
    )
    line_name_en = Column(
        String(100),
        nullable=True,
        comment="Line name in English — content of the parentheses in BP G-BOM "
                "'Workcenter Name' (extract_parentheses_content) or MFT Excel LINE_NAME"
    )
    workshop_id = Column(
        String(40),
        ForeignKey('workshop_data.workshop_id', ondelete='RESTRICT'),
        nullable=False,
        comment="The production workshop cannot be deleted if there are lines!"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    workshop = relationship(
        'WorkshopData',
        back_populates='lines',
        lazy='joined'
    )
    parts = relationship(
        'PartToLine',
        back_populates='line',
        lazy='select'
    )
    model_quantities = relationship(
        'PartToModelLine',
        back_populates='line',
        lazy='select'
    )
    breakpoint_changes = relationship(
        'PartToBreakpoint',
        foreign_keys='PartToBreakpoint.line_id',
        back_populates='line',
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class BreakpointData(Base):
    '''
    Model defines a table for storing technical change's information.
    '''
    __tablename__ = 'breakpoint_data'
    __table_args__ = (
        Index('idx_breakpoint_number', 'breakpoint_number'),
        Index('idx_breakpoint_date_plan', 'breakpoint_date_plan'),
        Index('idx_breakpoint_created_at', 'created_at'),
        Index('idx_breakpoint_batch_plan', 'batch_plan'),
        Index('idx_breakpoint_batch_fact', 'batch_fact'),
        Index('idx_breakpoint_batch_feedback', 'batch_feedback'),
        Index('idx_breakpoint_domain', 'change_domain'),
        Index('idx_breakpoint_nature', 'change_nature'),
        Index('idx_breakpoint_domain_nature', 'change_domain', 'change_nature'),
        {
            'comment': """
            PURPOSE: Technical change management (breakpoints) with classification
            ---
            COLUMN DESCRIPTION:
            - breakpoint_id: Unique system identifier (BPT_ + 36-character UUID)
            - breakpoint_number: Engineering change identifier (VARCHAR(10), no hyphen):
                * BPYYNNNNNN — automatic (e.g. BP26000000)
                * MANYYNNNNN — manual     (e.g. MAN2600001)
            - breakpoint_status: Execution status of breakpoint
            - breakpoint_date_plan/_fact/_feedback: planned/actual/reported effective dates
              (matched to batch_plan/batch_fact/batch_feedback; NULL until known)
            - batch_plan: Planned batch number
            - batch_fact: Real batch number
            - batch_feedback: Feedback on the batch (from Excel)
            - description_ch / description_ru: Cause description — Chinese original (Excel) and Russian translation (user)
            - solution_ch / solution_ru: Solution description — Chinese original (Excel) and Russian translation (user)
            - change_domain: WHAT changed (supplier, packaging, production, spec, config, multi)
            - change_nature: WHY it changed (business, technical, correction)
            - comments: Free-text comments (from Excel)
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            ---
            CLASSIFICATION:
            - Domain: supplier | packaging | production | spec | config | multi
            - Nature: business | technical | correction
            ---
            SOURCES:
            - Automatic: BP pipeline from Excel (BPYYNNNNNN, e.g. BP26000000)
            - Manual: MFT Modify API (MANYYNNNNN, e.g. MAN2600001)
            ---
            INDEXES:
            - idx_breakpoint_number: For breakpoint lookups
            - idx_breakpoint_date_plan: For date range queries
            - idx_breakpoint_domain: For domain filtering
            - idx_breakpoint_nature: For nature filtering
            - idx_breakpoint_domain_nature: For combined filtering
            - idx_breakpoint_created_at: For creation-date range queries
            """
        },
    )
    breakpoint_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'BPT_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    breakpoint_number = Column(
        String(10),
        unique=True,
        nullable=False
    )
    breakpoint_status = Column(
        BREAKPOINT_STATUS_ENUM,
        nullable=False
    )
    batch_plan = Column(
        String(10),
        nullable=True
    )
    batch_fact = Column(
        String(10),
        nullable=True
    )
    batch_feedback = Column(
        String(100),
        nullable=True
    )
    breakpoint_date_plan = Column(
        DateTime(),
        nullable=True,
        comment="Planned effective date matching batch_plan (BP G-BOM 'In Stock' "
                "batch or BP pipeline 'Change Date'); NULL until known"
    )
    breakpoint_date_fact = Column(
        DateTime(),
        nullable=True,
        comment="Actual effective date matching batch_fact — derived from the "
                "production plan (ProductionPlanData.batch/batch_date) "
                "or entered manually"
    )
    breakpoint_date_feedback = Column(
        DateTime(),
        nullable=True,
        comment="Effective date reported by production feedback (batch_feedback); "
                "may differ from breakpoint_date_fact"
    )
    description_ch = Column(
        Text,
        nullable=True,
        comment="Change cause description — Chinese original "
                "(in BP G-BOM 'Change Description')"
    )
    description_ru = Column(
        Text,
        nullable=True,
        comment="Change cause description — Russian translation (user input)"
    )
    solution_ch = Column(
        Text,
        nullable=True,
        comment="Solution description — Chinese original (in BP G-BOM 'Solution')"
    )
    solution_ru = Column(
        Text,
        nullable=True,
        comment="Solution description — Russian translation (user input)"
    )
    comments = Column(
        Text,
        nullable=True
    )
    change_domain = Column(
        String(20),
        nullable=True,
        comment="Domain: supplier, packaging, production, spec, config, multi"
    )
    change_nature = Column(
        String(20),
        nullable=True,
        comment="Nature: business, technical, correction"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part_transitions = relationship(
        'PartToBreakpoint',
        back_populates='breakpoint',
        lazy='select'
    )
    deactivated_parts = relationship(
        'PartData',
        foreign_keys='PartData.deactivated_by_breakpoint_id',
        back_populates='deactivation_breakpoint',
        lazy='selectin'
    )
    deactivated_part_models = relationship(
        'PartToModel',
        foreign_keys='PartToModel.deactivated_by_breakpoint_id',
        back_populates='deactivation_breakpoint',
        lazy='select'
    )
    notifications = relationship(
        'NotificationData',
        back_populates='breakpoint',
        lazy='select',
        cascade='all, delete-orphan'
    )
    checklists = relationship(
        'BreakpointChecklistData',
        back_populates='breakpoint',
        lazy='select',
        cascade='all, delete-orphan'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class NotificationData(Base):
    '''
    Model defines one version of a breakpoint switch notification.

    Every modification creates a new active version with an immutable
    business snapshot. Historical inactive versions are read-only at the
    application layer.
    '''
    __tablename__ = 'notification_data'
    __table_args__ = (
        UniqueConstraint(
            'breakpoint_id',
            'version_number',
            name='uq_notification_breakpoint_version'
        ),
        Index('idx_notification_date', 'notification_date'),
        Index('idx_notification_created_at', 'created_at'),
        Index('idx_notification_status', 'notification_status'),
        Index('idx_notification_is_current', 'is_current'),
        Index(
            'idx_notification_superseded_by',
            'superseded_by_notification_id'
        ),
        Index(
            'uq_notification_current_per_breakpoint',
            'breakpoint_id',
            unique=True,
            postgresql_where=text('is_current = TRUE')
        ),
        CheckConstraint(
            'version_number >= 1',
            name='chk_notification_version_number'
        ),
        CheckConstraint(
            "notification_status IN ('in_progress', 'completed')",
            name='chk_notification_status'
        ),
        {
            'comment': """
            PURPOSE: Versioned breakpoint switch notifications
            ---
            VERSIONING:
            - One breakpoint owns multiple notification versions
            - Exactly one version per breakpoint has is_current = TRUE
            - version_number starts at 1 and is unique within breakpoint_id
            - superseded_by_notification_id points to the replacing version
            - notification_status: in_progress | completed
            ---
            IMMUTABLE SNAPSHOT:
            - batches, breakpoint dates, descriptions and solutions are copied
              from the breakpoint when the version is assembled
            - unproduced_batches_note contains the aggregated monitoring result
            - safety_stock_note contains stock_3029 quantities by old part
            - Part rows are stored independently in notification_part_data
            ---
            MANUAL FIELDS:
            - body_number_plan belongs to the planned switching block
            - body_number_feedback belongs to the actual feedback block
            - Other manual party/date values remain in breakpoint_data
            ---
            DOCUMENTS:
            - source_file: original Excel document downloaded from G-BOM
            - approved_file: signed notification in PDF format
            - feedback_file: production feedback document in PDF format
            - Documents are stored as BYTEA and downloaded separately
            ---
            AUDIT:
            - created_at, updated_at, created_by_user_id, updated_by_user_id
            """
        },
    )

    notification_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'NTF_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    breakpoint_id = Column(
        String(40),
        ForeignKey('breakpoint_data.breakpoint_id', ondelete='CASCADE'),
        nullable=False,
        comment="Breakpoint owning this notification version"
    )
    notification_date = Column(
        Date,
        nullable=False,
        server_default=func.current_date(),
        comment="Creation date of this notification version"
    )

    # Versioning
    version_number = Column(
        Integer,
        nullable=False,
        default=1,
        server_default=text('1'),
        comment="Version number within the breakpoint"
    )
    is_current = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true'),
        comment="TRUE for the single active version of the breakpoint"
    )
    superseded_by_notification_id = Column(
        String(40),
        ForeignKey(
            'notification_data.notification_id',
            ondelete='SET NULL'
        ),
        nullable=True,
        comment="Version that replaced this one"
    )
    superseded_reason = Column(
        Text,
        nullable=True,
        comment="Why this notification version was replaced"
    )
    notification_status = Column(
        String(20),
        nullable=False,
        default='in_progress',
        server_default=text("'in_progress'"),
        comment="Notification workflow status: in_progress | completed"
    )
    notification_completed_at = Column(
        DateTime,
        nullable=True,
        comment="When this notification version was completed"
    )
    notification_completed_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True,
        comment="User who completed this notification version"
    )

    # Manual notification fields
    body_number_plan = Column(
        String(100),
        nullable=True,
        comment="Body number in the planned switching block"
    )
    body_number_feedback = Column(
        String(100),
        nullable=True,
        comment="Body number in the actual feedback block"
    )

    # Immutable breakpoint snapshot
    batch_plan = Column(
        String(10),
        nullable=True,
        comment="Planned G-BOM batch captured for this version"
    )
    batch_fact = Column(
        String(10),
        nullable=True,
        comment="Actual switching batch captured for this version"
    )
    batch_feedback = Column(
        String(100),
        nullable=True,
        comment="Production feedback batch captured for this version"
    )
    breakpoint_date_plan = Column(
        DateTime,
        nullable=True,
        comment="Planned switching date captured for this version"
    )
    breakpoint_date_fact = Column(
        DateTime,
        nullable=True,
        comment="Actual switching date captured for this version"
    )
    breakpoint_date_feedback = Column(
        DateTime,
        nullable=True,
        comment="Feedback switching date captured for this version"
    )
    description_ch = Column(
        Text,
        nullable=True,
        comment="Chinese problem description captured for this version"
    )
    description_ru = Column(
        Text,
        nullable=True,
        comment="Russian problem description captured for this version"
    )
    solution_ch = Column(
        Text,
        nullable=True,
        comment="Chinese problem solution captured for this version"
    )
    solution_ru = Column(
        Text,
        nullable=True,
        comment="Russian problem solution captured for this version"
    )
    unproduced_batches_note = Column(
        Text,
        nullable=True,
        comment="Aggregated unproduced batches captured for this version"
    )
    safety_stock_note = Column(
        Text,
        nullable=True,
        comment="Stock 3029 quantities by old part captured for this version"
    )

    # Source and signed documents
    source_file = Column(
        LargeBinary,
        nullable=True,
        comment="Original source Excel document downloaded from G-BOM"
    )
    approved_file = Column(
        LargeBinary,
        nullable=True,
        comment="Signed notification document in PDF format"
    )
    feedback_file = Column(
        LargeBinary,
        nullable=True,
        comment="Production feedback document in PDF format"
    )

    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )

    # Relationships
    breakpoint = relationship(
        'BreakpointData',
        back_populates='notifications',
        lazy='joined'
    )
    part_snapshots = relationship(
        'NotificationPartData',
        back_populates='notification',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    superseded_by = relationship(
        'NotificationData',
        remote_side=[notification_id],
        foreign_keys=[superseded_by_notification_id],
        lazy='joined',
        back_populates='supersedes'
    )
    supersedes = relationship(
        'NotificationData',
        foreign_keys=[superseded_by_notification_id],
        lazy='select',
        back_populates='superseded_by'
    )
    notification_completed_by = relationship(
        'UserData',
        foreign_keys=[notification_completed_by_user_id],
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class NotificationPartData(Base):
    '''
    Model defines an immutable part snapshot for one notification version.

    Each row corresponds to one PartToBreakpoint transition. Names and
    formatted values are duplicated deliberately so later reference-data
    changes cannot rewrite historical notification versions.
    '''
    __tablename__ = 'notification_part_data'
    __table_args__ = (
        UniqueConstraint(
            'notification_id',
            'part_to_breakpoint_id',
            name='uq_notification_part_snapshot'
        ),
        Index(
            'idx_notification_part_ptb',
            'part_to_breakpoint_id'
        ),
        Index(
            'idx_notification_part_old_part',
            'old_part_id'
        ),
        Index(
            'idx_notification_part_new_part',
            'new_part_id'
        ),
        {
            'comment': """
            PURPOSE: Immutable part rows of a notification version
            ---
            SNAPSHOT GRANULARITY:
            - One row per notification version and PartToBreakpoint transition
            - Model and configuration values are captured as text
            - Old/new part IDs preserve traceability to part_data
            - Old/new numbers and names are independent snapshot values
            ---
            FORMATTED VALUES:
            - old/new_quantity_per_line always include line codes, for example
              'HAA101: 2; HAA201: 2'
            - old/new_line_names contain aggregated work centers
            - old/new_supplier_names contain aggregated suppliers
            - workshop codes/names are aggregated independently for both sides
            ---
            CHANGE ATTRIBUTES:
            - interchangeable and production_part_disposal are copied from
              part_to_breakpoint
            - stock_3029 stores the old-part safety-stock quantity
            ---
            BUSINESS RULES:
            - Historical snapshots are read-only at the application layer
            - Deleting a notification version cascades to its part snapshots
            - Referenced PartToBreakpoint and PartData records cannot be deleted
            ---
            AUDIT:
            - created_at, updated_at, created_by_user_id, updated_by_user_id
            """
        },
    )

    notification_part_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'NPD_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    notification_id = Column(
        String(40),
        ForeignKey(
            'notification_data.notification_id',
            ondelete='CASCADE'
        ),
        nullable=False,
        comment="Notification version owning this part snapshot"
    )
    part_to_breakpoint_id = Column(
        String(40),
        ForeignKey(
            'part_to_breakpoint.part_to_breakpoint_id',
            ondelete='RESTRICT'
        ),
        nullable=False,
        comment="Source part transition captured by this snapshot"
    )

    # Model and configuration snapshot
    model_id = Column(String(40), nullable=False)
    configuration_id = Column(String(40), nullable=False)
    bom_product_code = Column(String(20), nullable=True)
    model_code = Column(String(15), nullable=True)
    model_name = Column(String(50), nullable=True)
    configuration = Column(String(50), nullable=True)

    # Old part snapshot
    old_part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='RESTRICT'),
        nullable=True
    )
    old_part_number = Column(String(50), nullable=True)
    old_part_name_ch = Column(String(100), nullable=True)
    old_part_name_ru = Column(String(100), nullable=True)
    old_quantity_per_line = Column(
        Text,
        nullable=True,
        comment="Old-part quantities, e.g. 'HAA101: 2; HAA201: 3'"
    )
    old_line_names = Column(Text, nullable=True)
    old_supplier_names = Column(Text, nullable=True)
    old_workshop_codes = Column(Text, nullable=True)
    old_workshop_names = Column(Text, nullable=True)

    # New part snapshot
    new_part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='RESTRICT'),
        nullable=True
    )
    new_part_number = Column(String(50), nullable=True)
    new_part_name_ch = Column(String(100), nullable=True)
    new_part_name_ru = Column(String(100), nullable=True)
    new_quantity_per_line = Column(
        Text,
        nullable=True,
        comment="New-part quantities, e.g. 'HAA101: 2; HAA201: 3'"
    )
    new_line_names = Column(Text, nullable=True)
    new_supplier_names = Column(Text, nullable=True)
    new_workshop_codes = Column(Text, nullable=True)
    new_workshop_names = Column(Text, nullable=True)

    # Change attributes
    interchangeable = Column(String(40), nullable=True)
    production_part_disposal = Column(String(40), nullable=True)
    stock_3029 = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Old-part safety stock captured for this version"
    )

    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )

    # Relationships
    notification = relationship(
        'NotificationData',
        back_populates='part_snapshots',
        lazy='joined'
    )
    part_to_breakpoint = relationship(
        'PartToBreakpoint',
        lazy='joined'
    )
    old_part = relationship(
        'PartData',
        foreign_keys=[old_part_id],
        lazy='joined'
    )
    new_part = relationship(
        'PartData',
        foreign_keys=[new_part_id],
        lazy='joined'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class BreakpointChecklistData(Base):
    '''
    Model defines a versioned breakpoint checklist.

    All versions of one breakpoint share breakpoint_id. Exactly one version
    is active (is_current = TRUE). Modifications create a new active version;
    inactive versions are historical and read-only at the application layer.
    Persisted checklist workflow: in_progress → completed.
    '''
    __tablename__ = 'breakpoint_checklist_data'
    __table_args__ = (
        UniqueConstraint(
            'breakpoint_id',
            'version_number',
            name='uq_checklist_breakpoint_version'
        ),
        Index('idx_checklist_status', 'checklist_status'),
        Index('idx_checklist_completed_at', 'checklist_completed_at'),
        Index('idx_checklist_is_current', 'is_current'),
        Index('idx_checklist_superseded_by', 'superseded_by_checklist_id'),
        Index(
            'uq_checklist_current_per_breakpoint',
            'breakpoint_id',
            unique=True,
            postgresql_where=text('is_current = TRUE')
        ),
        CheckConstraint(
            'version_number >= 1',
            name='chk_checklist_version_number'
        ),
        {
            'comment': """
            PURPOSE: Interactive checklist for breakpoint switching activities
            ---
            STRUCTURE (5 sections mirroring bp_data_table.html):
            - Section 1: Part number changes (BOM, stock remains, disposal)
            - Section 2: Package size changes (storage + delivery)
            - Section 3: Package capacity changes (storage + delivery)
            - Section 4: Installation station changes (delivery)
            - Section 5: Personnel and equipment load (WL/DL free text)
            ---
            SECTION 1 — PART NUMBER CHANGES:
            - part_number_changed: main answer (yes/no)
            - bom_*: BOM replacement/add/delete flags + confirmation + comment
            - stock_*_has_remains: whether old parts remain in each stock location
              (stock_*_completed: user finished filling data for this location)
              Version-specific quantities are stored in BreakpointChecklistStockData;
              PartToBreakpoint.stock_* fields contain only current operational values
            - disposal_*: disposal strategy questions (localization,
              checklist_interchangeable, require_disposal, impossible_disposal)
            ---
            SECTION 2-3 — PACKAGE CHANGES:
            - *_changed: main answer (yes/no)
            - *_storage_adjustment / *_delivery_adjustment: sub-answers (yes/no)
            - *_storage_confirmed / *_delivery_confirmed: task completed flags
            - *_storage_comment / *_delivery_comment: free-text notes (WL/DL)
            ---
            SECTION 4 — STATION CHANGES:
            - station_changed: main answer (yes/no)
            - station_delivery_adjustment + confirmed + comment
            ---
            SECTION 5 — PERSONNEL AND EQUIPMENT:
            - staff_change_wl / staff_change_dl: free-text answers
            - equipment_change_wl / equipment_change_dl: free-text answers
            ---
            BUSINESS RULES:
            - checklist_status: in_progress | completed
            - Each persisted record represents one checklist version
            - version_number starts at 1 and is unique within breakpoint_id
            - Exactly one active version per breakpoint is enforced by a partial
            unique index on breakpoint_id WHERE is_current = TRUE
            - Modifications create a new active version and deactivate the previous one
            - Inactive versions are read-only at the application layer
            - superseded_by_checklist_id points to the replacing version
            - checklist_completed_at filled when status -> completed
            - checklist_completed_by_user_id references UserData
            - All answer fields nullable: NULL means "not answered yet"
            - "confirmed" flags default False (task not done yet)
            ---
            AUDIT:
            - created_at, updated_at, created_by_user_id, updated_by_user_id
            """
        },
    )
    checklist_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'CHK_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    breakpoint_id = Column(
        String(40),
        ForeignKey('breakpoint_data.breakpoint_id', ondelete='CASCADE'),
        nullable=False,
        comment="Breakpoint owning this checklist version"
    )

    # ========== VERSIONING ==========
    version_number = Column(
        Integer,
        nullable=False,
        default=1,
        server_default=text('1'),
        comment="Version number within the breakpoint (1, 2, 3, ...)"
    )
    is_current = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true'),
        comment="TRUE for the single active version of the breakpoint"
    )
    superseded_by_checklist_id = Column(
        String(40),
        ForeignKey(
            'breakpoint_checklist_data.checklist_id',
            ondelete='SET NULL'
        ),
        nullable=True,
        comment="Version that replaced this one (NULL for the active version)"
    )
    superseded_reason = Column(
        Text,
        nullable=True,
        comment="Why this checklist version was replaced"
    )

    # ========== SECTION 1: PART NUMBER CHANGES ==========
    part_number_changed = Column(
        Boolean, nullable=True,
        comment="Section 1 main: did part number change? (NULL = not answered)"
    )
    # 1.1 BOM changes (DM)
    bom_replaced_parts = Column(
        Boolean, nullable=True,
        comment="Were old parts replaced with new in BOM? (DM)"
    )
    bom_replaced_parts_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Task 'replace parts in BOM' confirmed"
    )
    bom_replaced_parts_comment = Column(
        Text, nullable=True,
        comment="DM comment for BOM replacement"
    )
    bom_new_parts = Column(
        Boolean, nullable=True,
        comment="Were completely new parts added to BOM? (DM)"
    )
    bom_new_parts_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Task 'add new parts to BOM' confirmed"
    )
    bom_new_parts_comment = Column(
        Text, nullable=True,
        comment="DM comment for BOM additions"
    )
    bom_old_parts = Column(
        Boolean, nullable=True,
        comment="Were old parts deleted from BOM without replacement? (DM)"
    )
    bom_old_parts_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Task 'delete old parts from BOM' confirmed"
    )
    bom_old_parts_comment = Column(
        Text, nullable=True,
        comment="DM comment for BOM deletions"
    )
    # 1.2 Stock remains (per location: has_remains + completed)
    # Actual quantities are in PartToBreakpoint.stock_* (per part pair)
    stock_1001_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in stock 1001 (in transit)?"
    )
    stock_1001_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for stock 1001"
    )
    stock_1002_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in stock 1002 (container terminal)?"
    )
    stock_1002_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for stock 1002"
    )
    stock_1003_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in stock 1003 (central warehouse)?"
    )
    stock_1003_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for stock 1003"
    )
    stock_1005_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in stock 1005 (safety stock in containers)?"
    )
    stock_1005_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for stock 1005"
    )
    stock_1604_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in stock 1604 (defective parts)?"
    )
    stock_1604_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for stock 1604"
    )
    stock_3029_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in stock 3029 (safety stock on racks)?"
    )
    stock_3029_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for stock 3029"
    )
    stock_assembly_kit_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in assembly kitting zone?"
    )
    stock_assembly_kit_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for assembly kitting zone"
    )
    stock_welding_kit_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in welding kitting zone?"
    )
    stock_welding_kit_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for welding kitting zone"
    )
    stock_assembly_buffer_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in assembly delivery buffer?"
    )
    stock_assembly_buffer_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for assembly delivery buffer"
    )
    stock_welding_buffer_has_remains = Column(
        Boolean, nullable=True,
        comment="Are there old parts in welding delivery buffer?"
    )
    stock_welding_buffer_completed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="User finished entering data for welding delivery buffer"
    )
    # 1.3 Disposal of old parts
    disposal_by_localization = Column(
        Boolean, nullable=True,
        comment="Was the switch due to localization?"
    )
    checklist_interchangeable = Column(
        Boolean, nullable=True,
        comment="Are old and new parts interchangeable? (checklist-level decision; "
                "per-part-pair value lives in PartToBreakpoint.interchangeable)"
    )
    require_disposal = Column(
        Boolean, nullable=True,
        comment="Is disposal of old parts required?"
    )
    impossible_disposal = Column(
        Boolean, nullable=True,
        comment="Are there old parts whose disposal is impossible?"
    )

    # ========== SECTION 2: PACKAGE SIZE CHANGES ==========
    package_size_changed = Column(
        Boolean, nullable=True,
        comment="Section 2 main: did package size change?"
    )
    package_size_storage_adjustment = Column(
        Boolean, nullable=True,
        comment="Is storage location adjustment required? (WL)"
    )
    package_size_storage_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Storage adjustment task confirmed"
    )
    package_size_storage_comment = Column(
        Text, nullable=True,
        comment="WL comment for storage adjustment"
    )
    package_size_delivery_adjustment = Column(
        Boolean, nullable=True,
        comment="Is delivery process adjustment required? (DL)"
    )
    package_size_delivery_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Delivery adjustment task confirmed"
    )
    package_size_delivery_comment = Column(
        Text, nullable=True,
        comment="DL comment for delivery adjustment"
    )

    # ========== SECTION 3: PACKAGE CAPACITY CHANGES ==========
    package_capacity_changed = Column(
        Boolean, nullable=True,
        comment="Section 3 main: did package capacity change?"
    )
    package_capacity_storage_adjustment = Column(
        Boolean, nullable=True,
        comment="Is storage location adjustment required? (WL)"
    )
    package_capacity_storage_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Storage adjustment task confirmed"
    )
    package_capacity_storage_comment = Column(
        Text, nullable=True,
        comment="WL comment for storage adjustment"
    )
    package_capacity_delivery_adjustment = Column(
        Boolean, nullable=True,
        comment="Is delivery process adjustment required? (DL)"
    )
    package_capacity_delivery_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Delivery adjustment task confirmed"
    )
    package_capacity_delivery_comment = Column(
        Text, nullable=True,
        comment="DL comment for delivery adjustment"
    )

    # ========== SECTION 4: INSTALLATION STATION CHANGES ==========
    station_changed = Column(
        Boolean, nullable=True,
        comment="Section 4 main: did installation station change?"
    )
    station_delivery_adjustment = Column(
        Boolean, nullable=True,
        comment="Is delivery process adjustment required? (DL)"
    )
    station_delivery_confirmed = Column(
        Boolean, nullable=False, default=False, server_default=text('false'),
        comment="Delivery adjustment task confirmed"
    )
    station_delivery_comment = Column(
        Text, nullable=True,
        comment="DL comment for delivery adjustment"
    )

    # ========== SECTION 5: PERSONNEL AND EQUIPMENT ==========
    staff_change_wl = Column(
        Text, nullable=True,
        comment="Free-text answer: staff load change (WL)"
    )
    staff_change_dl = Column(
        Text, nullable=True,
        comment="Free-text answer: staff load change (DL)"
    )
    equipment_change_wl = Column(
        Text, nullable=True,
        comment="Free-text answer: equipment load change (WL)"
    )
    equipment_change_dl = Column(
        Text, nullable=True,
        comment="Free-text answer: equipment load change (DL)"
    )

    # ========== WORKFLOW ==========
    checklist_status = Column(
        String(20),
        nullable=False,
        default='in_progress',
        server_default=text("'in_progress'"),
        comment="Checklist workflow status: in_progress | completed"
    )
    checklist_completed_at = Column(
        DateTime,
        nullable=True,
        comment="When the checklist was marked as completed"
    )
    checklist_completed_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True,
        comment="User who marked the checklist as completed"
    )

    # ========== AUDIT ==========
    created_at = Column(
        DateTime, server_default=func.now(), nullable=False
    )
    updated_at = Column(
        DateTime, nullable=True, onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )

    # ========== RELATIONSHIPS ==========
    breakpoint = relationship(
        'BreakpointData',
        back_populates='checklists',
        lazy='joined'
    )
    stock_snapshots = relationship(
        'BreakpointChecklistStockData',
        back_populates='checklist',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    superseded_by = relationship(
        'BreakpointChecklistData',
        remote_side=[checklist_id],
        foreign_keys=[superseded_by_checklist_id],
        lazy='joined',
        back_populates='supersedes'
    )
    supersedes = relationship(
        'BreakpointChecklistData',
        foreign_keys=[superseded_by_checklist_id],
        lazy='select',
        back_populates='superseded_by'
    )
    checklist_completed_by = relationship(
        'UserData',
        foreign_keys=[checklist_completed_by_user_id],
        lazy='select'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class BreakpointChecklistStockData(Base):
    '''
    Model defines an immutable stock snapshot for one checklist version.

    Each row stores one stock location for one PartToBreakpoint record.
    A complete version snapshot includes all ten stock locations, including
    zero quantities. Historical rows are read-only at the application layer.
    '''
    __tablename__ = 'breakpoint_checklist_stock_data'
    __table_args__ = (
        UniqueConstraint(
            'checklist_id',
            'part_to_breakpoint_id',
            'stock_location',
            name='uq_checklist_stock_snapshot'
        ),
        Index(
            'idx_checklist_stock_ptb',
            'part_to_breakpoint_id'
        ),
        CheckConstraint(
            'quantity >= 0',
            name='chk_checklist_stock_quantity'
        ),
        CheckConstraint(
            "stock_location IN ("
            "'stock_1001', 'stock_1002', 'stock_1003', 'stock_1005', "
            "'stock_1604', 'stock_3029', 'stock_assembly_kit', "
            "'stock_welding_kit', 'stock_assembly_buffer', "
            "'stock_welding_buffer')",
            name='chk_checklist_stock_location'
        ),
        {
            'comment': """
            PURPOSE: Version-specific snapshots of part stock quantities
            ---
            COLUMN DESCRIPTION:
            - checklist_stock_id: Unique system identifier
              (CSD_ + 36-character UUID)
            - checklist_id: Checklist version owning this snapshot
            - part_to_breakpoint_id: Part transition whose stock is captured
            - stock_location: One of the ten supported stock locations
            - quantity: Non-negative quantity captured for this version
            ---
            BUSINESS RULES:
            - One row per checklist version, part transition and stock location
            - A complete snapshot contains all ten locations, including zeros
            - Numeric(12,3) matches PartToBreakpoint.stock_* precision
            - Historical snapshots are read-only at the application layer
            - Deleting a checklist version cascades to its stock snapshots
            - Referenced PartToBreakpoint records cannot be deleted
            ---
            AUDIT:
            - created_at, updated_at, created_by_user_id, updated_by_user_id
            """
        },
    )

    checklist_stock_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'CSD_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    checklist_id = Column(
        String(40),
        ForeignKey(
            'breakpoint_checklist_data.checklist_id',
            ondelete='CASCADE'
        ),
        nullable=False,
        comment="Checklist version owning this stock snapshot"
    )
    part_to_breakpoint_id = Column(
        String(40),
        ForeignKey(
            'part_to_breakpoint.part_to_breakpoint_id',
            ondelete='RESTRICT'
        ),
        nullable=False,
        comment="Part transition whose stock quantity was captured"
    )
    stock_location = Column(
        String(30),
        nullable=False,
        comment="Stock location name matching PartToBreakpoint.stock_*"
    )
    quantity = Column(
        Numeric(12, 3),
        nullable=False,
        comment="Non-negative stock quantity captured for this version"
    )

    # ========== AUDIT ==========
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )

    # ========== RELATIONSHIPS ==========
    checklist = relationship(
        'BreakpointChecklistData',
        back_populates='stock_snapshots',
        lazy='joined'
    )
    part_to_breakpoint = relationship(
        'PartToBreakpoint',
        lazy='joined'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


# ========== USER MANAGEMENT TABLES ==========
class DepartmentData(Base):
    '''
    Model defines a table for storing company departments.
    '''
    __tablename__ = 'department_data'
    __table_args__ = (
        Index('idx_department_code', 'department_code'),
        Index('idx_department_name', 'department_name'),
        {
            'comment': """
            PURPOSE: Company departments master data
            ---
            COLUMN DESCRIPTION:
            - department_id: Unique system identifier (DEP_ + 36-character UUID)
            - department_code: Short code (LOG, QA, PROD, etc.)
            - department_name: Full department name
            - description: Optional notes
            - is_active: Soft-disable flag
            ---
            RELATIONSHIPS:
            - One department has many users (1:N with UserData)
            ---
            BUSINESS RULES:
            - Department codes are unique
            - Departments are never physically deleted (is_active=False)
            - Users may exist without a department (nullable FK)
            """
        },
    )
    department_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'DEP_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    department_code = Column(
        String(20),
        unique=True,
        nullable=False
    )
    department_name = Column(
        String(200),
        unique=True,
        nullable=False
    )
    description = Column(
        Text,
        nullable=True
    )
    is_active = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true')
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    users = relationship(
        'UserData',
        back_populates='department',
        foreign_keys='UserData.department_id',
        lazy='selectin'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select',
        post_update=True
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select',
        post_update=True
    )


class UserRoleData(Base):
    '''
    Model defines a table for storing application-level business roles.

    NOTE: This table is distinct from PostgreSQL roles managed by
    user_roles.py. Each application role maps to exactly one PostgreSQL
    role via pg_role_name (admin -> mft_admin, editor -> mft_editor,
    viewer -> mft_viewer).
    '''
    __tablename__ = 'user_role_data'
    __table_args__ = (
        Index('idx_user_role_code', 'role_code'),
        Index('idx_user_role_pg_name', 'pg_role_name'),
        {
            'comment': """
            PURPOSE: Application-level business roles mapped to PostgreSQL roles
            ---
            COLUMN DESCRIPTION:
            - role_id: Unique system identifier (ROL_ + 36-character UUID)
            - role_code: Application code (admin | editor | viewer)
            - role_name: Human-readable name
            - pg_role_name: Actual PostgreSQL role name (mft_admin, etc.)
            - description: Detailed purpose of the role
            - is_active: Soft-disable flag
            ---
            RELATIONSHIPS:
            - One role has many users (1:N with UserData)
            ---
            BUSINESS RULES:
            - role_code values MUST match the classes in user_roles.py
            - pg_role_name is the actual PostgreSQL role granted via user_roles.py
            - Role table is extensible (unlike fixed ENUMs for stable categories)
            - Roles are never physically deleted (is_active=False)
            """
        },
    )
    role_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'ROL_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    role_code = Column(
        String(20),
        unique=True,
        nullable=False,
        comment="Application role code: admin | editor | viewer"
    )
    role_name = Column(
        String(100),
        unique=True,
        nullable=False
    )
    pg_role_name = Column(
        String(63),
        unique=True,
        nullable=False,
        comment="PostgreSQL role name (max 63 chars per PostgreSQL identifier limit)"
    )
    description = Column(
        Text,
        nullable=True
    )
    is_active = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true')
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    users = relationship(
        'UserData',
        back_populates='role',
        foreign_keys='UserData.role_id',
        lazy='selectin'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select',
        post_update=True
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select',
        post_update=True
    )


class UserData(Base):
    '''
    Model defines a table for storing database users of the application.

    NOTE: This table stores APPLICATION users. Their SQL privileges are
    determined by the PostgreSQL role referenced via role_id -> pg_role_name.
    The actual PostgreSQL role is provisioned by user_roles.py.
    '''
    __tablename__ = 'user_data'
    __table_args__ = (
        Index('idx_user_username', 'username'),
        Index('idx_user_email', 'email'),
        Index('idx_user_role_id', 'role_id'),
        Index('idx_user_department_id', 'department_id'),
        Index('idx_user_active', 'is_active'),
        {
            'comment': """
            PURPOSE: Application user accounts
            ---
            COLUMN DESCRIPTION:
            - user_id: Unique system identifier (USR_ + 36-character UUID)
            - username: Login name (unique, case-sensitive as entered)
            - email: Contact and recovery address (unique)
            - full_name: Display name
            - hashed_password: Password hash (bcrypt/argon2), NEVER plaintext
            - role_id: Business role (references user_role_data)
            - department_id: Optional department affiliation
            - is_active: Soft-disable flag (failed login, offboarding)
            - last_login_at: Last successful authentication timestamp
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            ---
            RELATIONSHIPS:
            - Many-to-One with: UserRoleData, DepartmentData
            - One user creates many production plans (1:N with ProductionPlanData)
            ---
            BUSINESS RULES:
            - Passwords stored as hashes only (application hashes before INSERT)
            - Inactive users cannot authenticate
            - username and email are globally unique
            - User deletion is soft (is_active=False); never physical
              to preserve audit trail (created_by references)
            - One user has exactly one role
            - Users without a department are allowed
            """
        },
    )
    user_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'USR_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    username = Column(
        String(50),
        unique=True,
        nullable=False
    )
    email = Column(
        String(255),
        unique=True,
        nullable=False
    )
    full_name = Column(
        String(200),
        nullable=True
    )
    hashed_password = Column(
        String(255),
        nullable=False,
        comment="Password hash (bcrypt/argon2). NEVER plaintext."
    )
    role_id = Column(
        String(40),
        ForeignKey('user_role_data.role_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Business role; cannot delete role while users reference it"
    )
    department_id = Column(
        String(40),
        ForeignKey('department_data.department_id', ondelete='RESTRICT'),
        nullable=True,
        comment="Optional department affiliation"
    )
    is_active = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true')
    )
    last_login_at = Column(
        DateTime,
        nullable=True
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    role = relationship(
        'UserRoleData',
        back_populates='users',
        foreign_keys='UserData.role_id',
        lazy='joined'
    )
    department = relationship(
        'DepartmentData',
        back_populates='users',
        foreign_keys='UserData.department_id',
        lazy='joined'
    )
    created_plans = relationship(
        'ProductionPlanData',
        back_populates='created_by',
        foreign_keys='ProductionPlanData.created_by_user_id',
        lazy='select'
    )


# ========== PRODUCTION PLAN TABLES ==========
class ProductionPlanData(Base):
    '''
    Model defines a table for storing production plan records.

    Each record represents ONE LINE of the planning Excel for a concrete
    workshop and flow direction (in / out). The same batch may appear in
    MULTIPLE records - e.g. when part of the batch is carried over to
    another day, or when the same batch is produced in several workshops.

    VERSIONING:
    - All versions of one logical plan line share the same plan_group_id.
    - Exactly one version per group has is_current = TRUE
      (enforced by partial unique index).
    - superseded_by_plan_id points to the version that replaced this one.
    '''
    __tablename__ = 'production_plan_data'
    __table_args__ = (
        Index('idx_plan_batch', 'batch'),
        Index('idx_plan_batch_date', 'batch_date'),
        Index('idx_plan_batch_batch_date', 'batch', 'batch_date'),
        Index('idx_plan_workshop_id', 'workshop_id'),
        Index('idx_plan_model_id', 'model_id'),
        Index('idx_plan_configuration_id', 'configuration_id'),
        Index('idx_plan_engine_id', 'engine_id'),
        Index('idx_plan_transmission_id', 'transmission_id'),
        Index('idx_plan_created_by', 'created_by_user_id'),
        Index('idx_plan_updated_by', 'updated_by_user_id'),
        Index('idx_plan_model_date', 'model_id', 'batch_date'),
        # Versioning indexes
        Index('idx_plan_group_id', 'plan_group_id'),
        Index('idx_plan_is_current', 'is_current'),
        Index('idx_plan_superseded_by', 'superseded_by_plan_id'),
        Index('idx_plan_flow_direction', 'flow_direction'),
        Index('idx_plan_line_group', 'line_group'),
        Index(
            'idx_plan_workshop_flow_date',
            'workshop_id', 'flow_direction', 'batch_date'
        ),
        # Partial unique index: exactly one current version per group
        Index(
            'uq_plan_current_per_group',
            'plan_group_id',
            unique=True,
            postgresql_where=text('is_current = TRUE')
        ),
        CheckConstraint('quantity >= 0', name='chk_plan_quantity'),
        CheckConstraint('version_number >= 1', name='chk_plan_version_number'),
        {
            'comment': """
            PURPOSE: Production plan records (one row per Excel line per flow direction)
            ---
            COLUMN DESCRIPTION:
            - plan_id: Unique system identifier (PLN_ + 36-character UUID)
            - batch: Batch identifier from Excel (e.g. RAR2628). NOT unique.
            - batch_date: Date of this plan record (from Excel)
            - workshop_id: Workshop where the batch is produced
            - flow_direction: 'in' or 'out' - which workshop flow this line belongs to
            - line_group: Production line group ('A' or 'B') parsed from
              the Excel sheet name. Together with workshop and flow direction,
              it identifies the source production line.
            - model_id: Vehicle model (includes bom_product_code + model_code)
            - configuration_id: Vehicle configuration (comfort, elite, ...)
            - engine_id: Engine used in the batch
            - transmission_id: Transmission used in the batch
            - quantity: Planned quantity for this record
            - comments: Free-text comment from the Excel row
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            ---
            VERSIONING COLUMNS:
            - plan_group_id: UUID grouping all versions of one logical line
            - version_number: 1, 2, 3, ... within the group
            - is_current: TRUE for the actual version (one per group)
            - superseded_by_plan_id: Version that replaced this one (NULL if current)
            - superseded_reason: Why this version was replaced
            ---
            RELATIONSHIPS:
            - Many-to-One with: WorkshopData, ModelData, ConfigurationData,
              EngineData, TransmissionData, UserData
            - One-to-Many with: ProductionPlanDayData (daily breakdown)
            - Self-referencing: superseded_by / supersedes
            ---
            BUSINESS RULES:
            - One Excel line = one ProductionPlanData record
            - Each record belongs to one (workshop, flow_direction) pair
            - batch is NOT unique: the same batch may appear in several records
            - (batch, batch_date) is also NOT unique
            - Exactly one is_current = TRUE per plan_group_id (DB-enforced)
            - When a plan changes, the old version gets is_current = FALSE
              and superseded_by_plan_id pointing to the new version
            - quantity is the total number of vehicles in the batch and may
              differ from the monthly sum of planned daily quantities
            - total_planned_quantity is a read-only SQL column_property:
              COALESCE(SUM(ProductionPlanDayData.planned_quantity), 0)
            - engine and transmission are independent dimensions
            - configuration_to_transmission is a SOFT reference table
            - Plans are never physically deleted without their day rows
              (CASCADE on ProductionPlanDayData)
            """
        },
    )
    plan_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'PLN_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    batch = Column(
        String(20),
        nullable=False,
        comment="Batch identifier from Excel. NOT unique: may repeat across records."
    )
    batch_date = Column(
        Date,
        nullable=False,
        comment="Date of this plan record (from Excel)"
    )
    workshop_id = Column(
        String(40),
        ForeignKey('workshop_data.workshop_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Workshop where the batch is produced"
    )
    flow_direction = Column(
        FLOW_DIRECTION_ENUM,
        nullable=False,
        comment="Workshop flow direction: 'in' or 'out'"
    )
    line_group = Column(
        PRODUCTION_PLAN_LINE_GROUP_ENUM,
        nullable=False,
        comment="Production line group from the Excel sheet name: A or B"
    )
    model_id = Column(
        String(40),
        ForeignKey('model_data.model_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Vehicle model (bom_product_code + model_code are in ModelData)"
    )
    configuration_id = Column(
        String(40),
        ForeignKey('configuration_data.configuration_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Vehicle configuration (use 'no data' if unknown)"
    )
    engine_id = Column(
        String(40),
        ForeignKey('engine_data.engine_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Engine used in the batch (use 'no data' if unknown)"
    )
    transmission_id = Column(
        String(40),
        ForeignKey('transmission_data.transmission_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Transmission used in the batch (use 'no data' if unknown)"
    )
    quantity = Column(
        Integer,
        nullable=False,
        comment="Planned quantity for this record"
    )
    comments = Column(
        Text,
        nullable=True
    )
    # Versioning fields
    plan_group_id = Column(
        String(36),
        nullable=False,
        server_default=text('gen_random_uuid()::text'),
        comment="UUID grouping all versions of one logical plan line"
    )
    version_number = Column(
        Integer,
        nullable=False,
        default=1,
        server_default=text('1'),
        comment="Version number within the group (1, 2, 3, ...)"
    )
    is_current = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true'),
        comment="TRUE for the actual version of the group"
    )
    superseded_by_plan_id = Column(
        String(40),
        ForeignKey('production_plan_data.plan_id', ondelete='SET NULL'),
        nullable=True,
        comment="Version that replaced this one (NULL if current)"
    )
    superseded_reason = Column(
        Text,
        nullable=True,
        comment="Why this version was replaced (not produced, replaced, etc.)"
    )
    # Audit fields
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True,
        comment="User who created the plan (audit)"
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True,
        comment="User who last updated the plan (audit)"
    )
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    # Relationships
    workshop = relationship(
        'WorkshopData',
        back_populates='production_plans',
        lazy='joined'
    )
    model = relationship(
        'ModelData',
        back_populates='production_plans',
        lazy='joined'
    )
    configuration = relationship(
        'ConfigurationData',
        back_populates='production_plans',
        lazy='joined'
    )
    engine = relationship(
        'EngineData',
        back_populates='production_plans',
        lazy='joined'
    )
    transmission = relationship(
        'TransmissionData',
        back_populates='production_plans',
        lazy='joined'
    )
    created_by = relationship(
        'UserData',
        back_populates='created_plans',
        foreign_keys=[created_by_user_id],
        lazy='joined'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )
    days = relationship(
        'ProductionPlanDayData',
        back_populates='plan',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    # Self-referencing versioning relationships
    superseded_by = relationship(
        'ProductionPlanData',
        remote_side=[plan_id],
        foreign_keys=[superseded_by_plan_id],
        lazy='joined',
        back_populates='supersedes'
    )
    supersedes = relationship(
        'ProductionPlanData',
        foreign_keys=[superseded_by_plan_id],
        lazy='select',
        back_populates='superseded_by'
    )
    # Properties
    @property
    def is_latest_version(self):
        """Alias for is_current for readability."""
        return self.is_current


class ProductionPlanDayData(Base):
    '''
    Model defines a table for storing daily quantities of a plan record.

    One record = one day of one plan record. The monthly Excel view
    (columns 1..31) is rebuilt by aggregating these rows.
    '''
    __tablename__ = 'production_plan_day_data'
    __table_args__ = (
        UniqueConstraint('plan_id', 'plan_date', name='uq_plan_day'),
        Index('idx_plan_day_plan_id', 'plan_id'),
        Index('idx_plan_day_plan_date', 'plan_date'),
        Index('idx_plan_day_date_plan', 'plan_date', 'plan_id'),
        Index('idx_plan_day_created_by', 'created_by_user_id'),
        Index('idx_plan_day_updated_by', 'updated_by_user_id'),
        CheckConstraint('planned_quantity >= 0', name='chk_plan_day_planned'),
        {
            'comment': """
            PURPOSE: Daily breakdown of a production plan record
            ---
            COLUMN DESCRIPTION:
            - plan_day_id: Unique system identifier (PLD_ + 36-character UUID)
            - plan_id: Parent plan record (references production_plan_data)
            - plan_date: Calendar date of production
            - planned_quantity: Planned quantity for this date
            ---
            RELATIONSHIPS:
            - Many-to-One with: ProductionPlanData
            ---
            BUSINESS RULES:
            - One plan record has at most one row per date (uq_plan_day)
            - The sum of planned_quantity across days is exposed as
              ProductionPlanData.total_planned_quantity
            - ProductionPlanData.quantity is the full batch size and is not
              required to equal this monthly sum
            - Rows are deleted automatically when the parent record is deleted
            ---
            AUDIT:
            - created_at: When the record was created
            - updated_at: When the record was last updated
            - created_by_user_id: User who created the record
            - updated_by_user_id: User who last updated the record
            """
        },
    )
    plan_day_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'PLD_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    plan_id = Column(
        String(40),
        ForeignKey('production_plan_data.plan_id', ondelete='CASCADE'),
        nullable=False
    )
    plan_date = Column(
        Date,
        nullable=False
    )
    planned_quantity = Column(
        Integer,
        nullable=False,
        comment="Planned quantity for this date"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    plan = relationship(
        'ProductionPlanData',
        back_populates='days'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )

# Read-only SQL-computed monthly total for each production plan.
# This is not a PostgreSQL generated column: the SUM is evaluated by SQL
# whenever the ORM field is loaded, so no stored value or trigger is needed.
ProductionPlanData.total_planned_quantity = column_property(
    select(
        func.coalesce(
            func.sum(ProductionPlanDayData.planned_quantity),
            0
        )
    )
    .where(
        ProductionPlanDayData.plan_id == ProductionPlanData.plan_id
    )
    .correlate_except(ProductionPlanDayData)
    .scalar_subquery()
)

# ========== AUDIT LOG TABLES ==========
class AuditLogData(Base):
    '''
    Stores full history of changes (who, when, table, record, field, old, new).
    '''
    __tablename__ = 'audit_log_data'
    __table_args__ = (
        Index('idx_audit_table_record', 'table_name', 'record_id'),
        Index('idx_audit_created_at', 'created_at'),
        Index('idx_audit_user', 'user_id'),
        {
            'comment': """
            PURPOSE: Full audit trail for all audited tables.
            COLUMN DESCRIPTION:
            - audit_id: Unique identifier (AUD_ + UUID)
            - table_name: Name of the modified table
            - record_id: Primary key of the modified record (as string)
            - field_name: Name of the modified column
            - old_value: Previous value (as text)
            - new_value: New value (as text)
            - action: INSERT, UPDATE, or DELETE
            - user_id: Who made the change
            - created_at: When the change happened
            """
        },
    )
    audit_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'AUD_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False
    )
    table_name = Column(
        String(100),
        nullable=False
    )
    record_id = Column(
        Text,
        nullable=False
    )
    field_name = Column(
        String(100),
        nullable=False
    )
    old_value = Column(
        Text,
        nullable=True
    )
    new_value = Column(
        Text,
        nullable=True
    )
    action = Column(
        String(10),
        nullable=False
    )
    user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )

# ========== JUNCTION TABLES ==========
class PartToBox(Base):
    '''
    Junction table used to organize many-to-many relationships
    between two main entities: PartData and BoxData.
    '''
    __tablename__ = 'part_to_box'
    __table_args__ = (
        Index('idx_ptb_part_id', 'part_id'),
        Index('idx_ptb_box_id', 'box_id'),
        Index('idx_ptb_composite', 'part_id', 'box_id'),
        {
            'comment': """
            PURPOSE: Many-to-many relationship: Parts ↔ Boxes
            ---
            COLUMN DESCRIPTION:
            - part_id: References part_data
            - box_id: References box_data
            - part_per_box: Quantity of parts per box
            ---
            BUSINESS RULES:
            - Defines packaging configuration for parts
            - Used for warehouse capacity planning
            """
        },
    )
    part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='CASCADE'),
        primary_key=True
    )
    box_id = Column(
        String(40),
        ForeignKey('box_data.box_id', ondelete='RESTRICT'),
        primary_key=True,
        comment="The box cannot be removed if it is used by parts!"
    )
    part_per_box = Column(
        Integer,
        CheckConstraint('part_per_box > 0'),
        nullable=True
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part = relationship(
        'PartData',
        back_populates='boxes'
    )
    box = relationship(
        'BoxData',
        back_populates='parts'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class PartToModel(Base):
    '''
    Junction table used to organize many-to-many relationships
    between two main entities: PartData and ModelData.
    '''
    __tablename__ = 'part_to_model'
    __table_args__ = (
        Index('idx_ptm_part_id', 'part_id'),
        Index('idx_ptm_model_id', 'model_id'),
        Index('idx_ptm_configuration_id', 'configuration_id'),
        Index('idx_ptm_composite', 'part_id', 'model_id'),
        Index('idx_ptm_active', 'is_active'),
        {
            'comment': """
            PURPOSE: Many-to-many relationship: Parts ↔ Vehicle Models with configuration
            ---
            COLUMN DESCRIPTION:
            - part_id: References part_data
            - model_id: References model_data
            - configuration_id: References configuration_data
            - line_quantities: Line-specific quantities via part_to_model_line
            - is_active: Whether this part is active for this specific model
            - deactivated_at: When this association was deactivated
            - deactivated_by_breakpoint_id: Which breakpoint caused deactivation
            ---
            BUSINESS RULES:
            - Defines which parts go into which vehicle models with specific configuration
            - Different lines may use different quantities of the same part;
              quantities are stored in part_to_model_line
            - Used for BOM configuration and costing
            - A part can be active for some models and inactive for others
            - Universal parts have multiple active PartToModel records
            - A part is considered "fully active" if it has at least one active PartToModel
            """
        },
    )
    part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='CASCADE'),
        primary_key=True
    )
    model_id = Column(
        String(40),
        ForeignKey('model_data.model_id', ondelete='RESTRICT'),
        primary_key=True
    )
    configuration_id = Column(
        String(40),
        ForeignKey('configuration_data.configuration_id', ondelete='RESTRICT'),
        primary_key=True
    )
    is_active = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true'),
        comment="Whether this part is active for this specific model"
    )
    deactivated_by_breakpoint_id = Column(
        String(40),
        ForeignKey('breakpoint_data.breakpoint_id', ondelete='SET NULL'),
        nullable=True,
        comment="Which breakpoint caused deactivation for this model"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part = relationship(
        'PartData',
        back_populates='models'
    )
    model = relationship(
        'ModelData',
        back_populates='parts'
    )
    configuration = relationship(
        'ConfigurationData',
        back_populates='part_models'
    )
    deactivation_breakpoint = relationship(
        'BreakpointData',
        foreign_keys=[deactivated_by_breakpoint_id],
        lazy='joined',
        back_populates='deactivated_part_models'
    )
    line_quantities = relationship(
        'PartToModelLine',
        back_populates='part_model',
        lazy='selectin',
        cascade='all, delete-orphan'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )
    # Properties
    @property
    def deactivated_at(self):
        """Deactivation date: COALESCE(breakpoint_date_fact, breakpoint_date_plan)"""
        if self.deactivation_breakpoint:
            bp = self.deactivation_breakpoint
            return bp.breakpoint_date_fact or bp.breakpoint_date_plan
        return None


class PartToModelLine(Base):
    '''
    Junction table storing line-specific part quantities per vehicle.

    Each row extends one PartToModel association with a production line.
    The composite foreign key guarantees that part, model and configuration
    match an existing PartToModel record.
    '''
    __tablename__ = 'part_to_model_line'
    __table_args__ = (
        ForeignKeyConstraint(
            ['part_id', 'model_id', 'configuration_id'],
            [
                'part_to_model.part_id',
                'part_to_model.model_id',
                'part_to_model.configuration_id',
            ],
            ondelete='CASCADE'
        ),
        Index('idx_ptml_line_id', 'line_id'),
        Index('idx_ptml_model_line', 'model_id', 'line_id'),
        {
            'comment': """
            PURPOSE: Line-specific quantities of parts per vehicle
            ---
            COLUMN DESCRIPTION:
            - part_id: Part from the parent PartToModel association
            - model_id: Model from the parent PartToModel association
            - configuration_id: Configuration from the parent association
            - line_id: Production line where the part is installed
            - part_per_vehicle: Quantity installed on this line per vehicle
            ---
            BUSINESS RULES:
            - Quantity depends on part, model, configuration and line
            - The same part may have different quantities on different lines
            - Parent PartToModel must exist before a quantity row is created
            - Deleting the parent PartToModel cascades to its line quantities
            - A line cannot be deleted while quantity rows reference it
            - Quantity is positive when present; NULL means unknown
            ---
            AUDIT:
            - created_at, updated_at, created_by_user_id, updated_by_user_id
            """
        },
    )

    part_id = Column(
        String(40),
        primary_key=True,
        nullable=False
    )
    model_id = Column(
        String(40),
        primary_key=True,
        nullable=False
    )
    configuration_id = Column(
        String(40),
        primary_key=True,
        nullable=False
    )
    line_id = Column(
        String(40),
        ForeignKey('line_data.line_id', ondelete='RESTRICT'),
        primary_key=True,
        nullable=False
    )
    part_per_vehicle = Column(
        SmallInteger,
        CheckConstraint('part_per_vehicle > 0'),
        nullable=True,
        comment="Quantity per vehicle for this part/model/configuration/line"
    )

    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )

    # Relationships
    part_model = relationship(
        'PartToModel',
        back_populates='line_quantities',
        lazy='joined'
    )
    line = relationship(
        'LineData',
        back_populates='model_quantities',
        lazy='joined'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class PartToColor(Base):
    '''
    Junction table used to organize many-to-many relationships
    between two main entities: PartData and ColorData.
    '''
    __tablename__ = 'part_to_color'
    __table_args__ = (
        Index('idx_ptc_part_id', 'part_id'),
        Index('idx_ptc_color_id', 'color_id'),
        Index('idx_ptc_composite', 'part_id', 'color_id'),
        {
            'comment': """
            PURPOSE: Many-to-many relationship: Parts ↔ Colors
            ---
            COLUMN DESCRIPTION:
            - part_id: References part_data
            - color_id: References color_data
            ---
            BUSINESS RULES:
            - One part may exist in several colors
            - One color may apply to several parts
            - In the BP pipeline the color is taken from the AFTER part
              (COLOR_CODE/COLOR_NAME in PART_AFTER_COLS)
            - The BEFORE part has no color data (logist doesn't know it),
              so only the AFTER side contributes to ColorData
            """
        },
    )
    part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='CASCADE'),
        primary_key=True
    )
    color_id = Column(
        String(40),
        ForeignKey('color_data.color_id', ondelete='RESTRICT'),
        primary_key=True,
        comment="The color cannot be removed if it is used by parts!"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part = relationship(
        'PartData',
        back_populates='colors'
    )
    color = relationship(
        'ColorData',
        back_populates='parts'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class PartToLine(Base):
    '''
    Junction table used to organize many-to-many relationships
    between two main entities: PartData and LineData.
    '''
    __tablename__ = 'part_to_line'
    __table_args__ = (
        Index('idx_ptl_part_id', 'part_id'),
        Index('idx_ptl_line_id', 'line_id'),
        Index('idx_ptl_composite', 'part_id', 'line_id'),
        {
            'comment': """
            PURPOSE: Many-to-many relationship: Parts ↔ Production Lines
            ---
            COLUMN DESCRIPTION:
            - part_id: References part_data
            - line_id: References line_data
            ---
            BUSINESS RULES:
            - Defines which parts are installed on which lines
            - Used for production scheduling and line balancing
            """
        },
    )
    part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='CASCADE'),
        primary_key=True
    )
    line_id = Column(
        String(40),
        ForeignKey('line_data.line_id', ondelete='RESTRICT'),
        primary_key=True,
        comment="The line cannot be deleted if parts are installed on it!"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part = relationship(
        'PartData',
        back_populates='lines'
    )
    line = relationship(
        'LineData',
        back_populates='parts'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class PartToSupplier(Base):
    '''
    Junction table used to organize many-to-many relationships
    between two main entities: PartData and SupplierData.
    '''
    __tablename__ = 'part_to_supplier'
    __table_args__ = (
        Index('idx_pts_part_id', 'part_id'),
        Index('idx_pts_supplier_id', 'supplier_id'),
        Index('idx_pts_composite', 'part_id', 'supplier_id'),
        {
            'comment': """
            PURPOSE: Many-to-many relationship: Parts ↔ Suppliers (dual sourcing)
            ---
            COLUMN DESCRIPTION:
            - part_id: References part_data
            - supplier_id: References supplier_data
            ---
            BUSINESS RULES:
            - One part may be delivered by several suppliers (dual sourcing,
              e.g. BP G-BOM 'Supplier Name' with comma-separated values)
            - One supplier may deliver several parts
            - PartData.supplier_id still holds the primary supplier during the
              transition period; this table is the complete supplier list
            - Introduced in v2.4.0; bp_interaction_api writes both
            """
        },
    )
    part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='CASCADE'),
        primary_key=True
    )
    supplier_id = Column(
        String(40),
        ForeignKey('supplier_data.supplier_id', ondelete='RESTRICT'),
        primary_key=True,
        comment="The supplier cannot be removed if it is linked to parts!"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part = relationship(
        'PartData',
        back_populates='suppliers'
    )
    supplier = relationship(
        'SupplierData',
        back_populates='part_links'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class PartToBreakpoint(Base):
    '''
    Junction table used to organize many-to-many relationships
    between two main entities: PartData and BreakpointData.
    '''
    __tablename__ = 'part_to_breakpoint'
    __table_args__ = (
        Index('idx_ptbkp_new_part', 'new_part_id'),
        Index('idx_ptbkp_old_part', 'old_part_id'),
        Index('idx_ptbkp_breakpoint', 'breakpoint_id'),
        Index('idx_ptbkp_model', 'model_id'),
        Index('idx_ptbkp_configuration', 'configuration_id'),
        Index('idx_ptbkp_model_breakpoint', 'model_id', 'breakpoint_id'),
        # Partial unique indexes replace the former composite PK / unique
        # constraint: PostgreSQL forbids NULL in PK columns, while ADD
        # requires old_part_id = NULL and DELETE requires new_part_id = NULL
        # (NULLS NOT DISTINCT is unavailable on PostgreSQL 13)
        Index(
            'uq_ptbkp_add',
            'new_part_id', 'breakpoint_id', 'model_id', 'configuration_id',
            unique=True,
            postgresql_where=text('old_part_id IS NULL')
        ),
        Index(
            'uq_ptbkp_delete',
            'old_part_id', 'breakpoint_id', 'model_id', 'configuration_id',
            unique=True,
            postgresql_where=text('new_part_id IS NULL')
        ),
        Index(
            'uq_ptbkp_update',
            'new_part_id', 'old_part_id', 'breakpoint_id',
            'model_id', 'configuration_id',
            unique=True,
            postgresql_where=text(
                'new_part_id IS NOT NULL AND old_part_id IS NOT NULL'
            )
        ),
        {
            'comment': """
            PURPOSE: Links part versions through technical changes (breakpoints)
            ---
            COLUMN DESCRIPTION:
            - part_to_breakpoint_id: Unique system identifier (PTB_ + UUID)
            - new_part_id: New/current version of the part (references part_data)
            - old_part_id: Previous version of the part (references part_data)
            - breakpoint_id: Technical change that caused this version transition
            - model_id: Model this change applies to (CRITICAL for universal parts)
            - configuration_id: Configuration this change applies to
            - interchangeable: Free-form status from Excel ('yes', 'no',
              "new can replace old, but old can't replace new", ...)
            - production_part_disposal: Whether old part can still be used in production
            - stock_1001: Parts in transit (checklist snapshot)
            - stock_1002: Parts at container terminal (checklist snapshot)
            - stock_1003: Central warehouse (checklist snapshot)
            - stock_1005: Safety stock in containers (checklist snapshot)
            - stock_1604: Defective parts (checklist snapshot)
            - stock_3029: Safety stock on racks (checklist snapshot)
            - stock_assembly_kit: old parts remains in assembly kitting zone
            - stock_welding_kit: old parts remains in welding kitting zone
            - stock_assembly_buffer: old parts remains in assembly delivery buffer
            - stock_welding_buffer: old parts remains in welding delivery buffer
              Maps from Excel QUANTITY_PARTS_IN_SS
            ---
            PRIMARY KEY (2026-11-26): surrogate part_to_breakpoint_id.
            The former composite PK (new_part_id, old_part_id, breakpoint_id,
            model_id, configuration_id) was replaced because PostgreSQL
            forbids NULL in PK columns, while ADD requires old_part_id=NULL
            and DELETE requires new_part_id=NULL. Deduplication is enforced
            by three partial unique indexes: uq_ptbkp_add (old_part_id IS
            NULL), uq_ptbkp_delete (new_part_id IS NULL), uq_ptbkp_update
            (both NOT NULL).
            ---
            BUSINESS RULES:
            - A breakpoint ALWAYS applies to a specific model AND configuration
            - Universal parts have multiple PartToBreakpoint records
              (one per model+configuration)
            - Part is fully deactivated only when ALL model associations are inactive
            - All part data (including all relationships) is stored in part_data
            - All information accessed through part_data relationships
            - stock_* snapshot is filled by BP pipeline (from Excel) or by
              interactive monitoring checklist (breakpoint_refactoring_api.py)
            - Numeric(12, 3) for stock_* supports both discrete parts (pcs)
              and bulk materials (kg, l)
            """
        },
    )
    part_to_breakpoint_id = Column(
        String(40),
        primary_key=True,
        server_default=text("'PTB_' || gen_random_uuid()::text"),
        unique=True,
        nullable=False,
        comment="Unique system identifier (PTB_ + 36-character UUID)"
    )
    new_part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='RESTRICT'),
        nullable=True,
        comment="New/current version of the part (NULL for DELETE)"
    )
    old_part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='RESTRICT'),
        nullable=True,
        comment="Previous version of the part (NULL for ADD)"
    )
    breakpoint_id = Column(
        String(40),
        ForeignKey('breakpoint_data.breakpoint_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Technical change that triggered this version transition"
    )
    model_id = Column(
        String(40),
        ForeignKey('model_data.model_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Model this change applies to (must match PartToModel.model_id)"
    )
    configuration_id = Column(
        String(40),
        ForeignKey('configuration_data.configuration_id', ondelete='RESTRICT'),
        nullable=False,
        comment="Vehicle configuration this change applies to"
    )
    # Change attributes
    interchangeable = Column(
        String(40),
        nullable=True,
        comment="Interchangeability status from Excel (free-form: 'yes', 'no', "
                "'new can replace old, but old can't replace new', ...)"
    )
    production_part_disposal = Column(
        String(40),
        nullable=True,
        comment="Whether old part can still be used in production"
    )
    # Stock snapshot (monitoring checklist)
    # Numeric(12, 3): supports both discrete parts (pcs) and bulk materials (kg, l)
    stock_1001 = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Parts in transit (checklist snapshot)"
    )
    stock_1002 = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Parts at container terminal (checklist snapshot)"
    )
    stock_1003 = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Central warehouse (checklist snapshot)"
    )
    stock_1005 = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Safety stock in containers (checklist snapshot)"
    )
    stock_1604 = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Defective parts (checklist snapshot)"
    )
    stock_3029 = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Safety stock on racks (checklist snapshot). "
                "Maps from Excel QUANTITY_PARTS_IN_SS."
    )
    stock_assembly_kit = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Assembly kitting zone — old parts remains (checklist snapshot)"
    )
    stock_welding_kit = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Welding kitting zone — old parts remains (checklist snapshot)"
    )
    stock_assembly_buffer = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Assembly delivery buffer — old parts remains (checklist snapshot)"
    )
    stock_welding_buffer = Column(
        Numeric(12, 3),
        nullable=True,
        comment="Welding delivery buffer — old parts remains (checklist snapshot)"
    )
    supplier_id = Column(
        String(40),
        ForeignKey('supplier_data.supplier_id', ondelete='SET NULL'),
        nullable=True,
        comment="Supplier relevant for this change (who supplies the part after the change)"
    )
    line_id = Column(
        String(40),
        ForeignKey('line_data.line_id', ondelete='SET NULL'),
        nullable=True,
        comment="Production line relevant for this change (where the part is installed after the change)"
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    new_part = relationship(
        'PartData',
        foreign_keys=[new_part_id],
        back_populates='new_versions',
        lazy='joined'
    )
    old_part = relationship(
        'PartData',
        foreign_keys=[old_part_id],
        back_populates='old_versions',
        lazy='joined'
    )
    breakpoint = relationship(
        'BreakpointData',
        back_populates='part_transitions',
        lazy='joined'
    )
    model = relationship(
        'ModelData',
        foreign_keys=[model_id],
        lazy='joined'
    )
    configuration = relationship(
        'ConfigurationData',
        back_populates='breakpoint_changes',
        lazy='joined'
    )
    supplier = relationship(
        'SupplierData',
        foreign_keys=[supplier_id],
        back_populates='breakpoint_changes',
        lazy='joined'
    )
    line = relationship(
        'LineData',
        foreign_keys=[line_id],
        back_populates='breakpoint_changes',
        lazy='joined'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class BoxToPallet(Base):
    '''
    Junction table used to organize many-to-many relationships
    between main entities: PartData, BoxData and PalletData.
    '''
    __tablename__ = 'box_to_pallet'
    __table_args__ = (
        Index('idx_btp_box_id', 'box_id'),
        Index('idx_btp_pallet_id', 'pallet_id'),
        Index('idx_btp_part_id', 'part_id'),
        Index('idx_btp_composite', 'box_id', 'pallet_id', 'part_id'),
        {
            'comment': """
            PURPOSE: Many-to-many relationship: Boxes ↔ Pallets with Part association
            ---
            COLUMN DESCRIPTION:
            - part_id: References part_data (which part uses this box-pallet combination)
            - box_id: References box_data
            - pallet_id: References pallet_data
            - box_per_pallet: Quantity of boxes per pallet
            ---
            BUSINESS RULES:
            - Defines pallet loading configuration
            - Optimizes transportation and warehouse space utilization
            """
        },
    )
    part_id = Column(
        String(40),
        ForeignKey('part_data.part_id', ondelete='CASCADE'),
        primary_key=True
    )
    box_id = Column(
        String(40),
        ForeignKey('box_data.box_id', ondelete='CASCADE'),
        primary_key=True
    )
    pallet_id = Column(
        String(40),
        ForeignKey('pallet_data.pallet_id', ondelete='RESTRICT'),
        primary_key=True,
        comment="The pallet cannot be removed if it is used by boxes!"
    )
    box_per_pallet = Column(
        SmallInteger,
        CheckConstraint('box_per_pallet > 0'),
        nullable=True
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    part = relationship(
        'PartData',
        back_populates='box_pallet_combinations'
    )
    box = relationship(
        'BoxData',
        back_populates='pallets'
    )
    pallet = relationship(
        'PalletData',
        back_populates='boxes'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class BatchToVehicle(Base):
    '''
    Junction table defining which vehicle combinations a production batch
    can be built in.
    '''
    __tablename__ = 'batch_to_vehicle'
    __table_args__ = (
        Index('idx_btv_batch', 'batch_id'),
        Index('idx_btv_model', 'model_id'),
        Index('idx_btv_configuration', 'configuration_id'),
        Index('idx_btv_transmission', 'transmission_id'),
        Index('idx_btv_engine', 'engine_id'),
        {
            'comment': """
            PURPOSE: Allowed vehicle combinations for a batch
            ---
            COLUMN DESCRIPTION:
            - batch_id: References batch_data
            - model_id: References model_data
            - configuration_id: References configuration_data
            - transmission_id: References transmission_data
            - engine_id: References engine_data
            ---
            BUSINESS RULES:
            - One batch may be produced in several combinations
              (e.g. RAS with GW4B15D and with GW4B15L)
            - The set (model, configuration, transmission, engine) describes
              exactly one vehicle variant of the batch
            - ModelData identifies the variant via (bom_product_code, model_code)
            - No per-combination quantities are stored here: Excel only
              provides the total batch quantity in BatchData
            """
        },
    )
    batch_id = Column(
        String(40),
        ForeignKey('batch_data.batch_id', ondelete='CASCADE'),
        primary_key=True
    )
    model_id = Column(
        String(40),
        ForeignKey('model_data.model_id', ondelete='RESTRICT'),
        primary_key=True
    )
    configuration_id = Column(
        String(40),
        ForeignKey('configuration_data.configuration_id', ondelete='RESTRICT'),
        primary_key=True
    )
    transmission_id = Column(
        String(40),
        ForeignKey('transmission_data.transmission_id', ondelete='RESTRICT'),
        primary_key=True
    )
    engine_id = Column(
        String(40),
        ForeignKey('engine_data.engine_id', ondelete='RESTRICT'),
        primary_key=True
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    batch = relationship(
        'BatchData',
        back_populates='vehicles'
    )
    model = relationship(
        'ModelData',
        back_populates='batch_vehicles'
    )
    configuration = relationship(
        'ConfigurationData',
        back_populates='batch_vehicles'
    )
    transmission = relationship(
        'TransmissionData',
        back_populates='batch_vehicles'
    )
    engine = relationship(
        'EngineData',
        back_populates='batch_vehicles'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )


class ConfigurationToTransmission(Base):
    '''
    Junction table defining which transmissions are allowed for
    which vehicle configurations.
    '''
    __tablename__ = 'configuration_to_transmission'
    __table_args__ = (
        Index('idx_cfg_trn_configuration', 'configuration_id'),
        Index('idx_cfg_trn_transmission', 'transmission_id'),
        Index('idx_cfg_trn_composite', 'configuration_id', 'transmission_id'),
        {
            'comment': """
            PURPOSE: Allow-list of valid (configuration, transmission) combinations
            ---
            COLUMN DESCRIPTION:
            - configuration_id: References configuration_data
            - transmission_id: References transmission_data
            - is_active: Whether this combination is currently allowed
            - notes: Why/when this combination was added or disabled
            ---
            RELATIONSHIPS:
            - Many-to-One with: ConfigurationData, TransmissionData
            ---
            BUSINESS RULES:
            - A configuration may be produced with multiple transmissions
              (e.g. comfort can be 4x4 or 4x2)
            - A transmission may be used by multiple configurations
              (e.g. 4x4 can be comfort, elite, premium)
            - Therefore the relationship is Many-to-Many
            - This table is master data: it exists even if no production
              plans have been created yet
            - Application MUST validate ProductionPlanData inserts against
              this table (is_active=True)
            - Rows are never physically deleted; use is_active=False to
              disable a combination without losing history
            """
        },
    )
    configuration_id = Column(
        String(40),
        ForeignKey('configuration_data.configuration_id', ondelete='CASCADE'),
        primary_key=True,
        comment="Configuration side of the allowed combination"
    )
    transmission_id = Column(
        String(40),
        ForeignKey('transmission_data.transmission_id', ondelete='RESTRICT'),
        primary_key=True,
        comment="Transmission side; cannot delete transmission while allowed for any configuration"
    )
    is_active = Column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text('true'),
        comment="Whether this combination is currently allowed for new plans"
    )
    notes = Column(
        Text,
        nullable=True
    )
    # Audit fields
    created_at = Column(
        DateTime,
        server_default=func.now(),
        nullable=False
    )
    updated_at = Column(
        DateTime,
        nullable=True,
        onupdate=func.now()
    )
    created_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    updated_by_user_id = Column(
        String(40),
        ForeignKey('user_data.user_id', ondelete='SET NULL'),
        nullable=True
    )
    # Relationships
    configuration = relationship(
        'ConfigurationData',
        back_populates='allowed_transmissions'
    )
    transmission = relationship(
        'TransmissionData',
        back_populates='allowed_configurations'
    )
    created_by = relationship(
        'UserData',
        foreign_keys=[created_by_user_id],
        lazy='select'
    )
    updated_by = relationship(
        'UserData',
        foreign_keys=[updated_by_user_id],
        lazy='select'
    )
