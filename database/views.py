# pylint: disable=too-many-lines
# pylint: disable=line-too-long
# pylint: disable=wrong-import-position
"""
Database Views Module for Material Flow Table Database.

This module defines all database views used for performance optimization.
Views provide denormalized data access for common queries, reducing
complex JOIN operations and improving query performance.

KEY VIEWS:
    1. v_active_parts_full:
        - Complete part information with all related data
        - Denormalized view for active parts (is_active = true)
        - Used for part details display and search

    2. v_part_history:
        - Complete part history with change source tracking
        - Shows all versions with breakpoint and classification info
        - Used for audit and rollback operations

    3. v_breakpoint_summary:
        - Breakpoint statistics and summary information
        - Aggregated data for reporting

    4. v_part_change_summary:
        - Summary of changes per part with counts and latest status

    5. v_breakpoint_details:
        - Detailed breakpoint information with counts
        - Used for breakpoint search and filtering

    6. v_parts_by_breakpoint:
        - Parts affected by each breakpoint
        - Used for detailed breakpoint change analysis

    7. v_breakpoint_changes_summary:
        - Aggregated monthly statistics
        - Used for dashboards and analytics

    8. v_production_plan_display:
        - One denormalized row per production-plan day
        - Plan attributes, reference data and version metadata
        - Used for monthly and current-version yearly plan displays

    9. v_breakpoint_checklist_display:
        - One row per breakpoint checklist version
        - Breakpoint business data, version metadata and checklist answers
        - Used by the read-only checklist display API and version history

    10. v_breakpoint_monitoring:
        - Current out-flow plan for six monitoring sheets
        - Breakpoint numbers and statuses matched by batch_plan and workshop
        - One row per plan_day_id, including production days without breakpoints

    11. v_bp_notification_display:
        - One row per notification part snapshot
        - Version metadata, business snapshot and old/new part data
        - Document presence flags without binary content
        - Used by the read-only notification display API

PRIMARY KEY STRATEGY:
    PostgreSQL views do not have primary keys by definition. SQLAlchemy ORM
    requires each mapped class to declare a primary key column.

    For views where a natural unique column exists (e.g. v_breakpoint_summary:
    one row per breakpoint_id, v_breakpoint_details: one row per breakpoint_id),
    that column is used as the ORM primary key.

    For views that produce multiple rows per logical entity (v_active_parts_full,
    v_part_history, v_part_change_summary, v_parts_by_breakpoint,
    v_breakpoint_changes_summary), a synthetic `row_id` is added via
    ROW_NUMBER() OVER (...) to guarantee ORM identity-map correctness.

VERSIONING STRATEGY:
    - Views are created during database initialization (see initializer.py)
    - CREATE OR REPLACE VIEW is used; existing views are updated in place
    - Views do not store data (they are virtual tables)
    - Materialized views can be added later if needed

DEPENDENCIES:
    - PostgreSQL 13+ (supports CREATE OR REPLACE VIEW)
    - SQLAlchemy 1.4.54+ for ORM mapping

LANGUAGE COLUMNS (database v2.3.0):
    Views expose stable single-value name columns via COALESCE
    fallbacks: part_name/description/solution = COALESCE(x_ru, x_ch),
    supplier_name/line_name = COALESCE(x_en, x_ch). Output column
    names are unchanged, so ORM mappings and display API consumers
    require no changes.

USAGE:
    from database.views import (
        ActivePartsFullView,
        PartHistoryView,
        BreakpointDetailsView,
        create_views
    )

    # In API endpoint:
    part = session.query(ActivePartsFullView).filter(
        ActivePartsFullView.part_number == 'ABC-123'
    ).first()

Version: 1.7.0
Compatibility: Python 3.14.4+, SQLAlchemy 1.4.54+, PostgreSQL 13+
Maintainer: PLD Engineering Center
Created: 2026-08-18
Last Modified: 2026-12-25
License: MIT
Status: Production
"""

# Standard library imports
from typing import Optional

# Third-party imports
from sqlalchemy import (
    Column, String, Integer, Numeric, SmallInteger, Boolean,
    Date, DateTime, Text, text
)
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.dialects.postgresql import JSONB

# Local imports
from config import get_logger
from database.database import ViewBase

# Logger setup
logger = get_logger(__name__)


# ============================================================================
# SQL VIEW DEFINITIONS
# ============================================================================

# View 1: Active Parts Full (all data denormalized)
# NOTE: is_fully_deactivated is a Python @property on PartData, not a column.
#       The view filters WHERE ptm.is_active = true, so every row is active;
#       "fully deactivated" would always be false here and is omitted.
# NOTE: transmission is a separate dimension (transmission_data, M:N via
#       configuration_to_transmission), not a column on configuration_data.
# NOTE: ptm.deactivated_at is a Python @property; the actual timestamp comes
#       from breakpoint_data: COALESCE(breakpoint_date_fact, breakpoint_date_plan) via deactivated_by_breakpoint_id.
VIEW_ACTIVE_PARTS_FULL_SQL = """
CREATE OR REPLACE VIEW v_active_parts_full AS
SELECT
    -- Part data
    p.part_id,
    p.part_number,
    COALESCE(p.part_name_ru, p.part_name_ch) AS part_name,
    p.part_weight_kg,
    p.version_number,
    p.original_part_id,
    p.created_at,
    p.deactivated_by_breakpoint_id AS part_deactivated_by_breakpoint_id,

    -- Supplier data
    s.supplier_id AS supplier_id,
    COALESCE(s.supplier_name_en, s.supplier_name_ch) AS supplier_name,
    s.localization,
    s.city,
    s.street,
    s.building,

    -- Box data
    b.box_id,
    b.box_type,
    b.box_number,
    b.box_length_mm,
    b.box_width_mm,
    b.box_height_mm,
    b.box_vol_m3,
    b.box_area_m2,
    b.box_stacking,
    b.box_weight_kg,
    ptb.part_per_box,

    -- Pallet data
    pl.pallet_id,
    pl.pallet_type,
    pl.pallet_number,
    pl.pallet_length_mm,
    pl.pallet_width_mm,
    pl.pallet_height_mm,
    pl.pallet_vol_m3,
    pl.pallet_area_m2,
    pl.pallet_stacking,
    pl.pallet_weight_kg,
    btp.box_per_pallet,

    -- Line data
    l.line_id,
    l.line_code,
    COALESCE(l.line_name_en, l.line_name_ch) AS line_name,
    w.workshop_code,
    w.workshop_name,
    w.workshop_id AS workshop_id,

    -- Model & Configuration data
    ptm.model_id,
    m.model_code,
    m.model_name,
    ptm.is_active,
    COALESCE(bd_deactivation.breakpoint_date_fact, bd_deactivation.breakpoint_date_plan) AS deactivated_at,
    ptml.part_per_vehicle,
    ptm.deactivated_by_breakpoint_id AS model_deactivated_by_breakpoint_id,
    c.configuration_id,
    c.configuration,

    -- Breakpoint classification (latest)
    bd.breakpoint_id AS latest_breakpoint_id,
    bd.breakpoint_number AS latest_breakpoint_number,
    COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) AS latest_breakpoint_date,
    bd.change_domain AS latest_change_domain,
    bd.change_nature AS latest_change_nature,
    bd.breakpoint_status AS latest_breakpoint_status

FROM part_data p

-- Supplier (1:1)
LEFT JOIN supplier_data s ON p.supplier_id = s.supplier_id

-- Box (1:1 via part_to_box)
LEFT JOIN part_to_box ptb ON p.part_id = ptb.part_id
LEFT JOIN box_data b ON ptb.box_id = b.box_id

-- Pallet (1:1 via box_to_pallet)
LEFT JOIN box_to_pallet btp ON p.part_id = btp.part_id AND btp.box_id = ptb.box_id
LEFT JOIN pallet_data pl ON btp.pallet_id = pl.pallet_id

-- Line (1:1 via part_to_line)
LEFT JOIN part_to_line ptl ON p.part_id = ptl.part_id
LEFT JOIN line_data l ON ptl.line_id = l.line_id
LEFT JOIN workshop_data w ON l.workshop_id = w.workshop_id

-- Model & Configuration (1:1 via part_to_model)
LEFT JOIN part_to_model ptm ON p.part_id = ptm.part_id
LEFT JOIN model_data m ON ptm.model_id = m.model_id
LEFT JOIN configuration_data c ON ptm.configuration_id = c.configuration_id
LEFT JOIN part_to_model_line ptml
    ON ptml.part_id = ptm.part_id
    AND ptml.model_id = ptm.model_id
    AND ptml.configuration_id = ptm.configuration_id
    AND ptml.line_id = ptl.line_id

-- Deactivation breakpoint (for ptm, if any)
LEFT JOIN breakpoint_data bd_deactivation
    ON ptm.deactivated_by_breakpoint_id = bd_deactivation.breakpoint_id

-- Latest breakpoint classification (for active version)
LEFT JOIN part_to_breakpoint ptbkp ON p.part_id = ptbkp.new_part_id
LEFT JOIN breakpoint_data bd ON ptbkp.breakpoint_id = bd.breakpoint_id

WHERE ptm.is_active = true;
"""


# View 2: Part History with change tracking
# NOTE: transmission is not a column on configuration_data (separate dimension).
# NOTE: ptm.deactivated_at is a Python @property; use COALESCE(breakpoint_date_fact, breakpoint_date_plan).
VIEW_PART_HISTORY_SQL = """
CREATE OR REPLACE VIEW v_part_history AS
SELECT
    ROW_NUMBER() OVER (
        ORDER BY p.part_number, p.version_number DESC,
                 ptm.model_id, ptb.breakpoint_id
    ) AS row_id,
    p.part_id,
    p.part_number,
    p.version_number,
    COALESCE(p.part_name_ru, p.part_name_ch) AS part_name,
    p.part_weight_kg,
    p.created_at,
    p.original_part_id,
    p.deactivated_by_breakpoint_id AS part_deactivated_by_breakpoint_id,

    s.supplier_id,
    COALESCE(s.supplier_name_en, s.supplier_name_ch) AS supplier_name,
    s.localization,

    ptm.model_id,
    m.model_code,
    m.model_name,
    ptm.is_active,
    COALESCE(bd_deactivation.breakpoint_date_fact, bd_deactivation.breakpoint_date_plan) AS deactivated_at,
    (
        SELECT STRING_AGG(
            l.line_code || ': ' || COALESCE(
                ptml.part_per_vehicle::text,
                'no data'
            ),
            '; ' ORDER BY l.line_code
        )
        FROM part_to_model_line ptml
        JOIN line_data l ON l.line_id = ptml.line_id
        WHERE ptml.part_id = ptm.part_id
          AND ptml.model_id = ptm.model_id
          AND ptml.configuration_id = ptm.configuration_id
    ) AS part_per_vehicle,
    c.configuration,

    ptb.breakpoint_id,
    bd.breakpoint_number,
    COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) AS breakpoint_date,
    bd.breakpoint_status,
    COALESCE(bd.description_ru, bd.description_ch) AS description,
    COALESCE(bd.solution_ru, bd.solution_ch) AS solution,
    bd.change_domain,
    bd.change_nature,
    bd.batch_plan,
    bd.batch_fact,

    -- Source tracking
    CASE
        WHEN bd.breakpoint_number LIKE 'MAN%' THEN 'manual'
        WHEN bd.breakpoint_number LIKE 'BP%'  THEN 'automatic'
        ELSE 'unknown'
    END AS change_source,

    -- Type of change (from part_to_breakpoint)
    CASE
        WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NULL THEN 'ADD'
        WHEN ptb.new_part_id IS NULL AND ptb.old_part_id IS NOT NULL THEN 'DELETE'
        WHEN ptb.new_part_id = ptb.old_part_id THEN 'UPDATE'
        WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NOT NULL THEN 'REPLACE'
        ELSE 'UNKNOWN'
    END AS change_action_type,

    -- Part identifiers in transition
    ptb.new_part_id AS transition_new_part_id,
    ptb.old_part_id AS transition_old_part_id

FROM part_data p

LEFT JOIN supplier_data s ON p.supplier_id = s.supplier_id

LEFT JOIN part_to_model ptm ON p.part_id = ptm.part_id
LEFT JOIN model_data m ON ptm.model_id = m.model_id
LEFT JOIN configuration_data c ON ptm.configuration_id = c.configuration_id

LEFT JOIN breakpoint_data bd_deactivation
    ON ptm.deactivated_by_breakpoint_id = bd_deactivation.breakpoint_id

LEFT JOIN part_to_breakpoint ptb ON p.part_id = ptb.new_part_id OR p.part_id = ptb.old_part_id
LEFT JOIN breakpoint_data bd ON ptb.breakpoint_id = bd.breakpoint_id

ORDER BY p.part_number, p.version_number DESC;
"""


# View 3: Breakpoint Summary (one row per breakpoint -> breakpoint_id is natural PK)
VIEW_BREAKPOINT_SUMMARY_SQL = """
CREATE OR REPLACE VIEW v_breakpoint_summary AS
SELECT
    bd.breakpoint_id,
    bd.breakpoint_number,
    COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) AS breakpoint_date,
    bd.breakpoint_status,
    bd.change_domain,
    bd.change_nature,
    COALESCE(bd.description_ru, bd.description_ch) AS description,
    bd.created_at,

    -- Count of parts affected
    COUNT(DISTINCT ptb.new_part_id) AS new_parts_count,
    COUNT(DISTINCT ptb.old_part_id) AS old_parts_count,
    COUNT(DISTINCT ptb.model_id) AS models_affected_count,

    -- Aggregate of models affected
    STRING_AGG(DISTINCT m.model_code, ', ' ORDER BY m.model_code) AS models_affected,

    -- Count by action type
    COUNT(CASE WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NULL THEN 1 END) AS add_count,
    COUNT(CASE WHEN ptb.new_part_id IS NULL AND ptb.old_part_id IS NOT NULL THEN 1 END) AS delete_count,
    COUNT(CASE WHEN ptb.new_part_id = ptb.old_part_id THEN 1 END) AS update_count,
    COUNT(CASE WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NOT NULL AND ptb.new_part_id != ptb.old_part_id THEN 1 END) AS replace_count,

    -- Source
    CASE
        WHEN bd.breakpoint_number LIKE 'MAN%' THEN 'manual'
        ELSE 'automatic'
    END AS source

FROM breakpoint_data bd
LEFT JOIN part_to_breakpoint ptb ON bd.breakpoint_id = ptb.breakpoint_id
LEFT JOIN model_data m ON ptb.model_id = m.model_id

GROUP BY
    bd.breakpoint_id,
    bd.breakpoint_number,
    COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan),
    bd.breakpoint_status,
    bd.change_domain,
    bd.change_nature,
    description,
    bd.created_at

ORDER BY COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) DESC;
"""


# View 4: Part Change Summary (per part; multiple rows per part_id due to model_id)
VIEW_PART_CHANGE_SUMMARY_SQL = """
CREATE OR REPLACE VIEW v_part_change_summary AS
SELECT
    ROW_NUMBER() OVER (
        ORDER BY p.part_number, p.version_number DESC, ptm.model_id
    ) AS row_id,
    p.part_id,
    p.part_number,
    p.version_number,
    COALESCE(p.part_name_ru, p.part_name_ch) AS part_name,
    p.created_at AS version_created_at,

    -- Latest status
    ptm.is_active AS current_is_active,
    COALESCE(bd_deactivation.breakpoint_date_fact, bd_deactivation.breakpoint_date_plan) AS current_deactivated_at,
    ptm.model_id,
    m.model_code,

    -- Change counts
    COUNT(DISTINCT ptb.breakpoint_id) AS total_changes,
    COUNT(DISTINCT CASE WHEN bd.breakpoint_number LIKE 'MAN%' THEN ptb.breakpoint_id END) AS manual_changes,
    COUNT(DISTINCT CASE WHEN bd.breakpoint_number LIKE 'BP%' THEN ptb.breakpoint_id END) AS automatic_changes,

    -- Latest change
    MAX(COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan)) AS latest_change_date,
    MAX(bd.breakpoint_number) AS latest_breakpoint_number,

    -- Domain summary
    STRING_AGG(DISTINCT bd.change_domain, ', ' ORDER BY bd.change_domain) AS domains_affected,

    -- Total versions
    COUNT(DISTINCT p2.part_id) AS total_versions

FROM part_data p

LEFT JOIN part_to_model ptm ON p.part_id = ptm.part_id
LEFT JOIN model_data m ON ptm.model_id = m.model_id

LEFT JOIN breakpoint_data bd_deactivation
    ON ptm.deactivated_by_breakpoint_id = bd_deactivation.breakpoint_id

LEFT JOIN part_to_breakpoint ptb ON p.part_id = ptb.new_part_id OR p.part_id = ptb.old_part_id
LEFT JOIN breakpoint_data bd ON ptb.breakpoint_id = bd.breakpoint_id

-- Count the whole version family: the root row has original_part_id = NULL,
-- so it never matches p2.original_part_id and must be joined by part_id.
LEFT JOIN part_data p2
    ON p2.part_id = COALESCE(p.original_part_id, p.part_id)
    OR p2.original_part_id = COALESCE(p.original_part_id, p.part_id)

GROUP BY
    p.part_id,
    p.part_number,
    p.version_number,
    part_name,
    p.created_at,
    ptm.is_active,
    COALESCE(bd_deactivation.breakpoint_date_fact, bd_deactivation.breakpoint_date_plan),
    ptm.model_id,
    m.model_code

ORDER BY p.part_number, p.version_number DESC;
"""


# View 5: Breakpoint Details (one row per breakpoint -> breakpoint_id is natural PK)
VIEW_BREAKPOINT_DETAILS_SQL = """
CREATE OR REPLACE VIEW v_breakpoint_details AS
SELECT
    bd.breakpoint_id,
    bd.breakpoint_number,
    COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) AS breakpoint_date,
    bd.breakpoint_status,
    bd.change_domain,
    bd.change_nature,
    COALESCE(bd.description_ru, bd.description_ch) AS description,
    COALESCE(bd.solution_ru, bd.solution_ch) AS solution,
    bd.batch_plan,
    bd.batch_fact,
    bd.created_at,

    CASE
        WHEN bd.breakpoint_number LIKE 'MAN%' THEN 'manual'
        WHEN bd.breakpoint_number LIKE 'BP%'  THEN 'automatic'
        ELSE 'unknown'
    END AS source,

    COUNT(DISTINCT ptb.new_part_id) FILTER (WHERE ptb.new_part_id IS NOT NULL) AS new_parts_count,
    COUNT(DISTINCT ptb.old_part_id) FILTER (WHERE ptb.old_part_id IS NOT NULL) AS old_parts_count,
    COUNT(DISTINCT ptb.model_id) AS models_affected_count,

    COUNT(CASE WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NULL THEN 1 END) AS add_count,
    COUNT(CASE WHEN ptb.new_part_id IS NULL AND ptb.old_part_id IS NOT NULL THEN 1 END) AS delete_count,
    COUNT(CASE WHEN ptb.new_part_id = ptb.old_part_id THEN 1 END) AS update_count,
    COUNT(CASE WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NOT NULL AND ptb.new_part_id != ptb.old_part_id THEN 1 END) AS replace_count,

    STRING_AGG(DISTINCT m.model_code, ', ' ORDER BY m.model_code) AS models_affected

FROM breakpoint_data bd
LEFT JOIN part_to_breakpoint ptb ON bd.breakpoint_id = ptb.breakpoint_id
LEFT JOIN model_data m ON ptb.model_id = m.model_id

GROUP BY
    bd.breakpoint_id,
    bd.breakpoint_number,
    COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan),
    bd.breakpoint_status,
    bd.change_domain,
    bd.change_nature,
    description,
    solution,
    bd.batch_plan,
    bd.batch_fact,
    bd.created_at

ORDER BY COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) DESC;
"""


# View 6: Parts by Breakpoint (one row per part_to_breakpoint -> use row_id)
VIEW_PARTS_BY_BREAKPOINT_SQL = """
CREATE OR REPLACE VIEW v_parts_by_breakpoint AS
SELECT
    ROW_NUMBER() OVER (
        ORDER BY COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) DESC, bd.breakpoint_number,
                 ptb.new_part_id, ptb.old_part_id, ptb.model_id
    ) AS row_id,
    bd.breakpoint_id,
    bd.breakpoint_number,
    COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) AS breakpoint_date,
    bd.breakpoint_status,
    bd.change_domain,
    bd.change_nature,

    old_p.part_id AS old_part_id,
    old_p.part_number AS old_part_number,
    COALESCE(old_p.part_name_ru, old_p.part_name_ch) AS old_part_name,
    old_p.version_number AS old_version_number,
    old_p.part_weight_kg AS old_part_weight_kg,
    COALESCE(old_s.supplier_name_en, old_s.supplier_name_ch) AS old_supplier_name,

    new_p.part_id AS new_part_id,
    new_p.part_number AS new_part_number,
    COALESCE(new_p.part_name_ru, new_p.part_name_ch) AS new_part_name,
    new_p.version_number AS new_version_number,
    new_p.part_weight_kg AS new_part_weight_kg,
    COALESCE(new_s.supplier_name_en, new_s.supplier_name_ch) AS new_supplier_name,

    ptb.model_id,
    m.model_code,
    m.model_name,

    CASE
        WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NULL THEN 'ADD'
        WHEN ptb.new_part_id IS NULL AND ptb.old_part_id IS NOT NULL THEN 'DELETE'
        WHEN ptb.new_part_id = ptb.old_part_id THEN 'UPDATE'
        WHEN ptb.new_part_id IS NOT NULL AND ptb.old_part_id IS NOT NULL THEN 'REPLACE'
        ELSE 'UNKNOWN'
    END AS action_type

FROM part_to_breakpoint ptb

LEFT JOIN breakpoint_data bd ON ptb.breakpoint_id = bd.breakpoint_id
LEFT JOIN model_data m ON ptb.model_id = m.model_id

LEFT JOIN part_data old_p ON ptb.old_part_id = old_p.part_id
LEFT JOIN supplier_data old_s ON old_p.supplier_id = old_s.supplier_id

LEFT JOIN part_data new_p ON ptb.new_part_id = new_p.part_id
LEFT JOIN supplier_data new_s ON new_p.supplier_id = new_s.supplier_id

ORDER BY COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan) DESC, bd.breakpoint_number;
"""


# View 7: Breakpoint Changes Summary (aggregated; use row_id)
VIEW_BREAKPOINT_CHANGES_SUMMARY_SQL = """
CREATE OR REPLACE VIEW v_breakpoint_changes_summary AS
SELECT
    ROW_NUMBER() OVER (
        ORDER BY DATE_TRUNC('month', COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan)) DESC,
                 bd.change_domain, bd.change_nature,
                 CASE WHEN bd.breakpoint_number LIKE 'MAN%' THEN 'manual' ELSE 'automatic' END
    ) AS row_id,
    DATE_TRUNC('month', COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan)) AS month,
    bd.change_domain,
    bd.change_nature,
    CASE
        WHEN bd.breakpoint_number LIKE 'MAN%' THEN 'manual'
        ELSE 'automatic'
    END AS source,
    COUNT(*) AS breakpoint_count,
    COUNT(DISTINCT COALESCE(ptb.new_part_id, ptb.old_part_id)) AS parts_affected_count,
    COUNT(DISTINCT ptb.model_id) AS models_affected_count

FROM breakpoint_data bd
LEFT JOIN part_to_breakpoint ptb ON bd.breakpoint_id = ptb.breakpoint_id

GROUP BY
    DATE_TRUNC('month', COALESCE(bd.breakpoint_date_fact, bd.breakpoint_date_plan)),
    bd.change_domain,
    bd.change_nature,
    CASE WHEN bd.breakpoint_number LIKE 'MAN%' THEN 'manual' ELSE 'automatic' END

ORDER BY month DESC, breakpoint_count DESC;
"""


# View 8: Production Plan Display (one row per plan_day_id -> natural PK)
# Only planned quantities are exposed. Actual values and statistical Excel rows
# are intentionally outside this read model.
VIEW_PRODUCTION_PLAN_DISPLAY_SQL = """
CREATE OR REPLACE VIEW v_production_plan_display AS
SELECT
    d.plan_day_id,
    p.plan_id,
    p.plan_group_id,
    p.version_number,
    p.is_current,
    p.batch,
    p.batch_date,
    w.workshop_code,
    p.flow_direction,
    p.line_group,
    m.bom_product_code,
    m.model_code,
    c.configuration,
    e.engine_code,
    t.transmission,
    p.quantity,
    p.comments,
    d.plan_date,
    d.planned_quantity
FROM production_plan_day_data d
JOIN production_plan_data p ON p.plan_id = d.plan_id
JOIN workshop_data w ON w.workshop_id = p.workshop_id
JOIN model_data m ON m.model_id = p.model_id
JOIN configuration_data c ON c.configuration_id = p.configuration_id
JOIN engine_data e ON e.engine_id = p.engine_id
JOIN transmission_data t ON t.transmission_id = p.transmission_id
ORDER BY p.plan_id, d.plan_date;
"""


# View 9: Breakpoint Checklist Display
# One row per checklist version -> checklist_id is a natural unique key.
# Generic audit columns are intentionally excluded. Stock snapshots are
# queried separately to avoid multiplying checklist rows by parts/locations.
VIEW_BREAKPOINT_CHECKLIST_DISPLAY_SQL = """
CREATE OR REPLACE VIEW v_breakpoint_checklist_display AS
SELECT
    c.checklist_id,
    c.breakpoint_id,
    b.breakpoint_number,
    b.breakpoint_status,
    b.breakpoint_date_plan,
    b.breakpoint_date_fact,
    b.breakpoint_date_feedback,
    b.batch_plan,
    b.batch_fact,
    b.batch_feedback,
    b.description_ch,
    b.description_ru,
    b.solution_ch,
    b.solution_ru,
    b.comments,
    b.change_domain,
    b.change_nature,

    c.version_number,
    c.is_current,
    c.superseded_by_checklist_id,
    c.superseded_reason,
    c.checklist_status,
    c.checklist_completed_at,
    c.checklist_completed_by_user_id,

    c.part_number_changed,
    c.bom_replaced_parts,
    c.bom_replaced_parts_confirmed,
    c.bom_replaced_parts_comment,
    c.bom_new_parts,
    c.bom_new_parts_confirmed,
    c.bom_new_parts_comment,
    c.bom_old_parts,
    c.bom_old_parts_confirmed,
    c.bom_old_parts_comment,

    c.stock_1001_has_remains,
    c.stock_1001_completed,
    c.stock_1002_has_remains,
    c.stock_1002_completed,
    c.stock_1003_has_remains,
    c.stock_1003_completed,
    c.stock_1005_has_remains,
    c.stock_1005_completed,
    c.stock_1604_has_remains,
    c.stock_1604_completed,
    c.stock_3029_has_remains,
    c.stock_3029_completed,
    c.stock_assembly_kit_has_remains,
    c.stock_assembly_kit_completed,
    c.stock_welding_kit_has_remains,
    c.stock_welding_kit_completed,
    c.stock_assembly_buffer_has_remains,
    c.stock_assembly_buffer_completed,
    c.stock_welding_buffer_has_remains,
    c.stock_welding_buffer_completed,

    c.disposal_by_localization,
    c.checklist_interchangeable,
    c.require_disposal,
    c.impossible_disposal,

    c.package_size_changed,
    c.package_size_storage_adjustment,
    c.package_size_storage_confirmed,
    c.package_size_storage_comment,
    c.package_size_delivery_adjustment,
    c.package_size_delivery_confirmed,
    c.package_size_delivery_comment,

    c.package_capacity_changed,
    c.package_capacity_storage_adjustment,
    c.package_capacity_storage_confirmed,
    c.package_capacity_storage_comment,
    c.package_capacity_delivery_adjustment,
    c.package_capacity_delivery_confirmed,
    c.package_capacity_delivery_comment,

    c.station_changed,
    c.station_delivery_adjustment,
    c.station_delivery_confirmed,
    c.station_delivery_comment,

    c.staff_change_wl,
    c.staff_change_dl,
    c.equipment_change_wl,
    c.equipment_change_dl

FROM breakpoint_checklist_data c
JOIN breakpoint_data b ON b.breakpoint_id = c.breakpoint_id
ORDER BY b.breakpoint_number, c.version_number DESC;
"""


# View 10: Breakpoint Monitoring
# One row per current production-plan day. Breakpoints are matched by
# batch_plan and by the monitoring workshop derived from existing part/line
# relationships. The JSONB array preserves every applicable BP and its status.
VIEW_BREAKPOINT_MONITORING_SQL = """
CREATE OR REPLACE VIEW v_breakpoint_monitoring AS
WITH breakpoint_workshop_codes AS (
    -- Workshop explicitly assigned to the breakpoint transition.
    SELECT
        ptb.breakpoint_id,
        w.workshop_code
    FROM part_to_breakpoint ptb
    JOIN line_data l ON l.line_id = ptb.line_id
    JOIN workshop_data w ON w.workshop_id = l.workshop_id
    WHERE ptb.line_id IS NOT NULL

    UNION

    -- Workshops of the new part version.
    SELECT
        ptb.breakpoint_id,
        w.workshop_code
    FROM part_to_breakpoint ptb
    JOIN part_to_line ptl ON ptl.part_id = ptb.new_part_id
    JOIN line_data l ON l.line_id = ptl.line_id
    JOIN workshop_data w ON w.workshop_id = l.workshop_id
    WHERE ptb.new_part_id IS NOT NULL

    UNION

    -- Workshops of the old part version. Required for DELETE and for
    -- transitions whose new version has no line assignment yet.
    SELECT
        ptb.breakpoint_id,
        w.workshop_code
    FROM part_to_breakpoint ptb
    JOIN part_to_line ptl ON ptl.part_id = ptb.old_part_id
    JOIN line_data l ON l.line_id = ptl.line_id
    JOIN workshop_data w ON w.workshop_id = l.workshop_id
    WHERE ptb.old_part_id IS NOT NULL
),
breakpoint_monitoring_workshops AS (
    SELECT DISTINCT
        breakpoint_id,
        CASE
            WHEN workshop_code IN ('as', 'comp', 'en', 'nb', 'tr', 'ch')
                THEN 'as'
            WHEN workshop_code IN ('weld', 'stamp')
                THEN 'weld'
            WHEN workshop_code = 'paint'
                THEN 'paint'
        END AS monitoring_workshop_code
    FROM breakpoint_workshop_codes
),
breakpoint_cells AS (
    SELECT
        p.plan_day_id,
        JSONB_AGG(
            JSONB_BUILD_OBJECT(
                'number', b.breakpoint_number,
                'status', b.breakpoint_status
            )
            ORDER BY b.breakpoint_number
        ) AS breakpoints
    FROM production_plan_day_data p
    JOIN production_plan_data plan ON plan.plan_id = p.plan_id
    JOIN workshop_data w ON w.workshop_id = plan.workshop_id
    JOIN breakpoint_monitoring_workshops bw
        ON bw.monitoring_workshop_code = w.workshop_code::text
    JOIN breakpoint_data b
        ON b.breakpoint_id = bw.breakpoint_id
       AND UPPER(BTRIM(b.batch_plan)) = UPPER(BTRIM(plan.batch))
    WHERE plan.is_current = TRUE
      AND w.workshop_code IN ('weld', 'paint', 'as')
      AND plan.flow_direction = 'out'
      AND plan.line_group IN ('A', 'B')
      AND p.planned_quantity > 0
      AND b.batch_plan IS NOT NULL
      AND BTRIM(b.batch_plan) <> ''
      AND LOWER(BTRIM(b.batch_plan)) <> 'no data'
    GROUP BY p.plan_day_id
)
SELECT
    plan.plan_day_id,
    plan.plan_id,
    plan.plan_group_id,
    plan.version_number,
    plan.is_current,
    plan.batch,
    plan.batch_date,
    plan.workshop_code,
    plan.flow_direction,
    plan.line_group,
    plan.bom_product_code,
    plan.model_code,
    plan.configuration,
    plan.engine_code,
    plan.transmission,
    plan.quantity,
    plan.comments,
    plan.plan_date,
    plan.planned_quantity,
    COALESCE(bc.breakpoints, '[]'::JSONB) AS breakpoints
FROM v_production_plan_display plan
LEFT JOIN breakpoint_cells bc ON bc.plan_day_id = plan.plan_day_id
WHERE plan.is_current = TRUE
  AND plan.workshop_code IN ('weld', 'paint', 'as')
  AND plan.flow_direction = 'out'
  AND plan.line_group IN ('A', 'B')
ORDER BY plan.plan_id, plan.plan_date;
"""


# View 11: Breakpoint notification versions and immutable part snapshots
VIEW_BP_NOTIFICATION_DISPLAY_SQL = """
CREATE OR REPLACE VIEW v_bp_notification_display AS
SELECT
    ROW_NUMBER() OVER (
        ORDER BY
            n.notification_id,
            np.notification_part_id
    ) AS row_id,

    -- Breakpoint and notification version
    n.notification_id,
    n.breakpoint_id,
    bd.breakpoint_number,
    bd.breakpoint_status,
    n.notification_date,
    n.version_number,
    n.is_current,
    n.superseded_by_notification_id,
    n.superseded_reason,
    n.notification_status,
    n.notification_completed_at,
    n.notification_completed_by_user_id,

    -- Notification business snapshot
    n.body_number_plan,
    n.body_number_feedback,
    n.batch_plan,
    n.batch_fact,
    n.batch_feedback,
    n.breakpoint_date_plan,
    n.breakpoint_date_fact,
    n.breakpoint_date_feedback,
    n.description_ch,
    n.description_ru,
    n.solution_ch,
    n.solution_ru,
    n.unproduced_batches_note,
    n.safety_stock_note,

    -- Document presence flags; BYTEA is intentionally excluded
    (n.source_file IS NOT NULL) AS has_source_file,
    (n.approved_file IS NOT NULL) AS has_approved_file,
    (n.feedback_file IS NOT NULL) AS has_feedback_file,

    -- Part snapshot identifiers
    np.notification_part_id,
    np.part_to_breakpoint_id,

    -- Model and configuration snapshot
    np.model_id,
    np.configuration_id,
    np.bom_product_code,
    np.model_code,
    np.model_name,
    np.configuration,

    -- Old part snapshot
    np.old_part_id,
    np.old_part_number,
    np.old_part_name_ch,
    np.old_part_name_ru,
    np.old_quantity_per_line,
    np.old_line_names,
    np.old_supplier_names,
    np.old_workshop_codes,
    np.old_workshop_names,

    -- New part snapshot
    np.new_part_id,
    np.new_part_number,
    np.new_part_name_ch,
    np.new_part_name_ru,
    np.new_quantity_per_line,
    np.new_line_names,
    np.new_supplier_names,
    np.new_workshop_codes,
    np.new_workshop_names,

    -- Change attributes
    np.interchangeable,
    np.production_part_disposal,
    np.stock_3029

FROM notification_data n
JOIN breakpoint_data bd
    ON bd.breakpoint_id = n.breakpoint_id
LEFT JOIN notification_part_data np
    ON np.notification_id = n.notification_id
ORDER BY
    bd.breakpoint_number,
    n.version_number DESC,
    np.notification_part_id;
"""


# ============================================================================
# SQLALCHEMY ORM MAPPINGS FOR VIEWS
# ============================================================================

class ActivePartsFullView(ViewBase):
    """
    ORM mapping for v_active_parts_full view.

    Provides denormalized access to all part data with related entities.
    Use this view for read operations where performance is critical.
    """
    __tablename__ = 'v_active_parts_full'
    __table_args__ = {'info': {'is_view': True}}

    # Part data
    part_id = Column(String(40), primary_key=True)
    part_number = Column(String(50))
    part_name = Column(String(100))
    part_weight_kg = Column(Numeric(5, 2))
    version_number = Column(Integer)
    original_part_id = Column(String(40))
    created_at = Column(DateTime)
    part_deactivated_by_breakpoint_id = Column(String(40))

    # Supplier data
    supplier_id = Column(String(40))
    supplier_name = Column(String(200))
    localization = Column(String(20))
    city = Column(String(50))
    street = Column(String(100))
    building = Column(String(10))

    # Box data
    box_id = Column(String(40))
    box_type = Column(String(20))
    box_number = Column(String(50))
    box_length_mm = Column(SmallInteger)
    box_width_mm = Column(SmallInteger)
    box_height_mm = Column(SmallInteger)
    box_vol_m3 = Column(Numeric(8, 4))
    box_area_m2 = Column(Numeric(8, 4))
    box_stacking = Column(SmallInteger)
    box_weight_kg = Column(Numeric(5, 2))
    part_per_box = Column(Integer)

    # Pallet data
    pallet_id = Column(String(40))
    pallet_type = Column(String(20))
    pallet_number = Column(String(50))
    pallet_length_mm = Column(SmallInteger)
    pallet_width_mm = Column(SmallInteger)
    pallet_height_mm = Column(SmallInteger)
    pallet_vol_m3 = Column(Numeric(8, 4))
    pallet_area_m2 = Column(Numeric(8, 4))
    pallet_stacking = Column(SmallInteger)
    pallet_weight_kg = Column(Numeric(5, 2))
    box_per_pallet = Column(SmallInteger)

    # Line data
    line_id = Column(String(40))
    line_code = Column(String(10))
    line_name = Column(String(50))
    workshop_code = Column(String(20))
    workshop_name = Column(String(50))
    workshop_id = Column(String(40))

    # Model & Configuration data
    model_id = Column(String(40))
    model_code = Column(String(20))
    model_name = Column(String(50))
    is_active = Column(Boolean)
    deactivated_at = Column(DateTime)
    part_per_vehicle = Column(SmallInteger)
    model_deactivated_by_breakpoint_id = Column(String(40))
    configuration_id = Column(String(40))
    configuration = Column(String(20))

    # Latest breakpoint classification
    latest_breakpoint_id = Column(String(40))
    latest_breakpoint_number = Column(String(10))
    latest_breakpoint_date = Column(DateTime)
    latest_change_domain = Column(String(20))
    latest_change_nature = Column(String(20))
    latest_breakpoint_status = Column(String(20))


class PartHistoryView(ViewBase):
    """
    ORM mapping for v_part_history view.

    Provides complete part history with change source tracking.
    Use this view for audit and version history queries.
    """
    __tablename__ = 'v_part_history'
    __table_args__ = {'info': {'is_view': True}}

    row_id = Column(Integer, primary_key=True)
    part_id = Column(String(40))
    part_number = Column(String(50))
    version_number = Column(Integer)
    part_name = Column(String(100))
    part_weight_kg = Column(Numeric(5, 2))
    created_at = Column(DateTime)
    original_part_id = Column(String(40))
    part_deactivated_by_breakpoint_id = Column(String(40))

    supplier_id = Column(String(40))
    supplier_name = Column(String(200))
    localization = Column(String(20))

    model_id = Column(String(40))
    model_code = Column(String(20))
    model_name = Column(String(50))
    is_active = Column(Boolean)
    deactivated_at = Column(DateTime)
    part_per_vehicle = Column(Text)
    configuration = Column(String(20))

    breakpoint_id = Column(String(40))
    breakpoint_number = Column(String(10))
    breakpoint_date = Column(DateTime)
    breakpoint_status = Column(String(20))
    description = Column(Text)
    solution = Column(Text)
    change_domain = Column(String(20))
    change_nature = Column(String(20))
    batch_plan = Column(String(10))
    batch_fact = Column(String(10))

    change_source = Column(String(20))
    change_action_type = Column(String(20))
    transition_new_part_id = Column(String(40))
    transition_old_part_id = Column(String(40))


class BreakpointSummaryView(ViewBase):
    """
    ORM mapping for v_breakpoint_summary view.

    Provides aggregated breakpoint statistics.
    Use this view for reporting and dashboard queries.
    """
    __tablename__ = 'v_breakpoint_summary'
    __table_args__ = {'info': {'is_view': True}}

    breakpoint_id = Column(String(40), primary_key=True)
    breakpoint_number = Column(String(10))
    breakpoint_date = Column(DateTime)
    breakpoint_status = Column(String(20))
    change_domain = Column(String(20))
    change_nature = Column(String(20))
    description = Column(Text)
    created_at = Column(DateTime)

    new_parts_count = Column(Integer)
    old_parts_count = Column(Integer)
    models_affected_count = Column(Integer)
    models_affected = Column(Text)

    add_count = Column(Integer)
    delete_count = Column(Integer)
    update_count = Column(Integer)
    replace_count = Column(Integer)

    source = Column(String(20))


class PartChangeSummaryView(ViewBase):
    """
    ORM mapping for v_part_change_summary view.

    Provides change summary per part.
    Use this view for part analytics and change tracking.
    """
    __tablename__ = 'v_part_change_summary'
    __table_args__ = {'info': {'is_view': True}}

    row_id = Column(Integer, primary_key=True)
    part_id = Column(String(40))
    part_number = Column(String(50))
    version_number = Column(Integer)
    part_name = Column(String(100))
    version_created_at = Column(DateTime)

    current_is_active = Column(Boolean)
    current_deactivated_at = Column(DateTime)
    model_id = Column(String(40))
    model_code = Column(String(20))

    total_changes = Column(Integer)
    manual_changes = Column(Integer)
    automatic_changes = Column(Integer)

    latest_change_date = Column(DateTime)
    latest_breakpoint_number = Column(String(10))
    domains_affected = Column(Text)
    total_versions = Column(Integer)


class BreakpointDetailsView(ViewBase):
    """
    ORM mapping for v_breakpoint_details view.

    Provides detailed breakpoint information with counts.
    Use this view for breakpoint search and filtering.
    """
    __tablename__ = 'v_breakpoint_details'
    __table_args__ = {'info': {'is_view': True}}

    breakpoint_id = Column(String(40), primary_key=True)
    breakpoint_number = Column(String(10))
    breakpoint_date = Column(DateTime)
    breakpoint_status = Column(String(20))
    change_domain = Column(String(20))
    change_nature = Column(String(20))
    description = Column(Text)
    solution = Column(Text)
    batch_plan = Column(String(10))
    batch_fact = Column(String(10))
    created_at = Column(DateTime)

    source = Column(String(20))

    new_parts_count = Column(Integer)
    old_parts_count = Column(Integer)
    models_affected_count = Column(Integer)

    add_count = Column(Integer)
    delete_count = Column(Integer)
    update_count = Column(Integer)
    replace_count = Column(Integer)

    models_affected = Column(Text)


class PartsByBreakpointView(ViewBase):
    """
    ORM mapping for v_parts_by_breakpoint view.

    Provides parts affected by each breakpoint.
    Use this view for detailed breakpoint change analysis.
    """
    __tablename__ = 'v_parts_by_breakpoint'
    __table_args__ = {'info': {'is_view': True}}

    row_id = Column(Integer, primary_key=True)
    breakpoint_id = Column(String(40))
    breakpoint_number = Column(String(10))
    breakpoint_date = Column(DateTime)
    breakpoint_status = Column(String(20))
    change_domain = Column(String(20))
    change_nature = Column(String(20))

    old_part_id = Column(String(40))
    old_part_number = Column(String(50))
    old_part_name = Column(String(100))
    old_version_number = Column(Integer)
    old_part_weight_kg = Column(Numeric(5, 2))
    old_supplier_name = Column(String(200))

    new_part_id = Column(String(40))
    new_part_number = Column(String(50))
    new_part_name = Column(String(100))
    new_version_number = Column(Integer)
    new_part_weight_kg = Column(Numeric(5, 2))
    new_supplier_name = Column(String(200))

    model_id = Column(String(40))
    model_code = Column(String(20))
    model_name = Column(String(50))

    action_type = Column(String(20))


class ProductionPlanDisplayView(ViewBase):
    """
    ORM mapping for v_production_plan_display view.

    Provides one denormalized row per production-plan day, including plan
    attributes, reference data and version metadata for display queries.
    """
    __tablename__ = 'v_production_plan_display'
    __table_args__ = {'info': {'is_view': True}}

    plan_day_id = Column(String(40), primary_key=True)
    plan_id = Column(String(40))
    plan_group_id = Column(String(40))
    version_number = Column(Integer)
    is_current = Column(Boolean)
    batch = Column(String(20))
    batch_date = Column(Date)
    workshop_code = Column(String(20))
    flow_direction = Column(String(3))
    line_group = Column(String(1))
    bom_product_code = Column(String(20))
    model_code = Column(String(20))
    configuration = Column(String(20))
    engine_code = Column(String(20))
    transmission = Column(String(20))
    quantity = Column(Integer)
    comments = Column(Text)
    plan_date = Column(Date)
    planned_quantity = Column(Integer)


class BreakpointMonitoringView(ViewBase):
    """
    Read-only current production plan with breakpoint numbers and statuses.

    One row represents one production-plan day. The breakpoints column is a
    JSONB list of objects with ``number`` and ``status`` keys. Production days
    without breakpoints remain present with an empty list.
    """
    __tablename__ = 'v_breakpoint_monitoring'
    __table_args__ = {'info': {'is_view': True}}

    plan_day_id = Column(String(40), primary_key=True)
    plan_id = Column(String(40))
    plan_group_id = Column(String(40))
    version_number = Column(Integer)
    is_current = Column(Boolean)
    batch = Column(String(20))
    batch_date = Column(Date)
    workshop_code = Column(String(20))
    flow_direction = Column(String(3))
    line_group = Column(String(1))
    bom_product_code = Column(String(20))
    model_code = Column(String(20))
    configuration = Column(String(20))
    engine_code = Column(String(20))
    transmission = Column(String(20))
    quantity = Column(Integer)
    comments = Column(Text)
    plan_date = Column(Date)
    planned_quantity = Column(Integer)
    breakpoints = Column(JSONB)


class BreakpointChecklistDisplayView(ViewBase):
    """
    ORM mapping for v_breakpoint_checklist_display.

    Provides one read-only row per checklist version, including breakpoint
    business fields, version metadata and all checklist answers. Stock
    snapshots are intentionally queried separately by checklist_id.
    """
    __tablename__ = 'v_breakpoint_checklist_display'
    __table_args__ = {'info': {'is_view': True}}

    checklist_id = Column(String(40), primary_key=True)
    breakpoint_id = Column(String(40))

    # Breakpoint business data
    breakpoint_number = Column(String(10))
    breakpoint_status = Column(String(20))
    breakpoint_date_plan = Column(DateTime)
    breakpoint_date_fact = Column(DateTime)
    breakpoint_date_feedback = Column(DateTime)
    batch_plan = Column(String(100))
    batch_fact = Column(String(100))
    batch_feedback = Column(String(100))
    description_ch = Column(Text)
    description_ru = Column(Text)
    solution_ch = Column(Text)
    solution_ru = Column(Text)
    comments = Column(Text)
    change_domain = Column(String(20))
    change_nature = Column(String(20))

    # Version and workflow metadata
    version_number = Column(Integer)
    is_current = Column(Boolean)
    superseded_by_checklist_id = Column(String(40))
    superseded_reason = Column(Text)
    checklist_status = Column(String(20))
    checklist_completed_at = Column(DateTime)
    checklist_completed_by_user_id = Column(String(40))

    # Section 1: part number and BOM changes
    part_number_changed = Column(Boolean)
    bom_replaced_parts = Column(Boolean)
    bom_replaced_parts_confirmed = Column(Boolean)
    bom_replaced_parts_comment = Column(Text)
    bom_new_parts = Column(Boolean)
    bom_new_parts_confirmed = Column(Boolean)
    bom_new_parts_comment = Column(Text)
    bom_old_parts = Column(Boolean)
    bom_old_parts_confirmed = Column(Boolean)
    bom_old_parts_comment = Column(Text)

    # Section 1: stock answers
    stock_1001_has_remains = Column(Boolean)
    stock_1001_completed = Column(Boolean)
    stock_1002_has_remains = Column(Boolean)
    stock_1002_completed = Column(Boolean)
    stock_1003_has_remains = Column(Boolean)
    stock_1003_completed = Column(Boolean)
    stock_1005_has_remains = Column(Boolean)
    stock_1005_completed = Column(Boolean)
    stock_1604_has_remains = Column(Boolean)
    stock_1604_completed = Column(Boolean)
    stock_3029_has_remains = Column(Boolean)
    stock_3029_completed = Column(Boolean)
    stock_assembly_kit_has_remains = Column(Boolean)
    stock_assembly_kit_completed = Column(Boolean)
    stock_welding_kit_has_remains = Column(Boolean)
    stock_welding_kit_completed = Column(Boolean)
    stock_assembly_buffer_has_remains = Column(Boolean)
    stock_assembly_buffer_completed = Column(Boolean)
    stock_welding_buffer_has_remains = Column(Boolean)
    stock_welding_buffer_completed = Column(Boolean)

    # Section 1: disposal
    disposal_by_localization = Column(Boolean)
    checklist_interchangeable = Column(Boolean)
    require_disposal = Column(Boolean)
    impossible_disposal = Column(Boolean)

    # Section 2: package size changes
    package_size_changed = Column(Boolean)
    package_size_storage_adjustment = Column(Boolean)
    package_size_storage_confirmed = Column(Boolean)
    package_size_storage_comment = Column(Text)
    package_size_delivery_adjustment = Column(Boolean)
    package_size_delivery_confirmed = Column(Boolean)
    package_size_delivery_comment = Column(Text)

    # Section 3: package capacity changes
    package_capacity_changed = Column(Boolean)
    package_capacity_storage_adjustment = Column(Boolean)
    package_capacity_storage_confirmed = Column(Boolean)
    package_capacity_storage_comment = Column(Text)
    package_capacity_delivery_adjustment = Column(Boolean)
    package_capacity_delivery_confirmed = Column(Boolean)
    package_capacity_delivery_comment = Column(Text)

    # Section 4: installation station changes
    station_changed = Column(Boolean)
    station_delivery_adjustment = Column(Boolean)
    station_delivery_confirmed = Column(Boolean)
    station_delivery_comment = Column(Text)

    # Section 5: personnel and equipment
    staff_change_wl = Column(Text)
    staff_change_dl = Column(Text)
    equipment_change_wl = Column(Text)
    equipment_change_dl = Column(Text)


class BreakpointNotificationDisplayView(ViewBase):
    """
    ORM mapping for v_bp_notification_display.

    Provides one row per notification part snapshot. Notification versions
    without part rows remain present with NULL notification_part_id.
    Binary document contents are replaced by presence flags.
    """
    __tablename__ = 'v_bp_notification_display'
    __table_args__ = {'info': {'is_view': True}}

    row_id = Column(Integer, primary_key=True)

    # Breakpoint and notification version
    notification_id = Column(String(40))
    breakpoint_id = Column(String(40))
    breakpoint_number = Column(String(10))
    breakpoint_status = Column(String(20))
    notification_date = Column(Date)
    version_number = Column(Integer)
    is_current = Column(Boolean)
    superseded_by_notification_id = Column(String(40))
    superseded_reason = Column(Text)
    notification_status = Column(String(20))
    notification_completed_at = Column(DateTime)
    notification_completed_by_user_id = Column(String(40))

    # Notification business snapshot
    body_number_plan = Column(String(100))
    body_number_feedback = Column(String(100))
    batch_plan = Column(String(10))
    batch_fact = Column(String(10))
    batch_feedback = Column(String(100))
    breakpoint_date_plan = Column(DateTime)
    breakpoint_date_fact = Column(DateTime)
    breakpoint_date_feedback = Column(DateTime)
    description_ch = Column(Text)
    description_ru = Column(Text)
    solution_ch = Column(Text)
    solution_ru = Column(Text)
    unproduced_batches_note = Column(Text)
    safety_stock_note = Column(Text)

    # Document presence flags
    has_source_file = Column(Boolean)
    has_approved_file = Column(Boolean)
    has_feedback_file = Column(Boolean)

    # Part snapshot identifiers
    notification_part_id = Column(String(40))
    part_to_breakpoint_id = Column(String(40))

    # Model and configuration snapshot
    model_id = Column(String(40))
    configuration_id = Column(String(40))
    bom_product_code = Column(String(20))
    model_code = Column(String(15))
    model_name = Column(String(50))
    configuration = Column(String(50))

    # Old part snapshot
    old_part_id = Column(String(40))
    old_part_number = Column(String(50))
    old_part_name_ch = Column(String(100))
    old_part_name_ru = Column(String(100))
    old_quantity_per_line = Column(Text)
    old_line_names = Column(Text)
    old_supplier_names = Column(Text)
    old_workshop_codes = Column(Text)
    old_workshop_names = Column(Text)

    # New part snapshot
    new_part_id = Column(String(40))
    new_part_number = Column(String(50))
    new_part_name_ch = Column(String(100))
    new_part_name_ru = Column(String(100))
    new_quantity_per_line = Column(Text)
    new_line_names = Column(Text)
    new_supplier_names = Column(Text)
    new_workshop_codes = Column(Text)
    new_workshop_names = Column(Text)

    # Change attributes
    interchangeable = Column(String(40))
    production_part_disposal = Column(String(40))
    stock_3029 = Column(Numeric(12, 3))


class BreakpointChangesSummaryView(ViewBase):
    """
    ORM mapping for v_breakpoint_changes_summary view.

    Provides aggregated monthly statistics.
    Use this view for dashboards and analytics.
    """
    __tablename__ = 'v_breakpoint_changes_summary'
    __table_args__ = {'info': {'is_view': True}}

    row_id = Column(Integer, primary_key=True)
    month = Column(DateTime)
    change_domain = Column(String(20))
    change_nature = Column(String(20))
    source = Column(String(20))
    breakpoint_count = Column(Integer)
    parts_affected_count = Column(Integer)
    models_affected_count = Column(Integer)


# ============================================================================
# VIEW DEFINITIONS DICT (for batch operations)
# ============================================================================

VIEW_DEFINITIONS = {
    'v_active_parts_full': VIEW_ACTIVE_PARTS_FULL_SQL,
    'v_part_history': VIEW_PART_HISTORY_SQL,
    'v_breakpoint_summary': VIEW_BREAKPOINT_SUMMARY_SQL,
    'v_part_change_summary': VIEW_PART_CHANGE_SUMMARY_SQL,
    'v_breakpoint_details': VIEW_BREAKPOINT_DETAILS_SQL,
    'v_parts_by_breakpoint': VIEW_PARTS_BY_BREAKPOINT_SQL,
    'v_breakpoint_changes_summary': VIEW_BREAKPOINT_CHANGES_SUMMARY_SQL,
    'v_production_plan_display': VIEW_PRODUCTION_PLAN_DISPLAY_SQL,
    'v_breakpoint_checklist_display': VIEW_BREAKPOINT_CHECKLIST_DISPLAY_SQL,
    'v_breakpoint_monitoring': VIEW_BREAKPOINT_MONITORING_SQL,
    'v_bp_notification_display': VIEW_BP_NOTIFICATION_DISPLAY_SQL,
}

# Views that require materialization (for future use)
MATERIALIZED_VIEWS = {
    # 'v_active_parts_mat': VIEW_ACTIVE_PARTS_FULL_SQL,
}


# ============================================================================
# PUBLIC FUNCTIONS WITH ERROR HANDLING
# ============================================================================

def create_views(engine, drop_existing: bool = False) -> None:
    """
    Create all database views.

    Args:
        engine: SQLAlchemy engine
        drop_existing: If True, drop existing views before creating

    Raises:
        SQLAlchemyError: On database errors
        ValueError: If engine is None
        Exception: On unexpected errors
    """
    # Validate engine
    if engine is None:
        logger.error("Cannot create views: engine is None")
        raise ValueError("Database engine cannot be None")

    logger.info("Starting database views creation (drop_existing=%s)", drop_existing)

    try:
        # engine.begin() auto-commits on success, auto-rollbacks on error.
        # Do NOT call connection.commit() — Connection has no commit() in SA 2.x,
        # and in 1.4 legacy mode it's safer to rely on begin()'s transactional context.
        with engine.begin() as connection:
            # Drop existing views if requested
            if drop_existing:
                for view_name in reversed(list(VIEW_DEFINITIONS.keys())):
                    try:
                        connection.execute(text(f"DROP VIEW IF EXISTS {view_name} CASCADE;"))
                        logger.info("Dropped existing view: %s", view_name)
                    except SQLAlchemyError as e:
                        logger.warning(
                            "SQLAlchemy error dropping view %s: %s",
                            view_name, str(e)
                        )
                    except (ValueError, TypeError, AttributeError) as e:
                        logger.warning(
                            "Data error dropping view %s: %s",
                            view_name, str(e)
                        )
                    except Exception as unexpected_error:
                        logger.warning(
                            "Unexpected error dropping view %s: %s",
                            view_name, unexpected_error
                        )

            # Create views
            for view_name, view_sql in VIEW_DEFINITIONS.items():
                try:
                    connection.execute(text(view_sql))
                    logger.info("Created view: %s", view_name)
                except SQLAlchemyError as e:
                    logger.error(
                        "SQLAlchemy error creating view %s: %s",
                        view_name, str(e)
                    )
                    raise
                except (ValueError, TypeError, AttributeError) as e:
                    logger.error(
                        "Data error creating view %s: %s",
                        view_name, str(e)
                    )
                    raise RuntimeError(f"Invalid view definition for {view_name}: {e}") from e
                except Exception as unexpected_error:
                    logger.error(
                        "Unexpected error creating view %s: %s",
                        view_name, unexpected_error,
                        exc_info=True
                    )
                    raise RuntimeError(
                        f"Unexpected error creating view {view_name}: {unexpected_error}"
                    ) from unexpected_error

        # No connection.commit() — engine.begin() commits automatically.
        logger.info("All %d database views created successfully", len(VIEW_DEFINITIONS))

    except SQLAlchemyError as e:
        logger.error("SQLAlchemy error creating views: %s", str(e))
        raise
    except (ValueError, TypeError, AttributeError) as e:
        logger.error("Data error creating views: %s", str(e))
        raise RuntimeError(f"Invalid configuration for views: {e}") from e
    except Exception as unexpected_error:
        logger.error(
            "Unexpected error creating views: %s",
            unexpected_error,
            exc_info=True
        )
        raise RuntimeError(f"Unexpected error creating views: {unexpected_error}") from unexpected_error


def drop_views(engine) -> None:
    """
    Drop all database views.

    Args:
        engine: SQLAlchemy engine

    Raises:
        SQLAlchemyError: On database errors
        ValueError: If engine is None
        Exception: On unexpected errors
    """
    # Validate engine
    if engine is None:
        logger.error("Cannot drop views: engine is None")
        raise ValueError("Database engine cannot be None")

    logger.info("Starting database views drop")

    try:
        # engine.begin() auto-commits on success, auto-rollbacks on error.
        with engine.begin() as connection:
            dropped_count = 0
            for view_name in reversed(list(VIEW_DEFINITIONS.keys())):
                try:
                    connection.execute(text(f"DROP VIEW IF EXISTS {view_name} CASCADE;"))
                    logger.info("Dropped view: %s", view_name)
                    dropped_count += 1
                except SQLAlchemyError as e:
                    logger.warning(
                        "SQLAlchemy error dropping view %s: %s",
                        view_name, str(e)
                    )
                except (ValueError, TypeError, AttributeError) as e:
                    logger.warning(
                        "Data error dropping view %s: %s",
                        view_name, str(e)
                    )
                except Exception as unexpected_error:
                    logger.warning(
                        "Unexpected error dropping view %s: %s",
                        view_name, unexpected_error
                    )

        # No connection.commit() — engine.begin() commits automatically.
        logger.info("Dropped %d views successfully", dropped_count)

    except SQLAlchemyError as e:
        logger.error("SQLAlchemy error dropping views: %s", str(e))
        raise
    except (ValueError, TypeError, AttributeError) as e:
        logger.error("Data error dropping views: %s", str(e))
        raise RuntimeError(f"Invalid configuration for views: {e}") from e
    except Exception as unexpected_error:
        logger.error(
            "Unexpected error dropping views: %s",
            unexpected_error,
            exc_info=True
        )
        raise RuntimeError(f"Unexpected error dropping views: {unexpected_error}") from unexpected_error


def view_exists(engine, view_name: str) -> bool:
    """
    Check if a view exists in the database.

    Args:
        engine: SQLAlchemy engine
        view_name: Name of the view to check

    Returns:
        bool: True if view exists, False otherwise

    Raises:
        ValueError: If engine is None or view_name is empty
    """
    # Validate parameters
    if engine is None:
        logger.error("Cannot check view existence: engine is None")
        raise ValueError("Database engine cannot be None")

    if not view_name or not view_name.strip():
        logger.error("Cannot check view existence: view_name is empty")
        raise ValueError("view_name cannot be empty")

    try:
        with engine.connect() as connection:
            result = connection.execute(
                text("""
                    SELECT EXISTS (
                        SELECT 1
                        FROM information_schema.views
                        WHERE table_name = :view_name
                    )
                """),
                {'view_name': view_name.strip()}
            ).scalar()

            exists = bool(result)
            logger.debug("View %s exists: %s", view_name, exists)
            return exists

    except SQLAlchemyError as e:
        logger.error(
            "SQLAlchemy error checking view %s: %s",
            view_name, str(e)
        )
        return False
    except (ValueError, TypeError, AttributeError) as e:
        logger.error(
            "Data error checking view %s: %s",
            view_name, str(e)
        )
        return False
    except Exception as unexpected_error:
        logger.error(
            "Unexpected error checking view %s: %s",
            view_name, unexpected_error,
            exc_info=True
        )
        return False


def get_view_definition(engine, view_name: str) -> Optional[str]:
    """
    Get the definition of a view.

    Args:
        engine: SQLAlchemy engine
        view_name: Name of the view

    Returns:
        str: View definition or None if view doesn't exist

    Raises:
        ValueError: If engine is None or view_name is empty
    """
    # Validate parameters
    if engine is None:
        logger.error("Cannot get view definition: engine is None")
        raise ValueError("Database engine cannot be None")

    if not view_name or not view_name.strip():
        logger.error("Cannot get view definition: view_name is empty")
        raise ValueError("view_name cannot be empty")

    try:
        with engine.connect() as connection:
            # First check if view exists
            if not view_exists(engine, view_name):
                logger.debug("View %s does not exist", view_name)
                return None

            result = connection.execute(
                text("""
                    SELECT pg_get_viewdef(:view_name::regclass, true)
                """),
                {'view_name': view_name.strip()}
            ).scalar()

            if result:
                logger.debug("Retrieved definition for view %s (%d chars)",
                           view_name, len(str(result)))
            else:
                logger.debug("View %s exists but definition is empty", view_name)

            return result

    except SQLAlchemyError as e:
        logger.error(
            "SQLAlchemy error getting view definition for %s: %s",
            view_name, str(e)
        )
        return None
    except (ValueError, TypeError, AttributeError) as e:
        logger.error(
            "Data error getting view definition for %s: %s",
            view_name, str(e)
        )
        return None
    except Exception as unexpected_error:
        logger.error(
            "Unexpected error getting view definition for %s: %s",
            view_name, unexpected_error,
            exc_info=True
        )
        return None


# ============================================================================
# PUBLIC INTERFACE
# ============================================================================

__all__ = [
    # ORM classes
    'ActivePartsFullView',
    'PartHistoryView',
    'BreakpointSummaryView',
    'PartChangeSummaryView',
    'BreakpointDetailsView',
    'PartsByBreakpointView',
    'BreakpointChangesSummaryView',
    'ProductionPlanDisplayView',
    'BreakpointChecklistDisplayView',
    'BreakpointMonitoringView',
    'BreakpointNotificationDisplayView',

    # Functions
    'create_views',
    'drop_views',
    'view_exists',
    'get_view_definition',

    # Constants
    'VIEW_DEFINITIONS',
    'MATERIALIZED_VIEWS',
]
