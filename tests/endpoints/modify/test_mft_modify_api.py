"""
Unit tests for MFT Manual Modify API business logic (schemas + service).

The Flask layer is covered separately in test_mft_modify_endpoints.py.
No real PostgreSQL is touched: the FakeSession fixture from conftest.py
serves canned ActivePartsFullView rows and tracks write operations.

Version: 1.1.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-09
Last Modified: 2026-12-25
License: MIT
Status: Development
"""
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest
from marshmallow import ValidationError

from database.database import (
    SupplierData, BoxData, PalletData, ModelData, ConfigurationData,
    WorkshopData, LineData, PartData,
    PartToModel, PartToBreakpoint,
)
from database.views import ActivePartsFullView
from endpoints.modify.mft_modify_api import (
    PartChangeSchema,
    RollbackSchema,
    ManualChangeService,
)


# ========================================================================
# FIXTURES
# ========================================================================

@pytest.fixture
def mcs(make_modify_service):
    """ManualChangeService backed by the fake session."""
    return make_modify_service(ManualChangeService)


def _active_view_row(**overrides):
    """
    Row with every attribute that ManualChangeService reads from
    ActivePartsFullView (get_active_version + get_part_attributes).
    """
    defaults = {
        # Part
        "part_id": "PRT_1",
        "part_number": "09120006",
        "version_number": 1,
        "part_name": "BOLT M8",
        "part_weight_kg": Decimal("1.50"),
        "supplier_id": "SUP_1",
        "original_part_id": None,
        "created_at": datetime(2026, 1, 1),
        "part_deactivated_by_breakpoint_id": None,
        # Supplier
        "supplier_name": "NINGBO MINDA",
        "localization": "yes",
        "city": None,
        "street": None,
        "building": None,
        # Box
        "box_id": "BOX_1",
        "box_type": "returnable",
        "box_number": None,
        "box_length_mm": 400,
        "box_width_mm": 300,
        "box_height_mm": 200,
        "box_weight_kg": Decimal("2.0"),
        "box_vol_m3": None,
        "box_area_m2": None,
        "box_stacking": 5,
        "part_per_box": 100,
        # Pallet
        "pallet_id": "PLT_1",
        "pallet_type": "non-returnable",
        "pallet_number": None,
        "pallet_length_mm": 1140,
        "pallet_width_mm": 1480,
        "pallet_height_mm": 620,
        "pallet_weight_kg": Decimal("15.0"),
        "pallet_vol_m3": None,
        "pallet_area_m2": None,
        "pallet_stacking": 3,
        "box_per_pallet": 20,
        # Line / Workshop
        "line_id": "LNE_1",
        "line_code": "HAA102",
        "line_name": "ASSEMBLY 1",
        "workshop_id": "WSP_1",
        "workshop_code": "as",
        "workshop_name": None,
        # Model / Config
        "model_id": "MDL_1",
        "model_code": "jolion",
        "model_name": None,
        "is_active": True,
        "deactivated_at": None,
        "part_per_vehicle": 4,
        "model_deactivated_by_breakpoint_id": None,
        "configuration_id": "CFG_1",
        "configuration": "comfort",
        # Latest breakpoint
        "latest_breakpoint_id": None,
        "latest_breakpoint_number": None,
        "latest_breakpoint_date": None,
        "latest_change_domain": None,
        "latest_change_nature": None,
        "latest_breakpoint_status": None,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


# ========================================================================
# Marshmallow schemas
# ========================================================================

def test_part_change_schema_accepts_valid_payload():
    schema = PartChangeSchema()
    data = schema.load({
        'model_code': 'jolion',
        'changes': {'part_name': 'NEW NAME'},
        'change_reason': 'Reason text',
    })
    assert isinstance(data, dict)
    assert data['model_code'] == 'jolion'
    assert data['changes'] == {'part_name': 'NEW NAME'}
    assert data['change_reason'] == 'Reason text'


def test_part_change_schema_rejects_invalid_model_code():
    schema = PartChangeSchema()
    with pytest.raises(ValidationError):
        schema.load({
            'model_code': 'unknown_model',
            'changes': {'part_name': 'X'},
            'change_reason': 'Reason text',
        })


def test_part_change_schema_rejects_empty_changes():
    schema = PartChangeSchema()
    with pytest.raises(ValidationError):
        schema.load({
            'model_code': 'jolion',
            'changes': {},
            'change_reason': 'Reason text',
        })


def test_part_change_schema_rejects_short_reason():
    schema = PartChangeSchema()
    with pytest.raises(ValidationError):
        schema.load({
            'model_code': 'jolion',
            'changes': {'part_name': 'X'},
            'change_reason': 'abc',  # < 5 chars
        })


def test_part_change_schema_load_does_not_validate_changes_field_names():
    """
    Documents current behavior: `validate_changes` is a plain
    staticmethod, NOT registered via @validates, so unknown field
    names inside `changes` slip past schema.load().
    """
    schema = PartChangeSchema()
    data = schema.load({
        'model_code': 'jolion',
        'changes': {'nonexistent_field': 1},
        'change_reason': 'Reason text',
    })
    assert isinstance(data, dict)
    assert data['changes'] == {'nonexistent_field': 1}


def test_part_change_schema_validate_changes_static_method_rejects_unknown_field():
    """Calling the staticmethod directly rejects unknown fields."""
    with pytest.raises(ValidationError):
        PartChangeSchema.validate_changes({'changes': {'bogus': 1}})


def test_part_change_schema_validate_changes_static_method_rejects_bad_type():
    with pytest.raises(ValidationError):
        PartChangeSchema.validate_changes({'changes': {'part_per_vehicle': 'abc'}})


def test_rollback_schema_accepts_minimal_payload():
    schema = RollbackSchema()
    data = schema.load({'model_code': 'jolion'})
    assert isinstance(data, dict)
    assert data['model_code'] == 'jolion'
    # `reason` is optional and absent -> marshmallow leaves it out
    assert 'reason' not in data


def test_rollback_schema_rejects_invalid_model_code():
    schema = RollbackSchema()
    with pytest.raises(ValidationError):
        schema.load({'model_code': 'nope'})


# ========================================================================
# get_active_version / get_part_attributes
# ========================================================================

def test_get_active_version_found(mcs, fake_session):
    fake_session.set_rows(ActivePartsFullView, [_active_view_row()])

    result = mcs.get_active_version("09120006", "jolion")

    assert result is not None
    assert result['part_id'] == 'PRT_1'
    assert result['version_number'] == 1
    assert result['part_weight_kg'] == 1.5          # Decimal -> float
    assert result['supplier_id'] == 'SUP_1'
    assert result['configuration_id'] == 'CFG_1'
    assert result['part_per_vehicle'] == 4


def test_get_active_version_not_found(mcs, fake_session):
    fake_session.set_rows(ActivePartsFullView, [])
    assert mcs.get_active_version("MISSING", "jolion") is None


def test_get_part_attributes_found(mcs, fake_session):
    fake_session.set_rows(ActivePartsFullView, [_active_view_row()])

    attrs = mcs.get_part_attributes("PRT_1")

    assert attrs['part_number'] == '09120006'
    assert attrs['part_name'] == 'BOLT M8'
    assert attrs['part_weight_kg'] == 1.5
    assert attrs['configuration'] == 'comfort'
    assert attrs['part_per_vehicle'] == 4
    assert attrs['box_id'] == 'BOX_1'
    assert attrs['pallet_id'] == 'PLT_1'
    assert attrs['configuration_id'] == 'CFG_1'


def test_get_part_attributes_not_found(mcs, fake_session):
    fake_session.set_rows(ActivePartsFullView, [])
    assert mcs.get_part_attributes("MISSING") == {}


# ========================================================================
# apply_changes — no-op branch
# ========================================================================

def test_apply_changes_no_actual_changes(mcs, fake_session):
    """
    When no field actually differs, the service returns is_new_version=False
    without touching the session (no add/flush/execute).
    """
    fake_session.set_rows(ActivePartsFullView, [_active_view_row()])

    result = mcs.apply_changes(
        part_number="09120006",
        model_code="jolion",
        changes={'part_name': 'BOLT M8'},  # same as current
        bp=SimpleNamespace(breakpoint_id="BPT_1", breakpoint_number="MAN2600001"),
        changed_by="user@example.com",
    )

    assert result['is_new_version'] is False
    assert result['old_part_id'] == 'PRT_1'
    assert result['new_part_id'] == 'PRT_1'
    assert result['old_version'] == 1
    assert result['new_version'] == 1
    assert result['changes_applied'] == {}
    assert fake_session.added == []
    assert fake_session.executed == []


def test_apply_changes_part_not_found_raises(mcs, fake_session):
    """Missing active version -> ValueError before any writes."""
    fake_session.set_rows(ActivePartsFullView, [])

    with pytest.raises(ValueError, match="not found"):
        mcs.apply_changes(
            part_number="MISSING",
            model_code="jolion",
            changes={'part_name': 'X'},
            bp=SimpleNamespace(breakpoint_id="BPT_1", breakpoint_number="MAN2600001"),
            changed_by="u",
        )


# ========================================================================
# apply_changes — happy path with real change
# ========================================================================

def test_apply_changes_creates_new_version(mcs, fake_session):
    """
    Real change -> PartData + PartToModel + PartToBreakpoint added,
    one UPDATE issued for deactivation, and the result reports v1 -> v2.
    """
    fake_session.set_rows(ActivePartsFullView, [_active_view_row()])
    fake_session.set_rows(ModelData, [SimpleNamespace(model_id="MDL_1")])
    fake_session.set_rows(LineData, [SimpleNamespace(line_id="LNE_1")])
    fake_session.set_rows(ConfigurationData, [SimpleNamespace(configuration_id="CFG_1")])
    fake_session.set_execute_scalar(2)  # MAX(version_number)+1 -> 2

    # Build the "old" PartData via attribute assignment: SQLAlchemy
    # Declarative generates __init__ dynamically, so kwargs form is
    # invisible to static analysers.
    old_part = PartData()
    old_part.part_id = "PRT_1"
    old_part.part_number = "09120006"
    old_part.version_number = 1
    old_part.part_name_ru = "BOLT M8"
    old_part.part_weight_kg = Decimal("1.50")
    old_part.supplier_id = "SUP_1"
    old_part.original_part_id = None
    fake_session.set_get_result(PartData, "PRT_1", old_part)

    result = mcs.apply_changes(
        part_number="09120006",
        model_code="jolion",
        changes={'part_name': 'NEW NAME'},
        bp=SimpleNamespace(breakpoint_id="BPT_1", breakpoint_number="MAN2600001"),
        changed_by="user@example.com",
    )

    assert result['is_new_version'] is True
    assert result['old_version'] == 1
    assert result['new_version'] == 2
    assert result['changes_applied'] == {'part_name': 'NEW NAME'}

    # New objects were registered in the session
    assert any(isinstance(o, PartData) for o in fake_session.added)
    assert any(isinstance(o, PartToModel) for o in fake_session.added)
    assert any(isinstance(o, PartToBreakpoint) for o in fake_session.added)

    new_parts = [o for o in fake_session.added if isinstance(o, PartData)]
    assert len(new_parts) == 1
    assert new_parts[0].part_name_ru == 'NEW NAME'
    assert new_parts[0].version_number == 2
    assert new_parts[0].original_part_id == 'PRT_1'

    # One UPDATE against part_to_model (deactivate) + advisory lock + MAX query
    assert any('UPDATE part_to_model' in str(q) for q, _ in fake_session.executed)


# ========================================================================
# _ensure_supplier
# ========================================================================

def test_ensure_supplier_found(mcs, fake_session):
    fake_session.set_rows(SupplierData, [
        SimpleNamespace(supplier_id="SUP_1", supplier_name_en="NINGBO MINDA"),
    ])
    result = mcs._ensure_supplier("NINGBO MINDA", "yes")
    assert result == "SUP_1"
    assert fake_session.added == []


def test_ensure_supplier_creates_new(mcs, fake_session):
    fake_session.set_rows(SupplierData, [])
    mcs._ensure_supplier("NEW SUPPLIER", "no")

    assert len(fake_session.added) == 1
    added = fake_session.added[0]
    assert isinstance(added, SupplierData)
    assert added.supplier_name_en == "NEW SUPPLIER"
    assert added.localization == "no"
    assert fake_session.flush_calls >= 1


def test_ensure_supplier_empty_name_raises(mcs):
    with pytest.raises(ValueError, match="Supplier name is required"):
        mcs._ensure_supplier("")


# ========================================================================
# _ensure_box
# ========================================================================

def test_ensure_box_found(mcs, fake_session):
    fake_session.set_rows(BoxData, [SimpleNamespace(box_id="BOX_1")])
    result = mcs._ensure_box({
        'box_type': 'returnable',
        'box_length_mm': 400,
        'box_width_mm': 300,
        'box_height_mm': 200,
    })
    assert result == "BOX_1"
    assert fake_session.added == []


def test_ensure_box_creates_new(mcs, fake_session):
    fake_session.set_rows(BoxData, [])
    mcs._ensure_box({
        'box_type': 'non-returnable',
        'box_length_mm': 500,
        'box_width_mm': 400,
        'box_height_mm': 300,
        'box_weight_kg': 2.5,
        'box_stacking': 3,
    })

    assert len(fake_session.added) == 1
    box = fake_session.added[0]
    assert isinstance(box, BoxData)
    assert box.box_type == "non-returnable"
    assert box.box_length_mm == 500
    assert box.box_weight_kg == 2.5


def test_ensure_box_missing_type_returns_none(mcs):
    assert mcs._ensure_box({}) is None
    assert mcs._ensure_box({'box_length_mm': 400}) is None


def test_ensure_box_missing_dimension_returns_none(mcs):
    assert mcs._ensure_box({
        'box_type': 'returnable',
        'box_length_mm': 400,
        'box_width_mm': 300,
        # height intentionally omitted
    }) is None


def test_ensure_box_non_positive_dimension_returns_none(mcs):
    assert mcs._ensure_box({
        'box_type': 'returnable',
        'box_length_mm': 0,
        'box_width_mm': 300,
        'box_height_mm': 200,
    }) is None


# ========================================================================
# _ensure_pallet
# ========================================================================

def test_ensure_pallet_found(mcs, fake_session):
    fake_session.set_rows(PalletData, [SimpleNamespace(pallet_id="PLT_1")])
    result = mcs._ensure_pallet({
        'pallet_type': 'non-returnable',
        'pallet_length_mm': 1140,
        'pallet_width_mm': 1480,
        'pallet_height_mm': 620,
    })
    assert result == "PLT_1"


def test_ensure_pallet_creates_new(mcs, fake_session):
    fake_session.set_rows(PalletData, [])
    mcs._ensure_pallet({
        'pallet_type': 'returnable',
        'pallet_length_mm': 1200,
        'pallet_width_mm': 800,
        'pallet_height_mm': 600,
    })

    assert len(fake_session.added) == 1
    pallet = fake_session.added[0]
    assert isinstance(pallet, PalletData)
    assert pallet.pallet_type == "returnable"


def test_ensure_pallet_missing_type_returns_none(mcs):
    assert mcs._ensure_pallet({}) is None
    assert mcs._ensure_pallet({'pallet_length_mm': 1000}) is None


def test_ensure_pallet_non_positive_dimension_returns_none(mcs):
    assert mcs._ensure_pallet({
        'pallet_type': 'returnable',
        'pallet_length_mm': 0,
        'pallet_width_mm': 800,
        'pallet_height_mm': 600,
    }) is None


# ========================================================================
# _ensure_line
# ========================================================================

def test_ensure_line_found(mcs, fake_session):
    fake_session.set_rows(LineData, [SimpleNamespace(line_id="LNE_1")])
    assert mcs._ensure_line("HAA102", None, None) == "LNE_1"


def test_ensure_line_creates_new_with_existing_workshop(mcs, fake_session):
    fake_session.set_rows(LineData, [])
    fake_session.set_rows(WorkshopData, [SimpleNamespace(workshop_id="WSP_1")])

    mcs._ensure_line("NEW_LINE", "Line Name", "as")

    assert len(fake_session.added) == 1
    line = fake_session.added[0]
    assert isinstance(line, LineData)
    assert line.line_code == "NEW_LINE"
    assert line.workshop_id == "WSP_1"
    assert line.line_name_en == "Line Name"


def test_ensure_line_creates_workshop_when_missing(mcs, fake_session):
    """Line + Workshop are both added when the workshop is absent."""
    fake_session.set_rows(LineData, [])
    fake_session.set_rows(WorkshopData, [])

    mcs._ensure_line("NEW_LINE", "Line", "as")

    types_added = {type(o).__name__ for o in fake_session.added}
    assert 'WorkshopData' in types_added
    assert 'LineData' in types_added


def test_ensure_line_requires_workshop_for_new(mcs, fake_session):
    fake_session.set_rows(LineData, [])
    with pytest.raises(ValueError, match="workshop_code required"):
        mcs._ensure_line("NEW_LINE", "Line", None)


# ========================================================================
# _get_model_id / _get_configuration_id
# ========================================================================

def test_get_model_id_found(mcs, fake_session):
    fake_session.set_rows(ModelData, [SimpleNamespace(model_id="MDL_1")])
    assert mcs._get_model_id("jolion") == "MDL_1"


def test_get_model_id_not_found_raises(mcs, fake_session):
    fake_session.set_rows(ModelData, [])
    with pytest.raises(ValueError, match="Model"):
        mcs._get_model_id("nonexistent")


def test_get_configuration_id_found(mcs, fake_session):
    fake_session.set_rows(ConfigurationData, [SimpleNamespace(configuration_id="CFG_1")])
    assert mcs._get_configuration_id("comfort") == "CFG_1"


def test_get_configuration_id_creates_no_data_default(mcs, fake_session):
    """Empty name -> looks up 'no data' and creates it when missing."""
    fake_session.set_rows(ConfigurationData, [])
    mcs._get_configuration_id(None)

    assert len(fake_session.added) == 1
    added = fake_session.added[0]
    assert isinstance(added, ConfigurationData)
    assert added.configuration == "no data"
