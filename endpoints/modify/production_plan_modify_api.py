# pylint: disable=too-many-lines
# pylint: disable=wrong-import-position
"""
Production Plan Modify API for Material Flow Table Database.

Provides versioned manual correction of production plans without Airflow.
Every modification or rollback creates a new current version in the same
plan_group_id. Historical plan rows and their daily rows remain unchanged.

Endpoints (prefix /api/production-plan/modify):
    GET   /plans/<plan_id>                         Return one plan version
    PATCH /plans/<plan_id>                         Modify the current version
    GET   /plans/<plan_id>/versions                Return the version history
    POST  /plans/<plan_id>/versions/<n>/rollback   Restore a version as new
    POST  /auth/token                              Generate a development JWT
    GET   /health                                  Service and database health
    GET   /                                        API documentation

A PATCH request accepts change_reason, optional expected_version and a non-empty
changes object. Supported changes are batch, batch_date, workshop_code,
flow_direction, line_group, model_code, configuration, engine_code, transmission,
quantity, comments and days. If days is supplied, it replaces the complete daily
breakdown of the new version; otherwise daily rows are copied from the source.
An empty days list is valid and removes all daily rows from the new version.

Version: 1.0.0
Compatibility: Python 3.14.4+, Flask 6.0.2+, SQLAlchemy 1.4.54+
Maintainer: PLD Engineering Center
Created: 2026-12-19
Last Modified: 2026-12-19
License: MIT
Status: Development
"""
from datetime import date, datetime
import os
from pathlib import Path
import sys
from typing import Any, Dict, List, Optional, Tuple, cast

from dotenv import load_dotenv
from flask import Blueprint, jsonify, request
from marshmallow import Schema, ValidationError, fields, validate, validates_schema
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

try:
    PROJECT_ROOT = Path(__file__).resolve().parents[1]
except NameError:
    PROJECT_ROOT = Path('/app')

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(dotenv_path=PROJECT_ROOT / '.env')

from config import get_logger
from config.columns_config import PRODUCTION_PLAN_WORKSHOPS
from dags.common.connector import check_connection
from database.database import (
    ConfigurationData,
    EngineData,
    ModelData,
    ProductionPlanData,
    ProductionPlanDayData,
    TransmissionData,
    WorkshopData,
)
from endpoints.auth import (
    ROLES,
    generate_token,
    jwt_required,
    role_required,
)
from endpoints.modify.base_modify_api import (
    FLASK_ENV,
    MOSCOW_TZ,
    BaseModifyService,
    create_modify_app,
    get_db_session,
    get_engine,
    limiter,
    rate_limit,
)

logger = get_logger(__name__)

API_NAME = 'Production Plan Modify API'
API_VERSION = '1.0.0'
FLASK_HOST = os.getenv('FLASK_HOST', '0.0.0.0')
FLASK_PORT = int(os.getenv('PRODUCTION_PLAN_MODIFY_API_PORT', '5009'))
FLASK_DEBUG = os.getenv('FLASK_DEBUG', 'false').lower() == 'true'

production_plan_modify_bp = Blueprint(
    'production_plan_modify',
    __name__,
    url_prefix='/api/production-plan/modify',
)

DIRECT_FIELDS = {
    'batch',
    'batch_date',
    'workshop_id',
    'flow_direction',
    'line_group',
    'model_id',
    'configuration_id',
    'engine_id',
    'transmission_id',
    'quantity',
    'comments',
}
ALLOWED_CHANGES = {
    'batch',
    'batch_date',
    'workshop_code',
    'flow_direction',
    'line_group',
    'model_code',
    'configuration',
    'engine_code',
    'transmission',
    'quantity',
    'comments',
    'days',
}
WORKSHOP_CODES = {
    code for code, _name in PRODUCTION_PLAN_WORKSHOPS.values()
}


class PlanNotFoundError(ValueError):
    """Raised when the requested plan or version does not exist."""


class PlanConflictError(ValueError):
    """Raised when version state prevents the requested operation."""


class PlanChangeSchema(Schema):
    """Validate a production-plan modification request."""

    changes = fields.Dict(
        keys=fields.Str(),
        values=fields.Raw(allow_none=True),
        required=True,
        validate=validate.Length(min=1),
    )
    change_reason = fields.Str(required=True)
    expected_version = fields.Int(required=False, allow_none=True)

    @validates_schema
    def validate_payload(self, data: Dict[str, Any], **_kwargs) -> None:
        """Validate field names, value types and the complete days list."""
        errors: Dict[str, List[str]] = {}
        reason = data.get('change_reason', '')
        if not isinstance(reason, str) or not 5 <= len(reason.strip()) <= 500:
            errors['change_reason'] = [
                'Must contain from 5 to 500 non-whitespace characters.'
            ]

        expected = data.get('expected_version')
        if expected is not None and (
            isinstance(expected, bool) or expected < 1
        ):
            errors['expected_version'] = ['Must be a positive integer.']

        changes = data.get('changes', {})
        unknown = set(changes) - ALLOWED_CHANGES
        if unknown:
            errors['changes'] = [
                f"Unknown fields: {', '.join(sorted(unknown))}. "
                f"Allowed fields: {', '.join(sorted(ALLOWED_CHANGES))}."
            ]
        if errors:
            raise ValidationError(errors)

        field_errors = _validate_changes(changes)
        if field_errors:
            raise ValidationError({'changes': field_errors})


class RollbackSchema(Schema):
    """Validate a production-plan rollback request."""

    reason = fields.Str(required=True)
    expected_version = fields.Int(required=False, allow_none=True)

    @validates_schema
    def validate_payload(self, data: Dict[str, Any], **_kwargs) -> None:
        """Validate reason length and optimistic-locking version."""
        errors: Dict[str, List[str]] = {}
        reason = data.get('reason', '')
        if not isinstance(reason, str) or not 5 <= len(reason.strip()) <= 500:
            errors['reason'] = [
                'Must contain from 5 to 500 non-whitespace characters.'
            ]
        expected = data.get('expected_version')
        if expected is not None and (
            isinstance(expected, bool) or expected < 1
        ):
            errors['expected_version'] = ['Must be a positive integer.']
        if errors:
            raise ValidationError(errors)


def _is_nonnegative_integer(value: Any) -> bool:
    """Return True only for integers >= 0, excluding booleans."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _parse_date(value: Any, field_name: str) -> date:
    """Parse an ISO date or return an existing date without a time part."""
    if isinstance(value, datetime):
        raise ValidationError({field_name: ['Datetime is not allowed; use YYYY-MM-DD.']})
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip())
        except ValueError as exc:
            raise ValidationError({
                field_name: ['Must be a valid date in YYYY-MM-DD format.']
            }) from exc
    raise ValidationError({field_name: ['Must be a date in YYYY-MM-DD format.']})


def _validation_field_messages(exc: ValidationError, field_name: str) -> List[str]:
    """Extract one field's messages from a dictionary-shaped error payload."""
    messages = exc.messages
    if isinstance(messages, dict):
        value = messages.get(field_name, ['Invalid value.'])
        return value if isinstance(value, list) else [str(value)]
    return ['Invalid value.']


def _validate_changes(changes: Dict[str, Any]) -> Dict[str, List[str]]:  # pylint: disable=too-many-branches
    """Validate values inside the free-form changes dictionary."""
    errors: Dict[str, List[str]] = {}
    for field_name in ('batch', 'workshop_code', 'model_code',
                       'configuration', 'engine_code', 'transmission'):
        if field_name not in changes:
            continue
        value = changes[field_name]
        if not isinstance(value, str) or not value.strip():
            errors[field_name] = ['Must be a non-empty string.']
        elif field_name == 'batch' and len(value.strip()) > 20:
            errors[field_name] = ['Must contain at most 20 characters.']

    if 'batch_date' in changes:
        try:
            _parse_date(changes['batch_date'], 'batch_date')
        except ValidationError as exc:
            errors['batch_date'] = _validation_field_messages(exc, 'batch_date')

    if 'flow_direction' in changes and changes['flow_direction'] not in {'in', 'out'}:
        errors['flow_direction'] = ["Must be 'in' or 'out'."]
    if 'line_group' in changes and changes['line_group'] not in {'A', 'B'}:
        errors['line_group'] = ["Must be 'A' or 'B'."]
    if 'workshop_code' in changes and changes.get('workshop_code') not in WORKSHOP_CODES:
        errors['workshop_code'] = [
            f"Must be one of: {', '.join(sorted(WORKSHOP_CODES))}."
        ]
    if 'quantity' in changes and not _is_nonnegative_integer(changes['quantity']):
        errors['quantity'] = ['Must be an integer greater than or equal to 0.']
    if 'comments' in changes and changes['comments'] is not None:
        if not isinstance(changes['comments'], str):
            errors['comments'] = ['Must be a string or null.']

    if 'days' in changes:
        days = changes['days']
        if not isinstance(days, list):
            errors['days'] = ['Must be a list; an empty list removes all days.']
        else:
            seen_dates = set()
            for index, item in enumerate(days):
                prefix = f'days[{index}]'
                if not isinstance(item, dict) or set(item) != {
                    'plan_date', 'planned_quantity'
                }:
                    errors[prefix] = [
                        'Must contain exactly plan_date and planned_quantity.'
                    ]
                    continue
                try:
                    plan_date = _parse_date(item['plan_date'], prefix)
                    if plan_date in seen_dates:
                        errors[prefix] = ['Duplicate plan_date in days.']
                    seen_dates.add(plan_date)
                except ValidationError as exc:
                    errors[prefix] = _validation_field_messages(exc, prefix)
                if not _is_nonnegative_integer(item['planned_quantity']):
                    errors[f'{prefix}.planned_quantity'] = [
                        'Must be an integer greater than or equal to 0.'
                    ]
    return errors


def _validation_response(exc: ValidationError) -> Tuple[Dict[str, Any], int]:
    """Build a consistent Marshmallow validation response."""
    return {
        'success': False,
        'error': 'Validation error',
        'details': exc.messages,
    }, 400


class ProductionPlanModifyService(BaseModifyService):
    """Read plans and create immutable successor versions."""

    def __init__(self, session: Any) -> None:
        """Accept a SQLAlchemy session or a compatible test double."""
        super().__init__(cast(Session, session))

    def _first(self, statement):
        """Return one entity, de-duplicating joined eager collections."""
        return self.session.execute(statement).unique().scalars().first()

    def _all(self, statement) -> List[Any]:
        """Return all entities, de-duplicating joined eager collections."""
        return list(self.session.execute(statement).unique().scalars().all())

    def get_plan(self, plan_id: str, for_update: bool = False) -> Any:
        """Return any plan version by ID, optionally locking only its base row."""
        statement = select(ProductionPlanData).where(
            ProductionPlanData.plan_id == plan_id
        )
        if for_update:
            statement = statement.with_for_update(of=ProductionPlanData)
        plan = self._first(statement)
        if plan is None:
            raise PlanNotFoundError(f'Production plan {plan_id} not found.')
        return plan

    def get_versions(self, plan_id: str) -> Tuple[Any, List[Any]]:
        """Return the source plan and all versions in its group, newest first."""
        source = self.get_plan(plan_id)
        statement = select(ProductionPlanData).where(
            ProductionPlanData.plan_group_id == source.plan_group_id
        ).order_by(ProductionPlanData.version_number.desc())
        return source, self._all(statement)

    @staticmethod
    def _days_dict(plan: Any) -> Dict[date, int]:
        """Return a plan's daily values keyed by date."""
        return {day.plan_date: day.planned_quantity for day in plan.days}

    @classmethod
    def _source_values(cls, plan: Any) -> Dict[str, Any]:
        """Copy only mutable business fields, excluding IDs and audit fields."""
        values = {field: getattr(plan, field) for field in DIRECT_FIELDS}
        values['days'] = cls._days_dict(plan)
        return values

    def _reference(self, model: Any, column: Any, value: Any,
                   label: str, require_active: bool = False) -> Any:
        """Resolve one required master-data row by its business key."""
        item = self._first(select(model).where(column == value))
        if item is None:
            raise ValueError(f'{label} {value!r} not found.')
        if require_active and not item.is_active:
            raise ValueError(f'{label} {value!r} is inactive.')
        return item

    def _resolve_changes(self, changes: Dict[str, Any]) -> Dict[str, Any]:  # pylint: disable=too-many-branches
        """Normalize values and resolve public reference keys to database IDs."""
        resolved: Dict[str, Any] = {}
        for field_name in ('batch', 'comments'):
            if field_name in changes:
                value = changes[field_name]
                resolved[field_name] = value.strip() if isinstance(value, str) else value

        if 'batch' in resolved:
            resolved['batch'] = resolved['batch'].upper()
        if 'batch_date' in changes:
            resolved['batch_date'] = _parse_date(changes['batch_date'], 'batch_date')
        for field_name in ('flow_direction', 'line_group'):
            if field_name in changes:
                resolved[field_name] = changes[field_name]
        if 'quantity' in changes:
            resolved['quantity'] = changes['quantity']
        if 'comments' in resolved:
            resolved['comments'] = resolved['comments'] or None

        if 'workshop_code' in changes:
            workshop = self._reference(
                WorkshopData, WorkshopData.workshop_code,
                changes['workshop_code'], 'Workshop'
            )
            resolved['workshop_id'] = workshop.workshop_id
        if 'model_code' in changes:
            model = self._reference(
                ModelData, ModelData.model_code,
                changes['model_code'].strip().upper(), 'Model'
            )
            resolved['model_id'] = model.model_id
        if 'configuration' in changes:
            configuration = self._reference(
                ConfigurationData, ConfigurationData.configuration,
                changes['configuration'].strip().lower(), 'Configuration'
            )
            resolved['configuration_id'] = configuration.configuration_id
        if 'engine_code' in changes:
            engine = self._reference(
                EngineData, EngineData.engine_code,
                changes['engine_code'].strip().upper(), 'Engine', require_active=True
            )
            resolved['engine_id'] = engine.engine_id
        if 'transmission' in changes:
            transmission = self._reference(
                TransmissionData, TransmissionData.transmission,
                changes['transmission'].strip().casefold(), 'Transmission',
                require_active=True
            )
            resolved['transmission_id'] = transmission.transmission_id

        if 'days' in changes:
            resolved['days'] = {
                _parse_date(item['plan_date'], 'days'): item['planned_quantity']
                for item in changes['days']
            }
        return resolved

    @staticmethod
    def _actual_changes(current: Any, resolved: Dict[str, Any]) -> Dict[str, Any]:
        """Drop values identical to the current version, including daily rows."""
        actual = {}
        for field_name, value in resolved.items():
            if field_name == 'days':
                if value != ProductionPlanModifyService._days_dict(current):
                    actual[field_name] = value
            elif value != getattr(current, field_name):
                actual[field_name] = value
        return actual

    def _create_version(self, current: Any, values: Dict[str, Any],
                        days: Dict[date, int], reason: str) -> Any:
        """Supersede current and insert one successor with independent days."""
        current.is_current = False
        current.superseded_reason = reason
        self.apply_audit_fields(current, is_update=True)
        self.session.flush()

        new_plan = ProductionPlanData()
        for field_name in DIRECT_FIELDS:
            setattr(new_plan, field_name, values[field_name])
        new_plan.plan_group_id = current.plan_group_id
        new_plan.version_number = current.version_number + 1
        new_plan.is_current = True
        new_plan.superseded_by_plan_id = None
        new_plan.superseded_reason = None
        self.apply_audit_fields(new_plan)
        self.session.add(new_plan)
        self.session.flush()

        current.superseded_by_plan_id = new_plan.plan_id
        self.session.flush()
        new_days = []
        for plan_date, planned_quantity in sorted(days.items()):
            day = ProductionPlanDayData()
            day.plan_id = new_plan.plan_id
            day.plan_date = plan_date
            day.planned_quantity = planned_quantity
            self.apply_audit_fields(day)
            self.session.add(day)
            new_days.append(day)
        self.session.flush()
        new_plan.days = new_days
        return new_plan

    @staticmethod
    def _check_expected_version(current: Any, expected: Optional[int]) -> None:
        """Reject writes based on stale client data."""
        if expected is not None and current.version_number != expected:
            raise PlanConflictError(
                f'Version conflict: current version is {current.version_number}, '
                f'but expected_version is {expected}.'
            )

    def modify(self, plan_id: str, data: Dict[str, Any]) -> Dict[str, Any]:
        """Create a successor version if at least one value actually changes."""
        current = self.get_plan(plan_id, for_update=True)
        if not current.is_current:
            raise PlanConflictError(
                'Only the current version can be modified. '
                'Use its current plan_id or roll back an older version.'
            )
        self._check_expected_version(current, data.get('expected_version'))
        resolved = self._resolve_changes(data['changes'])
        actual = self._actual_changes(current, resolved)
        if not actual:
            return {
                'is_new_version': False,
                'previous_plan_id': current.plan_id,
                'plan': current,
                'changes_applied': {},
            }

        values = self._source_values(current)
        days = actual.get('days', values['days'])
        values.update({key: value for key, value in actual.items() if key != 'days'})
        new_plan = self._create_version(
            current, values, days, data['change_reason'].strip()
        )
        return {
            'is_new_version': True,
            'previous_plan_id': current.plan_id,
            'plan': new_plan,
            'changes_applied': actual,
        }

    def rollback(self, plan_id: str, version: int,
                 data: Dict[str, Any]) -> Dict[str, Any]:
        """Copy a historical version into a new current version."""
        current = self.get_plan(plan_id, for_update=True)
        if not current.is_current:
            raise PlanConflictError(
                'Rollback must start from the current plan version.'
            )
        self._check_expected_version(current, data.get('expected_version'))
        target = self._first(select(ProductionPlanData).where(
            ProductionPlanData.plan_group_id == current.plan_group_id,
            ProductionPlanData.version_number == version,
        ))
        if target is None:
            raise PlanNotFoundError(
                f'Version {version} not found in plan group {current.plan_group_id}.'
            )
        if target.plan_id == current.plan_id:
            return {
                'is_new_version': False,
                'previous_plan_id': current.plan_id,
                'plan': current,
                'target_version': version,
            }

        values = self._source_values(target)
        days = values.pop('days')
        new_plan = self._create_version(
            current, values, days, data['reason'].strip()
        )
        return {
            'is_new_version': True,
            'previous_plan_id': current.plan_id,
            'plan': new_plan,
            'target_version': version,
        }

    @staticmethod
    def serialize_changes(changes: Dict[str, Any]) -> Dict[str, Any]:
        """Convert dates and day mappings in a change summary to JSON values."""
        def convert(value: Any) -> Any:
            if isinstance(value, date):
                return value.isoformat()
            if isinstance(value, dict):
                return {
                    key.isoformat() if isinstance(key, date) else str(key):
                    convert(item)
                    for key, item in value.items()
                }
            if isinstance(value, (list, tuple)):
                return [convert(item) for item in value]
            return value

        return convert(changes)

    @staticmethod
    def serialize(plan: Any, include_days: bool = True) -> Dict[str, Any]:
        """Convert an ORM plan and its readable references to JSON-safe data."""
        result = {
            'plan_id': plan.plan_id,
            'plan_group_id': plan.plan_group_id,
            'version_number': plan.version_number,
            'is_current': plan.is_current,
            'batch': plan.batch,
            'batch_date': plan.batch_date.isoformat(),
            'workshop_id': plan.workshop_id,
            'workshop_code': plan.workshop.workshop_code if plan.workshop else None,
            'workshop_name': plan.workshop.workshop_name if plan.workshop else None,
            'flow_direction': plan.flow_direction,
            'line_group': plan.line_group,
            'model_id': plan.model_id,
            'model_code': plan.model.model_code if plan.model else None,
            'configuration_id': plan.configuration_id,
            'configuration': (
                plan.configuration.configuration if plan.configuration else None
            ),
            'engine_id': plan.engine_id,
            'engine_code': plan.engine.engine_code if plan.engine else None,
            'transmission_id': plan.transmission_id,
            'transmission': plan.transmission.transmission if plan.transmission else None,
            'quantity': plan.quantity,
            'comments': plan.comments,
            'superseded_by_plan_id': plan.superseded_by_plan_id,
            'superseded_reason': plan.superseded_reason,
            'created_by_user_id': plan.created_by_user_id,
            'updated_by_user_id': plan.updated_by_user_id,
            'created_at': plan.created_at.isoformat() if plan.created_at else None,
            'updated_at': plan.updated_at.isoformat() if plan.updated_at else None,
            'total_planned_quantity': sum(
                day.planned_quantity for day in plan.days
            ),
        }
        if include_days:
            result['days'] = [
                {
                    'plan_day_id': day.plan_day_id,
                    'plan_date': day.plan_date.isoformat(),
                    'planned_quantity': day.planned_quantity,
                }
                for day in sorted(plan.days, key=lambda item: item.plan_date)
            ]
        return result


def _request_data(schema: Schema) -> Dict[str, Any]:
    """Load a JSON object and reject missing or non-object request bodies."""
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        raise ValidationError({'body': ['A JSON object is required.']})
    return cast(Dict[str, Any], schema.load(payload))


def _write_error(exc: Exception) -> Tuple[Dict[str, Any], int]:
    """Map domain and database errors without exposing SQL internals."""
    if isinstance(exc, PlanNotFoundError):
        return {'success': False, 'error': str(exc)}, 404
    if isinstance(exc, PlanConflictError):
        return {'success': False, 'error': str(exc)}, 409
    if isinstance(exc, ValueError):
        return {'success': False, 'error': str(exc)}, 400
    logger.error('Production plan write failed', exc_info=True)
    return {
        'success': False,
        'error': 'Database operation failed. All changes were rolled back.',
    }, 500


def _read_error(exc: Exception) -> Tuple[Dict[str, Any], int]:
    """Map read-side errors to stable HTTP responses."""
    if isinstance(exc, PlanNotFoundError):
        return {'success': False, 'error': str(exc)}, 404
    logger.error('Production plan read failed', exc_info=True)
    return {'success': False, 'error': 'Failed to read production plan.'}, 500


@production_plan_modify_bp.route('/plans/<string:plan_id>', methods=['GET'])
@rate_limit()
@jwt_required
def get_production_plan(plan_id: str):
    """Return one plan version with its daily breakdown."""
    session = get_db_session()
    try:
        service = ProductionPlanModifyService(session)
        plan = service.get_plan(plan_id)
        return jsonify({
            'success': True,
            'plan': service.serialize(plan),
        }), 200
    except (PlanNotFoundError, SQLAlchemyError) as exc:
        session.rollback()
        payload, status = _read_error(exc)
        return jsonify(payload), status
    finally:
        session.close()


@production_plan_modify_bp.route('/plans/<string:plan_id>', methods=['PATCH'])
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
def modify_production_plan(plan_id: str):
    """Modify the current plan by creating its next immutable version."""
    try:
        data = _request_data(PlanChangeSchema())
    except ValidationError as exc:
        payload, status = _validation_response(exc)
        return jsonify(payload), status

    session = get_db_session()
    try:
        service = ProductionPlanModifyService(session)
        result = service.modify(plan_id, data)
        session.commit()
        plan = result['plan']
        return jsonify({
            'success': True,
            'message': (
                'Production plan modified successfully.'
                if result['is_new_version']
                else 'No changes detected; the current version is unchanged.'
            ),
            'is_new_version': result['is_new_version'],
            'previous_plan_id': result['previous_plan_id'],
            'new_plan_id': plan.plan_id,
            'old_version': (
                plan.version_number - 1 if result['is_new_version']
                else plan.version_number
            ),
            'new_version': plan.version_number,
            'changes_applied': service.serialize_changes(
                result['changes_applied']
            ),
            'plan': service.serialize(plan),
        }), 201 if result['is_new_version'] else 200
    except (PlanNotFoundError, PlanConflictError, ValueError,
            SQLAlchemyError) as exc:
        session.rollback()
        payload, status = _write_error(exc)
        return jsonify(payload), status
    finally:
        session.close()


@production_plan_modify_bp.route(
    '/plans/<string:plan_id>/versions', methods=['GET']
)
@rate_limit()
@jwt_required
def get_production_plan_versions(plan_id: str):
    """Return all versions belonging to the same plan group."""
    session = get_db_session()
    try:
        service = ProductionPlanModifyService(session)
        source, versions = service.get_versions(plan_id)
        return jsonify({
            'success': True,
            'plan_group_id': source.plan_group_id,
            'total_versions': len(versions),
            'versions': [
                service.serialize(plan, include_days=False) for plan in versions
            ],
        }), 200
    except (PlanNotFoundError, SQLAlchemyError) as exc:
        session.rollback()
        payload, status = _read_error(exc)
        return jsonify(payload), status
    finally:
        session.close()


@production_plan_modify_bp.route(
    '/plans/<string:plan_id>/versions/<int:version>/rollback', methods=['POST']
)
@rate_limit()
@jwt_required
@role_required([ROLES['ADMIN'], ROLES['EDITOR']])
def rollback_production_plan(plan_id: str, version: int):
    """Restore a historical version as a new current version."""
    if version < 1:
        return jsonify({
            'success': False,
            'error': 'Version must be a positive integer.',
        }), 400
    try:
        data = _request_data(RollbackSchema())
    except ValidationError as exc:
        payload, status = _validation_response(exc)
        return jsonify(payload), status

    session = get_db_session()
    try:
        service = ProductionPlanModifyService(session)
        result = service.rollback(plan_id, version, data)
        session.commit()
        plan = result['plan']
        return jsonify({
            'success': True,
            'message': (
                f'Version {version} restored as version {plan.version_number}.'
                if result['is_new_version']
                else f'Version {version} is already current.'
            ),
            'is_new_version': result['is_new_version'],
            'previous_plan_id': result['previous_plan_id'],
            'new_plan_id': plan.plan_id,
            'target_version': version,
            'new_version': plan.version_number,
            'plan': service.serialize(plan),
        }), 201 if result['is_new_version'] else 200
    except (PlanNotFoundError, PlanConflictError, ValueError,
            SQLAlchemyError) as exc:
        session.rollback()
        payload, status = _write_error(exc)
        return jsonify(payload), status
    finally:
        session.close()


@production_plan_modify_bp.route('/auth/token', methods=['POST'])
@rate_limit()
def generate_auth_token():
    """Generate a JWT for development and integration testing."""
    data = request.get_json(silent=True) or {}
    if not isinstance(data, dict):
        return jsonify({
            'success': False,
            'error': 'A JSON object is required.',
        }), 400
    username = data.get('username', 'test_user')
    email = data.get('email', 'test@company.com')
    roles = data.get('roles', ['viewer'])
    token = generate_token(username, email, roles)
    return jsonify({
        'success': True,
        'token': token,
        'expires_in': 8 * 3600,
        'user': {'username': username, 'email': email, 'roles': roles},
    }), 200


@production_plan_modify_bp.route('/health', methods=['GET'])
@limiter.exempt
def health_check():
    """Return service and database health without consuming rate limits."""
    try:
        healthy = check_connection(get_engine())
        return jsonify({
            'status': 'healthy' if healthy else 'degraded',
            'service': API_NAME,
            'version': API_VERSION,
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'environment': FLASK_ENV,
            'database': 'healthy' if healthy else 'unhealthy',
            'dag_used': False,
        }), 200 if healthy else 503
    except Exception:  # pylint: disable=broad-exception-caught
        logger.error('Production plan modify health check failed', exc_info=True)
        return jsonify({
            'status': 'unhealthy',
            'service': API_NAME,
            'version': API_VERSION,
            'timestamp': datetime.now(MOSCOW_TZ).isoformat(),
            'database': 'unhealthy',
            'dag_used': False,
        }), 503


@production_plan_modify_bp.route('/', methods=['GET'])
def api_documentation():
    """Return the public API contract."""
    return jsonify({
        'name': API_NAME,
        'version': API_VERSION,
        'description': 'Versioned manual production-plan modification',
        'endpoints': {
            '/api/production-plan/modify/plans/{plan_id}': {
                'methods': ['GET', 'PATCH'],
                'auth': {
                    'GET': ['viewer', 'editor', 'admin'],
                    'PATCH': ['editor', 'admin'],
                },
            },
            '/api/production-plan/modify/plans/{plan_id}/versions': {
                'methods': ['GET'],
                'auth': ['viewer', 'editor', 'admin'],
            },
            '/api/production-plan/modify/plans/{plan_id}/versions/{version}/rollback': {
                'methods': ['POST'],
                'auth': ['editor', 'admin'],
            },
            '/api/production-plan/modify/health': {
                'methods': ['GET'],
                'auth': 'none',
            },
        },
    }), 200


flask_app = create_modify_app(production_plan_modify_bp, API_NAME)

if __name__ == '__main__':
    logger.info('Starting %s on %s:%d', API_NAME, FLASK_HOST, FLASK_PORT)
    flask_app.run(
        host=FLASK_HOST,
        port=FLASK_PORT,
        debug=FLASK_DEBUG,
        threaded=True,
    )
