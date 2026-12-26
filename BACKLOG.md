# Project Backlog

Issues, technical debt and ideas discovered during development that
are not part of the current sprint. Reviewed monthly; items move up
into the active sprint when they become relevant.

Legend:
- 🔴 Critical — security, data loss, blocks production
- 🟡 Important — bugs, tech debt with real operational impact
- 🟢 Nice-to-have — refactoring, polish, ergonomics

---

## 🔴 Critical

- [ ] **Enforce read-only inactive versions in all modify APIs**
  (`endpoints/modify/*_modify_api.py`, 2026-12-21) —
  Audit all versioned modification flows and reject direct changes to records with `is_current=false` using HTTP 409.
  Historical versions may only be read or used as the source for a new active version.
  Add regression tests for every applicable modify API.

- [ ] **ClamAV is unavailable while antivirus scanning is mandatory**
  (`docker-compose.yml`, `config/clamav_service.py`, 2026-12-19) —
  `production-plan-upload-api` reports `clamav_available:false`,
  and the current upload flow skips scanning when ClamAV is unavailable.
  Reconfigure ClamAV or replace the antivirus service;
  uploads must fail closed until a working scanner is available.

- [ ] **Before production: rotate all secrets** — THIS IS A
  DEPLOY-TIME requirement, separate from the dev rotation completed
  on 2026-12-12. Production uses its own `.env`, its own docker
  volumes, its own Postgres; the secrets currently in `.env` are
  dev-only and must NOT be copied to prod.

- [ ] **Before production: rotate all secrets**
  Run through this checklist before ANY non-local deployment:
  - [ ] AIRFLOW_FERNET_KEY
  - [ ] AIRFLOW__API_AUTH__JWT_SECRET
  - [ ] FLASK_SECRET_KEY
  - [ ] ADMIN_API_KEY
  - [ ] CLEANUP_KEY
  - [ ] DB_PASSWORD (and update Postgres: ALTER USER ... WITH PASSWORD)
  - [ ] AIRFLOW_PASSWORD
  - [ ] _AIRFLOW_WWW_USER_PASSWORD
  - [ ] REDIS_PASSWORD
  - [ ] GRAFANA_ADMIN_PASSWORD
  - [ ] FLOWER_PASSWORD
  - [ ] ALLOWED_ORIGINS: replace "*" with explicit domains
  - [ ] Docker compose: bind ports to 127.0.0.1 instead of 0.0.0.0
  - [ ] FLASK_DEBUG=false
  - [ ] FLASK_ENV=production
  - [ ] Verify .env not in git history: `git log --all -- .env`

---

## 🟡 Important

### Bugs & inconsistencies

- [ ] **Normalize breakpoint numbers in modification API lookups**
(`endpoints/modify/bp_modify_api.py`, 2026-12-24) —
`get_breakpoint()` uses an exact case-sensitive match. ETL stores numbers
in lowercase, while users naturally request canonical uppercase numbers
such as BP26000001 and receive HTTP 404. Normalize the route value before
lookup and add upper/lowercase regression tests.

- [ ] **`validate_changes` is a dead staticmethod** (`endpoints/mft_modify_api.py`,
  `endpoints/bp_modify_api.py`, 2026-12-09) — declared as plain `@staticmethod`,
  never registered via `@validates` on the marshmallow schema, so unknown
  field names inside `changes` slip past `schema.load()`. Either wire it
  with `@validates('changes')` (and remove from the direct calls in tests)
  or drop it and rely on schema-level validation. Decide which.

- [ ] **`process_upload` error responses lack `success: False`**
  (`endpoints/base_upload_api.py`, 2026-12-11) — returns `{'error': ...}`
  without the `success` key, unlike display/modify APIs which always
  return `{'success': False, 'error': ...}`. Inconsistent for API clients.
  Fix or document as intentional.

- [ ] **`trigger_airflow_dag` logs the entire base64 file content at INFO**
  (`endpoints/base_upload_api.py:XXX`, 2026-12-11) — `logger.info("Payload: %s", dag_payload)`
  leaks the full uploaded file into log storage (Loki, potentially 5 MB per
  upload). Remove the payload from the log line, keep only `file_info.safe_filename`
  and `file_info.file_size`. Security/privacy impact.

### Security

- [ ] **Audit `except Exception` handlers for missing `exc_info=True`**
  (`endpoints/*`, `dags/tasks/*`, `database/*`, 2026-12-09) — grep found
  ~130 `except Exception as unexpected_error` sites; a subset log with
  `logger.error("...", err)` but no `exc_info=True`, losing the traceback.
  Run an AST-based audit to isolate only `logger.error` / `logger.exception`
  without `exc_info`, then add `exc_info=True` or switch to
  `logger.exception(...)`. Do **not** touch `logger.warning/debug` inside
  per-row recovery loops — those are expected, not errors. Priority: low
  for `debug`, medium for `error` in terminal handlers.

- [ ] **SQL injection risk in `delete_user`** (`endpoints/user_manager_api.py`,
  `delete_user:511-517`, 2026-12-12) —
  `text(f"REVOKE ALL PRIVILEGES FROM {username}")` and
  `text(f"DROP ROLE IF EXISTS {username}")` interpolate the path
  parameter into raw SQL without quoting or validation. psycopg2
  rejects multi-statement queries by default, so exploitability is
  low, but this is an anti-pattern that bypasses parameter binding
  and will trip a security audit. Fix: validate
  `username.isidentifier()` on entry, then use
  `sqlalchemy.sql.compiler` identifier quoting (or
  `quoted_name(username, True)`) for REVOKE/DROP.

### Refactoring & tech debt

- [ ] **Add unit tests for BaseDisplayAPI**
  (`tests/endpoints/test_base_display_api.py`, 2026-12-22) —
  Create shared service tests for BaseDisplayAPI alongside the relocated base modify/upload tests.
  Cover query execution, serialization, pagination, filters, exports, 
  database errors and session cleanup without requiring PostgreSQL.

- [ ] **Re-enable `broad-exception-caught` (W0718) for non-boundary modules**
  (`endpoints/`, `dags/tasks/`, `database/`, 2026-12-11) — currently active
  in `.pylintrc`, but the API layer deliberately catches `Exception` at
  the HTTP boundary (with `exc_info=True`). After the exc_info audit above,
  re-scope this check: keep the inline disable at HTTP boundaries only,
  re-enable for deep business logic (`dags/tasks/*`, `database/*`) where
  broad catches can hide `TypeError`/`AttributeError`.

- [ ] **Refactor high-complexity functions across the API layer**
  (`mft_modify_api.py:221,531,654,1024,1230`, `bp_modify_api.py`,
  `user_manager_api.py:128,287,455`, 2026-12-12) — pylint reports
  R0911 (too-many-return-statements), R0912 (too-many-branches),
  R0914 (too-many-locals), R0915 (too-many-statements) on:
    - `mft_modify_api.py`: `modify_part`, `rollback_part_version`
    - `bp_modify_api.py`: `modify_breakpoint`,
      `change_breakpoint_status`, `create_notification`
    - `user_manager_api.py`: `create_user`, `test_user_connection`,
      `delete_user`

  Split each into smaller private helpers (e.g.
  `_validate_create_payload`, `_sync_user_to_app_db`,
  `_drop_pg_role`, `_format_breakpoint_row`). Not urgent — the
  functions are long but fully tested — but maintainability suffers
  and each new feature has to navigate a 200-line function.

- [ ] **`user_manager_api.py` — inconsistent error-handling pattern**
  (`endpoints/user_manager_api.py`, 2026-12-11) — standalone
  `Flask(__name__)` in module scope, per-endpoint `try/except`,
  no `handle_api_response` decorator, no rate limiting. Every other
  API module uses `create_modify_app` / `create_app` + shared
  decorators. Candidate for a follow-up refactor after the auth
  test suite lands. Keeping it as-is for now: the module works and
  is fully tested.

### Code style & cleanup

- [ ] **`user_manager_api.py` — `.env` path inconsistent**
  (`endpoints/user_manager_api.py`, 2026-12-11) —
  `load_dotenv(os.path.join(os.path.dirname(__file__), '.env'))`
  looks for `.env` inside `endpoints/`, while every other module
  uses `PROJECT_ROOT / '.env'`. Currently a no-op (no `.env` in
  `endpoints/`), but if someone drops one there, it will silently
  override the project config. Align with the rest of the codebase.

- [ ] **`user_manager_api.py` — `JSON_AS_ASCII` deprecated**
  (`endpoints/user_manager_api.py`, 2026-12-11) —
  `app.config['JSON_AS_ASCII'] = False` is a Flask 1.x key,
  deprecated since Flask 2.2 (moved to `app.json.ensure_ascii`).
  Silent no-op. Either migrate to `app.json.ensure_ascii = False`
  or drop the line.

- [ ] **`user_manager_api.py` — `SessionMaker` non-snake-case local**
  (`endpoints/user_manager_api.py:121`, 2026-12-12) — local variable
  `SessionMaker` in `get_db_session` triggers pylint C0103 (invalid-name).
  Rename to `session_maker`. Trivial; batch with any other edit in the file.

- [ ] **`user_manager_api.py` — unnecessary `elif` after `return`**
  (`endpoints/user_manager_api.py:524`, 2026-12-12) — in `delete_user`'s
  `except ProgrammingError` block the second branch uses `elif` after a
  preceding `return` (pylint R1705). Replace with `if`. Trivial.

---

## 🟢 Nice-to-have

### Code style & cleanup

- [ ] **Migrate production plan XLSX export to shared generator**
  (`endpoints/display/production_plan_display_api.py`, 2026-12-26) —
  Move production plan workbook settings to `PRODUCTION_PLAN_XLSX_CONFIG` in
  `config/xlsx_configs.py` and reuse `endpoints/base_xlsx_export.py` for workbook construction.
  Preserve monthly/yearly response contracts, sheet structure, dynamic day columns and all existing tests.

- [ ] **Migrate checklist XLSX export to shared generator**
  (`endpoints/display/bp_check_list_display_api.py`, 2026-12-26) —
  Move checklist-specific workbook settings to `BP_CHECKLIST_XLSX_CONFIG` in
  `config/xlsx_configs.py` and reuse `endpoints/base_xlsx_export.py` for workbook construction.
  Preserve the current response and XLSX contracts, dynamic stock rows and all existing tests.

- [ ] **Unify pagination in legacy display APIs**
  (`endpoints/display/base_display_api.py`, 2026-12-26) —
  Older list endpoints return unbounded `.all()` results and do not share `limit`/`offset` validation.
  Add reusable pagination helpers to `BaseDisplayAPI` using `DEFAULT_PAGE_SIZE` and `MAX_PAGE_SIZE`,
  migrate applicable list endpoints without changing detail or statistics endpoints,
  and update response contracts, documentation, frontend consumers and tests.

- [ ] **Unify dimension parsing between transformer and gbom_parser**
  (`dags/tasks/transformer.py`, `endpoints/interaction/gbom_parser.py`, 2026-12-15) —
  two dimension parsers exist: Polars parse_dimensions ('550X380X230' -> 3 Int64 cols)
  and scalar _parse_dimensions ('550×365×260' -> tuple). Consider sharing one regex/spec
  when a common utils module appears.

- [ ] **Extract `tests/_helpers/rows.py`** (`tests/`, 2026-12-09) — row
  factories (`_active_part_row`, `_history_row`, `_summary_row`, `_bp_details_row`,
  `_make_bp`, `_make_ptb`, etc.) are duplicated between `test_X_api.py`
  and `test_X_endpoints.py` for every X. Move to a shared module and import.
  Then remove `duplicate-code` from `.pylintrc` disable list.

- [ ] **Drop inline `wrong-import-position` from `test_bp_loader.py`
  / `test_bp_mapper.py`** (`tests/`, 2026-12-11) — the file-level disable
  is still there in these two files while `test_mft_mapper.py` already
  removed it. Either add `wrong-import-position` to `.pylintrc` disable
  and drop all three, or keep all three consistent. Small cleanup.

### Security (deferred)

- [ ] **Purge `.env` from git history (optional, trigger-gated)**
  (`git history`, 2026-12-12) — verified: `.env` is in history in
  two commits:
    - `a070a4a` (2025-11-22) added `.env` with the then-current
      secrets (now rotated and useless).
    - `a7ace3e` (2026-01-05) renamed `.env` to `.env.example`,
      removing it from tracking.

  **Not urgent**: rotation on 2026-12-12 made all historical
  secret values invalid, so a reader of `git log` cannot use them
  to authenticate.

  **Trigger to act**: run `git filter-repo --path .env --invert-paths`
  (or BFG Repo-Cleaner) BEFORE any of:
    - making the repository public
    - adding external contributors
    - passing a security / compliance audit
    - transferring the repo to another owner

  **Do NOT** rewrite history casually — `git filter-repo` invalidates
  every existing clone, breaks open PRs, and requires `--force-push`
  to every branch. Solo dev + private repo + rotated secrets =
  zero benefit, only risk. Leave as-is for now.

  Also check `dockerfiles/.env`, `config/.env`, `*.env` for the same
  pattern before any of the triggers above.

### Testing

- [ ] **Add `.xls` (legacy) coverage for upload API** (`tests/test_base_upload_api.py`,
  2026-12-11) — current tests cover only `.xlsx`. `xlrd` cannot write
  `.xls`, and `oletools` requires a real file on disk, so coverage would
  need a small fixture file (`tests/fixtures/sample.xls`, ~5 KB). Add
  only if `.xls` upload is a real use case; otherwise document as
  out-of-scope.

- [ ] **Property-based tests for filter parsing** (`tests/test_bp_modify_api.py`,
  2026-12-11) — `_parse_filters`, `_row_matches`, `_parse_pagination` are
  pure functions with non-trivial branch logic. `hypothesis` could fuzz
  them for edge cases (empty strings, unicode, extreme numbers). Lower
  priority than integration tests.

### Ideas
- [ ] **Update Airflow healthcheck URL for 3.x** (`docker-compose.yml`,
  2026-12-12) — `/health` redirects to `/api/v2/monitor/health` in
  Airflow 3.x. If a compose healthcheck or Prometheus probe targets
  `/health`, update it.

- [ ] **PyJWT version pin** (`dockerfiles/requirements_api.txt`, 2026-12-09) —
  after the `datetime.utcnow()` fix in `auth.py`, PyJWT serialization of
  aware datetimes is well-defined, but pinning `pyjwt>=2.10` (or whatever
  version fixed naive-datetime handling) documents the assumption.

---

## ✅ Recently closed (keep for context, prune after 3 months)

_2026-12-24_
- ✅ **Migrate part quantities to line-specific storage**
  (`database/database.py`, `dags/mft/`, `dags/bp/`, `endpoints/`, 2026-12-25) —
  Replaced `PartToModel.part_per_vehicle` with `PartToModelLine`; 
  updated MFT/BP loaders, interaction staging, close/apply logic, 
  manual modification APIs, active-parts and part-history views,
  audit triggers, and regression tests. Full test suite: 1419 passed.

_2026-12-24_
- ✅ **Verify part-to-workshop links in MFT and BP ETL pipelines**
  (`dags/mft/mft_loader.py`, `dags/bp/bp_loader.py`, 2026-12-24) —
  Repeated MFT and BP uploads completed successfully. Verified all eight
  old/new PartToBreakpoint part references: every part has a part_to_line
  association and resolves to a workshop. No active PartData row without
  a production line remains.

_2026-12-23_
- ✅ **Flush inactive checklist before inserting active replacement**
  (`endpoints/modify/bp_check_list_modify_api.py`, 2026-12-23) —
  Fixed replacement-version creation to deactivate and flush the source
  before inserting the new active row, preventing violations of
  `uq_checklist_current_per_breakpoint`. Added a regression test
  for the required flush order and verified the workflow against PostgreSQL.

- ✅ **Return complete checklist version history**
  (`endpoints/display/bp_check_list_display_api.py`, 2026-12-23) —
  Fixed the history query to omit both active-only and null-version filters,
  returning every active and inactive version in descending order.
  Added regression assertions and verified a three-version chain through the display endpoint.

_2026-12-19_
- ✅ **Case-sensitive breakpoint lookup in checklist API**
  (`endpoints/upload/bp_check_list_upload_api.py`, 2026-12-21) —
  Fixed lookup of loader-normalized lowercase breakpoint numbers
  by applying case-insensitive comparison in search, save,
  and reopen operations; added a regression test.

_2026-12-19_
- ✅ **Polars export failed on sparse columns beyond 100 rows**
  (`endpoints/display/base_display_api.py`, 2026-12-19) — 
  fixed in v1.1.1: `infer_schema_length=None`;
  a regression test with a numeric value has been added after the first 100 empty lines.

- ✅ **Workshop eager loading failed during production plan preview**
  (`endpoints/upload/production_plan_upload_api.py`, 2026-12-19) —
  added unique result handling for joined eager workshop lines
  and current production plans; added regression coverage.

- ✅ **Docker health checks exhausted the API rate limit**
  (`endpoints/upload/production_plan_upload_api.py`, 2026-12-19) —
  exempted the health endpoint from rate limiting;
  verified 60 consecutive internal health checks with HTTP 200.

- ✅ **Production plan upload attempted to lock nullable outer joins**
  (`endpoints/upload/production_plan_upload_api.py`, 2026-12-19) —
  scoped FOR UPDATE to production_plan_data only and
  added a regression assertion for the lock target.

_2026-12-18_
- ✅ **Production plan parser validation error handling**
  (`endpoints/upload/production_plan_parser.py`) — fixed multiple-period
  report formatting and normalized invalid ZIP archives to `ValueError`.
  Added regression tests for both scenarios.

- ✅ **Health endpoint reported incorrect service version**
  (`endpoints/upload/production_plan_upload_api.py`, 2026-12-18) — 
  corrected the reported version from 1.1.0 to 1.0.0
  and added a regression assertion to the health endpoint test.

_2026-12-17_
- ✅ **BP changes were applied without respecting breakpoint status**
  (`dags/bp/bp_loader.py`, `dags/bp/bp_dag.py`,
  `endpoints/modify/bp_modify_api.py`,
  `endpoints/upload/base_upload_api.py`,
  `endpoints/upload/bp_upload_api.py`, 2026-12-17) —
  Closed Excel breakpoints are now applied automatically, while
  Approved/Published breakpoints stage inactive PartToModel links and
  leave current production data unchanged. The upload status endpoint
  reads DAG Run and `load_bp_data` XCom results and reports applied,
  loaded-not-applied and failed breakpoints. Verified: 245 pytest tests
  passed.

- ✅ **BP required-column validation was silently bypassed**
  (`config/columns_config.py`, `tests/dags/bp/test_bp_loader.py`,
  2026-12-17) — renamed the incorrect `BP_TABLE_REQUIREMENTS` key from
  `breakpoint_date_plan` to `breakpoint_data`. Missing required columns
  now fail validation as expected; the original regression test passes.

_2026-12-14_
- ✅ **Global domain-based directory refactoring** (`dags/`, `endpoints/`, `tests/`) — 
  the flat `dags/tasks/` directory was becoming a dumping ground for both BP and MFT 
  pipelines. Reorganized the entire project structure to align with domain boundaries:
    - `dags/` was split into `dags/bp/`, `dags/mft/`, and `dags/common/` (for utilities 
      used by both, like `connector`, `extractor`, `serializer`, `transformer`, 
      `enum_validator`, `change_classifier`).
    - `endpoints/` was split into `endpoints/auth/`, `endpoints/display/`, 
      `endpoints/modify/`, and `endpoints/upload/`.
    - `tests/` was refactored to mirror the new source structure (`tests/dags/` and 
      `tests/endpoints/`).
  Implemented an `__all__` export in `endpoints/auth/auth.py` combined with 
  `endpoints/auth/__init__.py` re-exports to prevent massive import churn (all 
  `from endpoints.auth import ...` calls remained untouched). Added `pythonpath = .` 
  to `pytest.ini` so deep tests can resolve project root imports without manual 
  `sys.path` hacks. Updated `docker-compose.yml` command paths and 
  `Dockerfile.initializer` CMD. Verified: 637/637 pytest passed, 7/7 API services 
  healthy, and both pipelines successfully processed Excel uploads end-to-end 
  (`mft_etl_pipeline` -> 8 parts, `bp_etl_pipeline` -> 4 breakpoints).

_2026-12-12_
- ✅ Rotated all `.env` secrets (groups A + C) — generated 1 Fernet
  (AIRFLOW_FERNET_KEY) + 10 × token_hex(32) for
  AIRFLOW__API_AUTH__JWT_SECRET, FLASK_SECRET_KEY, ADMIN_API_KEY,
  CLEANUP_KEY, DB_PASSWORD, REDIS_PASSWORD, AIRFLOW_PASSWORD,
  _AIRFLOW_WWW_USER_PASSWORD, GRAFANA_ADMIN_PASSWORD,
  FLOWER_PASSWORD. Stack recreated with `docker compose down -v`
  so Postgres / Redis / Airflow picked up the new passwords; all
  four Airflow components healthy after restart, 637 tests still
  passing. `.env.backup` added to `.gitignore`. Group B (service
  passwords reachable only inside the Docker network) deferred to
  the pre-production checklist.

- ✅ `role_hierarchy_required` checked the wrong direction
  (`endpoints/auth.py`, 2026-12-12) — the decorator resolved
  `ROLE_HIERARCHY[required_role]` and tested whether the user had
  any of those roles. Since `ROLE_HIERARCHY['editor'] =
  ['editor', 'viewer']`, an `editor`-gated route let viewers in
  and locked admins out — the exact inverse of "editor or higher"
  from the docstring. Not user-visible: no endpoint in the codebase
  actually uses `role_hierarchy_required` (everything goes through
  the flat `role_required`). Fixed by testing membership of
  `required_role` inside the *user's* cumulative permission set
  instead. Tested by test_admin_satisfies_editor /
  test_viewer_denied in the new test_auth.py.

- ✅ `delete_user` UnboundLocalError when app DB is down
  (`endpoints/user_manager_api.py`) — `session` was assigned inside
  the try body but read in `finally: if session:`. Every early-return
  guard and every `RuntimeError` from `get_db_session()` triggered
  `UnboundLocalError`, which Flask test mode re-raised (and prod mode
  converted to a generic HTML 500). Fixed by `session = None` at the
  top of `delete_user`; new regression test verifies the PG role is
  still dropped when only the app DB is down.

_2026-12-11_
- ✅ `schema.load()` outside try/except in `bp_modify_api.py` (3 endpoints) —
  fixed by `except ValidationError` branch in `handle_api_response`.
- ✅ `schema.load()` outside try/except in `mft_modify_api.py` (`modify_part`) —
  fixed in-place with `_validation_error_response` (now redundant after
  the global fix but harmless).

_2026-12-09_
- ✅ `BaseDisplayAPI.AUDIT_FIELDS` stripped `created_at` for non-admin users —
  removed from the set; business data reaches viewers now.
- ✅ `datetime.utcnow()` deprecation in `auth.py` — switched to
  `datetime.now(timezone.utc)` (also fixed potential non-UTC server bug).
- ✅ `declarative_base` import — switched to `sqlalchemy.orm.declarative_base`
  (future-proof for SQLAlchemy 2.0).

_2026-12-08_
- ✅ `anyio` pytest plugin `CallSpec2` deprecation — silenced via `pytest.ini`.
- ✅ `pypinyin` `codecs.open()` deprecation — silenced via `pytest.ini`.