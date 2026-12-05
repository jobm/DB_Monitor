# Schema Drift Runbook

This runbook covers schema drift detection, investigation, and remediation
when the live database schema diverges from DB Monitor's ORM model definitions.

## Background

DB Monitor validates schema on startup when `DB_SCHEMA_MODE=validate`. The
migration system compares `Base.metadata` (ORM model definitions) against the
live database schema and reports drift — missing tables, columns, indexes, or
constraints.

See `src/db_monitor/core/migrations/core.py`, `_detect_schema_drift()`.

## Drift Detection

### Startup validation

When `DB_SCHEMA_MODE=validate`, drift is detected at application startup. The
app fails to start if drift is found:

```
Schema drift detected (3 issues):
  - table 'events' missing column 'ingested_at'
  - table 'monitored_tables' missing index 'ix_monitored_tables_service_name'
  - column 'events.kafka_offset' type mismatch: bigint vs integer
```

### Manual drift check

```bash
uv run python -m db_monitor.cli validate-migrations
```

This runs drift detection against the configured `POSTGRES_URL` without
starting the full server.

## Common Causes

| Cause | Example |
|-------|---------|
| Migration not applied | New migration file exists but `make monitor-migrate` wasn't run |
| Manual DDL change | Operator ran `ALTER TABLE` directly on the database |
| Partial migration failure | Migration applied some changes then failed mid-transaction |
| Model definition changed | ORM model updated but migration file not created |
| Environment mismatch | Different `POSTGRES_URL` than expected (staging vs prod) |

## Investigation

### 1. Identify the drift

Capture the full drift message from logs or the validation command output.

### 2. Compare migrations vs live schema

```bash
# List applied migrations
uv run python -m db_monitor.cli list-migrations

# Check migration files in migrations/sql/
ls migrations/sql/
```

Look for:

- Migration files not yet applied (higher number than applied)
- Applied migrations that modified the drifted table/object
- Migrations that failed or were partially applied

### 3. Check migration history

```sql
SELECT * FROM schema_migrations ORDER BY version DESC LIMIT 10;
```

Verify the expected migration version is recorded as applied.

## Remediation

### Option A: Apply missing migrations (recommended)

If migrations exist but aren't applied:

```bash
make monitor-migrate
```

Then restart the application. Verify drift is resolved:

```bash
uv run python -m db_monitor.cli validate-migrations
```

### Option B: Create a migration for model changes

If ORM models changed but no migration exists:

1. Create a new numbered SQL migration in `migrations/sql/`
2. Apply it: `make monitor-migrate`
3. Verify drift is resolved

Never hand-edit applied migrations. New migrations must be additive or
backward-compatible where possible.

### Option C: Reconcile manual DDL changes

If someone ran `ALTER TABLE` directly:

1. Document the change (table, column, index, constraint)
2. Create a migration that captures the change
3. Apply it: `make monitor-migrate`
4. Or revert the manual DDL to match the ORM model

Choose based on whether the manual change is intentional and needed.

## Rollback

If a migration causes new problems:

1. **Do not hand-edit applied migrations.**
2. Create a new migration that reverses the problematic change.
3. Apply it: `make monitor-migrate`
4. Verify drift is resolved and the application starts.

## Escalation

Escalate when:

- Drift involves the `events` or `column_changes` partitioned tables
- Multiple environments show the same drift (indicates a model/migration bug)
- Rolling back a migration risks data loss
- The migration system itself is failing (can't read migration files, can't
  connect to `schema_migrations` table)

Capture:

- Full drift error message
- Output of `uv run python -m db_monitor.cli validate-migrations`
- List of applied migrations (`schema_migrations` table)
- Recent deployment history (what changed just before drift appeared)
