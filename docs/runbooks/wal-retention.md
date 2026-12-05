# WAL Retention Runbook

This runbook covers PostgreSQL replication slot WAL retention monitoring and
remediation when a slot retains more WAL than allowed by
`max_slot_wal_keep_size`.

## Background

DB Monitor monitors logical replication slot WAL retention via
`pg_replication_slots`. If a consumer falls behind, the slot retains WAL
segments that PostgreSQL cannot recycle. Unbounded WAL growth can exhaust
disk space on the replication source.

## Configuration

| Setting | Purpose | Default |
|---------|---------|---------|
| `MAX_SLOT_WAL_KEEP_SIZE` | Maximum WAL retained per slot (e.g. `10GB`, `512MB`) | unset (no limit) |
| `WAL_MONITOR_INTERVAL_SECONDS` | How often the monitor checks slots | `300` |

Enable the monitor by setting `MAX_SLOT_WAL_KEEP_SIZE`. See
`src/db_monitor/consumer/wal_monitor.py` for implementation.

## Alert

A Prometheus alert or log warning fires when:

```
wal_retained_mb > max_slot_wal_keep_size_mb
```

The message identifies the slot name, retained MB, and the configured limit.

## First Response

### 1. Confirm which slot is over limit

```bash
psql -h <source-host> -U <user> -c "
  SELECT slot_name, active, wal_status,
         pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
  FROM pg_replication_slots
  ORDER BY retained DESC
"
```

Identify the slot with the largest retained WAL.

### 2. Check if the slot is active

If `active = true`, a consumer is still connected and reading from the slot.
The retention is expected while the consumer catches up — investigate consumer
lag instead (see `docs/runbooks/alerts-and-thresholds.md`, ConsumerLagBacklog).

If `active = false`, no consumer is attached. The slot is orphaned and WAL
will keep growing until someone drops or advances it.

### 3. Advance or drop the orphaned slot

**Option A: Advance the slot** — if a consumer will reconnect:

1. Restart the consumer group associated with the slot.
2. Confirm `active = true` and `wal_retained_mb` starts decreasing.

**Option B: Drop the slot** — if the consumer is gone permanently:

```bash
psql -h <source-host> -U <user> -c "SELECT pg_drop_replication_slot('<slot_name>');"
```

Only drop when certain no consumer needs the slot. Dropped slots cannot be
recovered; new consumers must start from the current LSN.

### 4. Verify WAL retention drops

```bash
psql -h <source-host> -U <user> -c "
  SELECT slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained
  FROM pg_replication_slots
  WHERE slot_name = '<slot_name>'
"
```

Confirm `retained` decreases below `MAX_SLOT_WAL_KEEP_SIZE`.

## Escalation

Escalate when:

- Multiple slots exceed the limit simultaneously
- Disk usage on the replication source is above 80%
- Dropping a slot breaks downstream consumers
- The WAL monitor itself fails to query `pg_replication_slots`

Capture:

- `pg_replication_slots` output
- `/readyz` from DB Monitor
- Consumer lag metrics (`db_monitor_consumer_partition_lag`)
- Replication source disk usage
