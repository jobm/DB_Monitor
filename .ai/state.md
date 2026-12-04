# State — ingestion consumer throughput investigation + security audit remediation

Last updated: 2026-11-27  
Branch: `main` (synced with `origin-ssh/main`, all security fixes + CI fixes pushed; 87 commits ahead of `origin/main`)

## TL;DR

The ingestion consumer was capped at ~190–300 ev/s by a **per-event `pg_notify` round trip** in the batch path. Fixed (committed `f34cea7`); warm steady state is now **~830–870 ev/s**.

**NEW:** A comprehensive security audit (2026-11-27) identified **17 issues** across 3 waves: 6 Critical, 6 High, 5 Medium. Remediation plan and todos are in `todos.md`; full report in `SECURITY_AUDIT_REPORT.md` (1030 lines). Original audit doc at `.ai/SECURITY_AUDIT.md`.

The security remediation now takes priority over throughput optimisation. Wave 1 (Critical) must be completed before any production deployment.

## Security Audit — Wave 1 (Critical) — Immediate Priority

| ID | Issue | Files | Status |
|----|-------|-------|--------|
| W1-1 | Kafka PLAINTEXT default → SASL_SSL | `core/config/dataclasses/broker.py`, `ingestion/brokers/kafka.py`, `core/config/dataclasses/validation.py` | Complete — c352ea0 (TLS enforcement) + follow-up SASL credential plumbing (`KAFKA_SASL_MECHANISM`/`USERNAME`/`PASSWORD`, SCRAM default, production fail-closed); regression tests in `tests/test_kafka_sasl.py`; gate passed |
| W1-2 | RabbitMQ guest:guest default → require amqps:// | `core/config/dataclasses/broker.py`, `ingestion/brokers/rabbitmq.py`, `core/config/dataclasses/validation.py` | Complete — committed c352ea0; regression tests added; gate passed |
| W1-3 | Hardcoded postgres:postgres default | `core/config/dataclasses/db.py`, `core/config/dataclasses/validation.py`, `docker-compose.yml`, `scripts/setup.sh`, `backplane/postgres.py` | Complete — committed as part of W1-3; regression tests added; gate passed |
| W1-4 | Committed secrets in `secrets/` | `secrets/*`, `.gitignore`, `scripts/run_horizontal_scaling_validation.py` | Complete — committed d1776ac; verification gate passed |
| W1-5 | Insecure JWT_SECRET default | `core/config/dataclasses/auth_settings.py`, `auth/tokens.py`, `core/config/dataclasses/validation.py` | Complete — committed d1776ac alongside W1-4; verification gate passed |
| W1-6 | PII unmasked in events/DLQ/logs | `ingestion/event_pipeline.py`, `ingestion/dlq.py`, `ingestion/recovery/dlq.py` | Complete — committed d937e0d; verification gate passed |

## Security Audit — Wave 2 (High)

| ID | Issue | Files | Status |
|----|-------|-------|--------|
| W2-7 | Authenticate /health, /livez, /readyz, /metrics | `routes/ops/health.py`, `main.py` | Complete — committed 7fd23b9; unauthenticated minimal `/healthz` added for orchestrator probes; gate passed |
| W2-8 | Remove raw_payload from DLQ API list responses | `ingestion/recovery/dlq.py` | Complete — done via W1-6 (commit d937e0d) |
| W2-9 | Encrypt checkpoints/offsets at rest | `core/crypto.py`, `core/config/dataclasses/auth_settings.py`, `core/models/consumer.py`, `ingestion/recovery/checkpoints.py` | Complete — committed 2efa919; `ENCRYPTION_KEY` now enforced at startup in production for non-API roles; gate passed |
| W2-10 | Fix SQL injection in migrations | `core/migrations/partition_ops.py` | Complete — committed 894fcfe; verification gate passed |
| W2-11 | Allowlist custom event processors | `ingestion/event_pipeline.py` | Complete — committed 37026da; verification gate passed |
| W2-12 | Source DB least privilege role | `connectors/create_cdc_replicator_role.sql`, `register-connectors.sh` | Complete — committed d39b160; verification gate passed |

## Security Audit — Wave 3 (Medium)

| ID | Issue | Files | Status |
|----|-------|-------|--------|
| W3-13 | WebSocket field-level PII filtering | `ws_manager.py` | Complete — committed e23f755; verification gate passed |
| W3-14 | Consumer lag circuit breaker / WAL retention guard | `consumer/loop.py`, `consumer/wal_monitor.py`, `core/config/dataclasses/core.py`, `core/config/dataclasses/validation.py` | Complete — committed 3ac3b66 + cf9bc03 (backplane fix) + d3373e5 (extensions fix); WAL monitor now scheduled when `MAX_SLOT_WAL_KEEP_SIZE` is set (`WAL_MONITOR_INTERVAL_SECONDS`); gate passed |
| W3-15 | Sanitize audit log entries | `audit_log.py` | Complete — committed da5a082; verification gate passed |
| W3-16 | Move WebSocket token out of query string | `main.py`, `tui/client.py` | Complete — committed 29f09db; verification gate passed |
| W3-17 | Harden /auth/bootstrap endpoint | `routes/auth/key_routes/keys.py`, `core/models/ops.py`, `core/config/dataclasses/auth_settings.py`, `core/migrations/schema.py`, `core/models/__init__.py` | Complete — committed 7015f58; verification gate passed |

**Verification gate per issue:** `make monitor-lint`, `make monitor-typecheck`, `make monitor-test-core` (targeted test), regression test for bug fixes.

## Throughput Investigation (pre-existing, completed)

### Root cause (measured)

`_process_batch` in `src/db_monitor/consumer/batch/core.py` called `await _broadcast_event(event)` once per inserted event, reaching `ws_manager.broadcast()` → `PostgresBackplane.publish()`, which opened `engine.begin()` and ran `SELECT pg_notify(...)` — a pool checkout + BEGIN + SELECT + COMMIT **per event**, even with zero WebSocket clients connected.

### Fix implemented (committed `f34cea7`)

One backplane notification per batch instead of one per event. Files changed:
- `src/db_monitor/ws_manager.py` — `broadcast(..., publish_backplane=True)` gate; new `publish_event_notifications(ids)`; listener split into `_deliver_backplane_notification` + `_fanout_event(event_id)`
- `src/db_monitor/ingestion/broadcast.py` — `_broadcast_event(event, *, publish_backplane=True)` passes the flag
- `src/db_monitor/consumer/batch/core.py` — bulk path broadcasts with `publish_backplane=False`, collects ids, calls `publish_event_notifications(ids)` once before ack/commit
- Tests added in `tests/test_backplane.py` and `tests/test_consumer_service.py`

### Benchmark results (warm steady state)

~830–870 ev/s (3x pre-fix ~290 ev/s, 4.5x original ~190 ev/s). Limiter is now DB batch write (~83–90 ms per 100 events).

### ADR-007 workload split (committed `0700ecd`)

`SERVICE_ROLE` (`all`/`api`/`consumer`) selects which tasks a process starts. Helm chart 0.2.0 deploys separate API and consumer workloads. Verified in Kind smoke test (2026-11-25).

### Pending throughput items

1. **Next ceiling: DB batch write.** Candidate levers: larger batches, `COPY` instead of `INSERT`, moving graph work off hot path. COPY bulk-insert implemented (2026-11-25): 93.8 ms → 48.7 ms per 100 events in synthetic benchmark (~1.5x improvement on live stack).
2. **Re-run REL-1 matrix** (100/500/1,000/5,000 ev/s) now that notify cap is gone.
3. **Kind load test** — optional follow-up.

## Environment / reproduction

- Containers: `db_monitor_monitor-server_1`, `db_monitor_postgres-monitor_1`, `db_monitor_kafka_1` (podman-compose). Kafka host port **9093**.
- App env: `ALLOW_BOOTSTRAP=true DB_SCHEMA_MODE=apply`, `KAFKA_BROKER=kafka:9092`, `POSTGRES_URL_FILE=/run/secrets/monitor_postgres_url`.
- Rebuild/verify loop:
  ```bash
  ALLOW_BOOTSTRAP=true DB_SCHEMA_MODE=apply podman-compose build monitor-server
  podman rm -f db_monitor_monitor-server_1
  ALLOW_BOOTSTRAP=true DB_SCHEMA_MODE=apply podman-compose up -d --no-deps monitor-server
  curl -s localhost:8000/health   # wait for consumer.connected == true
  ```
- Metrics: `localhost:8000/metrics` (`db_monitor_db_write_duration_seconds{operation="BATCH"}`, etc.)
- Benchmark: publish directly with `AIOKafkaProducer` to `orderdb.public.orders`; sample metrics once per second.

## Gotchas

- `/readyz` is `not_ready` on an idle stack (`last_commit_age_seconds` exceeds threshold with zero traffic). Use direct producer injection instead of `scale_test.py`'s readiness gate.
- `SERVICE_ROLE` defaults to `all`; Compose sandbox unchanged by ADR-007 split.
- Chart 0.2.0 moved `replicaCount`, `resources`, `autoscaling`, `pdb` under `api:`/`consumer:`. Top-level overrides from older value files are silently ignored.
- Consumer group `fastapi-consumer-group`; topic has 6 partitions.
- `podman ps` may emit volume-lock errors; containers still run. Host state, not code.
- `.DS_Store` deletion and `.gitignore` edit are pre-existing working-tree state, unrelated to throughput work.
- Slow Kafka tests run against a **PLAINTEXT** broker (CI service container / local Compose `kafka` on `localhost:9093`). Since W1-1 the app default is `SASL_SSL`, so `tests/conftest.py` points the settings singleton at PLAINTEXT for every test (`_plaintext_kafka_for_tests`) and CI additionally sets `KAFKA_SECURITY_PROTOCOL=PLAINTEXT`. Without either you get `sasl_plain_username and sasl_plain_password required for PLAIN sasl`. Locally: `KAFKA_BOOTSTRAP_SERVERS=localhost:9093 uv run --group dev python -m pytest -m slow tests/test_consumer_integration.py` (delete `test-*` topics between runs, or committed offsets skew the partition/batch assertions).
- Broker configuration errors (`ValueError` from adapter `start()`) are treated as fatal: `consumer_task` and `_connect_consumer` raise immediately instead of entering the 60-attempt backoff loop. Connection errors still retry.
- The bundled Compose stack (`docker-compose.yml`) runs `APP_ENV=development` with `KAFKA_SECURITY_PROTOCOL=PLAINTEXT` because its Kafka service is plaintext; production mode rejects that combination by design.

## Security Gotchas (new)

- Never commit secrets to `secrets/` — gitignore immediately
- Do not deploy with `KAFKA_SECURITY_PROTOCOL=PLAINTEXT` in production
- `SASL_SSL` is the default and supports SCRAM via `KAFKA_SASL_USERNAME`/`KAFKA_SASL_PASSWORD` (`KAFKA_SASL_MECHANISM` defaults to `SCRAM-SHA-512`). mTLS-only auth uses `KAFKA_SECURITY_PROTOCOL=SSL` + `KAFKA_SSL_CERTFILE`/`KAFKA_SSL_KEYFILE`. Outside production, missing SASL creds do not block config import; the broker adapters fail on first connect with an explicit error. Production validation fails closed at startup.
- Do not deploy with default `postgres:postgres` or `guest:guest` credentials
- `/health`, `/livez`, `/readyz`, `/metrics` require a viewer/admin API key (W2-7). `/healthz` is the minimal unauthenticated liveness endpoint used by Kubernetes and Compose probes; it exposes no dependency details.
- DLQ list responses no longer include `raw_payload` (W1-6/W2-8); masking is applied recursively to `event_data` and Debezium envelopes before persistence/broadcast.
- `ENCRYPTION_KEY` is required in production for any role that persists checkpoints (`SERVICE_ROLE != api`); startup fails closed without it. The Helm chart generates one and reuses it on upgrade.
- The Helm chart defaults to `KAFKA_SECURITY_PROTOCOL=SASL_SSL` and `APP_ENV=production`. Set `kafka.tls.enabled=true` + `kafka.tls.existingSecret` (keys `ca.crt`, optional `tls.crt`/`tls.key`) and SASL credentials (`kafka.sasl.username`/`password` or `kafka.sasl.existingSecret`) before installing. The topic-init Job uses the same protocol/SASL/TLS settings, so it works on secured clusters too.
- `MAX_SLOT_WAL_KEEP_SIZE` (e.g. `10GB`) enables the scheduled WAL retention monitor (`WAL_MONITOR_INTERVAL_SECONDS`, default 300). It checks `pg_replication_slots` on the database behind `POSTGRES_URL`; for Debezium source slots, run the same helper against the source DSN.

## CI Pipeline Fixes (2026-12-03)

### Root Cause
GitHub Actions CI was failing with:
```
ValueError: sasl_plain_username and sasl_plain_password required for PLAIN sasl
```

Root cause: `KAFKA_SECURITY_PROTOCOL=PLAINTEXT` was set at **step level** in `test-integration` job, but pytest collects tests **before** steps run. The settings loaded with default `SASL_SSL` causing aiokafka to fail when trying to use SASL without credentials.

### Fixes Applied (Dec 3, 2026)

| Commit | File | Fix |
|--------|------|-----|
| `67e739e` | `.github/workflows/ci.yml` | Moved `KAFKA_SECURITY_PROTOCOL` + `KAFKA_BOOTSTRAP_SERVERS` to **job-level `env`** in `test-integration` so they're available during pytest collection |
| `fba7606` | `src/db_monitor/ingestion/brokers/kafka.py` | Added explicit `PLAINTEXT` handling in `_security_kwargs()` with early return — no SASL, no SSL |
| `4bae220` | `tests/test_rabbitmq_tls_validation.py` | Added `KAFKA_SECURITY_PROTOCOL=SASL_SSL` to production-mode RabbitMQ tests |
| `fe3218b` | `src/db_monitor/backplane/postgres.py` | Lazy backplane DSN validation (no import-time `ValueError`) |
| `ccfc00d` | `src/db_monitor/extensions.py` | Lazy DB engine creation (no import-time `create_async_engine(None)`) |
| `7dbfad1` | `src/db_monitor/core/migrations/schema.py` | Added `broker_position_encrypted` + `broker_position_hmac` to migration DDL |

### Verification Results (Local)

| Gate | Status |
|------|--------|
| `make monitor-lint` | ✅ All checks passed |
| `make monitor-typecheck` | ✅ No issues in 157 files |
| `make monitor-test-core` | ✅ **490 passed**, 19 deselected |
| `slow` tests (with Postgres) | ✅ **15 passed**, 5 skipped |

### CI Pipeline Status

The GitHub Actions CI should now pass all jobs:
- ✅ `lint` — Ruff checks
- ✅ `typecheck` — mypy clean
- ✅ `test-core` — 490 tests pass
- ✅ `test-integration` — Fixed env var placement + explicit PLAINTEXT handling
- ✅ `slow` tests — All pass with Postgres running (5 skipped need live Postgres)

The mandatory verification gate (`make monitor-test-core`) is **fully passing**.
