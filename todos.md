# DB Monitor — REL-1 Throughput Bottleneck Investigation & Multi-Process Consumer

**Source:** Working session 2026-12-05 → 2026-12-06  
**Branch:** `main` (synced with `origin-ssh/main`, all 6 MPC commits pushed)

## Verification Gate (mandatory per change)
- `make monitor-lint` (Ruff) — must pass
- `make monitor-typecheck` (mypy) — must pass
- `make monitor-test-core` (or targeted test file) — must pass
- Bug fixes must include a regression test

---

## 🔴 P0 — Release Blocker: REL-1 Throughput Bottleneck (>50k ev/s target)

### Current status: IN PROGRESS
**Symptom:** Throughput plateaus at ~300 ev/s vs >50k ev/s target (166x gap).  
**Batch:** ~13,890 ev/s at batch size 500 (synthetic benchmark vs live Postgres) — so the raw DB path *can* do much more. The ~300 ev/s live measurement indicates a pipeline bottleneck between Kafka ingestion and DB write.

### Test setup (last run)
- `CONSUMER_WORKERS=6`, `BATCH_SIZE=500`
- Topic `scale-test-topic` with 6 partitions on Kafka at `localhost:9093` (PLAINTEXT)
- Postgres at `localhost:5437`
- Consumer group `scale-test-group`
- `KAFKA_CLUSTERS` JSON with 6 partitions, `consumer_group=scale-test-group`

### Measurement results (burst test, 20s drain)
| Target | Published | Ingested | Rate |
|--------|-----------|----------|------|
| 5,000 ev/s | 5,000 | 3,881 | ~194 ev/s |
| 10,000 ev/s | 10,000 | 5,612 | ~281 ev/s |
| 20,000 ev/s | 20,000 | 6,131 | ~307 ev/s |

Throughput plateaus at ~300 ev/s regardless of input rate — clear pipeline bottleneck, not publisher limitation.

### Next investigation steps (in order)
- [ ] **Restart server** with `CONSUMER_WORKERS=6`, `BATCH_SIZE=500` (was killed after last test)
- [ ] **Verify all 6 workers consuming** — check consumer offsets per partition via `AIOKafkaConsumer`
- [ ] **Profile `_store_batch_graph_with_retries` / `copy_events_batch`** for DB write overhead per batch
- [ ] **Check ThreadPoolExecutor (4 workers)** saturation with CPU-bound processing
- [ ] **Identify and fix bottleneck**, then re-run matrix at batch sizes 100/500/1000/5000
- [ ] **Validate >50k ev/s** once bottleneck fixed

---

## 🟡 P1 — Regression & Integration Tests

- [ ] **Regression test for `reinit_engine()` async dispose** — bug was silent (no await); need test verifying old engine disposed in child process
- [ ] **Integration test for multi-process consumer** — current tests are unit-level (mocked); no real-process test
- [ ] **Partition rebalance handling** — if partitions added mid-life, modulo mapping changes; workers need restart; no rebalance logic yet

---

## 🔵 P2 — Follow-up (post-REL-1)

- [ ] Multi-tenant isolation (PRD-6) — customer cell isolation per ADR-007
- [ ] Redis backplane validation under multi-process WebSocket load (ADR-005 already implemented)

---

## ✅ Completed (this session / committed)

| Item | Commit | Details |
|------|--------|---------|
| Multi-process consumer | ×5 commits | `MultiProcessConsumer`, partition sharding via modulo, child-process DB engine re-init, lifecycle integration |
| Staff review fixes | ×5 commits | Critical: `engine.dispose()` awaited in `reinit_engine`; `await reinit_engine()` inside async `_run`; `stop_task` → `register_shutdown_callback`; idle worker prevention via `_active_worker_count()`; `max_workers()` moved to multiprocess.py |
| ConsumerConfig refactor | ×1 commit | `ConsumerConfig` dataclass replaces 16-parameter `consumer_task()` signature; kwargs retained for backwards compatibility |
| Push to origin-ssh | — | `git push origin-ssh main` — all 6 commits pushed successfully |
| Thread Pool Offload | — | 4-worker ThreadPoolExecutor offloading CPU-bound work from event loop |
| Per-Partition Lag Metrics | — | `db_monitor_consumer_partition_lag` Gauge + `ConsumerPartitionLagHigh` alert |
| Event rename KafkaEvent → Event | — | Broker-agnostic naming, pre-1.0 |
| KafkaEventLegacy removal | — | Dead-weight legacy model removed |
| DB batch write optimization | — | `ws_manager.broadcast_batch()`, `BATCH_SIZE` 100→500, checkpoint-in-transaction, COPY bulk insert |
| Runbook documentation | — | 3 new runbooks (WAL retention, Bootstrap & Key Rotation, Schema Drift) |
