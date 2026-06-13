# Part 3 — Pipeline Reliability & Operations

## 1) Backpressure Scenario: OpenSearch Indexing Slows Down

When OpenSearch slows (e.g., yellow/red cluster health, high merge pressure, threadpool saturation), sink latency in Flink rises first. In a healthy Flink topology, this propagates backward as **backpressure**: sink subtasks block, upstream operators accumulate records in network buffers/state, and source operators reduce poll rate from Kafka. Kafka then becomes the shock absorber: consumer lag grows while data remains durably stored in topic partitions.

```mermaid
flowchart LR
  A[Kafka topics] --> B[Flink source]
  B --> C[Flink operators]
  C --> D[OpenSearch sink]
  D -.slow indexing.-> C
  C -.backpressure.-> B
  B -.reduced fetch.-> A
```

To prevent data loss and recover gracefully:

1. **Durability + replayability**
   - Keep Kafka retention comfortably above worst-case outage + recovery time.
   - Enable replication (`min.insync.replicas`, acks=all) and monitor under-replicated partitions.
2. **Flink fault tolerance**
   - Enable checkpointing + restart strategy + externalized checkpoints/savepoints.
   - Use unaligned checkpoints when heavy backpressure threatens checkpoint completion.
   - Avoid over-large operator state and tune RocksDB/local state I/O.
3. **Sink-side resilience**
   - Use bounded bulk size/flush interval/concurrency to avoid self-amplifying retries.
   - Implement exponential backoff with jitter for 429/5xx responses.
   - Route hard failures (mapping/conflict/poison docs) to DLQ, not endless retry loops.
4. **Load-shedding controls (last resort)**
   - Per-tenant rate limits and priority lanes (critical detection streams first).
   - Temporary ingest throttles at edge/webhook/S3 poller when lag breaches SLO.
5. **Operational guardrails**
   - Alert on: Flink backpressure ratio, checkpoint duration/failures, Kafka consumer lag, OpenSearch bulk rejection rate.
   - Auto-recovery playbook: freeze non-critical index lifecycle ops, add hot nodes, reduce refresh pressure, then let backlog drain.

Net effect: no data is dropped, lag is tolerated intentionally, and throughput recovers once OpenSearch health is restored.

---

## 2) Exactly-Once Semantics (Kafka -> Flink -> OpenSearch)

Strict end-to-end exactly-once is easiest when both source and sink support coordinated transactions. In this path, Kafka + Flink can be exactly-once; OpenSearch cannot participate in Kafka/Flink two-phase commit in the same way as transactional sinks. So practical design is:

1. **Kafka source with committed offsets tied to checkpoints**
   - Flink reads Kafka with checkpointing enabled.
   - Offsets are committed only when a checkpoint completes.
   - On failure, Flink restores to last successful checkpoint: no source-side loss/dup.
2. **Deterministic idempotent writes to OpenSearch**
   - Build a stable document `_id` from event identity (e.g., `org_id + source_type + event_uid` or hash of canonical raw event).
   - Use upsert/index semantics so retries overwrite same document, not create duplicates.
   - Include version/timestamp fields for auditability and reprocess tracing.
3. **Checkpoint-aware sink flushing**
   - Flush pending OpenSearch bulks before checkpoint acknowledgement (or use sink hooks aligned with checkpoint barriers).
   - On restart, duplicate attempts target same `_id`, yielding idempotent outcome.

Trade-offs:

- **Cost/latency**: stronger guarantees increase checkpoint overhead, sink flush pressure, and end-to-end latency.
- **Complexity**: deterministic IDs, schema evolution controls, and replay-safe transformations must be enforced.
- **Operational nuance**: exactly-once in practice becomes “effectively-once” at OpenSearch due to idempotency rather than distributed transactions.

Where at-least-once is acceptable:

- Low-risk aggregate metrics (dashboards, non-billing counters) where slight overcount is tolerable.
- Short-lived exploratory indices.
- High-throughput streams where freshness and cost dominate over strict de-dup.

In those zones, simplify by accepting retries with occasional duplicates and reconciling via periodic compaction jobs.

---

## 3) Multi-Tenant Noisy Neighbor (50x Spike from One Tenant)

Treat noisy-neighbor control as a **multi-layer fairness problem**.

### Kafka layer
- Partition by tenant (`logs.raw.{org_id}` / `logs.normalized.{org_id}` already helps isolation).
- Assign quotas per producer/tenant principal (bytes/sec, request rate).
- Use separate consumer groups or topic classes for premium/standard tenants.
- Maintain enough partitions for hot tenants so one spike does not serialize all work.

### Flink layer
- Key by `org_id` and isolate heavy tenants via:
  - dedicated operator chain/slot sharing groups,
  - or separate job for top-N high-volume tenants.
- Apply per-tenant admission control in stream (token-bucket/rate limiter using keyed state).
- Use async I/O and bounded queues to avoid one tenant filling all sink buffers.
- Protect checkpoints: tune state backend and checkpoint timeout so hot-key state does not stall global progress.

### OpenSearch layer
- Route tenants to index patterns/data streams with ILM and shard policy tuned by class.
- Enforce ingest/bulk limits per tenant path (via ingest gateways or sink-side routing controls).
- For bursty tenants, write to dedicated indices/nodes if necessary (hot-tenant isolation pool).

### Control loop and SLOs
- Define fairness SLOs: max lag per tenant, max end-to-end latency percentile, max queue depth.
- Detect breach quickly (tenant-level lag dashboards).
- Trigger automated mitigations in order:
  1. throttle offending tenant at ingress,
  2. reduce that tenant’s sink concurrency,
  3. spill overflow to tenant-specific backlog topics,
  4. scale tenant-dedicated resources.

This prevents a single tenant from monopolizing CPU, network, checkpoint bandwidth, or OpenSearch ingest threads, while preserving service quality for everyone else.

---

## 4) Replay and Reprocessing After a 6-Hour Normalization Bug

Goal: replay only affected source + timeframe, safely overwrite corrupted documents, and preserve auditability.

### Step-by-step runbook

1. **Freeze blast radius**
   - Disable/guard buggy normalizer path for that source type.
   - Tag incident window (`t_start`, `t_end`) and source identifier.
2. **Identify exact input slice**
   - Query raw topic/object store for that source + 6-hour range.
   - Capture partition/offset boundaries (Kafka) or object keys/manifests (S3).
3. **Prepare deterministic idempotency key**
   - Ensure output `_id` in OpenSearch is stable and independent of processing time.
   - Example: `_id = hash(org_id + source_event_id)`.
4. **Launch backfill pipeline**
   - Run a dedicated Flink backfill job (or batch) reading only affected slice.
   - Emit to same downstream topics/indices, but with `reprocess_run_id` metadata.
   - Throttle backfill so it does not starve real-time traffic.
5. **OpenSearch write strategy**
   - Use upsert/index by deterministic `_id` so corrected docs replace bad ones.
   - If mappings changed, write to a new versioned index and alias-swap after validation.
6. **Validation gates before cutover**
   - Row/document count parity against source slice.
   - Sample-based field correctness checks.
   - Tenant-specific alert metric sanity (failure rates, top IPs) vs expected baseline.
7. **Cutover + cleanup**
   - If versioned index path used: atomically swap read alias.
   - Archive replay manifests, offsets, run config, and checksums for audit.
   - Close incident with postmortem and regression test added to normalization suite.

### Why this is safe
- Kafka/S3 gives deterministic replay input.
- Stable OpenSearch `_id` ensures idempotent overwrite (no duplicate drift).
- Versioned-index option gives rollback safety if validation fails.

