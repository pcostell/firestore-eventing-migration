# Firestore Shadow-Journal Migration Architecture

This document details the architecture of the Firestore Migration tool, explaining how it achieves online migration from a Firestore Standard Edition source to a Standard or Enterprise Edition destination without data loss or race conditions.

## System Architecture

The migration tool uses two concurrent processes to move data from the Source Firestore database to the Destination Firestore database:

1.  **Live Stream Sink (Cloud Function Gen 2 + Eventarc)**: Captures real-time writes (`google.cloud.firestore.document.v1.written`) from the Source database and applies them to the Destination.
2.  **Batch Backfill Sink (Dataflow)**: Scans the entire Source database (including arbitrarily nested subcollections and documents under virtual parents) via a kindless `allDescendants=true` `PartitionQuery` and upserts documents into the Destination.

### System Diagram

```mermaid
graph TD
    subgraph Source Project
        Source[Source Firestore]
        CF[Cloud Function - Live Sink]
    end

    subgraph Destination Project
        DF[Dataflow - Batch Backfill]
        Dest[Destination Firestore]
        SJ[Top-Level _ShadowJournal Collection]
    end
    CM[Cloud Monitoring]

    Source -->|Eventarc Events| CF
    Source -->|Direct Read/Scan| DF

    CF -->|Write Document| Dest
    CF -->|Read/Write HWM| SJ

    DF -->|Write Document| Dest
    DF -->|Read/Write HWM| SJ

    CF -.->|Log-Based Metrics| CM
    DF -.->|Custom Metrics| CM
```

---

## Startup Protocol (`HOLD` -> `SYNC_START`)

Eventarc trigger propagation across Firestore shards is non-atomic. If the Live Sink wrote events immediately while propagation was incomplete, an update at `t0` could be captured into HWM while a subsequent delete at `t1` was missed before propagation finished at `t2`; the later Dataflow backfill at `t3` would not see the deleted document and would leave a ghost document on the destination.

To close this window, `migrate.sh run` coordinates startup against Firestore TrueTime:

1.  **Rev1 (`SYNC_START=HOLD`):** Deploys `firestore-migration-sink` in explicit `HOLD` mode, discarding all events as `NOOP_TIMEDELAY` while the Eventarc trigger propagates.
2.  **TrueTime Anchor:** Queries Firestore server time via a zero-write `documents:batchGet` (`readTime`) on `_ShadowJournal/sync_clock_probe` and sets `SYNC_START = server_time + 10m`.
3.  **Rev2 Rollout:** Updates the Cloud Run service with `SYNC_START` and verifies the rollout finished strictly before `SYNC_START` in Firestore TrueTime (advancing by another `+10m` if delayed).
4.  **Backfill Launch (`SYNC_START + 2m`):** Waits until Firestore TrueTime passes `SYNC_START + 2m`, then submits the Dataflow backfill job asynchronously. Any event missing `SYNC_START` fails closed.

---

## Data Correctness & Race Condition Prevention

The core challenge of concurrent batch and live migration is handling race conditions. For example, a document might be updated by the Live Sink *before* the Batch Backfill reaches it. If the Batch Backfill then writes the older version it read from the source, it would overwrite the newer data.

To solve this, we use the **Shadow-Journal Pattern** with a **High Water Mark (HWM)**.

### The Shadow-Journal Pattern

Every migrated document is tracked by a shadow document in a **top-level `_ShadowJournal` collection** in the destination database (not a per-document subcollection):

*   **Document path:** `_ShadowJournal/<hash>`, where `<hash>` is the 43-character unpadded Base64url SHA-256 digest of the canonical relative document path (everything after `/documents/`).
*   **Payload:** `{ "hwm": Timestamp }`, storing the latest applied source timestamp.
*   **Reserved collection:** Because `_ShadowJournal` lives at the database root, source documents under top-level `_ShadowJournal/` are skipped by both the Live Sink and Dataflow backfill.

### The Sink Algorithm

For every incoming update (whether from the Live Sink or Batch Backfill):

1.  **Read HWM**: Read the current `hwm` from `_ShadowJournal/<hash>`.
2.  **Compare**: Compare the `incoming_timestamp` (Event `commit_time` for Live, or Source `update_time` for Batch) with the `hwm`.
3.  **Conditional Write**:
    *   If `incoming_timestamp > hwm` (or no shadow entry exists):
        *   Apply the update (or delete) to the destination document, recursively rewriting intra-database `reference_value` fields to point to the destination project and database while preserving external references.
        *   Update `hwm` in `_ShadowJournal/<hash>` to `incoming_timestamp` inside the same transaction.
    *   If `incoming_timestamp <= hwm`:
        *   **Ignore** the update. A newer version has already been written.

For batch processing (`FirestoreSink.processBatch`), mutations flow through three stages:
1.  Deduplicate intra-batch mutations by canonical journal path, keeping the strictly highest `commitTime`.
2.  Run a non-transactional `BatchGetDocuments` pre-filter on `_ShadowJournal` to drop monotonic NOOPs with zero transaction locks.
3.  Execute each remaining document in an isolated, concurrent 1-document read-write transaction using `BatchGetDocumentsRequest.new_transaction` (2 RTTs: read+begin, then commit or rollback). Metrics are emitted strictly post-commit on the calling thread so thread-local Beam worker metric containers record backfill counters accurately.

### Large Documents (`__fields_dropped__`)

When Firestore Eventarc drops fields on large documents (signaled by `{ "__fields_dropped__": true }`), `LiveSinkFunction` hydrates the full document by issuing a snapshot `GetDocument` against the Source database with `read_time = commit_time`.

### Example Scenario (Preventing Race Condition)

1.  **Time T1**: Batch Backfill reads Document A from Source (Version 1).
2.  **Time T2**: User updates Document A in Source (Version 2).
3.  **Time T3**: Eventarc triggers Live Sink for Version 2. Live Sink writes Version 2 to Destination and sets `hwm = T2` in `_ShadowJournal/<hash(A)>`.
4.  **Time T4**: Batch Backfill attempts to write Version 1 (read at T1) to Destination.
5.  **Resolution**: The algorithm reads `hwm` (`T2`). Since `T1 <= T2`, the Batch write is ignored. Version 2 remains in the destination.

### Deletions and Tombstones

When a document is deleted in the source, the Live Sink deletes the document in the destination but **keeps** `_ShadowJournal/<hash>` with the deletion timestamp. This acts as a tombstone, preventing an older Batch Backfill read from re-creating a document that was intentionally deleted.

---

## Assumptions About Data Correctness

The correctness guarantees of this system rely on the following assumptions:

1.  **Monotonic Timestamps**: Timestamps provided by Firestore (`update_time`) and Eventarc (`commit_time`) are monotonically increasing for a given document and reflect operation order.
2.  **Eventarc Delivery**: Eventarc delivers at least one event for every write committed at or after `SYNC_START` (Cloud Functions `--retry` and status-aware backoff retries mitigate transient failures).
3.  **Firestore Atomic Operations**: Read-modify-write operations on each document and its `_ShadowJournal/<hash>` entry execute inside a single Firestore read-write transaction.

---

## Load Test Framework

To validate the architecture under scale, `load-tests/` generates live write traffic, measures end-to-end replication lag, and verifies data integrity across Standard -> Standard migrations.

### Load Test Infrastructure Diagram

```mermaid
graph TD
    subgraph Load Test Environment
        k6[k6 Load Generator - Cloud Run Job]
        TG[Traffic Generator - Cloud Run Service]
        LagMon[Lag Monitor - Java App]
        VerPip[Parallel Verification Pipeline - Dataflow]
    end

    subgraph Migration System
        SrcDB[Source Firestore]
        DstDB[Destination Firestore]
    end

    k6 -->|HTTP Requests| TG
    TG -->|Inserts/Updates/Deletes| SrcDB

    LagMon -->|Writes Probes| SrcDB
    LagMon -->|Polls via getAll| DstDB

    VerPip -->|Reads & Hashes| SrcDB
    VerPip -->|Reads & Hashes| DstDB
```

### Components

1.  **k6 Load Generator (`load_test.js`)**: Cloud Run Jobs running k6 in `setup` (disjoint batch slices) and `run` (concurrent inserts, updates, deletes) modes.
2.  **Traffic Generator (`TrafficGeneratorApp`)**: Cloud Run service that translates k6 HTTP batches into deduplicated Firestore batch commits on the Source database.
3.  **Lag Monitor (`LagMonitor`)**: Writes cyclic batches of probe documents to the Source database and polls the Destination database directly via `getAll(...)` to measure end-to-end replication lag percentiles (P50/P90/P99/P100).
4.  **Parallel Verification Pipeline (`ParallelVerificationPipeline`)**: A Dataflow job using direct GAPIC `PartitionQuery` (with global cross-page cursor sorting in Firestore resource-path order and `Reshuffle`) and cursor-resuming `RunQuery` reads to compute 256-bit modular-sum shard hashes across 100 shards and emit a deterministic diff report.
