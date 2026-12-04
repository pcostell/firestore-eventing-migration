# Firestore Shadow-Journal Migration Tool

This tool provides an online migration path from a Firestore Standard Edition database to a Standard or Enterprise Edition destination database. It preserves data correctness during live traffic using a distributed High Water Mark (HWM) pattern backed by a top-level `_ShadowJournal` collection, without requiring Point-in-Time Recovery (PITR).

## Architecture

For details on the system architecture, race condition prevention, `HOLD` -> `SYNC_START` TrueTime gating, data correctness guarantees, and the load test framework, see [architecture.md](architecture.md).

## Prerequisites

### Local tools and credentials
*   `gcloud` CLI installed and authenticated (`gcloud auth login`).
*   Application Default Credentials (ADC) configured (`gcloud auth application-default login` or `GOOGLE_APPLICATION_CREDENTIALS`). Beam's `DataflowRunner` requires ADC and will fail *after* the ~12-minute `SYNC_START` wait if ADC is missing.
*   `gcloud alpha` component installed (`gcloud components install alpha`), used by `migrate.sh cleanup` for Standard Edition bulk-delete.
*   Java 17+ and Maven (for Dataflow and Cloud Functions Gen 2; the Cloud Function deploys with `--runtime=java17`).
*   `python3` and `curl` (used by `migrate.sh` for TrueTime `SYNC_START` coordination).

### Required GCP APIs
Enable the following APIs in the relevant source and destination projects:
*   `firestore.googleapis.com`, `cloudfunctions.googleapis.com`, `run.googleapis.com`, `eventarc.googleapis.com`, `pubsub.googleapis.com`, `cloudbuild.googleapis.com`, `artifactregistry.googleapis.com`, `dataflow.googleapis.com`, `compute.googleapis.com`, `logging.googleapis.com`, `monitoring.googleapis.com`, `storage.googleapis.com`.

### IAM permissions
*   **Caller roles on Source project:** `roles/datastore.viewer`, `roles/cloudfunctions.admin`, `roles/run.admin`, `roles/eventarc.admin`, `roles/logging.configWriter`, `roles/iam.serviceAccountUser`, Cloud Build / Artifact Registry write roles, and `roles/resourcemanager.projectIamAdmin` (if answering `y` to the IAM prompt).
*   **Caller roles on Destination project:** `roles/datastore.user`, `roles/datastore.indexAdmin` (or `roles/datastore.owner`, required for `_ShadowJournal.hwm` index exclusion and `bulk-delete`), `roles/dataflow.admin`, `roles/storage.admin` (Dataflow auto-uses `gs://dataflow-staging-<region>-<project-number>/`), `roles/iam.serviceAccountUser`, and `roles/resourcemanager.projectIamAdmin` (if answering `y` to the IAM prompt).
*   **Runtime service accounts:** Both Dataflow and the Cloud Function run under the default Compute Engine service accounts (`<project-number>-compute@developer.gserviceaccount.com`). `migrate.sh run` prompts to grant:
    *   Destination Compute SA: `roles/datastore.viewer` on Source project.
    *   Source Compute SA: `roles/datastore.user` on Destination project and `roles/datastore.viewer` on Source project (for `__fields_dropped__` snapshot hydration).

### Prepare the destination database
`migrate.sh run` does not create the destination database and fails fast if it does not exist. Create it beforehand in your target region and edition:

```bash
gcloud firestore databases create \
  --project=DEST_PROJECT_ID \
  --database=DEST_DATABASE_ID \
  --location=DEST_REGION \
  --type=firestore-native \
  --edition=standard
```

Composite indexes, field index overrides, TTL policies, and Firestore Security Rules are **not** migrated automatically. Recreate them on the destination database before cutting over application traffic.

### Operational constraints and quotas
*   **Standard Edition source only:** Enterprise Edition sources are rejected at startup because Firestore Enterprise does not support `PartitionQuery` backfill. Both Standard and Enterprise destinations are supported.
*   **Single concurrent migration per source project:** The Live Sink service name (`firestore-migration-sink`) and log-based metrics (`migration_doc_count`, `migration_lag_ms`, `migration_potential_lag_ms`) are fixed per project (and per region for the Cloud Function). Do not run multiple concurrent migrations in the same source project, or live logs will mix and `cleanup` will delete the shared metrics while another migration is active.
*   **Reserved collection name:** `_ShadowJournal` at the database root is reserved for HWM state.
*   **Compute and IP quotas (`--source-region`):** Dataflow runs in `--source-region` (even for cross-region migrations). Regional GCE `CPUS` quota covers both `N1` and `E2` machine families; `N2D` uses a separate `N2D_CPUS` quota. Each worker uses an external IP (`IN_USE_ADDRESSES`) by default unless `--no-use-public-ips` is passed (requires Private Google Access / Cloud NAT).
*   **Live Sink sizing:** `migrate.sh run` deploys Cloud Function Gen 2 with `--cpu=4 --memory=4Gi --concurrency=50 --max-instances=250 --timeout=300s --retry` (up to 1,000 vCPUs / 1 TiB RAM, default `ALLOW_ALL` ingress).

## Usage

### 1. Run Migration
`migrate.sh run` walks through up to three interactive `(y/n)` prompts (IAM grants and, for Standard Edition destinations, creating the `_ShadowJournal.hwm` index exclusion), deploys the Live Sink in `SYNC_START=HOLD` mode, anchors `SYNC_START` to Firestore TrueTime (`server_time + 10m`), rolls out Rev2, waits until `SYNC_START + 2m` (~12 minutes), and submits the Dataflow backfill **asynchronously** (printing the Dataflow Job ID and Console URL before returning). Including index exclusion creation (~3--10m), `./migrate.sh run` typically takes ~20--25 minutes to complete setup and submit backfill.

Set `NON_INTERACTIVE=true` to accept all prompts automatically for unattended runs.

```bash
./migrate.sh run \
  --source-project SOURCE_PROJECT_ID \
  --source-db SOURCE_DATABASE_ID \
  --source-region REGION \
  --dest-project DEST_PROJECT_ID \
  --dest-db DEST_DATABASE_ID \
  --workers 10 \
  --max-workers 100 \
  --worker-machine-type e2-standard-4
```

Optional flags for `run`:
*   `--workers N`: Initial Dataflow worker count (`--numWorkers`, default: `5`).
*   `--max-workers N`: Maximum Dataflow workers for autoscaling (`--maxNumWorkers`, default: `100`, or `--workers` if higher).
*   `--worker-machine-type TYPE`: GCE machine type for Dataflow workers (`--workerMachineType`, e.g., `e2-standard-4` or `n2d-standard-4`).
*   `--no-use-public-ips`: Disable public IP addresses on Dataflow workers (`--usePublicIps=false`).
*   `--trigger-location LOCATION`: Eventarc trigger location matching the source DB location (auto-detected via `gcloud firestore databases describe` if omitted).

Environment variables: `NON_INTERACTIVE=true`, `SOURCE_REGION` / `REGION` (default for `--source-region`), and `TRIGGER_LOCATION`.

For a multi-region source database (`nam5`, `nam7`, `eur3`, or legacy aliases `us-central` / `europe-west`), pass a single compute region to `--source-region` (such as `us-central1` or `europe-west1`) and either let `migrate.sh` auto-detect the location or pass `--trigger-location` explicitly:

```bash
./migrate.sh run \
  --source-project SOURCE_PROJECT_ID \
  --source-db SOURCE_DATABASE_ID \
  --source-region us-central1 \
  --trigger-location nam5 \
  --dest-project DEST_PROJECT_ID \
  --dest-db DEST_DATABASE_ID \
  --workers 10
```

You can also pass `nam5`, `nam7`, or `eur3` directly to `--source-region`; `migrate.sh` deploys Cloud Functions, Cloud Run, and Dataflow in a co-located single compute region (`us-central1` for `nam5`/`nam7`, `europe-west1` for `eur3`) while configuring the Eventarc trigger in the multi-region.

*Note on Maven output:* During build and submission, Maven logs an upstream invalid-POM warning for `beam-sdks-java-io-components:2.77.0` (missing `io.grpc` versions managed by the Beam BOM) and `exec:java` may report lingering background threads on exit. Both are benign.

### 2. Monitor
*   **Dataflow Backfill (Destination project):** Use the printed Job ID / Console URL, or list jobs manually:
    ```bash
    gcloud dataflow jobs list --project=DEST_PROJECT_ID --region=COMPUTE_REGION
    ```
*   **Live Sink Log-Based Metrics (Source project):** `migrate.sh run` creates three log-based metrics in the **Source** project: `migration_doc_count`, `migration_lag_ms`, and `migration_potential_lag_ms` (monitored resource: `cloud_run_revision`).

    **Live Traffic Document Count (QPS):**
    *   **Filter**: `metric.type="logging.googleapis.com/user/migration_doc_count" AND resource.type="cloud_run_revision" AND metric.labels.source="live"`
    *   **PromQL**:
        ```promql
        sum by (op) (sum_over_time({"logging.googleapis.com/user/migration_doc_count", monitored_resource="cloud_run_revision", source="live"}[1m])) / 60
        ```

    **Live Migration Mean Lag (ms):**
    *   **Filter**: `metric.type="logging.googleapis.com/user/migration_lag_ms" AND resource.type="cloud_run_revision"`
    *   **PromQL**:
        ```promql
        sum(increase(logging_googleapis_com:user_migration_lag_ms_sum{monitored_resource="cloud_run_revision"}[1m])) / sum(increase(logging_googleapis_com:user_migration_lag_ms_count{monitored_resource="cloud_run_revision"}[1m]))
        ```

    **Potential Lag (`migration_potential_lag_ms`):** Uses the same `cloud_run_revision` distribution schema as `migration_lag_ms` (`logging_googleapis_com:user_migration_potential_lag_ms_{sum,count}`).

*   **Monitoring Dashboard:** For cross-project migrations, deploy `monitoring-dashboard.json` into a Cloud Monitoring metrics-scope project that monitors both the Source project (live log-based metrics) and Destination project (Dataflow custom counters `doc_count_write` / `doc_count_noop_write`):
    ```bash
    gcloud monitoring dashboards create \
      --config-from-file=monitoring-dashboard.json \
      --project=METRICS_SCOPE_PROJECT_ID
    ```

### 3. Verify and Cut Over
Wait for the Dataflow backfill job to reach `JOB_STATE_DONE` before verifying.

*   **Full sharded checksum verification (Standard -> Standard):** Run `ParallelVerificationPipeline` from `load-tests/` (pass `--collectionName=*` or omit it for full-database verification including nested subcollections; pass `--workerMachineType=e2-standard-4` on large databases to avoid `n1-standard-1` memory pressure):
    ```bash
    (cd load-tests && mvn exec:java \
      -Dexec.mainClass="com.google.cloud.firestore.migration.load.ParallelVerificationPipeline" \
      -Dexec.args="--runner=DataflowRunner \
        --project=DEST_PROJECT_ID \
        --region=COMPUTE_REGION \
        --workerMachineType=e2-standard-4 \
        --maxNumWorkers=25 \
        --tempLocation=gs://STAGING_BUCKET/dataflow/temp \
        --gcpTempLocation=gs://STAGING_BUCKET/dataflow/gcp-temp \
        --stagingLocation=gs://STAGING_BUCKET/dataflow/staging \
        --sourceProject=SOURCE_PROJECT_ID \
        --sourceDatabase=SOURCE_DATABASE_ID \
        --destProject=DEST_PROJECT_ID \
        --destDatabase=DEST_DATABASE_ID \
        --collectionName=* \
        --reportPath=gs://STAGING_BUCKET/dataflow/reports/detailed-diff-report.txt")
    ```
    For quick sanity checks (or Enterprise destinations where `PartitionQuery` is unavailable), compare per-collection `COUNT(*)` aggregations (`documents:runAggregationQuery`) and sampled document fields once writes are quiesced.

*   **Recommended cutover sequence:**
    1. Confirm Dataflow backfill is `JOB_STATE_DONE` and destination composite indexes, TTL policies, and Security Rules are active.
    2. Pause or drain writes on the Source database.
    3. Confirm live sink lag is zero and no `firestore-migration-sink` errors or pending Eventarc retries remain.
    4. Run final verification.
    5. Switch application traffic to the Destination database.
    6. Run cleanup below.

### 4. Cleanup
Once the Dataflow job is complete and you have cut over, run `cleanup` to remove the Eventarc trigger, Live Sink Cloud Function, log-based metrics, and `_ShadowJournal` documents. `cleanup` prompts for confirmation before each action unless `NON_INTERACTIVE=true` is set.

```bash
./migrate.sh cleanup \
  --source-project SOURCE_PROJECT_ID \
  --source-region REGION \
  --dest-project DEST_PROJECT_ID \
  --dest-db DEST_DATABASE_ID \
  --async
```

*   Pass `--trigger-location LOCATION` (or `--source-db SOURCE_DATABASE_ID` to auto-detect it) to narrow Eventarc trigger lookup; otherwise `cleanup` searches across all Eventarc locations (`--location=-`).
*   **Standard Edition bulk-delete:** Without `--async`, `gcloud alpha firestore bulk-delete` blocks synchronously with a spinner and can take hours on tens of millions of `_ShadowJournal` documents (safe to detach with Ctrl-C once started). Pass `--async` to return immediately, then track the server-side operation with:
    ```bash
    gcloud firestore operations list --project=DEST_PROJECT_ID --database=DEST_DATABASE_ID
    gcloud firestore operations describe OPERATION_NAME --project=DEST_PROJECT_ID --database=DEST_DATABASE_ID
    ```
*   **Enterprise Edition destinations:** `cleanup` skips `gcloud alpha firestore bulk-delete` and logs a reminder to drop the `_ShadowJournal` collection manually.
*   **Resources not removed by `cleanup`:** the `_ShadowJournal.hwm` field index override, IAM bindings granted to the default Compute Engine service accounts, Dataflow staging bucket objects, and any Cloud Monitoring dashboard created manually.

## Configuration Details

*   **Standard vs. Enterprise:** For Standard Edition destination databases, `migrate.sh run` prompts to create an index exclusion on `_ShadowJournal.hwm` (applied automatically when `NON_INTERACTIVE=true`) to minimize write costs.
*   **Multi-Region Databases (`nam5`, `nam7`, `eur3`):** Eventarc triggers must be created in the source Firestore database's location (`--trigger-location`), while Cloud Functions (2nd gen), Cloud Run, and Dataflow require a single compute region (`--region`). When `--trigger-location` is omitted on `run`, `migrate.sh` queries `gcloud firestore databases describe` to detect the source database's `locationId` and passes `--trigger-location` automatically. Passing `nam5`, `nam7`, or `eur3` (or legacy App Engine aliases `us-central` / `europe-west`) to `--source-region` maps compute resources to a co-located single region (`us-central1` for `nam5`/`nam7`, `europe-west1` for `eur3`).
