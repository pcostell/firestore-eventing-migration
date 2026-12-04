#!/bin/bash

# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

echo "==========================================================="
echo "   Firestore Migration End-to-End Scale & Validation Test  "
echo "==========================================================="

if [[ -z "${PROJECT_ID:-}" ]]; then
    echo "ERROR: PROJECT_ID environment variable is missing." >&2
    exit 1
fi

# Parse arguments
POPULATE_ONLY=false
NO_CLEANUP=false
EXISTING_SOURCE_DB=""
SRC_LOCATION="us-central1"
DEST_LOCATION="us-central1"
WORKERS="${WORKERS:-50}"
MAX_WORKERS="${MAX_WORKERS:-}"
WORKER_MACHINE_TYPE="${WORKER_MACHINE_TYPE:-}"

usage() {
  echo "Usage: $0 [options]"
  echo ""
  echo "Options:"
  echo "  --populate_only          Create and populate the source database, then exit."
  echo "  --existing_source_db ID  Use an existing source database ID. Skips population."
  echo "  --no_cleanup             Do not delete the databases at the end of the test."
  echo "  --src_location LOC       Location for the source database (default: us-central1)."
  echo "  --dest_location LOC      Location for the destination database (default: us-central1)."
  echo "  --workers N              Initial Dataflow backfill workers passed to migrate.sh (default: 50)."
  echo "  --max_workers N          Maximum Dataflow backfill workers passed to migrate.sh (optional)."
  echo "  --worker_machine_type T  GCE machine type for Dataflow backfill workers (optional; e.g., e2-standard-4)."
  exit 1
}

while [[ "$#" -gt 0 ]]; do
    case $1 in
        --populate_only) POPULATE_ONLY=true ;;
        --existing_source_db) EXISTING_SOURCE_DB="$2"; shift ;;
        --no_cleanup) NO_CLEANUP=true ;;
        --src_location) SRC_LOCATION="$2"; shift ;;
        --dest_location) DEST_LOCATION="$2"; shift ;;
        --workers) WORKERS="$2"; shift ;;
        --max_workers|--max-workers) MAX_WORKERS="$2"; shift ;;
        --worker_machine_type|--worker-machine-type) WORKER_MACHINE_TYPE="$2"; shift ;;
        -h|--help) usage ;;
        *) echo "Unknown parameter passed: $1"; usage ;;
    esac
    shift
done

export SOURCE_PROJECT="$PROJECT_ID"
export DEST_PROJECT="$PROJECT_ID"
TIMESTAMP=$(date +%s)

if [[ -n "$EXISTING_SOURCE_DB" ]]; then
    export SOURCE_DB="$EXISTING_SOURCE_DB"
else
    export SOURCE_DB="migration-test-src-$TIMESTAMP"
fi

export DEST_DB="migration-test-dst-$TIMESTAMP"
export COLLECTION_NAME="load_test_data"

# Default to false for full-scale load test; set DRY_RUN=true for 10k doc smoke test
export DRY_RUN="${DRY_RUN:-false}"

# --- Helper Functions ---

log_step_start() {
  local step_name="$1"
  echo "-----------------------------------------------------------" >&2
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] STARTING STEP: $step_name" >&2
  echo "-----------------------------------------------------------" >&2
  date +%s
}

log_step_end() {
  local step_name="$1"
  local start_time="$2"
  local end_time
  end_time=$(date +%s)
  local duration=$((end_time - start_time))
  local min=$((duration / 60))
  local sec=$((duration % 60))
  echo "-----------------------------------------------------------"
  echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] COMPLETED STEP: $step_name"
  echo "Step $step_name completed in $min minutes and $sec seconds."
  echo "-----------------------------------------------------------"
}

iso_utc_offset_seconds() {
  python3 -c '
import datetime, sys
delta = int(sys.argv[1])
dt = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=delta)
print(dt.strftime("%Y-%m-%dT%H:%M:%SZ"))
' "$1"
}

query_live_metrics_timeseries() {
  local start_time="$1"
  local end_time="$2"
  local token
  token=$(gcloud auth application-default print-access-token 2>/dev/null || gcloud auth print-access-token)
  if [[ -z "$token" ]]; then
    echo "ERROR: Failed to obtain GCP access token for Cloud Monitoring query." >&2
    return 1
  fi
  # Pass Bearer token via curl stdin config so it never appears in logs or process argv.
  curl -fsS --config - \
    "https://monitoring.googleapis.com/v3/projects/${PROJECT_ID}/timeSeries?filter=metric.type%3D%22logging.googleapis.com%2Fuser%2Fmigration_doc_count%22%20AND%20metric.labels.source%3D%22live%22&interval.startTime=${start_time}&interval.endTime=${end_time}" <<EOF
header = "Authorization: Bearer ${token}"
EOF
}

# --- Step Functions ---

step_create_databases() {
  local start
  start=$(log_step_start "Create Databases")
  if [[ -z "$EXISTING_SOURCE_DB" ]]; then
    echo "Creating Source Database: $SOURCE_DB (Location: $SRC_LOCATION)"
    gcloud firestore databases create --project="$PROJECT_ID" --database="$SOURCE_DB" --type=firestore-native --location="$SRC_LOCATION" --quiet
  else
    echo "Using existing source database: $SOURCE_DB"
  fi

  if [[ "$POPULATE_ONLY" = "false" ]]; then
    echo "Creating Destination Database: $DEST_DB (Location: $DEST_LOCATION)"
    gcloud firestore databases create --project="$PROJECT_ID" --database="$DEST_DB" --type=firestore-native --location="$DEST_LOCATION" --quiet
  else
    echo "Populate only mode: Skipping destination database creation."
  fi
  log_step_end "Create Databases" "$start"
}

step_build_artifacts() {
  local start
  start=$(log_step_start "Build Artifacts")
  (
    cd load-tests
    mvn clean package -DskipTests
  )
  log_step_end "Build Artifacts" "$start"
}

step_deploy_resources() {
  local start
  start=$(log_step_start "Deploy Resources")
  (
    cd load-tests
    echo "Deploying Traffic Generator (Endpoint) to Cloud Run..."
    gcloud run deploy firestore-traffic-generator \
        --source . \
        --project "$PROJECT_ID" \
        --region "$SRC_LOCATION" \
        --set-env-vars "SOURCE_PROJECT=$SOURCE_PROJECT,SOURCE_DB=$SOURCE_DB,COLLECTION_NAME=$COLLECTION_NAME,GOOGLE_FUNCTION_TARGET=com.google.cloud.firestore.migration.load.TrafficGeneratorApp" \
        --max-instances=500 \
        --quiet

    PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format="value(projectNumber)")
    gcloud run services add-iam-policy-binding firestore-traffic-generator \
        --region="$SRC_LOCATION" \
        --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
        --role=roles/run.invoker \
        --project="$PROJECT_ID" \
        --quiet

    TRAFFIC_URL=$(gcloud run services describe firestore-traffic-generator --project "$PROJECT_ID" --region "$SRC_LOCATION" --format="value(status.url)")

    echo "Deploying k6 Load Generator Cloud Run Jobs..."
    mkdir -p k6-build
    cp load_test.js k6-build/
    chmod 644 k6-build/load_test.js

    cat <<'EOF' > k6-build/entrypoint.sh
#!/bin/sh
k6 "$@"
EXIT_CODE=$?
if [ $EXIT_CODE -eq 108 ]; then
  echo "k6 aborted successfully (exit 108). Mapping to exit 0 for Cloud Run success."
  exit 0
else
  exit $EXIT_CODE
fi
EOF
    chmod 755 k6-build/entrypoint.sh

    cat <<EOF > k6-build/Dockerfile
FROM grafana/k6:latest
USER root
COPY load_test.js /load_test.js
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
USER k6
ENTRYPOINT ["/entrypoint.sh"]
EOF

    gcloud builds submit --tag gcr.io/"$PROJECT_ID"/firestore-k6-load:latest k6-build/
    rm -rf k6-build

    if [[ "$DRY_RUN" = "true" ]]; then
        LOADER_QPS=100
        TRAFFIC_QPS=10
    else
        LOADER_QPS=250
        TRAFFIC_QPS=250
    fi

    echo "Deploying firestore-k6-loader job (QPS per task: $LOADER_QPS)..."
    gcloud run jobs deploy firestore-k6-loader \
        --image gcr.io/"$PROJECT_ID"/firestore-k6-load:latest \
        --project "$PROJECT_ID" \
        --region "$SRC_LOCATION" \
        --tasks 40 \
        --task-timeout 168h \
        --cpu 2 \
        --memory 8Gi \
        --set-env-vars "TARGET_URL=$TRAFFIC_URL,DRY_RUN=$DRY_RUN,QPS_PER_TASK=$LOADER_QPS,MODE=setup" \
        --args="run,/load_test.js,--summary-mode=disabled" \
        --quiet

    echo "Deploying firestore-k6-traffic job (QPS per task: $TRAFFIC_QPS)..."
    gcloud run jobs deploy firestore-k6-traffic \
        --image gcr.io/"$PROJECT_ID"/firestore-k6-load:latest \
        --project "$PROJECT_ID" \
        --region "$SRC_LOCATION" \
        --tasks 40 \
        --task-timeout 168h \
        --cpu 2 \
        --memory 8Gi \
        --set-env-vars "TARGET_URL=$TRAFFIC_URL,DRY_RUN=$DRY_RUN,QPS_PER_TASK=$TRAFFIC_QPS,MODE=run" \
        --args="run,/load_test.js,--summary-mode=disabled" \
        --quiet
  )
  log_step_end "Deploy Resources" "$start"
}

step_load_initial_data() {
  local start
  start=$(log_step_start "Load Initial Data")
  echo "Executing Setup Cloud Run Job (k6 Data Loader)..."
  gcloud run jobs execute firestore-k6-loader \
      --project "$PROJECT_ID" \
      --region "$SRC_LOCATION" \
      --wait
  log_step_end "Load Initial Data" "$start"
}

step_start_traffic() {
  local start
  start=$(log_step_start "Start Traffic")
  echo "Starting Live Traffic (k6 in run mode asynchronously)..."
  gcloud run jobs execute firestore-k6-traffic \
      --project "$PROJECT_ID" \
      --region "$SRC_LOCATION"
  log_step_end "Start Traffic" "$start"
}

step_initiate_migration() {
  local start
  start=$(log_step_start "Initiate Migration")
  echo "Initiating Migration Pipeline..."
  local migrate_args=(
    --source-project "$SOURCE_PROJECT"
    --source-db "$SOURCE_DB"
    --source-region "$SRC_LOCATION"
    --dest-project "$DEST_PROJECT"
    --dest-db "$DEST_DB"
    --workers "$WORKERS"
  )
  if [[ -n "$MAX_WORKERS" ]]; then
    migrate_args+=(--max-workers "$MAX_WORKERS")
  fi
  if [[ -n "$WORKER_MACHINE_TYPE" ]]; then
    migrate_args+=(--worker-machine-type "$WORKER_MACHINE_TYPE")
  fi
  NON_INTERACTIVE=true ./migrate.sh run "${migrate_args[@]}"
  log_step_end "Initiate Migration" "$start"
}

step_wait_for_dataflow() {
  local start
  start=$(log_step_start "Wait for Dataflow")
  echo "Waiting for Dataflow Backfill (firestoremigrationpipeline) to appear..."
  JOB_ID=""
  for i in {1..60}; do
    JOB_ID=$(gcloud dataflow jobs list \
      --project="$PROJECT_ID" \
      --region="$SRC_LOCATION" \
      --status=active \
      --filter="name:firestoremigrationpipeline" \
      --format="value(id)" \
      --limit=1)
    if [[ -n "$JOB_ID" ]]; then
      break
    fi
    echo "Waiting for Dataflow job to appear ($i/60)..."
    sleep 10
  done

  if [[ -z "$JOB_ID" ]]; then
    echo "ERROR: Failed to find active firestoremigrationpipeline Dataflow job within 10 minutes!" >&2
    exit 1
  fi

  echo "Found Dataflow job: $JOB_ID. Waiting for completion..."
  while true; do
    STATUS=$(gcloud dataflow jobs describe "$JOB_ID" --project="$PROJECT_ID" --region="$SRC_LOCATION" --format="value(currentState)")
    echo "Dataflow job state: $STATUS"
    if [[ "$STATUS" = "JOB_STATE_DONE" ]]; then
      break
    elif [[ "$STATUS" = "JOB_STATE_FAILED" || "$STATUS" = "JOB_STATE_CANCELLED" ]]; then
      echo "ERROR: Dataflow job failed or was cancelled ($STATUS)!" >&2
      exit 1
    fi
    sleep 30
  done
  log_step_end "Wait for Dataflow" "$start"
}

step_validate_metrics() {
  local start
  start=$(log_step_start "Validate Metrics Reporting")
  echo "Validating that metrics are being reported..."
  METRICS_OUT=""
  for i in {1..40}; do
    START_TIME=$(iso_utc_offset_seconds -300)
    END_TIME=$(iso_utc_offset_seconds 0)
    if ! METRICS_OUT=$(query_live_metrics_timeseries "$START_TIME" "$END_TIME"); then
      echo "ERROR: Cloud Monitoring query failed while validating metrics." >&2
      exit 1
    fi

    if [[ "$METRICS_OUT" == *"\"points\""* ]]; then
      echo "Metrics are reporting successfully."
      break
    fi

    echo "Waiting for metrics to appear ($i/40)..."
    sleep 30
  done

  if [[ "$METRICS_OUT" != *"\"points\""* ]]; then
    echo "ERROR: Metrics failed to report within 20 minutes!" >&2
    exit 1
  fi

  log_step_end "Validate Metrics Reporting" "$start"
}

step_run_lag_monitor() {
  local start
  start=$(log_step_start "Run Lag Monitor")
  (
    cd load-tests
    mvn exec:java -Dexec.mainClass="com.google.cloud.firestore.migration.load.LagMonitor" -Dexec.classpathScope=runtime
  )
  log_step_end "Run Lag Monitor" "$start"
}

step_stop_load_generator() {
  local start
  start=$(log_step_start "Stop Load Generator")
  echo "Stopping all active k6 Live Traffic executions..."
  ACTIVE_EXECS=$(gcloud run jobs executions list --job firestore-k6-traffic --project="$PROJECT_ID" --region "$SRC_LOCATION" --format="json" | jq -r '.[] | select(.status.completionTime == null) | .metadata.name')
  for exec_name in $ACTIVE_EXECS; do
    echo "Cancelling active execution: $exec_name"
    gcloud run jobs executions cancel "$exec_name" --project="$PROJECT_ID" --region "$SRC_LOCATION" --quiet || true
  done
  log_step_end "Stop Load Generator" "$start"
}

step_wait_for_propagation() {
  local start
  start=$(log_step_start "Wait for Propagation")
  echo "Waiting for writes to stop propagating (monitoring metrics)..."
  local settled=false
  for i in {1..10}; do
    START_TIME=$(iso_utc_offset_seconds -120)
    END_TIME=$(iso_utc_offset_seconds 0)

    if ! METRICS_OUT=$(query_live_metrics_timeseries "$START_TIME" "$END_TIME"); then
      echo "ERROR: Cloud Monitoring query failed while checking propagation." >&2
      exit 1
    fi

    if [[ "$METRICS_OUT" == *"\"points\""* ]]; then
      echo "Writes are still propagating ($i/10)..."
    else
      echo "No writes detected in the last 2 minutes. Propagation complete."
      settled=true
      break
    fi
    sleep 30
  done
  if [[ "$settled" != "true" ]]; then
    echo "ERROR: Timed out waiting for live write propagation to quiesce." >&2
    exit 1
  fi
  log_step_end "Wait for Propagation" "$start"
}

step_verification() {
  local start
  start=$(log_step_start "Verification")
  (
    cd load-tests
    mkdir -p ../output
    gcloud storage buckets create "gs://run-sources-${PROJECT_ID}-${SRC_LOCATION}" --location="$SRC_LOCATION" --project="$PROJECT_ID" 2>/dev/null || true
    echo "Running Sharded Verification on Cloud Dataflow..."
    local verify_args=(
      "--runner=DataflowRunner"
      "--project=$PROJECT_ID"
      "--region=$SRC_LOCATION"
      "--tempLocation=gs://run-sources-${PROJECT_ID}-${SRC_LOCATION}/dataflow/temp"
      "--gcpTempLocation=gs://run-sources-${PROJECT_ID}-${SRC_LOCATION}/dataflow/gcp-temp"
      "--stagingLocation=gs://run-sources-${PROJECT_ID}-${SRC_LOCATION}/dataflow/staging"
      "--sourceProject=$SOURCE_PROJECT"
      "--sourceDatabase=$SOURCE_DB"
      "--destProject=$DEST_PROJECT"
      "--destDatabase=$DEST_DB"
      "--collectionName=$COLLECTION_NAME"
      "--reportPath=gs://run-sources-${PROJECT_ID}-${SRC_LOCATION}/dataflow/reports/detailed-diff-report.txt"
    )
    if [[ -n "$MAX_WORKERS" ]]; then
      verify_args+=("--maxNumWorkers=$MAX_WORKERS")
    fi
    if [[ -n "$WORKER_MACHINE_TYPE" ]]; then
      verify_args+=("--workerMachineType=$WORKER_MACHINE_TYPE")
    fi
    mvn exec:java -Dexec.mainClass="com.google.cloud.firestore.migration.load.ParallelVerificationPipeline" \
      -Dexec.args="${verify_args[*]}"

    gcloud storage cp "gs://run-sources-${PROJECT_ID}-${SRC_LOCATION}/dataflow/reports/detailed-diff-report.txt" ../output/detailed-diff-report.txt
  )
  log_step_end "Verification" "$start"
}

step_cleanup_databases() {
  if [[ "$NO_CLEANUP" = "true" ]]; then
    echo "Skipping database cleanup as --no_cleanup is specified."
    return 0
  fi
  local start
  start=$(log_step_start "Cleanup Databases")
  echo "Cleaning up migration infrastructure..."
  NON_INTERACTIVE=true ./migrate.sh cleanup --source-project "$SOURCE_PROJECT" --source-db "$SOURCE_DB" --source-region "$SRC_LOCATION" --dest-project "$DEST_PROJECT" --dest-db "$DEST_DB" || echo "Warning: Failed to cleanup migration infra"
  if [[ -z "$EXISTING_SOURCE_DB" ]]; then
    echo "Deleting Source Database: $SOURCE_DB"
    gcloud firestore databases delete --project="$PROJECT_ID" --database="$SOURCE_DB" --quiet || echo "Warning: Failed to delete source DB $SOURCE_DB"
  else
    echo "Skipping deletion of existing source database: $SOURCE_DB"
  fi
  echo "Deleting Destination Database: $DEST_DB"
  gcloud firestore databases delete --project="$PROJECT_ID" --database="$DEST_DB" --quiet || echo "Warning: Failed to delete destination DB $DEST_DB"
  log_step_end "Cleanup Databases" "$start"
}

# --- Main Execution ---

TOTAL_START=$(date +%s)

if [[ "$POPULATE_ONLY" = "true" ]]; then
  step_create_databases
  step_build_artifacts
  step_deploy_resources
  step_load_initial_data
  TOTAL_END=$(date +%s)
  TOTAL_DUR=$((TOTAL_END - TOTAL_START))
  TOTAL_MIN=$((TOTAL_DUR / 60))
  TOTAL_SEC=$((TOTAL_DUR % 60))
  echo "==========================================================="
  echo "Population Complete in $TOTAL_MIN minutes and $TOTAL_SEC seconds."
  echo "--populate_only specified, exiting without running tests or cleaning up."
  echo "==========================================================="
  exit 0
fi

step_create_databases
step_build_artifacts
step_deploy_resources

if [[ -z "$EXISTING_SOURCE_DB" ]]; then
  step_start_traffic
  step_load_initial_data
else
  step_start_traffic
fi

step_initiate_migration
step_wait_for_dataflow
step_validate_metrics
step_run_lag_monitor
step_stop_load_generator
step_wait_for_propagation
step_verification

step_cleanup_databases

TOTAL_END=$(date +%s)
TOTAL_DUR=$((TOTAL_END - TOTAL_START))
TOTAL_MIN=$((TOTAL_DUR / 60))
TOTAL_SEC=$((TOTAL_DUR % 60))

echo "==========================================================="
echo "Test Complete in $TOTAL_MIN minutes and $TOTAL_SEC seconds."
echo "==========================================================="
