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


# migrate.sh - Orchestrator for Firestore Shadow-Journal Migration

set -euo pipefail

STAGING_DIR=""
cleanup_staging() {
    if [[ -n "$STAGING_DIR" && -d "$STAGING_DIR" ]]; then
        rm -rf "$STAGING_DIR"
    fi
}
trap cleanup_staging EXIT

# --- Helper Functions ---

log() {
    echo "[$(date +'%Y-%m-%dT%H:%M:%S%z')] $1"
}

error() {
    echo "[ERROR] $1" >&2
    exit 1
}

confirm() {
    if [[ "${NON_INTERACTIVE:-false}" == "true" ]]; then
        return 0
    fi
    read -p "$1 (y/n): " choice || true
    case "$choice" in
        y|Y ) return 0;;
        * ) return 1;;
    esac
}

usage() {
    echo "Usage: $0 [run|cleanup] [options]"
    echo ""
    echo "Commands:"
    echo "  run        Deploy Live Sink and start Dataflow Backfill"
    echo "  cleanup    Remove migration infra and perform bulk delete of metadata"
    echo ""
    echo "Options for 'run':"
    echo "  --source-project ID          Source GCP Project ID"
    echo "  --source-db ID               Source Firestore Database ID"
    echo "  --source-region REGION       Compute region for Cloud Function and Dataflow (or a Firestore multi-region like nam5, nam7, eur3)"
    echo "  --trigger-location LOCATION  Eventarc trigger location matching the source DB location (optional; auto-detected from source DB if omitted)"
    echo "  --dest-project ID            Destination GCP Project ID"
    echo "  --dest-db ID                 Destination Firestore Database ID"
    echo "  --workers N                  Initial number of Dataflow workers (default: 5)"
    echo "  --max-workers N              Maximum number of Dataflow workers for autoscaling (default: 100, or --workers if higher)"
    echo "  --worker-machine-type TYPE   GCE machine type for Dataflow workers (optional; e.g., e2-standard-4)"
    echo "  --no-use-public-ips          Disable public IP addresses on Dataflow workers (passes --usePublicIps=false)"
    echo ""
    echo "Options for 'cleanup':"
    echo "  --source-project ID          Source GCP Project ID (required)"
    echo "  --source-db ID               Source Firestore Database ID (optional; used to auto-detect trigger location)"
    echo "  --source-region REGION       Compute region where Cloud Function was deployed (or Firestore multi-region like nam5, nam7, eur3)"
    echo "  --trigger-location LOCATION  Eventarc trigger location (optional; auto-detected if omitted or searched across all locations)"
    echo "  --dest-project ID            Destination GCP Project ID"
    echo "  --dest-db ID                 Destination Firestore Database ID"
    echo "  --async                      Do not wait for _ShadowJournal bulk-delete to finish (returns LRO immediately)"
    echo ""
    echo "Environment variables:"
    echo "  NON_INTERACTIVE=true         Skip interactive (y/n) confirmation prompts"
    echo "  SOURCE_REGION / REGION       Default value for --source-region"
    echo "  TRIGGER_LOCATION             Default value for --trigger-location"
    exit 1
}

is_single_region() {
    [[ "$1" =~ ^[a-z]+-[a-z]+[0-9]+$ ]]
}

normalize_trigger_location() {
    case "$1" in
        us-central) echo "nam5" ;;
        europe-west) echo "eur3" ;;
        *) echo "$1" ;;
    esac
}

resolve_compute_region() {
    local input_region="$1"
    INFERRED_MULTI_REGION=""

    case "$input_region" in
        nam5)
            COMPUTE_REGION="us-central1"
            INFERRED_MULTI_REGION="nam5"
            ;;
        nam7)
            COMPUTE_REGION="us-central1"
            INFERRED_MULTI_REGION="nam7"
            ;;
        eur3)
            COMPUTE_REGION="europe-west1"
            INFERRED_MULTI_REGION="eur3"
            ;;
        us-central)
            COMPUTE_REGION="us-central1"
            INFERRED_MULTI_REGION="nam5"
            ;;
        europe-west)
            COMPUTE_REGION="europe-west1"
            INFERRED_MULTI_REGION="eur3"
            ;;
        *)
            if is_single_region "$input_region"; then
                COMPUTE_REGION="$input_region"
            else
                error "Unsupported --source-region '$input_region'. Cloud Functions, Cloud Run, and Dataflow require a single compute region (e.g., us-central1, europe-west1) or a supported Firestore multi-region (nam5, nam7, eur3). Pass a single compute region to --source-region and specify the source database location with --trigger-location."
            fi
            ;;
    esac

    if [[ -n "$INFERRED_MULTI_REGION" ]]; then
        log "Source region '$input_region' is a multi-region; using co-located compute region '$COMPUTE_REGION' for Cloud Functions, Cloud Run, and Dataflow."
    fi
}

detect_source_db_location() {
    local detected
    detected=$(gcloud firestore databases describe \
        --project="$SOURCE_PROJECT" \
        --database="$SOURCE_DB" \
        --format="value(locationId)" 2>/dev/null || true)
    detected=$(printf '%s' "$detected" | tr -d '[:space:]')
    if [[ -n "$detected" ]]; then
        normalize_trigger_location "$detected"
    fi
}

get_db_edition() {
    local project="$1"
    local db="$2"
    local edition
    edition=$(gcloud firestore databases describe \
        --project="$project" \
        --database="$db" \
        --format="value(databaseEdition)" 2>/dev/null || true)
    edition=$(printf '%s' "$edition" | tr -d '[:space:]')
    if [[ -z "$edition" ]]; then
        echo "STANDARD"
    else
        echo "$edition"
    fi
}

# Queries Firestore TrueTime via a read-only batchGet on a probe document path in the destination
# database (empty :commit omits commitTime). Works on both Standard and Enterprise with zero writes.
# Passes the Bearer token via curl stdin config so credentials never appear in argv/ps/logs.
get_firestore_server_time() {
    local token probe_doc response server_time
    token=$(gcloud auth print-access-token)
    if [[ -z "$token" ]]; then
        error "Failed to acquire access token to query Firestore server time."
    fi
    probe_doc="projects/${DEST_PROJECT}/databases/${DEST_DB}/documents/_ShadowJournal/sync_clock_probe"
    response=$(curl -fsS --config - \
        -X POST \
        -H "Content-Type: application/json" \
        -d "{\"documents\":[\"${probe_doc}\"]}" \
        "https://firestore.googleapis.com/v1/projects/${DEST_PROJECT}/databases/${DEST_DB}/documents:batchGet" <<EOF
header = "Authorization: Bearer ${token}"
EOF
    ) || error "Failed to query Firestore TrueTime via batchGet on ${DEST_PROJECT}/${DEST_DB}."

    server_time=$(python3 -c '
import json, sys
data = json.loads(sys.stdin.read())
ts = ""
if isinstance(data, list) and data and isinstance(data[0], dict):
    ts = data[0].get("readTime", "")
elif isinstance(data, dict):
    ts = data.get("readTime", "")
if not ts:
    sys.exit(1)
print(ts)
' <<< "$response") || error "Firestore batchGet response did not contain readTime: $response"

    echo "$server_time"
}

iso_add_seconds() {
    python3 -c '
import datetime, sys
ts = sys.argv[1].replace("Z", "+00:00")
delta = int(sys.argv[2])
dt = datetime.datetime.fromisoformat(ts).astimezone(datetime.timezone.utc)
out = dt + datetime.timedelta(seconds=delta)
print(out.strftime("%Y-%m-%dT%H:%M:%SZ"))
' "$1" "$2"
}

iso_diff_seconds() {
    python3 -c '
import datetime, math, sys
a = datetime.datetime.fromisoformat(sys.argv[1].replace("Z", "+00:00")).astimezone(datetime.timezone.utc)
b = datetime.datetime.fromisoformat(sys.argv[2].replace("Z", "+00:00")).astimezone(datetime.timezone.utc)
print(math.ceil((a - b).total_seconds()))
' "$1" "$2"
}

# --- Argument Parsing ---

if [[ "$#" -lt 1 ]]; then
    usage
fi

COMMAND=$1
shift

SOURCE_PROJECT=""
SOURCE_DB=""
SOURCE_REGION="${SOURCE_REGION:-${REGION:-}}"
TRIGGER_LOCATION="${TRIGGER_LOCATION:-}"
DEST_PROJECT=""
DEST_DB=""
WORKERS=5
MAX_WORKERS=""
WORKER_MACHINE_TYPE=""
USE_PUBLIC_IPS=true
ASYNC_BULK_DELETE=false

while [[ "$#" -gt 0 ]]; do
    case $1 in
        --source-project) [[ "$#" -lt 2 ]] && error "Missing value for $1"; SOURCE_PROJECT="$2"; shift ;;
        --source-project=*) SOURCE_PROJECT="${1#*=}" ;;
        --source-db) [[ "$#" -lt 2 ]] && error "Missing value for $1"; SOURCE_DB="$2"; shift ;;
        --source-db=*) SOURCE_DB="${1#*=}" ;;
        --source-region) [[ "$#" -lt 2 ]] && error "Missing value for $1"; SOURCE_REGION="$2"; shift ;;
        --source-region=*) SOURCE_REGION="${1#*=}" ;;
        --trigger-location) [[ "$#" -lt 2 ]] && error "Missing value for $1"; TRIGGER_LOCATION="$2"; shift ;;
        --trigger-location=*) TRIGGER_LOCATION="${1#*=}" ;;
        --dest-project) [[ "$#" -lt 2 ]] && error "Missing value for $1"; DEST_PROJECT="$2"; shift ;;
        --dest-project=*) DEST_PROJECT="${1#*=}" ;;
        --dest-db) [[ "$#" -lt 2 ]] && error "Missing value for $1"; DEST_DB="$2"; shift ;;
        --dest-db=*) DEST_DB="${1#*=}" ;;
        --workers) [[ "$#" -lt 2 ]] && error "Missing value for $1"; WORKERS="$2"; shift ;;
        --workers=*) WORKERS="${1#*=}" ;;
        --max-workers) [[ "$#" -lt 2 ]] && error "Missing value for $1"; MAX_WORKERS="$2"; shift ;;
        --max-workers=*) MAX_WORKERS="${1#*=}" ;;
        --worker-machine-type) [[ "$#" -lt 2 ]] && error "Missing value for $1"; WORKER_MACHINE_TYPE="$2"; shift ;;
        --worker-machine-type=*) WORKER_MACHINE_TYPE="${1#*=}" ;;
        --no-use-public-ips) USE_PUBLIC_IPS=false ;;
        --async) ASYNC_BULK_DELETE=true ;;
        -h|--help) usage ;;
        *) echo "Unknown parameter passed: $1"; usage ;;
    esac
    shift
done

# --- Core Logic ---

run_migration() {
    [[ -z "$SOURCE_PROJECT" || -z "$SOURCE_DB" || -z "$SOURCE_REGION" || -z "$DEST_PROJECT" || -z "$DEST_DB" ]] && usage

    if [[ "$SOURCE_PROJECT" == "$DEST_PROJECT" && "$SOURCE_DB" == "$DEST_DB" ]]; then
        error "Source and destination databases must differ ($SOURCE_PROJECT / $SOURCE_DB)."
    fi

    if ! [[ "$WORKERS" =~ ^[1-9][0-9]*$ ]]; then
        error "--workers must be a positive integer (got '$WORKERS')."
    fi
    if [[ -z "$MAX_WORKERS" ]]; then
        MAX_WORKERS=$(( WORKERS > 100 ? WORKERS : 100 ))
    fi
    if ! [[ "$MAX_WORKERS" =~ ^[1-9][0-9]*$ ]]; then
        error "--max-workers must be a positive integer (got '$MAX_WORKERS')."
    fi
    if [[ "$MAX_WORKERS" -lt "$WORKERS" ]]; then
        error "--max-workers ($MAX_WORKERS) must be greater than or equal to --workers ($WORKERS)."
    fi
    if [[ -n "$WORKER_MACHINE_TYPE" ]] && ! [[ "$WORKER_MACHINE_TYPE" =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ ]]; then
        error "Invalid --worker-machine-type '$WORKER_MACHINE_TYPE'."
    fi

    resolve_compute_region "$SOURCE_REGION"

    log "Checking source database edition..."
    SRC_EDITION=$(get_db_edition "$SOURCE_PROJECT" "$SOURCE_DB")
    if [[ "$SRC_EDITION" == "ENTERPRISE" ]]; then
        error "Source database '$SOURCE_PROJECT/$SOURCE_DB' is Enterprise Edition, which does not currently support PartitionQuery backfill."
    fi

    log "Verifying destination database '$DEST_PROJECT/$DEST_DB' exists..."
    if ! gcloud firestore databases describe \
        --project="$DEST_PROJECT" \
        --database="$DEST_DB" \
        --format="value(name)" >/dev/null 2>&1; then
        error "Destination Firestore database '$DEST_PROJECT/$DEST_DB' was not found or is not accessible. Create it first, for example: gcloud firestore databases create --project=\"$DEST_PROJECT\" --database=\"$DEST_DB\" --location=<REGION> --type=firestore-native --edition=standard"
    fi

    if [[ -n "$TRIGGER_LOCATION" ]]; then
        log "Using explicit Eventarc trigger location: $TRIGGER_LOCATION"
    else
        log "Detecting source Firestore database location for Eventarc trigger..."
        DETECTED_LOCATION=$(detect_source_db_location)
        if [[ -n "$DETECTED_LOCATION" ]]; then
            TRIGGER_LOCATION="$DETECTED_LOCATION"
            log "Auto-detected source database location for Eventarc trigger: $TRIGGER_LOCATION"
        elif [[ -n "$INFERRED_MULTI_REGION" ]]; then
            TRIGGER_LOCATION="$INFERRED_MULTI_REGION"
            log "Warning: Could not auto-detect source database location; using '$TRIGGER_LOCATION' inferred from --source-region."
        else
            TRIGGER_LOCATION="$COMPUTE_REGION"
            log "Warning: Could not auto-detect source database location; defaulting --trigger-location to '$TRIGGER_LOCATION'. If your source database is in a multi-region (e.g., nam5, nam7, eur3), pass --trigger-location explicitly."
        fi
    fi

    log "Starting configuration and migration run (compute region: $COMPUTE_REGION, trigger location: $TRIGGER_LOCATION)..."

    # 1. IAM Permissions Confirmation
    DEST_PROJECT_NUMBER=$(gcloud projects describe "$DEST_PROJECT" --format="value(projectNumber)")
    COMPUTE_SA="${DEST_PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

    log "This tool requires the following IAM permissions:"
    log " - Destination Compute Service Account ($COMPUTE_SA) must have 'roles/datastore.viewer' on Source Project ($SOURCE_PROJECT)."

    local granted_dest_sa_src_viewer=false
    if confirm "Would you like to grant this permission now?"; then
        gcloud projects add-iam-policy-binding "$SOURCE_PROJECT" \
            --member="serviceAccount:${COMPUTE_SA}" \
            --role="roles/datastore.viewer" \
            --condition=None --format=none --quiet
        granted_dest_sa_src_viewer=true
    else
        log "Continuing, assuming permissions are already set."
    fi

    # Grant permission for Source SA on Dest Project (and Source read for __fields_dropped__ hydration)
    SOURCE_PROJECT_NUMBER=$(gcloud projects describe "$SOURCE_PROJECT" --format="value(projectNumber)")
    SOURCE_COMPUTE_SA="${SOURCE_PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

    log "This tool also requires the following IAM permissions for the Live Sink:"
    log " - Source Compute Service Account ($SOURCE_COMPUTE_SA) must have 'roles/datastore.user' on Destination Project ($DEST_PROJECT) and 'roles/datastore.viewer' on Source Project ($SOURCE_PROJECT)."

    if confirm "Would you like to grant these permissions now?"; then
        gcloud projects add-iam-policy-binding "$DEST_PROJECT" \
            --member="serviceAccount:${SOURCE_COMPUTE_SA}" \
            --role="roles/datastore.user" \
            --condition=None --format=none --quiet
        if [[ "$SOURCE_COMPUTE_SA" != "$COMPUTE_SA" || "$granted_dest_sa_src_viewer" != "true" ]]; then
            gcloud projects add-iam-policy-binding "$SOURCE_PROJECT" \
                --member="serviceAccount:${SOURCE_COMPUTE_SA}" \
                --role="roles/datastore.viewer" \
                --condition=None --format=none --quiet
        fi
    else
        log "Continuing, assuming permissions are already set."
    fi

    # 2. Check Destination Database edition for Indexing
    log "Checking destination database edition..."
    DB_EDITION=$(get_db_edition "$DEST_PROJECT" "$DEST_DB")

    if [[ "$DB_EDITION" == "STANDARD" ]]; then
        log "Destination is Standard/Native. Configuring index exclusions for _ShadowJournal..."
        if confirm "Proceed with creating index exclusions for 'hwm'?"; then
            gcloud firestore indexes fields update hwm \
                --collection-group="_ShadowJournal" \
                --project="$DEST_PROJECT" \
                --database="$DEST_DB" \
                --disable-indexes --quiet || log "Warning: Could not set hwm exclusion. It might already exist."
        fi
    fi

    # 2.5. Deploy Log-Based Metrics for monitoring
    log "Deploying Log-Based Metrics to Source Project ($SOURCE_PROJECT)..."
    gcloud logging metrics create migration_doc_count \
        --config-from-file=functions-java/monitoring/metric-doc-count.json \
        --project="$SOURCE_PROJECT" \
        --quiet || log "Warning: Could not create metric 'migration_doc_count'. It may already exist."

    gcloud logging metrics create migration_lag_ms \
        --config-from-file=functions-java/monitoring/metric-lag-ms.json \
        --project="$SOURCE_PROJECT" \
        --quiet || log "Warning: Could not create metric 'migration_lag_ms'. It may already exist."

    gcloud logging metrics create migration_potential_lag_ms \
        --config-from-file=functions-java/monitoring/metric-potential-lag-ms.json \
        --project="$SOURCE_PROJECT" \
        --quiet || log "Warning: Could not create metric 'migration_potential_lag_ms'. It may already exist."

    # Build fat jar locally
    log "Building Fat JAR..."
    mvn clean package -Pshade -pl functions-java -am -DskipTests -q || error "Failed to build fat jar."

    # Create staging directory in workspace for deployment
    STAGING_DIR="staging-deploy"
    mkdir -p "$STAGING_DIR"
    cp functions-java/target/firestore-migration-functions-1.0-SNAPSHOT-shaded.jar "$STAGING_DIR/function.jar"

    # 3. Deploy Live Stream Sink (Cloud Function) in explicit HOLD mode while Eventarc propagates
    log "Deploying Live Journal Sink (Cloud Function) in HOLD mode (region: $COMPUTE_REGION, trigger location: $TRIGGER_LOCATION)..."

    gcloud functions deploy firestore-migration-sink \
        --project="$SOURCE_PROJECT" \
        --runtime=java17 \
        --source "$STAGING_DIR" \
        --trigger-event-filters="type=google.cloud.firestore.document.v1.written,database=$SOURCE_DB" \
        --entry-point=com.google.cloud.firestore.migration.LiveSinkFunction \
        --set-env-vars="DEST_PROJECT=$DEST_PROJECT,DEST_DB=$DEST_DB,SYNC_START=HOLD" \
        --region="$COMPUTE_REGION" \
        --trigger-location="$TRIGGER_LOCATION" \
        --timeout=300s \
        --gen2 --quiet \
        --retry \
        --concurrency=50 \
        --max-instances=250 \
        --cpu=4 \
        --memory=4Gi

    cleanup_staging

    # Anchor SYNC_START to Firestore TrueTime (10 minutes ahead) so Eventarc trigger propagation
    # and the Cloud Run env-var revision rollout finish strictly before SYNC_START.
    SERVER_NOW=$(get_firestore_server_time)
    SYNC_START=$(iso_add_seconds "$SERVER_NOW" 600)
    log "Firestore server time: $SERVER_NOW -> picked SYNC_START: $SYNC_START (+10m)"

    log "Pushing SYNC_START to Cloud Run Live Sink..."
    gcloud run services update firestore-migration-sink \
        --project="$SOURCE_PROJECT" \
        --region="$COMPUTE_REGION" \
        --update-env-vars="SYNC_START=$SYNC_START" \
        --quiet

    # Verify Rev2 finished deploying strictly before SYNC_START in Firestore TrueTime.
    AFTER_UPDATE_TIME=$(get_firestore_server_time)
    MARGIN_BEFORE_SYNC=$(iso_diff_seconds "$SYNC_START" "$AFTER_UPDATE_TIME")
    if [[ "$MARGIN_BEFORE_SYNC" -le 0 ]]; then
        log "Warning: Cloud Run revision rollout exceeded initial SYNC_START window; advancing SYNC_START by +10m..."
        SYNC_START=$(iso_add_seconds "$AFTER_UPDATE_TIME" 600)
        gcloud run services update firestore-migration-sink \
            --project="$SOURCE_PROJECT" \
            --region="$COMPUTE_REGION" \
            --update-env-vars="SYNC_START=$SYNC_START" \
            --quiet
        AFTER_UPDATE_TIME=$(get_firestore_server_time)
    fi

    # Wait until Firestore TrueTime is strictly 2 minutes past SYNC_START before launching Dataflow.
    BACKFILL_START_TARGET=$(iso_add_seconds "$SYNC_START" 120)
    log "Waiting until Firestore server time reaches $BACKFILL_START_TARGET (SYNC_START + 2m) before starting backfill..."
    CURRENT_SERVER_TIME="$AFTER_UPDATE_TIME"
    while true; do
        SLEEP_SEC=$(iso_diff_seconds "$BACKFILL_START_TARGET" "$CURRENT_SERVER_TIME")
        if [[ "$SLEEP_SEC" -le 0 ]]; then
            break
        fi
        log "Waiting ${SLEEP_SEC}s for Firestore server time ($CURRENT_SERVER_TIME) to pass $BACKFILL_START_TARGET..."
        sleep "$SLEEP_SEC"
        NEXT_SERVER_TIME=$(get_firestore_server_time)
        # Guard against non-advancing stubbed clocks in unit tests
        if [[ "$NEXT_SERVER_TIME" == "$CURRENT_SERVER_TIME" ]]; then
            break
        fi
        CURRENT_SERVER_TIME="$NEXT_SERVER_TIME"
    done

    # 4. Start Dataflow Backfill
    log "Running Dataflow Backfill using exec:java (workers: $WORKERS, maxWorkers: $MAX_WORKERS${WORKER_MACHINE_TYPE:+, machineType: $WORKER_MACHINE_TYPE})..."
    mvn install -pl dataflow -am -DskipTests -q || error "Failed to compile Dataflow pipeline."
    local dataflow_args=(
        "--project=\"$DEST_PROJECT\""
        "--firestoreProject=\"$SOURCE_PROJECT\""
        "--firestoreDb=\"$SOURCE_DB\""
        "--sourceProject=\"$SOURCE_PROJECT\""
        "--sourceDatabase=\"$SOURCE_DB\""
        "--destinationProject=\"$DEST_PROJECT\""
        "--destinationDatabase=\"$DEST_DB\""
        "--runner=DataflowRunner"
        "--experiments=use_runner_v2"
        "--numWorkers=\"$WORKERS\""
        "--maxNumWorkers=\"$MAX_WORKERS\""
        "--region=\"$COMPUTE_REGION\""
    )
    if [[ -n "$WORKER_MACHINE_TYPE" ]]; then
        dataflow_args+=("--workerMachineType=\"$WORKER_MACHINE_TYPE\"")
    fi
    if [[ "$USE_PUBLIC_IPS" == "false" ]]; then
        dataflow_args+=("--usePublicIps=false")
    fi
    mvn exec:java -pl dataflow \
        -Dexec.mainClass="com.google.cloud.firestore.migration.FirestoreMigrationPipeline" \
        -Dexec.args="${dataflow_args[*]}"

    log "Migration run initiated asynchronously. Monitor progress with: gcloud dataflow jobs list --project=\"$DEST_PROJECT\" --region=\"$COMPUTE_REGION\""
}

cleanup_migration() {
    if [[ -z "$SOURCE_PROJECT" ]]; then
        error "--source-project is required for cleanup so Eventarc triggers and the Live Sink function are cleaned up in the correct project."
    fi
    [[ -z "$SOURCE_REGION" || -z "$DEST_PROJECT" || -z "$DEST_DB" ]] && usage

    resolve_compute_region "$SOURCE_REGION"

    log "Checking for active Dataflow backfill jobs in $DEST_PROJECT ($COMPUTE_REGION)..."
    ACTIVE_DF_JOBS=$(gcloud dataflow jobs list \
        --project="$DEST_PROJECT" \
        --region="$COMPUTE_REGION" \
        --status=active \
        --filter="name:firestoremigrationpipeline" \
        --format="value(id,name,state)" 2>/dev/null || true)
    if [[ -n "$ACTIVE_DF_JOBS" ]]; then
        log "WARNING: Active Dataflow backfill job(s) detected in $DEST_PROJECT ($COMPUTE_REGION):"
        echo "$ACTIVE_DF_JOBS" >&2
        log "WARNING: Ensure the Dataflow backfill job has completely finished before cleaning up _ShadowJournal; deleting _ShadowJournal while Dataflow or Live Sink writes are still in flight can allow stale overwrites."
        if ! confirm "Active Dataflow job(s) found. Continue with cleanup anyway?"; then
            log "Aborting cleanup."
            exit 1
        fi
    else
        log "NOTE: Ensure any Dataflow backfill jobs for this migration have completely finished before deleting _ShadowJournal."
    fi

    local eventarc_list_location=""
    if [[ -n "$TRIGGER_LOCATION" ]]; then
        eventarc_list_location="$TRIGGER_LOCATION"
        log "Using explicit Eventarc trigger location for cleanup: $eventarc_list_location"
    elif [[ -n "$SOURCE_DB" ]]; then
        log "Detecting source Firestore database location for Eventarc trigger cleanup..."
        DETECTED_LOCATION=$(detect_source_db_location)
        if [[ -n "$DETECTED_LOCATION" ]]; then
            TRIGGER_LOCATION="$DETECTED_LOCATION"
            eventarc_list_location="$TRIGGER_LOCATION"
            log "Auto-detected source database location for Eventarc trigger cleanup: $eventarc_list_location"
        elif [[ -n "$INFERRED_MULTI_REGION" ]]; then
            TRIGGER_LOCATION="$INFERRED_MULTI_REGION"
            eventarc_list_location="$TRIGGER_LOCATION"
        else
            eventarc_list_location="-"
        fi
    elif [[ -n "$INFERRED_MULTI_REGION" ]]; then
        TRIGGER_LOCATION="$INFERRED_MULTI_REGION"
        eventarc_list_location="$TRIGGER_LOCATION"
    else
        eventarc_list_location="-"
    fi

    log "Starting cleanup for $DEST_PROJECT / $DEST_DB (compute region: $COMPUTE_REGION, trigger location filter: $eventarc_list_location)..."

    log "Checking for Eventarc triggers..."
    TRIGGERS=$(gcloud eventarc triggers list \
        --project="$SOURCE_PROJECT" \
        --location="$eventarc_list_location" \
        --filter="(destination.cloudRun.service=firestore-migration-sink AND destination.cloudRun.region=$COMPUTE_REGION) OR destination.cloudFunction=projects/$SOURCE_PROJECT/locations/$COMPUTE_REGION/functions/firestore-migration-sink" \
        --format="value(name)" 2>/dev/null || true)
    if [[ -n "$TRIGGERS" ]]; then
        if confirm "Delete Eventarc triggers associated with firestore-migration-sink?"; then
            while IFS= read -r TRIGGER; do
                [[ -z "$TRIGGER" ]] && continue
                local trigger_id="$TRIGGER"
                local trigger_loc="${TRIGGER_LOCATION:-$COMPUTE_REGION}"
                if [[ "$TRIGGER" =~ ^projects/[^/]+/locations/([^/]+)/triggers/([^/]+)$ ]]; then
                    trigger_loc="${BASH_REMATCH[1]}"
                    trigger_id="${BASH_REMATCH[2]}"
                fi
                log "Deleting trigger $trigger_id in location $trigger_loc..."
                gcloud eventarc triggers delete "$trigger_id" \
                    --project="$SOURCE_PROJECT" \
                    --location="$trigger_loc" \
                    --quiet || log "Warning: Could not delete trigger $trigger_id"
            done <<< "$TRIGGERS"
        fi
    fi

    if confirm "Delete the Live Journal Sink (Cloud Function)?"; then
        gcloud functions delete firestore-migration-sink --project="$SOURCE_PROJECT" --region="$COMPUTE_REGION" --gen2 --quiet || log "Function not found, skipping."
    fi

    log "Checking for Log-Based Metrics..."
    if gcloud logging metrics describe migration_doc_count --project="$SOURCE_PROJECT" &>/dev/null; then
        if confirm "Delete Log-Based Metric 'migration_doc_count'?"; then
            gcloud logging metrics delete migration_doc_count --project="$SOURCE_PROJECT" --quiet
        fi
    fi
    if gcloud logging metrics describe migration_lag_ms --project="$SOURCE_PROJECT" &>/dev/null; then
        if confirm "Delete Log-Based Metric 'migration_lag_ms'?"; then
            gcloud logging metrics delete migration_lag_ms --project="$SOURCE_PROJECT" --quiet
        fi
    fi
    if gcloud logging metrics describe migration_potential_lag_ms --project="$SOURCE_PROJECT" &>/dev/null; then
        if confirm "Delete Log-Based Metric 'migration_potential_lag_ms'?"; then
            gcloud logging metrics delete migration_potential_lag_ms --project="$SOURCE_PROJECT" --quiet
        fi
    fi

    log "Checking destination database edition..."
    DB_EDITION=$(get_db_edition "$DEST_PROJECT" "$DEST_DB")

    if [[ "$DB_EDITION" == "ENTERPRISE" ]]; then
        log "Destination database is Enterprise edition. Please manually perform a drop collection for '_ShadowJournal' rather than initiating bulk-delete."
    else
        if confirm "Delete all documents in the '_ShadowJournal' collection group?"; then
            local bulk_delete_args=(
                --collection-ids="_ShadowJournal"
                --project="$DEST_PROJECT"
                --database="$DEST_DB"
                --quiet
            )
            if [[ "$ASYNC_BULK_DELETE" == "true" ]]; then
                log "Starting asynchronous bulk delete of _ShadowJournal collection group..."
                bulk_delete_args+=(--async)
            else
                log "Performing bulk delete of _ShadowJournal collection group (pass --async to return immediately)..."
            fi
            gcloud alpha firestore bulk-delete "${bulk_delete_args[@]}"
            if [[ "$ASYNC_BULK_DELETE" == "true" ]]; then
                log "Monitor bulk-delete progress with: gcloud firestore operations list --project=\"$DEST_PROJECT\" --database=\"$DEST_DB\""
            fi
        fi
    fi

    log "Cleanup complete."
}

# --- Execution ---

case "$COMMAND" in
    run) run_migration ;;
    cleanup) cleanup_migration ;;
    *) usage ;;
esac
