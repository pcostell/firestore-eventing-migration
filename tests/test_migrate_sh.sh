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

# Automated test suite for migrate.sh multi-region and --trigger-location handling.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
MIGRATE_SH="$REPO_ROOT/migrate.sh"

TMP_ROOT="$(mktemp -d /tmp/test-migrate-sh.XXXXXX)"
trap 'rm -rf "$TMP_ROOT"' EXIT

STUB_BIN="$TMP_ROOT/bin"
WORKDIR="$TMP_ROOT/workdir"
mkdir -p "$STUB_BIN" "$WORKDIR/functions-java/monitoring"

# Minimal placeholder metric configs for workdir parity
touch "$WORKDIR/functions-java/monitoring/metric-doc-count.json"
touch "$WORKDIR/functions-java/monitoring/metric-lag-ms.json"
touch "$WORKDIR/functions-java/monitoring/metric-potential-lag-ms.json"

# Stub sleep so migrate.sh run tests execute instantaneously
cat <<'EOF' > "$STUB_BIN/sleep"
#!/bin/bash
exit 0
EOF
chmod +x "$STUB_BIN/sleep"

# Stub mvn that logs invocations and produces the expected shaded jar
cat <<'EOF' > "$STUB_BIN/mvn"
#!/bin/bash
echo "mvn $*" >> "$TEST_LOG"
if [[ "$*" == *"package"* && "$*" == *"functions-java"* ]]; then
    mkdir -p functions-java/target
    touch functions-java/target/firestore-migration-functions-1.0-SNAPSHOT-shaded.jar
fi
exit 0
EOF
chmod +x "$STUB_BIN/mvn"

# Stub curl to simulate Firestore TrueTime Commit RPC and verify Bearer token is passed via stdin config
cat <<'EOF' > "$STUB_BIN/curl"
#!/bin/bash
echo "curl $*" >> "$TEST_LOG"
for arg in "$@"; do
    if [[ "$arg" == *"Authorization:"* || "$arg" == *"Bearer "* ]]; then
        echo "STUB_ERROR: curl received Authorization header on command line instead of --config stdin" >&2
        exit 99
    fi
done
# Consume stdin config and verify Authorization header was provided via stdin
STDIN_CFG=$(cat || true)
if [[ "$STDIN_CFG" != *"Authorization: Bearer"* ]]; then
    echo "STUB_ERROR: curl stdin config missing Authorization header" >&2
    exit 98
fi
# Advance simulated server time on each call so wait loop completes cleanly
COUNTER_FILE="${TMP_ROOT}/curl_time_step"
STEP=0
if [[ -f "$COUNTER_FILE" ]]; then
    STEP=$(cat "$COUNTER_FILE")
fi
echo $((STEP + 1)) > "$COUNTER_FILE"
if [[ "$STEP" -eq 0 ]]; then
    echo '[{"missing":"projects/dst-proj/databases/dst-db/documents/_ShadowJournal/sync_clock_probe","readTime":"2026-06-01T12:00:00.123456Z"}]'
elif [[ "$STEP" -eq 1 ]]; then
    echo '[{"missing":"projects/dst-proj/databases/dst-db/documents/_ShadowJournal/sync_clock_probe","readTime":"2026-06-01T12:01:00.123456Z"}]'
else
    echo '[{"missing":"projects/dst-proj/databases/dst-db/documents/_ShadowJournal/sync_clock_probe","readTime":"2026-06-01T12:15:00.123456Z"}]'
fi
exit 0
EOF
chmod +x "$STUB_BIN/curl"

# Stub gcloud that logs invocations and enforces real GCP CLI & API invariants
cat <<'EOF' > "$STUB_BIN/gcloud"
#!/bin/bash
echo "gcloud $*" >> "$TEST_LOG"

is_single_region() {
    [[ "$1" =~ ^[a-z]+-[a-z]+[0-9]+$ ]]
}

case "$1 ${2:-} ${3:-}" in
    "auth print-access-token"*)
        echo "stub-access-token"
        exit 0
        ;;
    "projects describe "*)
        echo "123456789012"
        exit 0
        ;;
    "dataflow jobs list"*)
        if [[ -n "${STUB_ACTIVE_DATAFLOW_JOBS:-}" ]]; then
            printf '%b\n' "$STUB_ACTIVE_DATAFLOW_JOBS"
        fi
        exit 0
        ;;
    "firestore databases describe"*)
        db=""
        proj=""
        fmt=""
        for arg in "$@"; do
            case "$arg" in
                --project=*) proj="${arg#*=}" ;;
                --database=*) db="${arg#*=}" ;;
                --format=*) fmt="${arg#*=}" ;;
            esac
        done
        if [[ "$fmt" == "value(name)" ]]; then
            if [[ "${STUB_DEST_DB_MISSING:-false}" == "true" ]]; then
                echo "ERROR: NOT_FOUND: Database does not exist" >&2
                exit 1
            fi
            echo "projects/${proj}/databases/${db}"
            exit 0
        fi
        if [[ "$fmt" == "value(locationId)" ]]; then
            if [[ "${STUB_DESCRIBE_FAIL:-false}" == "true" ]]; then
                echo "ERROR: permission denied" >&2
                exit 1
            fi
            echo "${STUB_SRC_LOCATION_ID:-us-central1}"
            exit 0
        fi
        if [[ "$fmt" == "value(databaseEdition)" ]]; then
            if [[ "$proj" == "src-proj" || "$db" == "enterprise-src-db" ]]; then
                echo "${STUB_SRC_EDITION:-STANDARD}"
            else
                echo "${STUB_DEST_EDITION:-STANDARD}"
            fi
            exit 0
        fi
        echo "{\"databaseEdition\": \"${STUB_DEST_EDITION:-STANDARD}\"}"
        exit 0
        ;;
    "functions deploy "*)
        region=""
        trigger_loc=""
        for arg in "$@"; do
            case "$arg" in
                --region=*) region="${arg#*=}" ;;
                --trigger-location=*) trigger_loc="${arg#*=}" ;;
            esac
        done
        if [[ -z "$region" ]] || ! is_single_region "$region"; then
            echo "STUB_ERROR: gcloud functions deploy received invalid non-regional --region='$region'" >&2
            exit 91
        fi
        if [[ -z "$trigger_loc" ]]; then
            echo "STUB_ERROR: gcloud functions deploy missing --trigger-location" >&2
            exit 92
        fi
        exit 0
        ;;
    "functions delete "*)
        region=""
        for arg in "$@"; do
            case "$arg" in
                --region=*) region="${arg#*=}" ;;
            esac
        done
        if [[ -z "$region" ]] || ! is_single_region "$region"; then
            echo "STUB_ERROR: gcloud functions delete received invalid non-regional --region='$region'" >&2
            exit 93
        fi
        exit 0
        ;;
    "run services update"*)
        region=""
        for arg in "$@"; do
            case "$arg" in
                --region=*) region="${arg#*=}" ;;
            esac
        done
        if [[ -z "$region" ]] || ! is_single_region "$region"; then
            echo "STUB_ERROR: gcloud run services update received invalid non-regional --region='$region'" >&2
            exit 94
        fi
        exit 0
        ;;
    "eventarc triggers list"*)
        loc=""
        for arg in "$@"; do
            case "$arg" in
                --region|--region=*)
                    echo "STUB_ERROR: gcloud eventarc triggers list does not accept --region" >&2
                    exit 95
                    ;;
                --location=*) loc="${arg#*=}" ;;
            esac
        done
        if [[ -z "$loc" ]]; then
            echo "STUB_ERROR: gcloud eventarc triggers list missing --location" >&2
            exit 96
        fi
        if [[ -n "${STUB_EVENTARC_TRIGGERS:-}" ]]; then
            printf '%b\n' "$STUB_EVENTARC_TRIGGERS"
        fi
        exit 0
        ;;
    "eventarc triggers delete"*)
        loc=""
        for arg in "$@"; do
            case "$arg" in
                --region|--region=*)
                    echo "STUB_ERROR: gcloud eventarc triggers delete does not accept --region" >&2
                    exit 97
                    ;;
                --location=*) loc="${arg#*=}" ;;
            esac
        done
        if [[ -z "$loc" ]]; then
            echo "STUB_ERROR: gcloud eventarc triggers delete missing --location" >&2
            exit 98
        fi
        exit 0
        ;;
    "logging metrics describe"*)
        exit 0
        ;;
    *)
        exit 0
        ;;
esac
EOF
chmod +x "$STUB_BIN/gcloud"

PASS_COUNT=0
FAIL_COUNT=0
CURRENT_TEST=""

start_test() {
    CURRENT_TEST="$1"
    export TMP_ROOT
    export TEST_LOG="$TMP_ROOT/cmd.log"
    : > "$TEST_LOG"
    rm -f "$TMP_ROOT/curl_time_step"
    rm -rf "$WORKDIR/staging-deploy" "$WORKDIR/functions-java/target"
    unset STUB_SRC_LOCATION_ID STUB_SRC_EDITION STUB_DEST_EDITION STUB_DESCRIBE_FAIL STUB_DEST_DB_MISSING STUB_EVENTARC_TRIGGERS STUB_ACTIVE_DATAFLOW_JOBS
    unset SOURCE_REGION REGION TRIGGER_LOCATION
}

pass_test() {
    echo "PASS: $CURRENT_TEST"
    PASS_COUNT=$((PASS_COUNT + 1))
}

fail_test() {
    local msg="$1"
    echo "FAIL: $CURRENT_TEST -- $msg" >&2
    if [[ -f "${TEST_LOG:-}" ]]; then
        echo "--- Recorded commands ---" >&2
        cat "$TEST_LOG" >&2
        echo "-------------------------" >&2
    fi
    FAIL_COUNT=$((FAIL_COUNT + 1))
}

assert_log_contains() {
    local pattern="$1"
    local desc="$2"
    if ! grep -Fq -- "$pattern" "$TEST_LOG"; then
        fail_test "Expected command log to contain [$pattern] ($desc)"
        return 1
    fi
}

assert_log_not_contains() {
    local pattern="$1"
    local desc="$2"
    if grep -Fq -- "$pattern" "$TEST_LOG"; then
        fail_test "Expected command log NOT to contain [$pattern] ($desc)"
        return 1
    fi
}

assert_line_matches() {
    local prefix="$1"
    local required="$2"
    local desc="$3"
    if ! grep -F -- "$prefix" "$TEST_LOG" | grep -Fq -- "$required"; then
        fail_test "Expected command starting with [$prefix] to contain [$required] ($desc)"
        return 1
    fi
}

run_migrate() {
    (
        cd "$WORKDIR"
        PATH="$STUB_BIN:$PATH" NON_INTERACTIVE=true "$MIGRATE_SH" "$@"
    )
}

# --- Test 0: Syntax check ---
start_test "Syntax check (bash -n migrate.sh)"
if bash -n "$MIGRATE_SH"; then
    pass_test
else
    fail_test "bash -n migrate.sh failed"
fi

# --- Test 1: Single-region DB (us-central1) run ---
start_test "Single-region DB (us-central1) run auto-detects trigger location"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --workers 2 >/dev/null; then
    assert_line_matches "gcloud firestore databases describe --project=src-proj --database=src-db" "--format=value(locationId)" "auto-detect source DB location" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=us-central1" "function region" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=us-central1" "trigger location" &&
    assert_line_matches "gcloud run services update firestore-migration-sink" "--region=us-central1" "cloud run region" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--region="us-central1"' "dataflow region" &&
    pass_test
else
    fail_test "migrate.sh run failed for single-region DB"
fi

# --- Test 2: Single-region DB (us-central1) cleanup ---
start_test "Single-region DB (us-central1) cleanup deletes trigger with --location and function with --region"
export STUB_EVENTARC_TRIGGERS="projects/src-proj/locations/us-central1/triggers/firestore-migration-sink-111"
if run_migrate cleanup \
    --source-project src-proj \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud eventarc triggers list" "--location=-" "list searches all locations when trigger-location/source-db omitted" &&
    assert_line_matches "gcloud eventarc triggers list" "destination.cloudRun.service=firestore-migration-sink AND destination.cloudRun.region=us-central1" "list filters by service and region" &&
    assert_line_matches "gcloud eventarc triggers delete firestore-migration-sink-111" "--location=us-central1" "delete uses --location=us-central1" &&
    assert_log_not_contains "eventarc triggers list --project=src-proj --region" "never pass --region to eventarc list" &&
    assert_line_matches "gcloud functions delete firestore-migration-sink" "--region=us-central1" "function delete region" &&
    pass_test
else
    fail_test "migrate.sh cleanup failed for single-region DB"
fi

# --- Test 3: Multi-region DB (nam5) with single-region --source-region us-central1 and NO --trigger-location ---
start_test "Multi-region DB (nam5) with --source-region us-central1 auto-detects --trigger-location=nam5"
export STUB_SRC_LOCATION_ID="nam5"
if run_migrate run \
    --source-project src-proj \
    --source-db nam5-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=us-central1" "function deployed to us-central1" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=nam5" "trigger deployed to nam5" &&
    assert_line_matches "gcloud run services update firestore-migration-sink" "--region=us-central1" "cloud run updated in us-central1" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--region="us-central1"' "dataflow launched in us-central1" &&
    pass_test
else
    fail_test "migrate.sh run failed for nam5 DB with --source-region us-central1"
fi

# --- Test 4: Multi-region DB (nam5) with --source-region nam5 directly ---
start_test "Multi-region DB (nam5) with --source-region nam5 maps compute to us-central1 and trigger to nam5"
export STUB_SRC_LOCATION_ID="nam5"
if run_migrate run \
    --source-project src-proj \
    --source-db nam5-db \
    --source-region nam5 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=us-central1" "function mapped to us-central1" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=nam5" "trigger in nam5" &&
    assert_line_matches "gcloud run services update firestore-migration-sink" "--region=us-central1" "cloud run mapped to us-central1" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--region="us-central1"' "dataflow mapped to us-central1" &&
    pass_test
else
    fail_test "migrate.sh run failed for --source-region nam5"
fi

# --- Test 5: Multi-region DB (eur3) with --source-region eur3 directly ---
start_test "Multi-region DB (eur3) with --source-region eur3 maps compute to europe-west1 and trigger to eur3"
export STUB_SRC_LOCATION_ID="eur3"
if run_migrate run \
    --source-project src-proj \
    --source-db eur3-db \
    --source-region eur3 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=europe-west1" "function mapped to europe-west1" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=eur3" "trigger in eur3" &&
    assert_line_matches "gcloud run services update firestore-migration-sink" "--region=europe-west1" "cloud run mapped to europe-west1" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--region="europe-west1"' "dataflow mapped to europe-west1" &&
    pass_test
else
    fail_test "migrate.sh run failed for --source-region eur3"
fi

# --- Test 6: Multi-region DB (nam7) with --source-region nam7 directly ---
start_test "Multi-region DB (nam7) with --source-region nam7 maps compute to us-central1 and trigger to nam7"
export STUB_SRC_LOCATION_ID="nam7"
if run_migrate run \
    --source-project src-proj \
    --source-db nam7-db \
    --source-region nam7 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=us-central1" "function mapped to us-central1" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=nam7" "trigger in nam7" &&
    assert_line_matches "gcloud run services update firestore-migration-sink" "--region=us-central1" "cloud run mapped to us-central1" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--region="us-central1"' "dataflow mapped to us-central1" &&
    pass_test
else
    fail_test "migrate.sh run failed for --source-region nam7"
fi

# --- Test 7: Explicit --trigger-location override on run (including --flag=value form) ---
start_test "Explicit --trigger-location override on run skips source DB describe and honors override"
export STUB_SRC_LOCATION_ID="should-not-be-used"
if run_migrate run \
    --source-project=src-proj \
    --source-db=eur3-db \
    --source-region=europe-west4 \
    --trigger-location=eur3 \
    --dest-project=dst-proj \
    --dest-db=dst-db >/dev/null; then
    assert_log_not_contains "--database=eur3-db --format=value(locationId)" "skips source DB describe when explicit" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=europe-west4" "explicit compute region honored" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=eur3" "explicit trigger location honored" &&
    assert_line_matches "gcloud run services update firestore-migration-sink" "--region=europe-west4" "cloud run uses europe-west4" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--region="europe-west4"' "dataflow uses europe-west4" &&
    pass_test
else
    fail_test "migrate.sh run failed with explicit --trigger-location"
fi

# --- Test 8: Fallback when source DB describe fails on multi-region --source-region ---
start_test "Fallback when source DB describe fails uses inferred multi-region"
export STUB_DESCRIBE_FAIL="true"
if run_migrate run \
    --source-project src-proj \
    --source-db nam5-db \
    --source-region nam5 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=us-central1" "compute region fallback" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=nam5" "inferred multi-region trigger fallback" &&
    pass_test
else
    fail_test "migrate.sh run failed during describe fallback"
fi

# --- Test 9a: Cleanup with multi-region --source-region nam5 ---
start_test "Cleanup with --source-region nam5 deletes trigger in nam5 and function in us-central1"
export STUB_EVENTARC_TRIGGERS="projects/src-proj/locations/nam5/triggers/firestore-migration-sink-nam5"
if run_migrate cleanup \
    --source-project src-proj \
    --source-region nam5 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud eventarc triggers list" "--location=nam5" "list queries nam5" &&
    assert_line_matches "gcloud eventarc triggers delete firestore-migration-sink-nam5" "--location=nam5" "delete uses --location=nam5" &&
    assert_line_matches "gcloud functions delete firestore-migration-sink" "--region=us-central1" "function deleted from us-central1" &&
    pass_test
else
    fail_test "migrate.sh cleanup failed for --source-region nam5"
fi

# --- Test 9b: Cleanup with explicit --trigger-location eur3 and --source-region europe-west4 ---
start_test "Cleanup with explicit --trigger-location eur3 and --source-region europe-west4"
export STUB_EVENTARC_TRIGGERS="projects/src-proj/locations/eur3/triggers/firestore-migration-sink-eur3"
if run_migrate cleanup \
    --source-project src-proj \
    --source-region europe-west4 \
    --trigger-location eur3 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud eventarc triggers list" "--location=eur3" "list uses explicit --location=eur3" &&
    assert_line_matches "gcloud eventarc triggers delete firestore-migration-sink-eur3" "--location=eur3" "delete uses --location=eur3" &&
    assert_line_matches "gcloud functions delete firestore-migration-sink" "--region=europe-west4" "function deleted from europe-west4" &&
    pass_test
else
    fail_test "migrate.sh cleanup failed with explicit --trigger-location"
fi

# --- Test 9c: Cleanup auto-detecting multi-region via --source-db ---
start_test "Cleanup with --source-db auto-detects multi-region trigger location"
export STUB_SRC_LOCATION_ID="eur3"
export STUB_EVENTARC_TRIGGERS="projects/src-proj/locations/eur3/triggers/firestore-migration-sink-auto"
if run_migrate cleanup \
    --source-project src-proj \
    --source-db eur3-db \
    --source-region europe-west1 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud firestore databases describe --project=src-proj --database=eur3-db" "--format=value(locationId)" "cleanup describes source DB" &&
    assert_line_matches "gcloud eventarc triggers list" "--location=eur3" "list uses auto-detected eur3" &&
    assert_line_matches "gcloud eventarc triggers delete firestore-migration-sink-auto" "--location=eur3" "delete uses eur3" &&
    assert_line_matches "gcloud functions delete firestore-migration-sink" "--region=europe-west1" "function deleted from europe-west1" &&
    pass_test
else
    fail_test "migrate.sh cleanup failed with --source-db auto-detection"
fi

# --- Test 9d: Cleanup with single-region --source-region only still finds & deletes nam5 multi-region trigger ---
start_test "Cleanup without --trigger-location or --source-db discovers and deletes multi-region trigger via --location=-"
export STUB_EVENTARC_TRIGGERS="projects/src-proj/locations/nam5/triggers/firestore-migration-sink-777\nprojects/src-proj/locations/us-central1/triggers/firestore-migration-sink-888"
if run_migrate cleanup \
    --source-project src-proj \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud eventarc triggers list" "--location=-" "wildcard location lookup" &&
    assert_line_matches "gcloud eventarc triggers delete firestore-migration-sink-777" "--location=nam5" "deletes nam5 trigger with actual location" &&
    assert_line_matches "gcloud eventarc triggers delete firestore-migration-sink-888" "--location=us-central1" "deletes us-central1 trigger with actual location" &&
    assert_line_matches "gcloud functions delete firestore-migration-sink" "--region=us-central1" "function deleted from us-central1" &&
    pass_test
else
    fail_test "migrate.sh cleanup failed on wildcard multi-region trigger discovery"
fi

# --- Test 10: Legacy App Engine multi-region aliases (us-central / europe-west) ---
start_test "Legacy App Engine location aliases normalize to nam5/us-central1 and eur3/europe-west1"
export STUB_SRC_LOCATION_ID="europe-west"
if run_migrate run \
    --source-project src-proj \
    --source-db default-db \
    --source-region europe-west \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=europe-west1" "europe-west mapped to europe-west1" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=eur3" "europe-west normalized to eur3" &&
    pass_test
else
    fail_test "migrate.sh run failed for legacy App Engine alias europe-west"
fi

# --- Test 10b: REGION env var with multi-region and (default) database ID ---
start_test "REGION env var (eur3) and (default) database ID work cleanly"
export REGION="eur3"
export STUB_SRC_LOCATION_ID="eur3"
if run_migrate run \
    --source-project src-proj \
    --source-db "(default)" \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-event-filters=type=google.cloud.firestore.document.v1.written,database=(default)" "(default) DB preserved" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=europe-west1" "REGION=eur3 mapped to europe-west1" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=eur3" "trigger location eur3" &&
    pass_test
else
    fail_test "migrate.sh run failed with REGION=eur3 and (default) database"
fi

# --- Test 10c: Fallback when source DB describe fails on single-region --source-region ---
start_test "Fallback when source DB describe fails on single-region defaults trigger location to compute region"
export STUB_DESCRIBE_FAIL="true"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-east1 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--region=us-east1" "compute region us-east1" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--trigger-location=us-east1" "fallback trigger location us-east1" &&
    pass_test
else
    fail_test "migrate.sh run failed during single-region describe fallback"
fi

# --- Test 11a: Validation error on unknown non-regional --source-region ---
start_test "Unknown non-regional --source-region (nam4) fails fast with actionable error"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region nam4 \
    --dest-project dst-proj \
    --dest-db dst-db 2>&1); then
    fail_test "Expected non-zero exit code for unsupported --source-region nam4"
else
    if echo "$ERR_OUT" | grep -Fq "Unsupported --source-region 'nam4'" && \
       echo "$ERR_OUT" | grep -Fq -- "--trigger-location"; then
        assert_log_not_contains "gcloud functions deploy" "must fail before deploying" &&
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

# --- Test 11b: Validation error on missing flag value ---
start_test "Missing value for --trigger-location fails with error"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --trigger-location 2>&1); then
    fail_test "Expected non-zero exit code when --trigger-location value is missing"
else
    if echo "$ERR_OUT" | grep -Fq "Missing value for --trigger-location"; then
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

# --- Test 11c: Invocation with no arguments exits non-zero with usage ---
start_test "Invocation with no arguments prints usage and exits non-zero"
ERR_OUT=""
if ERR_OUT=$(run_migrate 2>&1); then
    fail_test "Expected non-zero exit code with no arguments"
else
    if echo "$ERR_OUT" | grep -Fq "Usage:"; then
        pass_test
    else
        fail_test "Expected Usage output, got: $ERR_OUT"
    fi
fi

# --- Test 12: TrueTime SYNC_START, HOLD mode, 300s timeout, and Beam firestoreProject/firestoreDb ---
start_test "Run deploys Rev1 with SYNC_START=HOLD + --timeout=300s, anchors SYNC_START to Firestore TrueTime, and passes Beam routing flags"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "SYNC_START=HOLD" "Rev1 deploys in explicit HOLD mode" &&
    assert_line_matches "gcloud functions deploy firestore-migration-sink" "--timeout=300s" "function timeout raised to 300s" &&
    assert_line_matches "gcloud run services update firestore-migration-sink" "--update-env-vars=SYNC_START=2026-06-01T12:10:00Z" "SYNC_START anchored +10m from TrueTime" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--firestoreProject="src-proj"' "Dataflow passes --firestoreProject" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--firestoreDb="src-db"' "Dataflow passes --firestoreDb" &&
    pass_test
else
    fail_test "migrate.sh run failed TrueTime / Beam flag checks"
fi

# --- Test 13: Self-migration guard ---
start_test "Self-migration (same source and dest project+db) fails fast"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project same-proj \
    --source-db same-db \
    --source-region us-central1 \
    --dest-project same-proj \
    --dest-db same-db 2>&1); then
    fail_test "Expected non-zero exit code for self-migration"
else
    if echo "$ERR_OUT" | grep -Fq "must differ"; then
        assert_log_not_contains "gcloud functions deploy" "must fail before deploying" &&
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

# --- Test 14: Enterprise source edition fails fast ---
start_test "Enterprise source database fails fast before deployment"
export STUB_SRC_EDITION="ENTERPRISE"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db enterprise-src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db 2>&1); then
    fail_test "Expected non-zero exit code for Enterprise source DB"
else
    if echo "$ERR_OUT" | grep -Fq "Enterprise Edition"; then
        assert_log_not_contains "gcloud functions deploy" "must fail before deploying" &&
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

# --- Test 15: Cleanup requires --source-project explicitly ---
start_test "Cleanup fails fast when --source-project is omitted"
ERR_OUT=""
if ERR_OUT=$(run_migrate cleanup \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db 2>&1); then
    fail_test "Expected non-zero exit code when --source-project is omitted on cleanup"
else
    if echo "$ERR_OUT" | grep -Fq -- "--source-project is required"; then
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

# --- Test 16: Cleanup warns when active Dataflow job is detected ---
start_test "Cleanup warns about active Dataflow jobs before deleting _ShadowJournal"
export STUB_ACTIVE_DATAFLOW_JOBS="job-123	firestoremigrationpipeline-abc	JOB_STATE_RUNNING"
OUT=""
if OUT=$(run_migrate cleanup \
    --source-project src-proj \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db 2>&1); then
    if echo "$OUT" | grep -Fq "WARNING: Active Dataflow backfill job(s) detected"; then
        pass_test
    else
        fail_test "Expected active Dataflow warning in output: $OUT"
    fi
else
    fail_test "Cleanup failed unexpectedly in NON_INTERACTIVE mode: $OUT"
fi

# --- Test 17: Default maxNumWorkers=100 (or --workers if higher) and omitted workerMachineType ---
start_test "Run defaults --maxNumWorkers to 100 and omits --workerMachineType when unset"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db >/dev/null; then
    assert_line_matches "mvn exec:java -pl dataflow" '--numWorkers="5"' "default numWorkers is 5" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--maxNumWorkers="100"' "default maxNumWorkers is 100" &&
    assert_log_not_contains "--workerMachineType=" "workerMachineType omitted by default" &&
    pass_test
else
    fail_test "migrate.sh run failed default worker flag check"
fi

start_test "Run raises default --maxNumWorkers to --workers when --workers > 100 and --max-workers is omitted"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --workers 150 >/dev/null; then
    assert_line_matches "mvn exec:java -pl dataflow" '--numWorkers="150"' "numWorkers is 150" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--maxNumWorkers="150"' "default maxNumWorkers raised to 150" &&
    pass_test
else
    fail_test "migrate.sh run failed high --workers default maxNumWorkers check"
fi

# --- Test 18: Explicit --max-workers and --worker-machine-type (space and '=' forms) ---
start_test "Run forwards --max-workers and --worker-machine-type (space-separated)"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --workers 10 \
    --max-workers 50 \
    --worker-machine-type e2-standard-4 >/dev/null; then
    assert_line_matches "mvn exec:java -pl dataflow" '--numWorkers="10"' "forwards numWorkers=10" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--maxNumWorkers="50"' "forwards maxNumWorkers=50" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--workerMachineType="e2-standard-4"' "forwards workerMachineType=e2-standard-4" &&
    pass_test
else
    fail_test "migrate.sh run failed explicit worker flags check"
fi

start_test "Run forwards --max-workers= and --worker-machine-type= ('=' form)"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --workers=50 \
    --max-workers=50 \
    --worker-machine-type=n2d-standard-8 >/dev/null; then
    assert_line_matches "mvn exec:java -pl dataflow" '--numWorkers="50"' "forwards numWorkers=50" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--maxNumWorkers="50"' "forwards maxNumWorkers=50" &&
    assert_line_matches "mvn exec:java -pl dataflow" '--workerMachineType="n2d-standard-8"' "forwards workerMachineType=n2d-standard-8" &&
    pass_test
else
    fail_test "migrate.sh run failed '=' worker flags check"
fi

# --- Test 19: Validation errors on worker flags ---
start_test "Run fails fast when --max-workers is less than --workers"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --workers 50 \
    --max-workers 10 2>&1); then
    fail_test "Expected non-zero exit when --max-workers < --workers"
else
    if echo "$ERR_OUT" | grep -Fq "must be greater than or equal to --workers"; then
        assert_log_not_contains "gcloud functions deploy" "must fail before deploying" &&
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

start_test "Run fails fast on non-numeric --max-workers"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --max-workers abc 2>&1); then
    fail_test "Expected non-zero exit on non-numeric --max-workers"
else
    if echo "$ERR_OUT" | grep -Fq -- "--max-workers must be a positive integer"; then
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

start_test "Run fails fast on missing value for --max-workers"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --max-workers 2>&1); then
    fail_test "Expected non-zero exit when --max-workers value is missing"
else
    if echo "$ERR_OUT" | grep -Fq "Missing value for --max-workers"; then
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

start_test "Run fails fast on missing value for --worker-machine-type"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --worker-machine-type 2>&1); then
    fail_test "Expected non-zero exit when --worker-machine-type value is missing"
else
    if echo "$ERR_OUT" | grep -Fq "Missing value for --worker-machine-type"; then
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

start_test "Run fails fast on invalid --worker-machine-type with whitespace"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --worker-machine-type "e2-standard-4 --evil" 2>&1); then
    fail_test "Expected non-zero exit on invalid --worker-machine-type"
else
    if echo "$ERR_OUT" | grep -Fq "Invalid --worker-machine-type"; then
        pass_test
    else
        fail_test "Unexpected error message: $ERR_OUT"
    fi
fi

# --- Test 20: Missing destination DB fails fast before deployment ---
start_test "Missing destination database fails fast with creation hint before deployment"
export STUB_DEST_DB_MISSING="true"
ERR_OUT=""
if ERR_OUT=$(run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db missing-dst-db 2>&1); then
    fail_test "Expected non-zero exit when destination DB is missing"
else
    if echo "$ERR_OUT" | grep -Fq "gcloud firestore databases create"; then
        assert_log_not_contains "gcloud functions deploy" "must fail before deploying function" &&
        assert_log_not_contains "gcloud logging metrics create" "must fail before creating metrics" &&
        pass_test
    else
        fail_test "Expected creation hint in error message: $ERR_OUT"
    fi
fi

# --- Test 21: --no-use-public-ips forwards --usePublicIps=false ---
start_test "Run forwards --no-use-public-ips as --usePublicIps=false to Dataflow"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project src-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --no-use-public-ips >/dev/null; then
    assert_line_matches "mvn exec:java -pl dataflow" "--usePublicIps=false" "forwards --usePublicIps=false" &&
    assert_line_matches "gcloud projects add-iam-policy-binding" "--format=none" "suppresses verbose IAM YAML dump" &&
    pass_test
else
    fail_test "migrate.sh run failed --no-use-public-ips check"
fi

# --- Test 22: Same-project run avoids duplicate roles/datastore.viewer grant ---
start_test "Same-project run does not duplicate roles/datastore.viewer IAM binding"
export STUB_SRC_LOCATION_ID="us-central1"
if run_migrate run \
    --source-project same-proj \
    --source-db src-db \
    --source-region us-central1 \
    --dest-project same-proj \
    --dest-db dst-db >/dev/null; then
    VIEWER_COUNT=$(grep -c -- "--role=roles/datastore.viewer" "$TEST_LOG" || true)
    if [[ "$VIEWER_COUNT" -eq 1 ]]; then
        pass_test
    else
        fail_test "Expected exactly 1 roles/datastore.viewer binding in same-project mode, got $VIEWER_COUNT"
    fi
else
    fail_test "migrate.sh run failed in same-project mode"
fi

# --- Test 23: Cleanup matches Gen2 destination.cloudFunction and forwards --async ---
start_test "Cleanup filter matches Gen2 destination.cloudFunction and --async passes through to bulk-delete"
if run_migrate cleanup \
    --source-project src-proj \
    --source-region us-central1 \
    --dest-project dst-proj \
    --dest-db dst-db \
    --async >/dev/null; then
    assert_line_matches "gcloud eventarc triggers list" "destination.cloudFunction=projects/src-proj/locations/us-central1/functions/firestore-migration-sink" "matches Gen2 cloudFunction triggers" &&
    assert_line_matches "gcloud alpha firestore bulk-delete" "--async" "passes --async to bulk-delete" &&
    pass_test
else
    fail_test "migrate.sh cleanup failed Gen2 filter / --async check"
fi

echo ""
echo "========================================"
echo "Test Summary: $PASS_COUNT passed, $FAIL_COUNT failed"
echo "========================================"

if [[ "$FAIL_COUNT" -ne 0 ]]; then
    exit 1
fi
