#!/usr/bin/env bash
set -euo pipefail

e2e_root=$(cd "$(dirname "$0")" && pwd)
delay_root=$(cd "$e2e_root/.." && pwd)
oxia_checkout=${NEREUS_DELAY_OXIA_CHECKOUT:-"$delay_root/../../oxia"}
oxia_port=${NEREUS_DELAY_OXIA_E2E_PORT:-16649}
delay_gradle_user_home=${NEREUS_DELAY_E2E_GRADLE_USER_HOME:-/tmp/nereus-delay-oxia-docker-gradle}
compose_file="$e2e_root/docker-compose.oxia.yml"
compose_project="nereus-delay-oxia-e2e-$(date +%s)-$$"
route_restart=${NEREUS_DELAY_OXIA_ROUTE_RESTART:-0}
route_restart_only=${NEREUS_DELAY_OXIA_ROUTE_RESTART_ONLY:-0}
route_restart_notifications=${NEREUS_DELAY_OXIA_ROUTE_RESTART_NOTIFICATIONS:-0}
native_policy_restart=${NEREUS_DELAY_OXIA_NATIVE_POLICY_RESTART:-0}
route_restart_pause_seconds=${NEREUS_DELAY_OXIA_ROUTE_RESTART_PAUSE_SECONDS:-5}
managed_lifecycle_only=${NEREUS_DELAY_OXIA_MANAGED_LIFECYCLE_ONLY:-0}
failed_source_startup_only=${NEREUS_DELAY_OXIA_FAILED_SOURCE_STARTUP_ONLY:-0}
source_reopen_only=${NEREUS_DELAY_OXIA_SOURCE_REOPEN_ONLY:-0}
oxia_lifecycle_test_class=""
managed_jdk_image=${NEREUS_DELAY_OXIA_TEST_JDK_IMAGE:-eclipse-temurin:21-jdk}
managed_dir=""
managed_reports=""
managed_container=""

if ! command -v docker >/dev/null 2>&1; then
    echo "docker is required" >&2
    exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
    echo "docker compose is required" >&2
    exit 1
fi
if ! git -C "$oxia_checkout" rev-parse --verify HEAD >/dev/null 2>&1; then
    echo "NEREUS_DELAY_OXIA_CHECKOUT is not a Git checkout: $oxia_checkout" >&2
    exit 1
fi
if [[ "$managed_lifecycle_only" != 0 && "$managed_lifecycle_only" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_MANAGED_LIFECYCLE_ONLY must be 0 or 1" >&2
    exit 1
fi
if [[ "$failed_source_startup_only" != 0 && "$failed_source_startup_only" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_FAILED_SOURCE_STARTUP_ONLY must be 0 or 1" >&2
    exit 1
fi
if [[ "$source_reopen_only" != 0 && "$source_reopen_only" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_SOURCE_REOPEN_ONLY must be 0 or 1" >&2
    exit 1
fi
if (( managed_lifecycle_only + failed_source_startup_only + source_reopen_only > 1 )); then
    echo "single-class lifecycle modes are mutually exclusive" >&2
    exit 1
fi
if [[ "$managed_lifecycle_only" == 1 ]]; then
    oxia_lifecycle_test_class="com.nereusstream.delay.ownership.OxiaRealManagedRegistryLifecycleTest"
elif [[ "$failed_source_startup_only" == 1 ]]; then
    oxia_lifecycle_test_class="com.nereusstream.delay.ownership.OxiaRealFailedSourceStartupTest"
elif [[ "$source_reopen_only" == 1 ]]; then
    oxia_lifecycle_test_class="com.nereusstream.delay.ownership.OxiaRealSourceReopenTest"
fi
if [[ -n "$oxia_lifecycle_test_class" ]] && [[ "$route_restart" != 0 || "$route_restart_only" != 0 \
    || "$route_restart_notifications" != 0 || "$native_policy_restart" != 0 ]]; then
    echo "single-class lifecycle modes cannot be combined with restart modes" >&2
    exit 1
fi
if [[ "$route_restart" != 0 && "$route_restart" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_ROUTE_RESTART must be 0 or 1" >&2
    exit 1
fi
if [[ "$route_restart_only" != 0 && "$route_restart_only" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_ROUTE_RESTART_ONLY must be 0 or 1" >&2
    exit 1
fi
if [[ "$route_restart_only" == 1 && "$route_restart" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_ROUTE_RESTART_ONLY requires NEREUS_DELAY_OXIA_ROUTE_RESTART=1" >&2
    exit 1
fi
if [[ "$route_restart_notifications" != 0 && "$route_restart_notifications" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_ROUTE_RESTART_NOTIFICATIONS must be 0 or 1" >&2
    exit 1
fi
if [[ "$native_policy_restart" != 0 && "$native_policy_restart" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_NATIVE_POLICY_RESTART must be 0 or 1" >&2
    exit 1
fi
if [[ "$native_policy_restart" == 1 && "$route_restart" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_NATIVE_POLICY_RESTART requires NEREUS_DELAY_OXIA_ROUTE_RESTART=1" >&2
    exit 1
fi
if [[ "$native_policy_restart" == 1 && "$route_restart_notifications" == 1 ]]; then
    echo "NEREUS_DELAY_OXIA_NATIVE_POLICY_RESTART cannot be combined with route notification restart" >&2
    exit 1
fi
if [[ "$route_restart_notifications" == 1 && "$route_restart" != 1 ]]; then
    echo "NEREUS_DELAY_OXIA_ROUTE_RESTART_NOTIFICATIONS requires NEREUS_DELAY_OXIA_ROUTE_RESTART=1" >&2
    exit 1
fi
if [[ ! "$route_restart_pause_seconds" =~ ^[0-9]+$ ]]; then
    echo "NEREUS_DELAY_OXIA_ROUTE_RESTART_PAUSE_SECONDS must be a non-negative integer" >&2
    exit 1
fi

oxia_sha=$(git -C "$oxia_checkout" rev-parse HEAD)
if [[ -n "$oxia_lifecycle_test_class" ]]; then
    if [[ "$oxia_sha" != 37a17bef17202d5fd6e23282da5fd26d94865484 \
        || -n "$(git -C "$oxia_checkout" status --porcelain)" ]]; then
        echo "single-class lifecycle mode requires the original clean locked Oxia server" >&2
        exit 1
    fi
    if ! docker image inspect "$managed_jdk_image" >/dev/null 2>&1; then
        echo "lifecycle Java 21 image must already be present: $managed_jdk_image" >&2
        exit 1
    fi
    if ! command -v python3 >/dev/null 2>&1; then
        echo "single-class lifecycle mode requires python3 to verify the actual JUnit XML" >&2
        exit 1
    fi
fi
route_restart_dir=$(mktemp -d -t nereus-delay-oxia-route-restart.XXXXXX)
route_restart_gate="$route_restart_dir/release"
route_restart_ready="$route_restart_dir/ready"
route_restart_log="$route_restart_dir/route-restart.log"
route_restart_pid=""
echo "Oxia checkout: $oxia_checkout@$oxia_sha"
echo "Compose project: $compose_project"
echo "Host endpoint: 127.0.0.1:$oxia_port"

compose() {
    docker compose --project-name "$compose_project" --file "$compose_file" "$@"
}

cleanup() {
    if [[ -n "$managed_container" ]]; then
        docker rm --force "$managed_container" >/dev/null 2>&1 || true
    fi
    if [[ -n "$route_restart_pid" ]]; then
        kill "$route_restart_pid" >/dev/null 2>&1 || true
        wait "$route_restart_pid" >/dev/null 2>&1 || true
    fi
    if [[ -n "$oxia_lifecycle_test_class" ]]; then
        compose down --remove-orphans --volumes --rmi local >/dev/null 2>&1 || true
    else
        compose down --remove-orphans >/dev/null 2>&1 || true
    fi
    rm -rf "$route_restart_dir"
    if [[ -n "$managed_dir" ]]; then
        rm -rf "$managed_dir"
    fi
}
trap cleanup EXIT INT TERM

wait_for_oxia_health() {
    local ready=0
    for attempt in $(seq 1 60); do
        if compose exec --no-TTY oxia oxia health --host 127.0.0.1 --port 6648 --timeout 2s \
            >/dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 1
    done
    if [[ "$ready" != 1 ]]; then
        compose logs oxia
        echo "Oxia did not become healthy" >&2
        return 1
    fi
}

run_route_restart_smoke() {
    local route_restart_test="com.nereusstream.delay.route.OxiaRealRouteAuthoritySmokeTest.signedRouteProviderRecoversAfterRealOxiaRestart"
    if [[ "$native_policy_restart" == 1 ]]; then
        route_restart_test="com.nereusstream.delay.runtime.TargetQuotaGrantStoreTest.membershipIssueAndClosePreserveFirstSourceAndAtomicResults"
    elif [[ "$route_restart_notifications" == 1 ]]; then
        route_restart_test="com.nereusstream.delay.route.OxiaRealRouteAuthoritySmokeTest.signedRouteNotificationsRecoverAfterRealOxiaRestart"
    fi
    NEREUS_DELAY_OXIA_ENDPOINT="127.0.0.1:$oxia_port" \
    NEREUS_DELAY_OXIA_NAMESPACE=default \
    NEREUS_DELAY_OXIA_HOST_TIMER_RESTART="$native_policy_restart" \
    NEREUS_DELAY_OXIA_ROUTE_RESTART_GATE="$route_restart_gate" \
    NEREUS_DELAY_OXIA_ROUTE_RESTART_READY="$route_restart_ready" \
    GRADLE_USER_HOME="$delay_gradle_user_home" \
        "$delay_root/gradlew" test \
            --tests "$route_restart_test" \
            --rerun-tasks \
            --no-daemon --console=plain >"$route_restart_log" 2>&1 &
    route_restart_pid=$!
    local ready=0
    for attempt in $(seq 1 120); do
        if [[ -f "$route_restart_ready" ]]; then
            ready=1
            break
        fi
        if ! kill -0 "$route_restart_pid" >/dev/null 2>&1; then
            wait "$route_restart_pid" || true
            cat "$route_restart_log" >&2 || true
            return 1
        fi
        sleep 1
    done
    if [[ "$ready" != 1 ]]; then
        echo "Oxia Route provider did not reach the restart gate" >&2
        cat "$route_restart_log" >&2 || true
        return 1
    fi

    compose stop oxia
    if [[ "$route_restart_notifications" == 1 ]]; then
        sleep "$route_restart_pause_seconds"
    fi
    compose start oxia
    wait_for_oxia_health
    touch "$route_restart_gate"
    local test_status=0
    wait "$route_restart_pid" || test_status=$?
    route_restart_pid=""
    cat "$route_restart_log"
    if [[ "$test_status" != 0 ]]; then
        return "$test_status"
    fi
}

prepare_managed_lifecycle() {
    managed_dir=$(mktemp -d -t nereus-delay-oxia-managed.XXXXXX)
    managed_dir=$(cd "$managed_dir" && pwd -P)
    managed_reports=${NEREUS_DELAY_OXIA_MANAGED_LIFECYCLE_REPORT_DIR:-$(mktemp -d -t nereus-delay-oxia-managed-reports.XXXXXX)}
    mkdir -p "$managed_reports" "$managed_dir/inputs" "$managed_dir/native" "$managed_dir/data"
    managed_reports=$(cd "$managed_reports" && pwd -P)
    echo "Managed lifecycle reports: $managed_reports"
    GRADLE_USER_HOME="$delay_gradle_user_home" \
        "$delay_root/gradlew" --project-dir "$delay_root" \
            --init-script "$e2e_root/oxia-managed-registry-lifecycle.gradle" \
            -PoxiaManagedLifecycleDir="$managed_dir/inputs" \
            -PoxiaLifecycleTestClass="$oxia_lifecycle_test_class" \
            prepareOxiaManagedLifecycle --max-workers=1 --no-daemon --console=plain \
            2>&1 | tee "$managed_reports/prepare.log"
    cp "$managed_dir/inputs/java.args" "$managed_dir/inputs/selection.txt" \
        "$managed_dir/inputs/runtime-classpath.txt" "$managed_dir/inputs/host-runtime-classpath.txt" \
        "$managed_dir/inputs/mounts.txt" \
        "$managed_dir/inputs/nereus-delay-oxia-client-lifecycle.properties" "$managed_reports/"
    if [[ -f "$managed_dir/inputs/nereus-delay-source-identity.properties" ]]; then
        cp "$managed_dir/inputs/nereus-delay-source-identity.properties" "$managed_reports/"
    fi
}

run_managed_lifecycle() {
    local mounts=(--mount "type=bind,src=$managed_dir/inputs,dst=$managed_dir/inputs,readonly"
        --mount "type=bind,src=$managed_dir/native,dst=/nereus-managed/native"
        --mount "type=bind,src=$managed_dir/data,dst=/nereus-managed/data"
        --mount "type=bind,src=$managed_reports,dst=/nereus-managed/reports")
    local original
    while IFS= read -r original; do
        mounts+=(--mount "type=bind,src=$original,dst=$original,readonly")
    done <"$managed_dir/inputs/mounts.txt"
    managed_container=$(docker create --name "$compose_project-managed-test" \
        --network "${compose_project}_default" \
        --memory=4g --cpus=2 --pids-limit=512 --ulimit nofile=65536:65536 \
        --entrypoint java \
        --env NEREUS_DELAY_OXIA_ENDPOINT=oxia:6648 \
        --env NEREUS_DELAY_OXIA_NAMESPACE=default \
        "${mounts[@]}" "$managed_jdk_image" "@$managed_dir/inputs/java.args")
    docker image inspect "$managed_jdk_image" >"$managed_reports/test-java-image.json"
    docker inspect "$managed_container" >"$managed_reports/test-container.json"
    local server
    server=$(compose ps --quiet oxia)
    docker inspect "$server" >"$managed_reports/oxia-container.json"
    compose exec --no-TTY oxia oxia --version >"$managed_reports/oxia-version.txt"
    {
        echo "Oxia source: $oxia_sha"
        echo "Compose project: $compose_project"
        echo "Test container: $managed_container"
        echo "Test image: $managed_jdk_image"
        echo "Selected class: $oxia_lifecycle_test_class"
    } >"$managed_reports/runner-identity.txt"
    local attach_status=0
    docker start --attach "$managed_container" 2>&1 | tee "$managed_reports/console.log" || attach_status=$?
    docker inspect "$managed_container" >"$managed_reports/test-container-terminal.json"
    compose logs oxia >"$managed_reports/oxia.log" 2>&1
    local test_status
    test_status=$(docker inspect --format '{{.State.ExitCode}}' "$managed_container")
    if [[ "$attach_status" != 0 || "$test_status" != 0 ]]; then
        echo "managed lifecycle test failed: attach=$attach_status container=$test_status; reports=$managed_reports" >&2
        return 1
    fi
    python3 - "$managed_reports" "$oxia_lifecycle_test_class" <<'PY'
import pathlib
import sys
import xml.etree.ElementTree as ET

report = pathlib.Path(sys.argv[1]) / "TEST-junit-jupiter.xml"
suite = ET.parse(report).getroot()
expected = {"tests": 1, "errors": 0, "failures": 0, "skipped": 0}
actual = {key: int(suite.get(key, "0")) for key in expected}
cases = suite.findall("testcase")
selected = sys.argv[2]
if actual != expected or len(cases) != 1 or cases[0].get("classname") != selected:
    raise SystemExit(f"managed lifecycle JUnit selection/count mismatch: {actual}; report={report}")
if any(cases[0].find(tag) is not None for tag in ("skipped", "error", "failure")):
    raise SystemExit(f"managed lifecycle JUnit did not complete successfully: {report}")
print(f"Managed lifecycle JUnit verified: {selected}, tests=1, failures=0, errors=0, skipped=0")
PY
    echo "Oxia managed registry lifecycle single-class Linux run completed; reports=$managed_reports"
}

export NEREUS_DELAY_OXIA_CHECKOUT="$oxia_checkout"
export NEREUS_DELAY_OXIA_E2E_PORT="$oxia_port"
if [[ -n "$oxia_lifecycle_test_class" ]]; then
    prepare_managed_lifecycle
fi
compose up --build --detach
wait_for_oxia_health

if [[ -n "$oxia_lifecycle_test_class" ]]; then
    run_managed_lifecycle
    exit 0
fi

if [[ "$route_restart" == 1 ]]; then
    run_route_restart_smoke
    if [[ "$route_restart_only" == 1 ]]; then
        if [[ "$native_policy_restart" == 1 ]]; then
            echo "Dockerized Oxia Target Host safety recheck after a lost policy notification passed"
            exit 0
        elif [[ "$route_restart_notifications" == 1 ]]; then
            echo "Dockerized Oxia Route notification restart smoke passed: session rotation and notification stream recovery"
            exit 0
        fi
        echo "Dockerized Oxia Route restart smoke passed: provider session recovery and signed Route cache rebuild"
        exit 0
    fi
fi

NEREUS_DELAY_OXIA_ENDPOINT="127.0.0.1:$oxia_port" \
NEREUS_DELAY_OXIA_NAMESPACE=default \
GRADLE_USER_HOME="$delay_gradle_user_home" \
    "$delay_root/gradlew" test \
        --tests com.nereusstream.delay.ownership.OxiaRealServiceSmokeTest \
        --tests com.nereusstream.delay.ownership.OxiaRealControlAuthoritySmokeTest \
        --tests com.nereusstream.delay.runtime.OxiaRealProfileCatalogSmokeTest \
        --tests com.nereusstream.delay.semantic.OxiaRealTargetNativePolicySmokeTest \
        --tests com.nereusstream.delay.runtime.TargetQuotaGrantStoreTest.realOxiaOwnerTakeoverReopensTargetRootAndCompletesCloseGc \
        --tests com.nereusstream.delay.runtime.TargetCommandStoreTest.realOxiaPublishOwnerTakeoverRetainsUncertainBudgetAndBarrier \
        --tests com.nereusstream.delay.runtime.TargetCommandStoreTest.realOxiaLateTargetOutcomeRetainsTerminalDecision \
        --tests com.nereusstream.delay.store.OxiaRealRecoveryAuthoritySmokeTest \
        --tests com.nereusstream.delay.store.OxiaRealCheckpointPublicationSmokeTest \
        --tests com.nereusstream.delay.store.LegacyCheckpointImageInspectorTest.recoversMigrationAssignmentAfterCatalogAdoption \
        --tests com.nereusstream.delay.store.LegacyCheckpointImageInspectorTest.reopensMigratedPulsarStoreWithSuccessorAssignment \
        --tests com.nereusstream.delay.route.OxiaRealRouteAuthoritySmokeTest \
        --tests com.nereusstream.delay.route.OxiaRealRouteWorkerAssignmentSmokeTest \
        --tests com.nereusstream.delay.gateway.OxiaRealGatewayAuditSinkSmokeTest \
        --tests com.nereusstream.delay.gateway.OxiaRealGatewayAdmissionSmokeTest \
        --no-daemon --console=plain

echo "Dockerized Oxia real-service smoke passed for $oxia_sha"
