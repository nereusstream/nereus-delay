#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
delay_dir="$(cd "${script_dir}/.." && pwd)"
legacy_commit=6036f0d0d7ceb730f520f6d4fa4700518755e7f5
historical_sdk="${NEREUS_DELAY_K2_LEGACY_OXIA_CHECKOUT:-${delay_dir}/../oxia-client-java-worktrees/nereus-delay-client-cleanup-v1}"
scratch="$(mktemp -d -t nereus-delay-k2-legacy-catalog.XXXXXX)"
scratch="$(cd "${scratch}" && pwd -P)"
legacy_checkout="${scratch}/checkout"

cleanup() {
    if [[ -n "${k2_tls_scratch:-}" ]]; then
        rm -rf -- "${k2_tls_scratch}"
    fi
    if [[ -f "${legacy_checkout}/.git" ]]; then
        git -C "${delay_dir}" worktree remove "${legacy_checkout}" || return
    fi
    rm -rf -- "${scratch}"
}
trap cleanup EXIT
if [[ "${NEREUS_DELAY_K2_MANAGEMENT_MTLS:-0}" == "1" ]]; then
    source "${script_dir}/kafka-k2-test-tls.sh"
    k2_tls_scratch="${scratch}/tls"
    export NEREUS_DELAY_K2_TLS_DIRECTORY="${k2_tls_scratch}"
    mkdir -m 700 "${NEREUS_DELAY_K2_TLS_DIRECTORY}"
    k2_test_tls "${NEREUS_DELAY_K2_TLS_DIRECTORY}"
fi

export NEREUS_DELAY_KAFKA_GRADLE_USER_HOME="${NEREUS_DELAY_KAFKA_GRADLE_USER_HOME:-${GRADLE_USER_HOME:-${HOME}/.gradle}}"
git -C "${delay_dir}" worktree add --detach "${legacy_checkout}" "${legacy_commit}"
cat > "${scratch}/classpath.gradle" <<'GRADLE'
gradle.projectsEvaluated {
    def p = gradle.rootProject
    p.tasks.register('writeLegacyCatalogClasspath') {
        dependsOn 'classes'
        doLast { p.file(p.property('legacyCatalogClasspathOutput')).text = p.sourceSets.main.runtimeClasspath.asPath }
    }
}
GRADLE
(
    cd "${legacy_checkout}"
    GRADLE_USER_HOME="${NEREUS_DELAY_KAFKA_GRADLE_USER_HOME}" ./gradlew \
        --no-daemon --no-parallel --max-workers=1 --console=plain \
        -I "${scratch}/classpath.gradle" "-PoxiaClientSourceDir=${historical_sdk}" \
        "-PlegacyCatalogClasspathOutput=${scratch}/legacy-classpath.txt" writeLegacyCatalogClasspath
)
mkdir "${scratch}/probe"
"${JAVA_HOME:+${JAVA_HOME}/bin/}javac" --release 21 -Xlint:all -Werror \
    -cp "$(cat "${scratch}/legacy-classpath.txt")" -d "${scratch}/probe" \
    "${delay_dir}/src/test/java/com/nereusstream/delay/runtime/TargetKafkaLegacyCatalogFixture.java"
printf '%s:%s\n' "${scratch}/probe" "$(cat "${scratch}/legacy-classpath.txt")" > "${scratch}/runtime.txt"

NEREUS_DELAY_K2_LEGACY_CATALOG_CLASSPATH="${scratch}/runtime.txt" \
    NEREUS_DELAY_KAFKA_TARGET_LEGACY_CATALOG_ONLY=1 \
    "${script_dir}/run-kafka-real-client-e2e.sh"
