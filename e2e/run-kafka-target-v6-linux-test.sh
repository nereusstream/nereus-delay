#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${script_dir}/.."
image="${1}"
network="${2}"
oxia="${3}"
client_jar="${4}"
source_topic="${5}"
target_topic="${6}"
tls="${NEREUS_DELAY_K2_TLS_DIRECTORY:?isolated mTLS fixture is required}"
legacy="${NEREUS_DELAY_K2_LEGACY_CATALOG_CLASSPATH:?isolated legacy writer classpath is required}"
stage="${tls}/linux-runtime"
mkdir "${stage}"
console="${NEREUS_DELAY_JUNIT_CONSOLE_JAR:-}"
if [[ -z "${console}" ]]; then
    console="$(find "${GRADLE_USER_HOME:-${HOME}/.gradle}/caches/modules-2/files-2.1/org.junit.platform/junit-platform-console-standalone/1.13.4" \
        -name 'junit-platform-console-standalone-1.13.4.jar' -print -quit)"
fi
test -s "${console}"

./gradlew --offline --no-daemon --no-parallel --max-workers=1 --console=plain \
    --init-script "${script_dir}/target-baseline-publication.gradle" writeRealKafkaTargetRuntime \
    "-PkafkaClientJar=${client_jar}" "-PrealKafkaTargetRuntimeFile=${stage}/current.host"
python3 - "${stage}" "${legacy}" "${client_jar}" "${console}" <<'PY'
from pathlib import Path
from shutil import copy2, copytree
import sys

stage, legacy, kafka, console = map(Path, sys.argv[1:])
kafka = kafka.resolve(strict=True)
for kind, classpath in (("current", stage / "current.host"), ("legacy", legacy)):
    entries = []
    for index, original in enumerate(classpath.read_text().rstrip("\n").split(":")):
        source = Path(original).resolve(strict=True)
        relative = Path(kind) / str(index) / source.name
        if kind == "current" and source == kafka:
            relative = Path("kafka-client.jar")
        target = stage / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        (copytree if source.is_dir() else copy2)(source, target)
        entries.append(str(Path("/k2-app") / relative))
    (stage / f"{kind}.classpath").write_text(":".join(entries))
copy2(console, stage / "console.jar")
PY

reports="$(pwd -P)/build/test-results/testRealKafkaTargetPublicationLinux"
mkdir -p "${reports}"
docker network connect --alias k2-oxia "${network}" "${oxia}"
trap 'docker network disconnect "${network}" "${oxia}" >/dev/null 2>&1 || true' EXIT
docker run --rm --network "${network}" --memory 1g --pids-limit 256 \
    --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=${tls}/clients,dst=/k2-tls/clients" \
    --mount "type=bind,src=${stage},dst=/k2-app,readonly" \
    --mount "type=bind,src=${reports},dst=/reports" \
    --env NEREUS_DELAY_K2_MANAGEMENT_MTLS=1 --env NEREUS_DELAY_K2_VERIFY_V6=1 \
    --env "NEREUS_DELAY_K2_VERIFY_COLD=${NEREUS_DELAY_K2_VERIFY_COLD:-0}" \
    --env "NEREUS_DELAY_K2_VERIFY_RECOVERY_CREDENTIAL=${NEREUS_DELAY_K2_VERIFY_RECOVERY_CREDENTIAL:-0}" \
    --env "NEREUS_DELAY_K2_VERIFY_CHECKPOINT=${NEREUS_DELAY_K2_VERIFY_CHECKPOINT:-0}" \
    --env NEREUS_DELAY_K2_TLS_DIRECTORY=/k2-tls \
    --env NEREUS_DELAY_K2_LEGACY_CATALOG_CLASSPATH=/k2-app/legacy.classpath \
    --env NEREUS_DELAY_OXIA_ENDPOINT=k2-oxia:6648 --entrypoint java "${image}" \
    -Xmx512m -XX:MaxDirectMemorySize=256m \
    -Dnereus.delay.kafkaBootstrap=kafka-1:19092,kafka-2:19092,kafka-3:19092 \
    "-Dnereus.delay.kafkaSourceTopic=${source_topic}" "-Dnereus.delay.kafkaTargetTopic=${target_topic}" \
    -Dnereus.delay.kafkaClientJar=/k2-app/kafka-client.jar \
    -cp "/k2-app/console.jar:$(cat "${stage}/current.classpath")" \
    org.junit.platform.console.ConsoleLauncher execute \
    --select-class com.nereusstream.delay.runtime.TargetKafkaLegacyCatalogUpgradeRealTest \
    --reports-dir /reports --disable-ansi-colors --fail-if-no-tests
