#!/usr/bin/env bash
# One Linux HISTORY reader and three isolated K1 KRaft nodes. All inputs must already be local.
set -euo pipefail
umask 077
export LC_ALL=C
cd "$(dirname "${BASH_SOURCE[0]}")/.."
root="$(pwd -P)"
broker="${NEREUS_DELAY_KAFKA_CHECKOUT:-$root/../kafka-worktrees/nereus-delay-k1-broker-validation}"
sdk="${NEREUS_DELAY_KAFKA_SDK_CHECKOUT:-$root/../kafka-worktrees/nereus-delay-k1-exposure-custody}"
client="$sdk/clients/build/libs/kafka-clients-4.4.0-SNAPSHOT.jar"
commit=20b6810994057a8afaf173fc300c65ca514b3479
image=eclipse-temurin@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
test_class=com.nereusstream.delay.runtime.TargetSourceHistoryMtlsRealKafkaTest
export GRADLE_USER_HOME="${NEREUS_DELAY_KAFKA_GRADLE_USER_HOME:-${GRADLE_USER_HOME:-$HOME/.gradle}}"
console="${NEREUS_DELAY_JUNIT_CONSOLE_JAR:-}"
if [[ -z "$console" ]]; then
    console=$(find "$GRADLE_USER_HOME/caches/modules-2/files-2.1/org.junit.platform/junit-platform-console-standalone/1.13.4" \
        -name junit-platform-console-standalone-1.13.4.jar -print -quit)
fi
test -s "$console"
for tree in "$broker" "$sdk"; do
    test "$(git -C "$tree" rev-parse HEAD)" = "$commit"
    changes=$(git -C "$tree" status --porcelain)
    test -z "$changes"
done
docker image inspect "$image" --format 'Linux JRE: {{.Id}} {{.Os}}/{{.Architecture}}'
echo "K1 Broker and SDK: $commit"

scratch=$(mktemp -d -t nereus-delay-k1-history.XXXXXX)
scratch=$(cd "$scratch" && pwd -P)
network=
cleanup() {
    local status=$?
    trap - EXIT
    trap '' INT TERM HUP
    for file in "$scratch"/*.cid; do
        [[ -s "$file" ]] || continue
        docker rm -fv "$(cat "$file")" >/dev/null || status=1
    done
    if [[ -n "$network" ]]; then
        docker network rm "$network" >/dev/null || status=1
    fi
    rm -rf -- "$scratch" || status=1
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

mkdir "$scratch"/{app,libs,reports,tls}
./gradlew --offline --no-daemon --no-parallel --max-workers=1 --console=plain \
    -I e2e/target-baseline-publication.gradle writeRealKafkaTargetRuntime \
    "-PkafkaClientJar=$client" "-PrealKafkaTargetRuntimeFile=$scratch/host.classpath"

# Keep the locked server's client JAR separate from the exposure/custody SDK in the JUnit JVM.
python3 - "$scratch" "$broker" "$client" "$console" <<'PY'
from hashlib import sha256
from pathlib import Path
from shutil import copy2, copytree
import sys

tmp, broker, sdk, console = (Path(p).resolve(strict=True) for p in sys.argv[1:])
jars = [broker / 'core/build/libs/kafka_2.13-4.4.0-SNAPSHOT.jar',
        broker / 'clients/build/libs/kafka-clients-4.4.0-SNAPSHOT.jar',
        *(broker / 'core/build/dependant-libs-2.13.18').glob('*.jar')]
inventory = sha256()
for jar in sorted(jars, key=lambda p: p.name):
    staged = Path(copy2(jar, tmp / 'libs'))
    inventory.update(f'{sha256(staged.read_bytes()).hexdigest()}  {staged.name}\n'.encode())
if len(jars) != 47 or inventory.hexdigest() != '4fbcf507f96d8d05809a126568cfb37ed7f0c6503ffb6cfe7239a7411a31769c':
    raise SystemExit('K1 Broker distribution differs from the locked 47 JARs')
app = tmp / 'app'
entries = []
for index, original in enumerate((tmp / 'host.classpath').read_text().strip().split(':')):
    source = Path(original).resolve(strict=True)
    name = Path('kafka-client.jar') if source == sdk else Path(str(index)) / source.name
    (app / name).parent.mkdir(parents=True, exist_ok=True)
    (copytree if source.is_dir() else copy2)(source, app / name)
    entries.append(str(Path('/app') / name))
digest = sha256((app / 'kafka-client.jar').read_bytes()).hexdigest()
if digest != 'b16ca8c157e456ff388cd44524201838a30c5ff1c9ccbccab594da085cadcef1':
    raise SystemExit('Wrong K1 guarded SDK')
print('K1 Broker 47/47, SDK SHA-256', digest)
copy2(console, app / 'console.jar')
(app / 'classpath').write_text(':'.join(entries))
PY

source e2e/kafka-k2-test-tls.sh
k2_test_tls "$scratch/tls" history
run="k1-history-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
cluster=$(python3 -c 'import base64, uuid; print(base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=").replace("-", "_"))')
network=$(docker network create --internal "$run")
run_args=(--pull=never --network "$network" --user "$(id -u):$(id -g)" --pids-limit 256)
for i in 1 2 3; do
    mkdir "$scratch/config-$i"
    cp "$broker/config/log4j2.yaml" "$broker/config/tools-log4j2.yaml" "$scratch/config-$i/"
    docker run "${run_args[@]}" --detach --cidfile "$scratch/$i.cid" --name "$run-$i" \
        --hostname "kafka-$i" --network-alias "kafka-$i" \
        --mount "type=bind,src=$broker/bin,dst=/opt/kafka/bin,readonly" \
        --mount "type=bind,src=$scratch/libs,dst=/opt/kafka/libs,readonly" \
        --mount "type=bind,src=$scratch/config-$i,dst=/opt/kafka/config" \
        --mount "type=bind,src=$scratch/tls/broker,dst=/opt/kafka/k2-tls,readonly" \
        --mount "type=bind,src=$root/e2e/kafka-k1-entrypoint.sh,dst=/start.sh,readonly" \
        -e "CLUSTER_ID=$cluster" -e "KAFKA_NODE_ID=$i" -e KAFKA_K2_SSL_FIXTURE=1 \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093 \
        -e KAFKA_LISTENERS=INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093 \
        -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka-$i:19092,EXTERNAL://kafka-$i:9092" \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:SSL,EXTERNAL:SSL,CONTROLLER:SSL \
        -e LOG_DIR=/tmp/logs -e 'KAFKA_HEAP_OPTS=-Xms192m -Xmx768m -XX:ActiveProcessorCount=3' \
        --entrypoint /bin/bash "$image" /start.sh
done
deadline=$((SECONDS + 120))
for i in 1 2 3; do
    cid=$(cat "$scratch/$i.cid")
    # The locked distribution may have no INFO appender. The test also authenticates all three nodes.
    until docker exec "$cid" awk '$4=="0A" && $2 ~ /:4A94$/ {listening=1} END {exit !listening}' \
        /proc/net/tcp /proc/net/tcp6 2>/dev/null; do
        if ((SECONDS >= deadline)) || [[ "$(docker inspect -f '{{.State.Running}}' "$cid")" != true ]]; then
            echo "K1 Broker $i failed startup" >&2
            docker logs "$cid" 2>&1 | grep -Eo '[[:alnum:]_.$]+(Exception|Error)(:|$)' | tail -8 >&2 || true
            exit 1
        fi
        sleep 1
    done
done
echo "K1 cluster $cluster, three mTLS listeners on private network $run"
status=0
docker run "${run_args[@]}" --cidfile "$scratch/test.cid" --name "$run-test" --log-driver=none --memory 1g \
    --mount "type=bind,src=$scratch/tls/clients,dst=/k2-tls/clients,readonly" \
    --mount "type=bind,src=$scratch/app,dst=/app,readonly" \
    --mount "type=bind,src=$scratch/reports,dst=/reports" \
    -e NEREUS_DELAY_K2_TLS_DIRECTORY=/k2-tls --entrypoint java "$image" \
    -Xmx512m -XX:MaxDirectMemorySize=256m \
    -Dnereus.delay.kafkaBootstrap=kafka-1:19092,kafka-2:19092,kafka-3:19092 \
    "-Dnereus.delay.kafkaSourceTopic=$run-source" "-Dnereus.delay.kafkaTargetTopic=$run-target" \
    -Dnereus.delay.kafkaClientJar=/app/kafka-client.jar \
    -cp "/app/console.jar:$(cat "$scratch/app/classpath")" org.junit.platform.console.ConsoleLauncher execute \
    --select-class "$test_class" --reports-dir /reports --disable-ansi-colors --fail-if-no-tests \
    >"$scratch/console.txt" 2>&1 || status=$?

# Do not persist raw console, XML properties, exception messages or client configuration.
python3 - "$scratch" "$test_class" "$run" <<'PY'
from pathlib import Path
import re, sys, xml.etree.ElementTree as ET

tmp, expected, run = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
console = (tmp / 'console.txt').read_text(errors='replace')
for line in console.splitlines():
    if re.fullmatch(r'\[\s*\d+ tests? (?:found|skipped|started|aborted|successful|failed)\s*\]', line):
        print(line)
trace = re.compile(r'^[ \t]*at [\w.$/@-]+\([\w.$ :/-]+\)[ \t]*$', re.M)
report = tmp / 'reports/TEST-junit-jupiter.xml'
if not report.is_file():
    print(*trace.findall(console)[:16], sep='\n')
    raise SystemExit('No JUnit Jupiter XML')
suite = ET.parse(report).getroot()
for parent in [suite, *suite.findall('testcase')]:
    for node in list(parent):
        if node.tag in {'system-out', 'system-err', 'properties'}:
            parent.remove(node)
        elif node.tag in {'error', 'failure', 'skipped'}:
            node.attrib.pop('message', None)
            node.text = '\n'.join(trace.findall(node.text or '')[:20])
            print(node.get('type', node.tag), node.text)
output = Path('build/test-results/testRealKafkaSourceHistory') / run / report.name
output.parent.mkdir(parents=True)
ET.ElementTree(suite).write(output, encoding='utf-8', xml_declaration=True)
print('Sanitized JUnit report:', output)
if (suite.get('tests') != '1' or any(suite.get(k) != '0' for k in ('errors', 'failures', 'skipped'))
        or [case.get('classname') for case in suite.findall('testcase')] != [expected]):
    raise SystemExit('Expected exactly one successful K1 HISTORY test')
PY
exit "$status"
