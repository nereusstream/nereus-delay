#!/usr/bin/env bash
set -euo pipefail
umask 077

e2e_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
cd "${e2e_dir}/.."
sdk="${NEREUS_DELAY_PULSAR_CHECKOUT:-${e2e_dir}/../../pulsar-worktrees/nereus-delay-p1-exposure-custody}"
dist="${NEREUS_DELAY_PULSAR_TARBALL:?set the locked P1 server distribution path}"
native="${NEREUS_DELAY_PULSAR_TARGET_NATIVE_ONLY:-0}"
resolution="${NEREUS_DELAY_PULSAR_NATIVE_RESOLUTION:-0}"
if [[ "$resolution" != 0 && ( "$resolution" != 1 || "$native" != 1 ) ]]; then
    echo 'Native resolution requires the isolated Native P1 test' >&2
    exit 1
fi
case "${native}" in
    0|1) ;;
    *) echo 'NEREUS_DELAY_PULSAR_TARGET_NATIVE_ONLY must be 0 or 1' >&2; exit 1 ;;
esac

work="$(mktemp -d "${TMPDIR:-/tmp}/nereus-delay-p1-mtls.XXXXXX")"
work="$(cd "${work}" && pwd -P)"
project="nereus-delay-p1-mtls-$(date +%s)-$$"
broker_port=$((20000 + $$ % 500))
web_port=$((20500 + $$ % 500))
role=delay-p1-target
topic="credential-${project}"
image="${project}:local"
cleanup() {
    local status=$?
    if (( status != 0 )); then
        docker logs "${project}" >&2 || true
    fi
    docker rm -f -v "${project}" >/dev/null 2>&1 || true
    docker image rm "${image}" >/dev/null 2>&1 || true
    rm -rf -- "${work}"
}
trap cleanup EXIT

check_sha() {
    local observed
    observed="$(shasum -a 256 "$1" | awk '{print $1}')"
    test "${observed}" = "$2"
    printf 'SHA-256 %s %s\n' "${observed}" "$(basename "$1")"
}
test "$(git -C "${sdk}" rev-parse HEAD)" = 678ff3121d32508caccaf0d866400108b7b3ed68
test -z "$(git -C "${sdk}" status --porcelain)"
client="${sdk}/pulsar-client/build/libs/pulsar-client-original-5.0.0-M1.jar"
api="${sdk}/pulsar-client-api/build/libs/pulsar-client-api-5.0.0-M1.jar"
common="${sdk}/pulsar-common/build/libs/pulsar-common-5.0.0-M1.jar"
check_sha "${client}" 5b29e7a099ade49348d7f1eb1a78e51d1a1fb6ff8ecd7b538ddc588f697092fc
check_sha "${api}" 431f95cf24d15604ed98329f0ad53748a6665c4712dac000c0ca3c800719d905
check_sha "${common}" 94a865b5d858ea62ec980bdad70316c3cba576a7ce37009a20f4acae89f2d8e8
check_sha "${dist}" 373d8ac01bb82e6625a18690ed62a95719719acebf05145f8c2eefcfc23cd3f3
console="${NEREUS_DELAY_JUNIT_CONSOLE_JAR:-}"
if [[ -z "${console}" ]]; then
    console="$(find "${GRADLE_USER_HOME:-${HOME}/.gradle}/caches/modules-2/files-2.1/org.junit.platform/junit-platform-console-standalone/1.13.4" \
        -name 'junit-platform-console-standalone-1.13.4.jar' -print -quit 2>/dev/null || true)"
fi
test -s "${console}" || { echo 'Set NEREUS_DELAY_JUNIT_CONSOLE_JAR to JUnit Console 1.13.4' >&2; exit 1; }
check_sha "${console}" 3fdfc37e29744a9a67dd5365e81467e26fbde0b7aa204e6f8bbe79eeaa7ae892

id=86ab15034142546587de149e3dcf6917
version=07276720d6774d4992e3ae47c395c695
fixture="${work}/fixture"
material="${fixture}/credentials/${id}/${version}"
mkdir -p "${material}" "${work}/broker" "${work}/image" "${work}/runtime"
openssl req -new -newkey rsa:2048 -nodes -x509 -days 1 -sha256 -subj /CN=delay-p1-local-ca \
    -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -keyout "${work}/ca-key.pem" -out "${work}/broker/ca.pem" 2>"${work}/openssl.log"
issue_leaf() {
    local subject="$1" cert="$2" key="$3" usage="$4"
    printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=%s\n' \
        "${usage}" >"${work}/extensions"
    if [[ "${usage}" == serverAuth ]]; then
        printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' >>"${work}/extensions"
    fi
    openssl req -new -newkey rsa:2048 -nodes -subj "/CN=${subject}" -keyout "${key}" \
        -out "${work}/request.pem" 2>>"${work}/openssl.log"
    openssl x509 -req -days 1 -sha256 -in "${work}/request.pem" -extfile "${work}/extensions" \
        -CA "${work}/broker/ca.pem" -CAkey "${work}/ca-key.pem" -CAserial "${work}/serial" -CAcreateserial \
        -out "${cert}" 2>>"${work}/openssl.log"
    chmod 600 "${key}"
}
issue_leaf localhost "${work}/broker/server.pem" "${work}/broker/server-key.pem" serverAuth
issue_leaf delay-p1-admin "${work}/broker/admin.pem" "${work}/broker/admin-key.pem" clientAuth
issue_leaf "${role}" "${material}/client-cert-chain.pem" "${material}/client-key.pk8.pem" clientAuth
cp "${work}/broker/ca.pem" "${fixture}/ca.pem"

tar -xzf "${dist}" -C "${work}/runtime" --strip-components=1 \
    apache-pulsar-5.0.0-M1/lib apache-pulsar-5.0.0-M1/conf/standalone.conf
cp "${work}/runtime/conf/standalone.conf" "${work}/broker/standalone.conf"
cat >>"${work}/broker/standalone.conf" <<EOF

brokerServicePort=
brokerServicePortTls=${broker_port}
webServicePort=
webServicePortTls=${web_port}
tlsCertificateFilePath=/tls/server.pem
tlsKeyFilePath=/tls/server-key.pem
tlsTrustCertsFilePath=/tls/ca.pem
tlsAllowInsecureConnection=false
tlsRequireTrustedClientCertOnConnect=true
webServiceTlsProvider=SunJSSE
authenticationEnabled=true
authenticationProviders=org.apache.pulsar.broker.authentication.AuthenticationProviderTls
authorizationEnabled=true
superUserRoles=delay-p1-admin
brokerClientTlsEnabled=true
brokerClientTrustCertsFilePath=/tls/ca.pem
brokerClientAuthenticationPlugin=org.apache.pulsar.client.impl.auth.AuthenticationTls
brokerClientAuthenticationParameters=tlsCertFile:/tls/admin.pem,tlsKeyFile:/tls/admin-key.pem
EOF
if [[ "${native}" == "1" ]]; then
    cat >>"${work}/broker/standalone.conf" <<'EOF'
brokerEntryMetadataInterceptors=org.apache.pulsar.common.intercept.AppendBrokerTimestampMetadataInterceptor,org.apache.pulsar.common.intercept.AppendIndexMetadataInterceptor
exposingBrokerEntryMetadataToClientEnabled=true
delayedDeliveryEnabled=true
isDelayedDeliveryDeliverAtTimeStrict=true
EOF
    : "${NEREUS_DELAY_P1_MTLS_NETWORK:?missing disposable K1/Oxia network}"
    : "${NEREUS_DELAY_P1_MTLS_OXIA:?missing Oxia endpoint}"
    check_sha "${NEREUS_DELAY_KAFKA_CLIENT_JAR:?missing locked K1 client}" \
        b16ca8c157e456ff388cd44524201838a30c5ff1c9ccbccab594da085cadcef1
fi
cp "${dist}" "${work}/image/apache-pulsar-5.0.0-M1-bin.tar.gz"
cp "${e2e_dir}/Dockerfile.pulsar-p1" "${e2e_dir}"/pulsar-p1{,-cluster}-entrypoint.sh "${work}/image/"
docker build --pull=false -t "${image}" -f "${work}/image/Dockerfile.pulsar-p1" "${work}/image"
docker image inspect "${image}" --format 'P1 server image {{.Id}}'
docker run --detach --name "${project}" --network "${NEREUS_DELAY_P1_MTLS_NETWORK:-bridge}" \
    --mount "type=bind,src=${work}/broker,dst=/tls,readonly" \
    -p "127.0.0.1:${broker_port}:${broker_port}" -p "127.0.0.1:${web_port}:${web_port}" \
    --entrypoint /opt/pulsar/bin/pulsar "${image}" standalone -c /tls/standalone.conf \
    --advertised-address 127.0.0.1 --no-functions-worker

admin=(curl --silent --show-error --fail --max-time 5 --cacert "${work}/broker/ca.pem" \
    --cert "${work}/broker/admin.pem" --key "${work}/broker/admin-key.pem")
admin_url="https://localhost:${web_port}/admin/v2"
for (( attempt=0; attempt<60; attempt++ )); do
    if "${admin[@]}" "${admin_url}/namespaces/public/default" >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
"${admin[@]}" "${admin_url}/namespaces/public/default" >/dev/null
"${admin[@]}" "${admin_url}/clusters" >"${fixture}/clusters.json"
topic_url="${admin_url}/persistent/public/default/${topic}"
guard_properties() {
    local creation_ms incarnation
    creation_ms="$(python3 -c 'import time; print(time.time_ns() // 1000000)')"
    incarnation="$(openssl rand -base64 32 | tr -d '=' | tr '+/' '-_')"
    printf '{"nereus.resource.guard.version":"1","nereus.resource.incarnation":"%s","nereus.resource.created-at":"%s"}' \
        "${incarnation}" "${creation_ms}"
}
"${admin[@]}" -X PUT -H 'Content-Type: application/json' --data "$(guard_properties)" "${topic_url}"
actions='["consume"]'
journal=""
test_class=com.nereusstream.delay.transport.TargetPulsarMtlsRealTest
report_name=testRealPulsarTargetMtls
selection=(--select-class "${test_class}")
gradle_args=("-PpulsarMtlsNative=${native}")
if [[ "${native}" == "1" ]]; then
    actions='["consume","produce"]'
    test_class=com.nereusstream.delay.runtime.TargetNativePulsarPublicationRealTest
    report_name=testRealPulsarTargetNative
    selection=(--select-method "${test_class}#sourceAppliedNativeAdmissionHandsOffThroughAuthenticatedPulsar")
    if [[ "$resolution" == 1 ]]; then
        report_name=testRealPulsarNativeResolution
        selection=(--select-method "${test_class}#successorSettlesNativeHandoffFromReopenedJournal")
    fi
    gradle_args+=("-PkafkaClientJar=${NEREUS_DELAY_KAFKA_CLIENT_JAR}")
    "${admin[@]}" -X POST -H 'Content-Type: application/json' --data true "${topic_url}/deduplicationEnabled"
    test "$("${admin[@]}" "${topic_url}/deduplicationEnabled")" = true
    journal_parent="${topic}-journal"
    journal="${journal_parent}-partition-3"
    journal_url="${admin_url}/persistent/public/default/${journal}"
    "${admin[@]}" -X PUT -H 'Content-Type: application/json' --data 4 \
        "${admin_url}/persistent/public/default/${journal_parent}/partitions"
    "${admin[@]}" -X PUT -H 'Content-Type: application/json' --data "$(guard_properties)" "${journal_url}/resourceGuard"
    "${admin[@]}" -X POST -H 'Content-Type: application/json' --data "${actions}" "${journal_url}/permissions/${role}"
    if [[ "$resolution" == 1 ]]; then
        # Only the launcher has admin credentials. Protect this disposable Journal across Owner exit.
        parent_url="${admin_url}/persistent/public/default/${journal_parent}"
        "${admin[@]}" -X POST -H 'Content-Type: application/json' \
            --data '{"retentionTimeInMinutes":1440,"retentionSizeInMB":-1}' "${parent_url}/retention"
        "${admin[@]}" -X POST "${parent_url}/messageTTL?messageTTL=0"
        retention_applied() {
            "${admin[@]}" "${parent_url}/retention?applied=true" >"${work}/retention.json" &&
                "${admin[@]}" "${parent_url}/messageTTL?applied=true" >"${work}/ttl.json" &&
                python3 - "${work}" <<'PY_POLICY'
import json, pathlib, sys
base = pathlib.Path(sys.argv[1])
policy = json.loads((base / "retention.json").read_text())
if not policy or policy["retentionTimeInMinutes"] < 1440 or policy["retentionSizeInMB"] != -1:
    sys.exit(1)
sys.exit(0 if json.loads((base / "ttl.json").read_text()) == 0 else 1)
PY_POLICY
        }
        for (( attempt=0; attempt<40; attempt++ )); do
            if retention_applied; then break; fi
            sleep 0.25
        done
        retention_applied
        cp "${work}/retention.json" "${work}/ttl.json" "${fixture}/"
    fi
    "${admin[@]}" "${journal_url}/properties" >"${fixture}/journal-properties.json"
    "${admin[@]}" "${journal_url}/permissions" >"${fixture}/journal-permissions.json"
fi
"${admin[@]}" -X POST -H 'Content-Type: application/json' --data "${actions}" "${topic_url}/permissions/${role}"
"${admin[@]}" "${topic_url}/properties" >"${fixture}/topic-properties.json"
"${admin[@]}" "${topic_url}/permissions" >"${fixture}/topic-permissions.json"

./gradlew --offline --no-daemon --no-parallel --max-workers=1 --console=plain \
    -I e2e/target-baseline-publication.gradle stageRealPulsarTargetMtlsTest \
    "-PpulsarClientClasspath=${client}:${api}:${common}" "-PpulsarRuntimeDir=${work}/runtime/lib" \
    "-PpulsarMtlsTestStage=${work}/test" "${gradle_args[@]}"
cp "${console}" "${work}/test/console.jar"
reports="$(pwd -P)/build/test-results/${report_name}"
mkdir -p "${reports}"
java_args=(-Xmx512m -XX:MaxDirectMemorySize=256m)
if [[ "${native}" == "1" ]]; then
    staged() {
        local original
        original="$(find "${work}/test" -name "$(basename "$1")" -print -quit)"
        test -n "${original}"
        printf '/test/%s' "${original#"${work}/test/"}"
    }
    java_args+=("-Dnereus.delay.kafkaClientJar=$(staged "${NEREUS_DELAY_KAFKA_CLIENT_JAR}")"
        "-Dnereus.delay.kafkaBootstrap=${NEREUS_DELAY_KAFKA_BOOTSTRAP}"
        "-Dnereus.delay.kafkaSourceTopic=${NEREUS_DELAY_KAFKA_SOURCE_TOPIC}"
        "-Dnereus.delay.kafkaTargetTopic=${NEREUS_DELAY_KAFKA_TARGET_TOPIC}"
        "-Dnereus.delay.pulsarClientClasspath=$(staged "${client}"):$(staged "${api}"):$(staged "${common}")")
fi
# Share the disposable Broker's network so localhost and the signed endpoint stay identical.
# Mount only the client fixture into the Linux JVM, where SecureDirectoryStream is available.
docker run --rm --network "container:${project}" --memory 1g --pids-limit 256 \
    --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=${fixture},dst=/fixture" \
    --mount "type=bind,src=${work}/test,dst=/test,readonly" \
    --mount "type=bind,src=${reports},dst=/reports" \
    --env NEREUS_DELAY_P1_MTLS_ROOT=/fixture \
    --env "NEREUS_DELAY_OXIA_ENDPOINT=${NEREUS_DELAY_P1_MTLS_OXIA:-}" \
    --env "NEREUS_DELAY_P1_MTLS_TOPIC=persistent://public/default/${topic}" \
    --env "NEREUS_DELAY_P1_MTLS_JOURNAL=persistent://public/default/${journal}" \
    --env "NEREUS_DELAY_P1_MTLS_URL=pulsar+ssl://localhost:${broker_port}" \
    --env NEREUS_DELAY_P1_MTLS_REFERENCE='nd-local-mtls-v1://'"${id}/${version}" \
    --entrypoint java "${image}" "${java_args[@]}" \
    -cp "/test/console.jar:$(cat "${work}/test/classpath")" org.junit.platform.console.ConsoleLauncher execute \
    "${selection[@]}" \
    --reports-dir /reports --disable-ansi-colors --fail-if-no-tests

if [[ "$resolution" == 1 ]]; then
    retention_applied
    echo 'Native Journal retention and zero TTL confirmed through settlement'
fi
docker logs "${project}" 2>&1 | awk -v native="${native}" '
    /ServerCnx - connected/ && /authMethod=tls, authRole=delay-p1-target,/ { print; authenticated++ }
    /PulsarDecoder - TLS handshake failed/ && /PEER_DID_NOT_RETURN_A_CERTIFICATE/ { print; rejected++ }
    END { if (authenticated < 2 || (native == 0 && rejected < 1)) exit 1 }
'
