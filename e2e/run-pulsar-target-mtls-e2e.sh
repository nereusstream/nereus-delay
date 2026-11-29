#!/usr/bin/env bash
set -euo pipefail
umask 077

e2e_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
cd "${e2e_dir}/.."
sdk="${NEREUS_DELAY_PULSAR_CHECKOUT:-${e2e_dir}/../../pulsar-worktrees/nereus-delay-p1-exposure-custody}"
dist="${NEREUS_DELAY_PULSAR_TARBALL:?set the locked P1 server distribution path}"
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
cp "${dist}" "${work}/image/apache-pulsar-5.0.0-M1-bin.tar.gz"
cp "${e2e_dir}/Dockerfile.pulsar-p1" "${e2e_dir}"/pulsar-p1{,-cluster}-entrypoint.sh "${work}/image/"
docker build --pull=false -t "${image}" -f "${work}/image/Dockerfile.pulsar-p1" "${work}/image"
docker image inspect "${image}" --format 'P1 server image {{.Id}}'
docker run --detach --name "${project}" --mount "type=bind,src=${work}/broker,dst=/tls,readonly" \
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
creation_ms="$(python3 -c 'import time; print(time.time_ns() // 1000000)')"
incarnation="$(openssl rand -base64 32 | tr -d '=' | tr '+/' '-_')"
properties="{\"nereus.resource.guard.version\":\"1\",\"nereus.resource.incarnation\":\"${incarnation}\",\"nereus.resource.created-at\":\"${creation_ms}\"}"
"${admin[@]}" -X PUT -H 'Content-Type: application/json' --data "${properties}" "${topic_url}"
"${admin[@]}" -X POST -H 'Content-Type: application/json' --data '["consume"]' "${topic_url}/permissions/${role}"
"${admin[@]}" "${topic_url}/properties" >"${fixture}/topic-properties.json"
"${admin[@]}" "${topic_url}/permissions" >"${fixture}/topic-permissions.json"

./gradlew --offline --no-daemon --no-parallel --max-workers=1 --console=plain \
    -I e2e/target-baseline-publication.gradle stageRealPulsarTargetMtlsTest \
    "-PpulsarClientClasspath=${client}:${api}:${common}" "-PpulsarRuntimeDir=${work}/runtime/lib" \
    "-PpulsarMtlsTestStage=${work}/test"
cp "${console}" "${work}/test/console.jar"
reports="$(pwd -P)/build/test-results/testRealPulsarTargetMtls"
mkdir -p "${reports}"
# Share the disposable Broker's network so localhost and the signed endpoint stay identical.
# Mount only the client fixture into the Linux JVM, where SecureDirectoryStream is available.
docker run --rm --network "container:${project}" --memory 1g --pids-limit 256 \
    --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=${fixture},dst=/fixture" \
    --mount "type=bind,src=${work}/test,dst=/test,readonly" \
    --mount "type=bind,src=${reports},dst=/reports" \
    --env NEREUS_DELAY_P1_MTLS_ROOT=/fixture \
    --env "NEREUS_DELAY_P1_MTLS_TOPIC=persistent://public/default/${topic}" \
    --env "NEREUS_DELAY_P1_MTLS_URL=pulsar+ssl://localhost:${broker_port}" \
    --env NEREUS_DELAY_P1_MTLS_REFERENCE='nd-local-mtls-v1://'"${id}/${version}" \
    --entrypoint java "${image}" -Xmx512m -XX:MaxDirectMemorySize=256m \
    -cp "/test/console.jar:$(cat "${work}/test/classpath")" org.junit.platform.console.ConsoleLauncher execute \
    --select-class com.nereusstream.delay.transport.TargetPulsarMtlsRealTest \
    --reports-dir /reports --disable-ansi-colors --fail-if-no-tests

docker logs "${project}" 2>&1 | awk '
    /ServerCnx - connected/ && /authMethod=tls, authRole=delay-p1-target,/ { print; authenticated++ }
    /PulsarDecoder - TLS handshake failed/ && /PEER_DID_NOT_RETURN_A_CERTIFICATE/ { print; rejected++ }
    END { if (authenticated < 2 || rejected < 1) exit 1 }
'
