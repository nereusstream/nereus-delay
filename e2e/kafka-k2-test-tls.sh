#!/usr/bin/env bash
# Called from isolated Kafka runners under their private temporary directories.
k2_test_tls() (
    set -euo pipefail
    umask 077
    cd "${1}"
    mkdir broker clients
    openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 2 -subj /CN=k2-test-ca \
        -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
        -keyout ca.key -out clients/ca.pem 2>/dev/null
    cat > peer.extensions <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:kafka-1,DNS:kafka-2,DNS:kafka-3,IP:127.0.0.1
EOF
    cat > client.extensions <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
EOF
    if [[ "${2:-}" == "history" ]]; then
        identities=(peer bootstrap worker history)
    else
        identities=(peer bootstrap manager worker)
        if [[ "${NEREUS_DELAY_K2_VERIFY_RECOVERY_CREDENTIAL:-0}" == "1" ]]; then
            identities+=(recovery)
        fi
    fi
    for identity in "${identities[@]}"; do
        extensions=client.extensions
        if [[ "${identity}" == peer ]]; then
            extensions=peer.extensions
        fi
        openssl req -new -newkey rsa:2048 -nodes -sha256 -subj "/CN=k2-${identity}" \
            -keyout "clients/${identity}.key" -out "${identity}.csr" 2>/dev/null
        openssl x509 -req -sha256 -days 2 -in "${identity}.csr" -CA clients/ca.pem -CAkey ca.key \
            -CAcreateserial -extfile "${extensions}" -out "clients/${identity}.pem" 2>/dev/null
    done
    store_password="$(openssl rand -hex 16)"
    openssl pkcs12 -export -inkey clients/peer.key -in clients/peer.pem -certfile clients/ca.pem \
        -name kafka-peer -out broker/peer.p12 -passout "pass:${store_password}"
    "${JAVA_HOME:+${JAVA_HOME}/bin/}keytool" -importcert -noprompt -alias k2-test-ca -file clients/ca.pem \
        -keystore broker/trust.p12 -storetype PKCS12 -storepass "${store_password}" 2>/dev/null
    cat > broker/server-ssl.properties <<EOF
ssl.client.auth=required
ssl.endpoint.identification.algorithm=https
ssl.keystore.type=PKCS12
ssl.keystore.location=/opt/kafka/k2-tls/peer.p12
ssl.keystore.password=${store_password}
ssl.key.password=${store_password}
ssl.truststore.type=PKCS12
ssl.truststore.location=/opt/kafka/k2-tls/trust.p12
ssl.truststore.password=${store_password}
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
allow.everyone.if.no.acl.found=false
super.users=User:CN=k2-peer;User:CN=k2-bootstrap
EOF
    # The mounted directory is scoped to these brokers. No client-side private key is mounted.
    chmod 755 broker
    chmod 444 broker/peer.p12 broker/trust.p12 broker/server-ssl.properties
    rm -f -- ca.key clients/peer.key clients/peer.pem peer.csr bootstrap.csr manager.csr worker.csr recovery.csr history.csr
)
