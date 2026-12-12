package com.nereusstream.delay.runtime;

import com.nereusstream.delay.ownership.LocalBrokerMtlsResolver;
import com.nereusstream.delay.ownership.SourceTransportCredentialAuthorization;
import com.nereusstream.delay.protocol.ActivationBarrier;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.IngressCredentialBindingRef;
import com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity;
import com.nereusstream.delay.protocol.KafkaIngressRouteResource;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.QuotaGrantRef;
import com.nereusstream.delay.protocol.RouteLifecycle;
import com.nereusstream.delay.protocol.RoutePartitionPolicy;
import com.nereusstream.delay.protocol.RouteSnapshot;
import com.nereusstream.delay.protocol.RoutingHashVersion;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Set;
import java.util.UUID;

/** Isolated deployment verifier. Only the resolved read-only receipt crosses into the history reader. */
final class SourceHistoryMtlsVerifier {
    private static final int HISTORY_AND_LOOKUP = 8 | 64;
    private static final int SOURCE_KEY_VERSION = 1;
    private static final byte[] PREFIX = Bytes.utf8("k2-history");
    private final SourceTransportCredentialAuthorization.Trust trust;
    private final LocalBrokerMtlsResolver.SourceReceipt receipt;

    private SourceHistoryMtlsVerifier(
            SourceTransportCredentialAuthorization.Trust trust, LocalBrokerMtlsResolver.SourceReceipt receipt) {
        this.trust = trust;
        this.receipt = receipt;
    }

    static SourceHistoryMtlsVerifier issue(
            Path privateRoot,
            Path clients,
            String bootstrap,
            String sourceTopic,
            KafkaSourcePosition source,
            byte[] probe)
            throws Exception {
        if (probe.length == 0) {
            throw new IllegalArgumentException("authenticated history probe required");
        }
        final var directory = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"));
        final var root = Files.createDirectory(privateRoot, directory);
        final var ca = clients.resolve("ca.pem");
        final var resolver = new LocalBrokerMtlsResolver(
                root,
                ca,
                ca,
                new LocalBrokerMtlsResolver.Limits(16_384, 32_768, 3, 1, 64 * 1024),
                new LocalBrokerMtlsResolver.EndpointPolicy(Set.of(bootstrap), Set.of()));
        final String id = UUID.randomUUID().toString().replace("-", "");
        final String version = UUID.randomUUID().toString().replace("-", "");
        final Path material;
        try {
            material = Files.createDirectory(
                    Files.createDirectory(root.resolve(id), directory).resolve(version), directory);
        } catch (IOException failure) {
            throw new IOException("cannot create private history material directory");
        }
        final byte[] cert = Files.readAllBytes(clients.resolve("history.pem"));
        privateFile(material.resolve("client-cert-chain.pem"), cert);
        final var chain = new ByteArrayOutputStream();
        final X509Certificate leaf;
        try (var stream = new ByteArrayInputStream(cert)) {
            final var certificates = CertificateFactory.getInstance("X.509").generateCertificates(stream);
            leaf = (X509Certificate) certificates.iterator().next();
            for (var certificate : certificates) {
                chain.writeBytes(Bytes.lp32(certificate.getEncoded()));
            }
        }
        if (!"CN=k2-history".equals(leaf.getSubjectX500Principal().getName())) {
            throw new IllegalStateException("unexpected history principal");
        }
        final byte[] key = Files.readAllBytes(clients.resolve("history.key"));
        final byte[] secret;
        try {
            privateFile(material.resolve("client-key.pk8.pem"), key);
            secret = Bytes.sha256(key);
        } finally {
            Arrays.fill(key, (byte) 0);
        }

        final var keys = KeyPairGenerator.getInstance("Ed25519");
        final var routeKey = keys.generateKeyPair();
        final var issuer = keys.generateKeyPair();
        final var at = now();
        final long until = Math.addExact(at.latestEpochMs(), 300_000);
        final var shard = source.shardId();
        final var resource = BrokerResourceIdentity.kafka(
                new KafkaBrokerResourceIdentity(source.authenticatedClusterId(), source.nativeTopicUuid()));
        final byte[] probeDigest = Bytes.sha256(probe);
        final var route = route(source, sourceTopic, resource, probeDigest, at, until, routeKey);
        final byte[] signedRoute = route.canonicalBytes();
        final byte[] deployment = Bytes.sha256(routeKey.getPublic().getEncoded());
        final byte[] tls = resolver.tlsConfigurationDigest();
        final byte[] configuration = Bytes.sha256(issuer.getPublic().getEncoded(), tls, route.snapshotDigest());
        final byte[] ref = Bytes.utf8("nd-local-mtls-v1://" + id + '/' + version);
        final byte[] refDigest = Bytes.sha256(ref);
        final byte[] fingerprint = Bytes.sha256(leaf.getEncoded());
        final byte[] binding = Bytes.sha256(deployment, refDigest, fingerprint);
        final byte[] scope = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, deployment);
            CanonicalProtobuf.bytes(out, 3, configuration);
            CanonicalProtobuf.uint64Bits(out, 4, 1);
            CanonicalProtobuf.bytes(out, 5, Bytes.sha256(signedRoute));
            CanonicalProtobuf.bytes(out, 6, route.snapshotDigest());
            CanonicalProtobuf.bytes(out, 7, shard.routeIncarnation().bytes());
            CanonicalProtobuf.bytes(
                    out, 8, Bytes.concat(shard.routeIncarnation().bytes(), Bytes.u32be(shard.partition())));
            CanonicalProtobuf.bytes(out, 9, resource.canonicalBytes());
            CanonicalProtobuf.bytes(out, 10, Bytes.utf8(sourceTopic));
            CanonicalProtobuf.uint32(out, 11, shard.partition());
            CanonicalProtobuf.bytes(out, 12, binding);
            CanonicalProtobuf.uint64Bits(out, 13, 1);
            CanonicalProtobuf.bytes(out, 14, ref);
            CanonicalProtobuf.bytes(out, 15, refDigest);
            CanonicalProtobuf.bytes(out, 16, fingerprint);
            CanonicalProtobuf.bytes(out, 17, Bytes.sha256(probeDigest, Bytes.u32be(HISTORY_AND_LOOKUP), PREFIX));
            CanonicalProtobuf.uint32(out, 18, HISTORY_AND_LOOKUP);
            CanonicalProtobuf.bytes(out, 19, new byte[0]);
            CanonicalProtobuf.bytes(out, 20, new byte[0]);
            CanonicalProtobuf.uint32(out, 21, 0);
            CanonicalProtobuf.bytes(out, 22, PREFIX);
            CanonicalProtobuf.bytes(out, 23, new byte[0]);
            CanonicalProtobuf.bytes(out, 24, new byte[0]);
            CanonicalProtobuf.bytes(out, 25, tls);
            CanonicalProtobuf.bytes(out, 26, at.canonicalBytes());
            CanonicalProtobuf.int64(out, 27, until);
        });
        final byte[] scopeDigest = Bytes.sha256(scope);
        final byte[] evidence = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, Bytes.hexToBytes(id));
            CanonicalProtobuf.bytes(out, 3, Bytes.hexToBytes(version));
            CanonicalProtobuf.bytes(out, 4, binding);
            CanonicalProtobuf.uint64Bits(out, 5, 1);
            CanonicalProtobuf.bytes(out, 6, refDigest);
            CanonicalProtobuf.bytes(out, 7, fingerprint);
            CanonicalProtobuf.bytes(out, 8, Bytes.sha256(chain.toByteArray()));
            CanonicalProtobuf.bytes(out, 9, Bytes.sha256(leaf.getPublicKey().getEncoded()));
            CanonicalProtobuf.bytes(out, 10, secret);
            CanonicalProtobuf.bytes(out, 11, tls);
            CanonicalProtobuf.bytes(out, 12, scopeDigest);
            CanonicalProtobuf.bytes(out, 13, probeDigest);
            CanonicalProtobuf.bytes(out, 14, probe);
        });
        privateFile(material.resolve("source-verifier-evidence-" + Bytes.hex(scopeDigest) + ".bin"), evidence);
        final byte[] verifier = Bytes.utf8(LocalBrokerMtlsResolver.VERIFIER_ID);
        final byte[] body = CanonicalProtobuf.message(out -> {
            out.writeBytes(scope);
            CanonicalProtobuf.bytes(out, 28, Bytes.sha256(evidence));
            CanonicalProtobuf.bytes(out, 29, verifier);
            CanonicalProtobuf.uint32(out, 30, LocalBrokerMtlsResolver.VERIFIER_VERSION);
            CanonicalProtobuf.uint32(out, 31, SOURCE_KEY_VERSION);
        });
        final byte[] digest = Bytes.sha256(Bytes.utf8("nereus-delay-source-transport-credential\0"), body);
        final var signer = Signature.getInstance("Ed25519");
        signer.initSign(issuer.getPrivate());
        signer.update(Bytes.sha256(
                Bytes.utf8("nereus-delay-source-transport-credential-signature\0"),
                digest,
                Bytes.u32beBits(SOURCE_KEY_VERSION)));
        final byte[] signature = signer.sign();
        final var authorization = privateFile(root.resolve("history.bin"), CanonicalProtobuf.message(out -> {
            out.writeBytes(body);
            CanonicalProtobuf.bytes(out, 32, digest);
            CanonicalProtobuf.bytes(out, 33, signature);
        }));
        final var verifiers = CredentialAttestationTrustSet.single(
                LocalBrokerMtlsResolver.VERIFIER_VERSION,
                verifier,
                SOURCE_KEY_VERSION,
                issuer.getPublic(),
                at.earliestEpochMs(),
                until);
        final var trust = new SourceTransportCredentialAuthorization.Trust(
                deployment, configuration, 1, routeKey.getPublic(), verifiers, Set.of(SOURCE_KEY_VERSION));
        final var receipt = resolver.resolveSource(authorization, signedRoute, trust, SourceHistoryMtlsVerifier::now);
        receipt.requireKafkaBootstrap(bootstrap);
        receipt.authorization().requirePosition(source, sourceTopic);
        return new SourceHistoryMtlsVerifier(trust, receipt);
    }

    private static RouteSnapshot route(
            KafkaSourcePosition source,
            String topic,
            BrokerResourceIdentity resource,
            byte[] probeDigest,
            TrustedUtcIntervalEvidence at,
            long until,
            KeyPair signer) {
        // The isolated baseline creates the selected partition last. No other partition has records.
        final int selected = source.shardId().partition();
        final int count = Math.addExact(selected, 1);
        final long next = Math.addExact(source.offset(), 1);
        final var ingress =
                new KafkaIngressRouteResource(source.authenticatedClusterId(), topic, source.nativeTopicUuid(), count);
        final var quota = new QuotaGrantRef(
                Bytes.sha256(Bytes.utf8("no-schedule"), probeDigest),
                1,
                new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0));
        final var partitions = new ArrayList<RoutePartitionPolicy>(count);
        for (int i = 0; i < count; i++) {
            final var barrier = i == selected
                    ? ActivationBarrier.kafka(resource, i, next, next)
                    : ActivationBarrier.empty(resource, i, null, null);
            partitions.add(new RoutePartitionPolicy(i, barrier, quota, 1, probeDigest));
        }
        // The control-only fixture has no active ingress writer. Its binding is separate from HISTORY.
        final byte[] tenant = Bytes.sha256(signer.getPublic().getEncoded());
        final byte[] disabled = Bytes.sha256(Bytes.utf8("disabled-ingress"), tenant);
        return RouteSnapshot.create(
                source.shardId().routeIncarnation(),
                tenant,
                Bytes.sha256(tenant, resource.canonicalBytes()),
                RouteLifecycle.CONTROL_ONLY,
                0,
                ingress,
                RoutingHashVersion.ROUTING_HASH,
                ProtocolTuple.currentClientCommand(),
                1,
                partitions,
                60_000,
                300_000,
                1024,
                4096,
                1,
                4096,
                1000,
                at.earliestEpochMs(),
                until,
                new IngressCredentialBindingRef(disabled, 1, Bytes.sha256(disabled), tenant, disabled),
                probeDigest,
                at,
                1,
                signer.getPrivate());
    }

    private static Path privateFile(Path file, byte[] bytes) throws IOException {
        final var permissions = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
        try {
            return Files.write(Files.createFile(file, permissions), bytes);
        } catch (IOException failure) {
            throw new IOException("cannot install private history material");
        }
    }

    LocalBrokerMtlsResolver.SourceReceipt receipt() {
        return receipt;
    }

    void invalidate() {
        trust.invalidate();
    }

    static TrustedUtcIntervalEvidence now() {
        final long millis = System.currentTimeMillis();
        return new TrustedUtcIntervalEvidence(
                millis,
                millis,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("isolated-history"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("isolated history clock")),
                0,
                null);
    }
}
