package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.LocalBrokerMtlsResolver;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CredentialBinding;
import com.nereusstream.delay.protocol.CredentialBindingHead;
import com.nereusstream.delay.protocol.CredentialBindingProtection;
import com.nereusstream.delay.protocol.CredentialEquivalenceAttestation;
import com.nereusstream.delay.protocol.CredentialUseKind;
import com.nereusstream.delay.protocol.CredentialUseLease;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPairGenerator;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;

/** Uses an authenticated ACL observation to bind this isolated Worker and exact business topic. */
final class TargetKafkaK2CredentialFixture implements ProfileCatalog {
    private final ProfileSemanticEnvelope profile;
    private final CredentialBinding binding;
    private final CredentialBindingProtection protection;
    private final TargetChannelIdentity channel;
    private final LocalBrokerMtlsResolver.Receipt receipt;

    private TargetKafkaK2CredentialFixture(
            TargetKafkaReceiptMtlsFixture tls,
            Admin setup,
            String topic,
            CanonicalTargetPartition physical,
            TargetChannelIdentity.Context context,
            ProfileSemanticEnvelope profile,
            long validUntil)
            throws Exception {
        this.profile = profile;
        final long generation = context.channelGeneration();
        final var target = physical.resource().kafka();
        final String principal = TargetKafkaReceiptMtlsFixture.WORKER;
        final String transaction = new String(context.producerIdentity(), StandardCharsets.US_ASCII);
        final var topicPattern = new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL);
        final var idPattern = new ResourcePattern(ResourceType.TRANSACTIONAL_ID, transaction, PatternType.LITERAL);
        if (generation == 1) {
            setup.createAcls(List.of(
                            allow(topicPattern, principal, AclOperation.DESCRIBE),
                            allow(topicPattern, principal, AclOperation.READ),
                            allow(topicPattern, principal, AclOperation.WRITE),
                            allow(idPattern, principal, AclOperation.DESCRIBE),
                            allow(idPattern, principal, AclOperation.WRITE)))
                    .all()
                    .get(12, TimeUnit.SECONDS);
        }
        try (var worker = Admin.create(tls.worker())) {
            final var cluster = worker.describeCluster().clusterId().get(10, TimeUnit.SECONDS);
            assertEquals(target.authenticatedClusterId(), cluster);
            final var description = worker.describeTopics(
                            List.of(topic), new DescribeTopicsOptions().includeAuthorizedOperations(true))
                    .allTopicNames()
                    .get(10, TimeUnit.SECONDS)
                    .get(topic);
            assertEquals(
                    new Uuid(
                            target.nativeTopicUuid().getMostSignificantBits(),
                            target.nativeTopicUuid().getLeastSignificantBits()),
                    description.topicId());
            assertTrue(description.partitions().stream()
                    .anyMatch(partition -> partition.partition() == physical.physicalPartition()));
            assertTrue(description.authorizedOperations().containsAll(Set.of(AclOperation.READ, AclOperation.WRITE)));
        }
        final byte[] probe = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.bytes(out, 1, physical.canonicalBytes());
            CanonicalProtobuf.bytes(out, 2, Bytes.utf8(topic));
            CanonicalProtobuf.bytes(out, 3, Bytes.utf8(principal));
            CanonicalProtobuf.bytes(out, 4, Bytes.utf8(transaction));
            CanonicalProtobuf.uint32(out, 5, AclOperation.READ.code());
            CanonicalProtobuf.uint32(out, 6, AclOperation.WRITE.code());
        });
        final var root = Path.of(System.getenv("NEREUS_DELAY_K2_TLS_DIRECTORY")).resolve("clients");
        final var ca = root.resolve("ca.pem");
        final var ownerOnlyDirectory =
                PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"));
        final var ownerOnlyFile = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
        final var credentialRoot = Files.createDirectories(root.resolve("credentials"), ownerOnlyDirectory);
        final String id = UUID.randomUUID().toString().replace("-", "");
        final String version = UUID.randomUUID().toString().replace("-", "");
        final var material = Files.createDirectory(
                Files.createDirectory(credentialRoot.resolve(id), ownerOnlyDirectory)
                        .resolve(version),
                ownerOnlyDirectory);
        final var cert = Files.copy(root.resolve("worker.pem"), material.resolve("client-cert-chain.pem"));
        final var key = Files.createFile(material.resolve("client-key.pk8.pem"), ownerOnlyFile);
        Files.write(key, Files.readAllBytes(root.resolve("worker.key")));
        final X509Certificate leaf;
        try (var stream = Files.newInputStream(cert)) {
            leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(stream);
        }
        assertEquals(principal, "User:" + leaf.getSubjectX500Principal().getName());
        final byte[] ref = Bytes.utf8("nd-local-mtls-v1://" + id + '/' + version);
        final byte[] scope = ((DestinationProfileSemantic) profile.body()).credentialAuthorizationScopeDigest();
        final byte[] fingerprint = Bytes.sha256(leaf.getEncoded());
        final byte[] chain = Bytes.sha256(Bytes.lp32(leaf.getEncoded()));
        final byte[] secret = Bytes.sha256(Files.readAllBytes(key));
        final byte[] evidence = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, Bytes.hexToBytes(id));
            CanonicalProtobuf.bytes(out, 3, Bytes.hexToBytes(version));
            CanonicalProtobuf.bytes(out, 4, profile.ref().canonicalBytes());
            CanonicalProtobuf.uint64Bits(out, 5, generation);
            CanonicalProtobuf.bytes(out, 6, Bytes.sha256(ref));
            CanonicalProtobuf.bytes(out, 7, scope);
            CanonicalProtobuf.bytes(out, 8, fingerprint);
            CanonicalProtobuf.bytes(out, 9, chain);
            CanonicalProtobuf.bytes(out, 10, Bytes.sha256(leaf.getPublicKey().getEncoded()));
            CanonicalProtobuf.bytes(out, 11, Bytes.sha256(probe));
            CanonicalProtobuf.bytes(out, 12, probe);
            CanonicalProtobuf.bytes(out, 13, secret);
        });
        Files.write(Files.createFile(material.resolve("verifier-evidence.bin"), ownerOnlyFile), evidence);
        final var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final byte[] verifierId = Bytes.utf8(LocalBrokerMtlsResolver.VERIFIER_ID);
        final var at = now();
        final var attestation = CredentialEquivalenceAttestation.signed(
                profile.ref(),
                generation,
                Bytes.sha256(ref),
                scope,
                fingerprint,
                LocalBrokerMtlsResolver.VERIFIER_VERSION,
                verifierId,
                at,
                validUntil,
                Bytes.sha256(evidence),
                1,
                issuer.getPrivate());
        binding = CredentialBinding.create(profile.ref(), generation, ref, attestation);
        protection = CredentialBindingProtection.forBinding(binding, validUntil, 0, 0, 0, 1);
        channel = new TargetChannelIdentity(
                context,
                new CredentialUseLease(
                        profile.ref(),
                        CredentialUseKind.DESTINATION_CHANNEL,
                        context.credentialHolderScope(),
                        generation,
                        binding.bindingDigest(),
                        fingerprint,
                        at,
                        validUntil,
                        1));
        final var trust = CredentialAttestationTrustSet.single(
                LocalBrokerMtlsResolver.VERIFIER_VERSION, verifierId, 1, issuer.getPublic(), 0, validUntil);
        final var resolver = new LocalBrokerMtlsResolver(
                credentialRoot,
                ca,
                ca,
                new LocalBrokerMtlsResolver.Limits(16_384, 32_768, 3, 1, 64 * 1024),
                new LocalBrokerMtlsResolver.EndpointPolicy(
                        Set.of((String) tls.worker().get("bootstrap.servers")), Set.of()));
        receipt = resolver.resolve(channel, physical, this, trust, TargetKafkaK2CredentialFixture::now);
    }

    static TargetKafkaK2CredentialFixture open(
            TargetKafkaReceiptMtlsFixture tls,
            Admin setup,
            String topic,
            CanonicalTargetPartition physical,
            TargetChannelIdentity.Context context,
            ProfileSemanticEnvelope profile,
            long validUntil)
            throws Exception {
        return new TargetKafkaK2CredentialFixture(tls, setup, topic, physical, context, profile, validUntil);
    }

    TargetChannelIdentity channel() {
        return channel;
    }

    LocalBrokerMtlsResolver.Receipt receipt() {
        return receipt;
    }

    void requireCurrent(TargetChannelIdentity original) {
        channel.requireExactFrozenIdentity(original);
        receipt.requireChannel(original, now());
    }

    private static TrustedUtcIntervalEvidence now() {
        final long millis = System.currentTimeMillis();
        return new TrustedUtcIntervalEvidence(
                millis,
                millis,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("k2-mtls-fixture"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("isolated clock")),
                0,
                null);
    }

    private static AclBinding allow(ResourcePattern resource, String principal, AclOperation operation) {
        return new AclBinding(resource, new AccessControlEntry(principal, "*", operation, AclPermissionType.ALLOW));
    }

    @Override
    public ProfileSemanticEnvelope resolve(ProfileRef reference) {
        return profile.ref().equals(reference) ? profile : null;
    }

    @Override
    public CredentialBinding resolveBinding(ProfileRef reference, long generation) {
        return profile.ref().equals(reference) && generation == binding.secretGeneration() ? binding : null;
    }

    @Override
    public CredentialBindingHead resolveHead(ProfileRef reference) {
        return null;
    }

    @Override
    public CredentialBindingProtection resolveProtection(ProfileRef reference, long generation) {
        return resolveBinding(reference, generation) == null ? null : protection;
    }
}
