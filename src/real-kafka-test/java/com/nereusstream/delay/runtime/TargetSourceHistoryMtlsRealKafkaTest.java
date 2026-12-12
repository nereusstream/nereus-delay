package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.InMemoryOwnerLeaseStore;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.SourceTransportCredentialAuthorization.Operation;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetAdmissionHistory;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntry;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Isolated K1 deployment. The history verifier has its own client certificate and no Source writer or group. */
class TargetSourceHistoryMtlsRealKafkaTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(12);
    private static final String HISTORY = "User:CN=k2-history";
    private static final String WRITER = "User:CN=k2-worker";

    @Test
    @Tag("real-service")
    void readsAdmittedImageWithIndependentSourceAuthorizationThenRevokesIt(@TempDir Path directory) throws Exception {
        final String bootstrap = required("kafkaBootstrap");
        final String topic = required("kafkaSourceTopic");
        final String target = required("kafkaTargetTopic");
        final var sdk = Path.of(required("kafkaClientJar"));
        TargetBaselineKafkaBroker.requireSourceSdk(sdk);
        final var clients =
                Path.of(System.getenv("NEREUS_DELAY_K2_TLS_DIRECTORY")).resolve("clients");
        final var fixture = new TargetProtocolStoreTestFixture(
                System.currentTimeMillis() + 240_000, System.currentTimeMillis() + 240_000);
        final var shard = fixture.scope.shard();
        final var reader = TargetKafkaReceiptMtlsFixture.configuration(clients, bootstrap, "history");
        final var writer = TargetKafkaReceiptMtlsFixture.configuration(clients, bootstrap, "worker");
        try (var setup = Admin.create(TargetKafkaReceiptMtlsFixture.configuration(clients, bootstrap, "bootstrap"))) {
            final var grants = prepareAccess(setup, topic, target);
            try (var broker = new TargetBaselineKafkaBroker(bootstrap, topic, target, shard, writer)) {
                final var resource = retain(setup, topic);
                final var leases = new InMemoryOwnerLeaseStore();
                final var acquiring = leases.acquire(shard, "k1-history", System.currentTimeMillis(), 240_000)
                        .orElseThrow();
                final var lease = leases.transition(acquiring, ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                        .orElseThrow();
                final var owner = new OwnerIdentity(
                        Bytes.utf8("local-history"),
                        Bytes.utf8(lease.ownerId()),
                        lease.ownerEpoch(),
                        lease.leaseToken());
                try (var state = TargetBaselinePublicationFixture.open(
                        directory.resolve("state"),
                        fixture,
                        broker.target(),
                        TargetBaselinePublicationRealKafkaTest.artifacts(),
                        new TargetBaselinePublicationFixture.Source() {
                            public KafkaSourcePosition append(SystemMutation input) throws Exception {
                                return broker.append(input);
                            }

                            public KafkaSourcePosition append(PreparedCommand input) throws Exception {
                                return broker.append(input);
                            }
                        },
                        null,
                        null,
                        (store, root, mutation, source) -> {
                            requireOwner(leases, lease, owner);
                            store.recordOpenedOwnerEpoch(lease.ownerEpoch());
                            return owner;
                        },
                        null)) {
                    final long wait = state.deliverAtEpochMs() - System.currentTimeMillis();
                    assertTrue(wait <= 5_000);
                    if (wait > 0) {
                        TimeUnit.MILLISECONDS.sleep(wait);
                    }
                    requireOwner(leases, lease, owner);
                    final var applied = state.admit(System.currentTimeMillis());
                    assertEquals(4, applied.body().bodyVersion());
                    final var at = state.admissionSource();
                    assertEquals(at, applied.source());
                    final long sequence = state.store().latestSequenceNumber();
                    final var barrier = broker.requireOriginalAndCaptureBarrier(state.admission(), at);
                    assertEquals(at.offset() + 1, barrier.exclusiveOffset());
                    final var discovery =
                            new TargetPublishRecoveryDiscovery(state.backend(), fixture.scope, fixture.lineage);
                    final TargetStoreBackend.ReadAuthority reads = (metadata, scope) -> {
                        assertEquals(fixture.scope, scope);
                        assertArrayEquals(state.store().metadata().storeIncarnation(), metadata.storeIncarnation());
                        return new TargetStoreBackend.CommitGuard() {
                            private boolean closed;

                            public void requireCurrent() {
                                assertFalse(closed);
                                requireOwner(leases, lease, owner);
                            }

                            public void close() {
                                closed = true;
                            }
                        };
                    };
                    final var found = discovery.scan(budget(), null, 2, reads).entries();
                    assertEquals(1, found.size());
                    final var reference = found.getFirst();
                    assertEquals(at, reference.source());
                    assertEquals(owner, reference.admittedOwner());
                    final var checks = new AtomicInteger();
                    final Runnable protect = () -> {
                        broker.requireOpen();
                        requireOwner(leases, lease, owner);
                        requireRetention(setup, resource);
                        assertTrue(discovery.stillAdmitted(budget(), reference, reads));
                        checks.incrementAndGet();
                    };
                    final Map<String, Object> operational = Map.of(
                            "bootstrap.servers",
                            bootstrap,
                            "key.deserializer",
                            ByteArrayDeserializer.class,
                            "value.deserializer",
                            ByteArrayDeserializer.class,
                            "enable.metrics.push",
                            false,
                            "allow.auto.create.topics",
                            false,
                            "isolation.level",
                            "read_committed");
                    final var probe =
                            probe(clients, setup, reader, operational, topic, grants, state, reference, protect);
                    final var verifier = SourceHistoryMtlsVerifier.issue(
                            directory.resolve("credentials"), clients, bootstrap, topic, at, probe);
                    final var receipt = verifier.receipt();
                    for (var operation : Operation.values()) {
                        assertEquals(
                                operation == Operation.HISTORY || operation == Operation.LOOKUP,
                                receipt.authorization().allows(operation));
                    }
                    final byte[] sdkHash = Bytes.sha256(Files.readAllBytes(sdk));
                    final int initial = checks.get();
                    final var image = KafkaClientArtifactTargetAdmissionHistory.readVerified(
                            operational,
                            topic,
                            reference,
                            TIMEOUT,
                            protect,
                            receipt,
                            SourceHistoryMtlsVerifier::now,
                            sdkHash);
                    assertTrue(checks.get() >= initial + 3);
                    assertTrue(image.verifySignature(fixture.keys.getPublic()));
                    assertArrayEquals(state.admission().encodeFrame(), image.encodeFrame());
                    final var existing = receipt.guardRead(
                            Operation.HISTORY,
                            at,
                            topic,
                            receipt.authorization().newReaderName(Operation.HISTORY),
                            SourceHistoryMtlsVerifier::now,
                            protect);
                    existing.run();
                    verifier.invalidate();
                    final int prior = checks.get();
                    assertThrows(IllegalStateException.class, existing::run);
                    assertThrows(
                            IllegalStateException.class,
                            () -> KafkaClientArtifactTargetAdmissionHistory.readVerified(
                                    operational,
                                    topic,
                                    reference,
                                    TIMEOUT,
                                    protect,
                                    receipt,
                                    SourceHistoryMtlsVerifier::now,
                                    sdkHash));
                    assertEquals(prior, checks.get());
                    assertTrue(discovery.stillAdmitted(budget(), reference, reads));
                    assertEquals(sequence, state.store().latestSequenceNumber());
                    assertEquals(barrier, broker.requireOriginalAndCaptureBarrier(state.admission(), at));
                } finally {
                    assertTrue(leases.release(lease));
                }
            }
        }
    }

    private static byte[] probe(
            Path clients,
            Admin setup,
            Map<String, Object> identity,
            Map<String, Object> operational,
            String topic,
            List<AclBinding> grants,
            TargetBaselinePublicationFixture state,
            TargetPublishRecoveryDiscovery.Reference reference,
            Runnable protect)
            throws Exception {
        final var at = state.admissionSource();
        final var fingerprint = probeAccess(clients, setup, identity, topic, grants, at);
        final var config = new HashMap<>(identity);
        config.putAll(operational);
        config.put("client.id", "k2-history.verifier");
        final var observed = KafkaClientArtifactTargetAdmissionHistory.read(config, topic, reference, TIMEOUT, protect);
        assertTrue(observed.verifySignature(state.fixture().keys.getPublic()));
        assertArrayEquals(state.admission().encodeFrame(), observed.encodeFrame());
        return probeEvidence(fingerprint, topic, at, Bytes.sha256(observed.encodeFrame()));
    }

    static List<AclBinding> prepareAccess(Admin setup, String topic, String target) throws Exception {
        final var grants = List.of(acl(topic, HISTORY, AclOperation.DESCRIBE), acl(topic, HISTORY, AclOperation.READ));
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (setup.describeCluster().nodes().get(10, TimeUnit.SECONDS).size() != 3) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("The three authenticated K1 nodes did not register");
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        final var all = new ArrayList<>(grants);
        all.add(new AclBinding(
                new ResourcePattern(ResourceType.CLUSTER, "kafka-cluster", PatternType.LITERAL),
                new AccessControlEntry(WRITER, "*", AclOperation.DESCRIBE, AclPermissionType.ALLOW)));
        for (String name : List.of(topic, target)) {
            all.add(acl(name, WRITER, AclOperation.CREATE));
            all.add(acl(name, WRITER, AclOperation.DESCRIBE));
        }
        all.add(acl(topic, WRITER, AclOperation.READ));
        all.add(acl(topic, WRITER, AclOperation.WRITE));
        setup.createAcls(all).all().get(15, TimeUnit.SECONDS);
        return grants;
    }

    static ConfigResource retain(Admin setup, String topic) throws Exception {
        final var resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        setup.incrementalAlterConfigs(Map.of(
                        resource,
                        List.of(
                                new AlterConfigOp(new ConfigEntry("retention.ms", "-1"), AlterConfigOp.OpType.SET),
                                new AlterConfigOp(new ConfigEntry("retention.bytes", "-1"), AlterConfigOp.OpType.SET))))
                .all()
                .get(15, TimeUnit.SECONDS);
        requireRetention(setup, resource);
        return resource;
    }

    static byte[] probeAccess(
            Path clients,
            Admin setup,
            Map<String, Object> identity,
            String topic,
            List<AclBinding> grants,
            KafkaSourcePosition at)
            throws Exception {
        final X509Certificate leaf;
        try (var input = Files.newInputStream(clients.resolve("history.pem"))) {
            leaf = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
        assertTrue(HISTORY.equals("User:" + leaf.getSubjectX500Principal().getName()));
        final var access = new AclBindingFilter(
                ResourcePatternFilter.ANY,
                new AccessControlEntryFilter(HISTORY, null, AclOperation.ANY, AclPermissionType.ANY));
        assertTrue(Set.copyOf(grants)
                .equals(Set.copyOf(setup.describeAcls(access).values().get(10, TimeUnit.SECONDS))));
        try (var authenticated = Admin.create(identity)) {
            final var description = authenticated
                    .describeTopics(List.of(topic), new DescribeTopicsOptions().includeAuthorizedOperations(true))
                    .allTopicNames()
                    .get(10, TimeUnit.SECONDS)
                    .get(topic);
            final var uuid = at.nativeTopicUuid();
            assertEquals(
                    new Uuid(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits()), description.topicId());
            assertEquals(Set.of(AclOperation.DESCRIBE, AclOperation.READ), description.authorizedOperations());
            assertEquals(at.shardId().partition() + 1, description.partitions().size());
            final var partitions = new HashMap<TopicPartition, OffsetSpec>();
            description
                    .partitions()
                    .forEach(p -> partitions.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest()));
            final var cuts = authenticated
                    .listOffsets(partitions, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
                    .all()
                    .get(10, TimeUnit.SECONDS);
            for (var partition : partitions.keySet()) {
                assertEquals(
                        partition.partition() == at.shardId().partition() ? at.offset() + 1 : 0,
                        cuts.get(partition).offset());
            }
        }
        return Bytes.sha256(leaf.getEncoded());
    }

    static byte[] probeEvidence(byte[] fingerprint, String topic, KafkaSourcePosition at, byte[] observedDigest) {
        return CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.bytes(out, 1, Bytes.utf8(HISTORY));
            CanonicalProtobuf.bytes(out, 2, fingerprint);
            CanonicalProtobuf.bytes(out, 3, Bytes.utf8(topic));
            CanonicalProtobuf.bytes(out, 4, at.canonicalBytes());
            CanonicalProtobuf.bytes(out, 5, Bytes.utf8("LITERAL:DESCRIBE,READ"));
            CanonicalProtobuf.bytes(out, 6, observedDigest);
            CanonicalProtobuf.int64(out, 7, at.offset() + 1);
        });
    }

    private static void requireOwner(InMemoryOwnerLeaseStore leases, OwnerLease expected, OwnerIdentity owner) {
        final var lease = leases.current(expected.shardId()).orElseThrow();
        assertTrue(expected.sameIdentity(lease));
        assertTrue(lease.validAt(System.currentTimeMillis()));
        assertEquals(ShardLifecycleState.ACTIVE_FOR_COMMANDS, lease.state());
        assertTrue(lease.matchesTargetPublishOwner(owner));
    }

    static void requireRetention(Admin admin, ConfigResource topic) {
        try {
            final var config = admin.describeConfigs(Set.of(topic))
                    .all()
                    .get(10, TimeUnit.SECONDS)
                    .get(topic);
            assertEquals("delete", config.get("cleanup.policy").value());
            assertEquals("-1", config.get("retention.ms").value());
            assertEquals("-1", config.get("retention.bytes").value());
            assertEquals("LogAppendTime", config.get("message.timestamp.type").value());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Source retention check interrupted", interrupted);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException unavailable) {
            throw new IllegalStateException("Source retention check failed", unavailable);
        }
    }

    private static AclBinding acl(String topic, String principal, AclOperation operation) {
        return new AclBinding(
                new ResourcePattern(ResourceType.TOPIC, topic, PatternType.LITERAL),
                new AccessControlEntry(principal, "*", operation, AclPermissionType.ALLOW));
    }
}
